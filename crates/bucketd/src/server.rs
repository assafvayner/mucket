use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bucketd_s3::{Access, BucketdS3, RootAuth};
use bucketd_store::{Store, StoreError, StoreOptions};
use http::header::{CONNECTION, CONTENT_RANGE, CONTENT_TYPE};
use http::{HeaderValue, Method, Request, StatusCode};
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as ConnBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use rand::Rng as _;
use s3s::config::{S3Config, StaticConfigProvider};
use s3s::host::{DomainError, SingleDomain};
use s3s::region::{InvalidRegion, Region};
use s3s::service::{S3Service, S3ServiceBuilder};
use s3s::{Body, HttpError, HttpResponse};
use tokio::net::TcpListener;
use tokio::task::{JoinError, JoinSet};
use tracing::Instrument as _;

use crate::config::Config;
use crate::request_id::stamp_error_body;

const HEALTH_PATH: &str = "/-/health";
const REQUEST_ID_ALPHABET: &[u8; 36] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const POST_OBJECT_NOT_IMPLEMENTED: &str = concat!(
    r#"<?xml version="1.0" encoding="UTF-8"?>"#,
    "<Error><Code>NotImplemented</Code>",
    "<Message>POST Object (browser form upload) is not implemented</Message></Error>",
);

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("opening store: {0}")]
    Store(#[from] StoreError),
    #[error("invalid BUCKETD_REGION: {0}")]
    Region(#[from] InvalidRegion),
    #[error("invalid BUCKETD_DOMAIN: {0}")]
    Domain(#[from] DomainError),
    #[error("binding {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error("reading local address: {0}")]
    LocalAddr(std::io::Error),
}

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    service: HttpService,
    store: Store,
    drain_timeout: Duration,
}

impl Server {
    pub async fn bind(config: Config) -> Result<Server, ServerError> {
        let store = Store::open(
            &config.data_dir,
            StoreOptions {
                fsync: config.fsync,
                ..StoreOptions::default()
            },
        )?;

        let region: Region = config.region.parse()?;
        let mut builder = S3ServiceBuilder::new(BucketdS3::new(store.clone(), config.region));
        builder.set_config(Arc::new(StaticConfigProvider::new(Arc::new(s3_config(
            region,
        )))));
        builder.set_auth(RootAuth::new(
            config.root_access_key,
            config.root_secret_key,
        ));
        builder.set_access(Access);
        if let Some(domain) = &config.domain {
            builder.set_host(SingleDomain::new(domain)?);
        }
        let service = HttpService {
            s3: builder.build(),
        };

        let listener =
            TcpListener::bind(config.api_addr)
                .await
                .map_err(|source| ServerError::Bind {
                    addr: config.api_addr,
                    source,
                })?;
        let local_addr = listener.local_addr().map_err(ServerError::LocalAddr)?;

        Ok(Server {
            listener,
            local_addr,
            service,
            store,
            drain_timeout: GRACEFUL_SHUTDOWN_TIMEOUT,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn store(&self) -> Store {
        self.store.clone()
    }

    pub async fn serve(
        self,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<(), ServerError> {
        let Server {
            listener,
            local_addr,
            service,
            store: _,
            drain_timeout,
        } = self;
        let http = ConnBuilder::new(TokioExecutor::new());
        let graceful = GracefulShutdown::new();
        let mut connections = JoinSet::new();
        let mut shutdown = std::pin::pin!(shutdown);

        tracing::info!(addr = %local_addr, "listening");
        loop {
            let accepted = tokio::select! {
                res = listener.accept() => res,
                Some(res) = connections.join_next(), if !connections.is_empty() => {
                    log_connection_end(res);
                    continue;
                }
                () = shutdown.as_mut() => break,
            };
            let socket = match accepted {
                Ok((socket, _)) => socket,
                Err(error) => {
                    tracing::error!(%error, "accepting connection");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            };
            let conn = http.serve_connection(TokioIo::new(socket), service.clone());
            let conn = graceful.watch(conn.into_owned());
            connections.spawn(async move {
                if let Err(error) = conn.await {
                    tracing::debug!(%error, "connection closed with error");
                }
            });
        }
        drop(listener);

        tracing::info!(connections = connections.len(), "draining connections");
        let drained = tokio::time::timeout(drain_timeout, async {
            graceful.shutdown().await;
            while let Some(res) = connections.join_next().await {
                log_connection_end(res);
            }
        })
        .await;
        if drained.is_ok() {
            tracing::info!("server stopped");
            return Ok(());
        }

        connections.abort_all();
        let mut dropped = 0usize;
        while let Some(res) = connections.join_next().await {
            match res {
                Err(error) if error.is_cancelled() => dropped += 1,
                res => log_connection_end(res),
            }
        }
        tracing::warn!(
            timeout = ?drain_timeout,
            dropped,
            "graceful shutdown timed out; dropped connections"
        );
        Ok(())
    }

    /// Overrides how long `serve` waits for in-flight connections after shutdown begins.
    #[doc(hidden)]
    pub fn set_drain_timeout(&mut self, timeout: Duration) {
        self.drain_timeout = timeout;
    }
}

fn s3_config(region: Region) -> S3Config {
    let mut config = S3Config::default();
    config.post_object_max_file_size = 0;
    config.expected_region = Some(region);
    config
}

fn log_connection_end(res: Result<(), JoinError>) {
    if let Err(error) = res {
        tracing::error!(%error, "connection task failed");
    }
}

#[derive(Clone)]
struct HttpService {
    s3: S3Service,
}

type ResponseFuture = Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send>>;

impl hyper::service::Service<Request<Incoming>> for HttpService {
    type Response = HttpResponse;
    type Error = HttpError;
    type Future = ResponseFuture;

    fn call(&self, req: Request<Incoming>) -> Self::Future {
        if req.method() == Method::GET && req.uri().path() == HEALTH_PATH {
            return Box::pin(std::future::ready(Ok(health())));
        }

        let request_id = new_request_id();
        let id_2 = new_id_2();
        let span = tracing::info_span!(
            "request",
            request_id = %request_id,
            method = %req.method(),
            path = %req.uri().path(),
        );
        let s3 = self.s3.clone();
        let method = req.method().clone();
        Box::pin(
            async move {
                let resp = if is_post_object(&req) {
                    post_object_not_implemented()
                } else {
                    s3.call(req.map(Body::from)).await?
                };
                let mut resp = stamp_error_body(&method, resp, &request_id, &id_2).await?;
                mark_partial_head(&method, &mut resp);
                let headers = resp.headers_mut();
                headers.insert("x-amz-request-id", header_value(request_id));
                headers.insert("x-amz-id-2", header_value(id_2));
                Ok(resp)
            }
            .instrument(span),
        )
    }
}

/// s3s serializes HeadObject as 200 even with a `Content-Range`; S3 answers a ranged HEAD with 206.
fn mark_partial_head(method: &Method, resp: &mut HttpResponse) {
    if *method == Method::HEAD
        && resp.status() == StatusCode::OK
        && resp.headers().contains_key(CONTENT_RANGE)
    {
        *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
}

/// s3s buffers a chunked POST Object form in memory before authenticating it,
/// so these requests are answered here without reading their body.
fn is_post_object(req: &Request<Incoming>) -> bool {
    req.method() == Method::POST
        && req
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
}

fn post_object_not_implemented() -> HttpResponse {
    let mut resp = HttpResponse::new(Body::from(POST_OBJECT_NOT_IMPLEMENTED.to_owned()));
    *resp.status_mut() = StatusCode::NOT_IMPLEMENTED;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    resp
}

fn health() -> HttpResponse {
    let mut resp = HttpResponse::new(Body::from("ok".to_owned()));
    *resp.status_mut() = StatusCode::OK;
    resp
}

fn new_request_id() -> String {
    let mut rng = rand::rng();
    (0..16)
        .map(|_| char::from(REQUEST_ID_ALPHABET[rng.random_range(0..REQUEST_ID_ALPHABET.len())]))
        .collect()
}

fn new_id_2() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    BASE64.encode(bytes)
}

fn header_value(value: String) -> HeaderValue {
    HeaderValue::try_from(value).expect("request ids are visible ASCII")
}
