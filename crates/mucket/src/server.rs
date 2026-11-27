use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::header::CONTENT_LENGTH;
use http::header::{CONNECTION, CONTENT_RANGE, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use hyper::body::Incoming;
use hyper::server::conn::http1::Builder as ConnBuilder;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use mucket_s3::{Access, BodyDigestSlot, BodyHasher, MucketS3, RootAuth, StatusOverride};
use mucket_store::{Store, StoreError, StoreOptions};
use rand::Rng as _;
use s3s::config::{S3Config, StaticConfigProvider};
use s3s::host::{DomainError, SingleDomain};
use s3s::region::{InvalidRegion, Region};
use s3s::service::{S3Service, S3ServiceBuilder};
use s3s::{Body, HttpError, HttpResponse};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tracing::Instrument as _;

use crate::body_digest::DigestBody;
use crate::config::Config;
use crate::request_id::stamp_error_body;

const HEALTH_PATH: &str = "/-/health";
const REQUEST_ID_ALPHABET: &[u8; 36] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const MULTIPART: &[u8] = b"multipart";
const XML_BODY_LIMIT: usize = 20 * 1024 * 1024;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_CONNECTIONS: usize = 1024;
const LISTEN_BACKLOG: u32 = 1024;
/// hyper's per-connection read buffer target, ~400 KiB by default (see "Memory per in-flight
/// upload" in `docs/notes.md`); hyper may overshoot it by one allocation, so the request head is
/// capped separately with `max_header_size` (431 above it).
const MAX_READ_BUFFER: usize = 64 * 1024;
const MAX_MESSAGE_LENGTH_EXCEEDED: &str = concat!(
    r#"<?xml version="1.0" encoding="UTF-8"?>"#,
    "<Error><Code>MaxMessageLengthExceeded</Code>",
    "<Message>Your request was too big.</Message></Error>",
);
const POST_OBJECT_NOT_IMPLEMENTED: &str = concat!(
    r#"<?xml version="1.0" encoding="UTF-8"?>"#,
    "<Error><Code>NotImplemented</Code>",
    "<Message>POST Object (browser form upload) is not implemented</Message></Error>",
);

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("opening store: {0}")]
    Store(#[from] StoreError),
    #[error("invalid MUCKET_REGION: {0}")]
    Region(#[from] InvalidRegion),
    #[error("invalid MUCKET_DOMAIN: {0}")]
    Domain(#[from] DomainError),
    #[error("binding {addr}: {source}")]
    Bind { addr: SocketAddr, source: io::Error },
    #[error("reading local address: {0}")]
    LocalAddr(io::Error),
}

/// Socket buffer sizes the listening socket reports after setup; accepted connections inherit them.
#[derive(Clone, Copy, Debug)]
struct SocketBuffers {
    requested: u32,
    recv: u32,
    send: u32,
}

pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    service: HttpService,
    store: Store,
    drain_timeout: Duration,
    header_read_timeout: Duration,
    max_connections: usize,
    socket_buffers: SocketBuffers,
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
        let mut builder = S3ServiceBuilder::new(MucketS3::new(store.clone(), config.region));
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

        let (listener, socket_buffers) = bind_listener(config.api_addr, config.socket_buffer)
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
            header_read_timeout: HEADER_READ_TIMEOUT,
            max_connections: MAX_CONNECTIONS,
            socket_buffers,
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
            header_read_timeout,
            max_connections,
            socket_buffers,
        } = self;
        let mut http = ConnBuilder::new();
        http.timer(TokioTimer::new())
            .header_read_timeout(header_read_timeout)
            .max_buf_size(MAX_READ_BUFFER)
            .max_header_size(MAX_READ_BUFFER)
            .keep_alive(true);
        let slots = Arc::new(Semaphore::new(max_connections));
        let graceful = GracefulShutdown::new();
        let mut connections = JoinSet::new();
        let mut shutdown = std::pin::pin!(shutdown);

        tracing::info!(
            addr = %local_addr,
            max_connections,
            socket_buffer = socket_buffers.requested,
            autotuning = socket_buffers.requested == 0,
            so_rcvbuf = socket_buffers.recv,
            so_sndbuf = socket_buffers.send,
            "listening"
        );
        loop {
            let (slot, accepted) = tokio::select! {
                res = accept_with_slot(&listener, &slots) => res,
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
            let conn = graceful.watch(conn);
            connections.spawn(async move {
                let _slot = slot;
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

    /// Overrides how long a connection may take to deliver its request headers.
    #[doc(hidden)]
    pub fn set_header_read_timeout(&mut self, timeout: Duration) {
        self.header_read_timeout = timeout;
    }

    /// Overrides how many connections are served at once.
    #[doc(hidden)]
    pub fn set_max_connections(&mut self, max: usize) {
        self.max_connections = max;
    }
}

/// Sets `SO_RCVBUF` and `SO_SNDBUF` before `listen()` so accepted sockets inherit them and the TCP
/// window scale is negotiated for them. Receive buffers are charged to the container's memory and
/// are not reclaimable, so autotuning (up to `tcp_rmem` max) is turned off unless `socket_buffer`
/// is 0. Linux doubles the value for bookkeeping and clamps it to `net.core.{r,w}mem_max`.
fn bind_listener(addr: SocketAddr, socket_buffer: u32) -> io::Result<(TcpListener, SocketBuffers)> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    if socket_buffer > 0 {
        socket.set_recv_buffer_size(socket_buffer)?;
        socket.set_send_buffer_size(socket_buffer)?;
    }
    socket.bind(addr)?;
    let buffers = SocketBuffers {
        requested: socket_buffer,
        recv: socket.recv_buffer_size()?,
        send: socket.send_buffer_size()?,
    };
    Ok((socket.listen(LISTEN_BACKLOG)?, buffers))
}

fn s3_config(region: Region) -> S3Config {
    let mut config = S3Config::default();
    config.post_object_max_file_size = 0;
    config.form_max_field_size = 0;
    config.form_max_fields_size = 0;
    config.form_max_parts = 0;
    config.custom_route_max_body_size = Some(0);
    config.xml_max_body_size = XML_BODY_LIMIT;
    config.expected_region = Some(region);
    config
}

async fn accept_with_slot(
    listener: &TcpListener,
    slots: &Arc<Semaphore>,
) -> (OwnedSemaphorePermit, io::Result<(TcpStream, SocketAddr)>) {
    let slot = Arc::clone(slots)
        .acquire_owned()
        .await
        .expect("the connection semaphore is never closed");
    (slot, listener.accept().await)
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
        if req.uri().path() == HEALTH_PATH
            && (req.method() == Method::GET || req.method() == Method::HEAD)
        {
            return Box::pin(std::future::ready(Ok(health())));
        }

        let request_id = new_request_id();
        let id_2 = new_id_2();
        let method = req.method().clone();
        let path = req.uri().path().to_owned();
        let span = tracing::info_span!(
            "request",
            request_id = %request_id,
            method = %method,
            path = %path,
        );
        let s3 = self.s3.clone();
        Box::pin(async move {
            let started = Instant::now();
            let result = async {
                let mut resp = if is_post_object(req.method(), req.headers()) {
                    post_object_not_implemented()
                } else if needs_body_digest(req.method(), req.uri()) {
                    if declared_length(req.headers()).is_some_and(|len| len > XML_BODY_LIMIT as u64)
                    {
                        message_too_large()
                    } else {
                        let (mut parts, body) = req.into_parts();
                        let slot = BodyDigestSlot::default();
                        parts.extensions.insert(slot.clone());
                        let hasher = BodyHasher::new(&parts.headers);
                        let body = Body::http_body_unsync(DigestBody::new(body, hasher, slot));
                        s3.call(Request::from_parts(parts, body)).await?
                    }
                } else {
                    s3.call(req.map(Body::from)).await?
                };
                if let Some(StatusOverride(status)) = resp.extensions().get().copied() {
                    *resp.status_mut() = status;
                }
                let mut resp = stamp_error_body(&method, resp, &request_id, &id_2).await?;
                mark_partial_head(&method, &mut resp);
                let headers = resp.headers_mut();
                headers.insert("x-amz-request-id", header_value(request_id.clone()));
                headers.insert("x-amz-id-2", header_value(id_2));
                Ok(resp)
            }
            .instrument(span)
            .await;
            let duration_ms = started.elapsed().as_millis() as u64;
            match &result {
                Ok(resp) => tracing::info!(
                    request_id,
                    method = %method,
                    path,
                    status = resp.status().as_u16(),
                    duration_ms,
                    "request"
                ),
                Err(error) => tracing::warn!(
                    request_id,
                    method = %method,
                    path,
                    duration_ms,
                    %error,
                    "request failed"
                ),
            }
            result
        })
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

/// s3s parses a POST Object form (buffering parts of it in memory) before
/// authenticating it, so these requests are answered here without reading
/// their body.
///
/// Invariant: this must reject a superset of what `s3s::ops::is_multipart_post`
/// accepts. s3s decides with the `mime` parser, whose quirks (for example
/// `+suffix` subtypes counting as `form-data`) are not worth mirroring, so the
/// test is deliberately structural: any `Content-Type` value containing
/// `multipart` (case-insensitive) or any byte outside visible ASCII, space and
/// tab is rejected. No implemented S3 operation sends such a POST, so the
/// over-rejection (e.g. `application/x-multipart-thing`) is intended.
fn is_post_object(method: &Method, headers: &HeaderMap) -> bool {
    method == Method::POST
        && headers
            .get_all(CONTENT_TYPE)
            .iter()
            .any(|value| form_or_opaque(value.as_bytes()))
}

fn form_or_opaque(value: &[u8]) -> bool {
    let opaque = !value
        .iter()
        .all(|&b| b.is_ascii_graphic() || b == b' ' || b == b'\t');
    opaque
        || value
            .to_ascii_lowercase()
            .windows(MULTIPART.len())
            .any(|w| w == MULTIPART)
}

fn post_object_not_implemented() -> HttpResponse {
    let mut resp = HttpResponse::new(Body::from(POST_OBJECT_NOT_IMPLEMENTED.to_owned()));
    *resp.status_mut() = StatusCode::NOT_IMPLEMENTED;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    resp
}

/// s3s drops the raw bytes of an XML body after parsing it, so `Content-MD5` and `x-amz-checksum-*`
/// can only be checked against a digest computed while s3s reads the body. The body is wrapped
/// for every PUT whose query, decoded the way s3s decodes it, names `tagging` or `versioning` and
/// every POST whose query names `delete`, so the wrapper cannot disagree with routing about
/// percent-encoded keys.
fn needs_body_digest(method: &Method, uri: &Uri) -> bool {
    let keys: &[&str] = match *method {
        Method::PUT => &["tagging", "versioning"],
        Method::POST => &["delete"],
        _ => return false,
    };
    uri.query()
        .and_then(|q| serde_urlencoded::from_str::<Vec<(String, String)>>(q).ok())
        .is_some_and(|pairs| pairs.iter().any(|(k, _)| keys.contains(&k.as_str())))
}

fn declared_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

fn message_too_large() -> HttpResponse {
    let mut resp = HttpResponse::new(Body::from(MAX_MESSAGE_LENGTH_EXCEEDED.to_owned()));
    *resp.status_mut() = StatusCode::BAD_REQUEST;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    fn proc_u32(path: &str) -> u32 {
        std::fs::read_to_string(path)
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    /// `SO_RCVBUF` and `SO_SNDBUF` of the server side of one loopback connection.
    async fn accepted_buffers(listener: &TcpListener) -> (u32, u32) {
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (accepted, _) = listener.accept().await.unwrap();
        let accepted = TcpSocket::from_std_stream(accepted.into_std().unwrap());
        let buffers = (
            accepted.recv_buffer_size().unwrap(),
            accepted.send_buffer_size().unwrap(),
        );
        drop(client);
        buffers
    }

    /// Linux stores twice the requested size; a request above `net.core.{r,w}mem_max` is clamped
    /// to it, so the test only runs where both maxima admit the request.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn accepted_connections_inherit_the_socket_buffer() {
        let requested = 64 * 1024;
        let rmem_max = proc_u32("/proc/sys/net/core/rmem_max");
        let wmem_max = proc_u32("/proc/sys/net/core/wmem_max");
        if rmem_max < requested || wmem_max < requested {
            eprintln!("skipped: rmem_max {rmem_max} or wmem_max {wmem_max} below {requested}");
            return;
        }
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let (listener, reported) = bind_listener(loopback, requested).unwrap();
        let (recv, send) = (2 * requested, 2 * requested);
        assert_eq!((reported.recv, reported.send), (recv, send));
        assert_eq!(accepted_buffers(&listener).await, (recv, send));
    }

    #[tokio::test]
    async fn zero_leaves_the_kernel_default() {
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let (listener, reported) = bind_listener(loopback, 0).unwrap();
        let plain = TcpListener::bind(loopback).await.unwrap();
        let default = accepted_buffers(&plain).await;
        assert_eq!(accepted_buffers(&listener).await, default);
        assert_eq!(reported.requested, 0);
    }

    fn post_with(content_types: &[&[u8]]) -> bool {
        let mut headers = HeaderMap::new();
        for value in content_types {
            headers.append(CONTENT_TYPE, HeaderValue::from_bytes(value).unwrap());
        }
        is_post_object(&Method::POST, &headers)
    }

    #[test]
    fn body_digest_applies_to_xml_bodies_only() {
        let uri = |s: &str| s.parse::<Uri>().unwrap();
        assert!(needs_body_digest(&Method::PUT, &uri("/b?tagging")));
        assert!(needs_body_digest(
            &Method::PUT,
            &uri("/b/k?versionId=1&tagging=")
        ));
        assert!(needs_body_digest(&Method::POST, &uri("/b?delete")));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b/k")));
        assert!(!needs_body_digest(
            &Method::PUT,
            &uri("/b/k?x-id=PutObject")
        ));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?tagging")));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?%74agging")));
        assert!(!needs_body_digest(&Method::POST, &uri("/b?%74aggingx")));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b?taggingx")));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b/k?delete")));
        assert!(!needs_body_digest(&Method::POST, &uri("/b/k?tagging")));
        assert!(needs_body_digest(&Method::POST, &uri("/b?%64elete")));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?versioning")));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?versioning")));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b/k?versionId=1")));
    }

    #[test]
    fn detects_every_form_spelling() {
        for content_types in [
            &[&b"multipart/form-data; boundary=b"[..]][..],
            &[b"multipart/form-data"],
            &[b"Multipart/Form-Data; boundary=b"],
            &[b"multipart/form-data ; boundary=b"],
            &[b"\tmultipart/form-data\t;boundary=b"],
            &[b"multipart/form-data; charset=utf-8; boundary=b; x=y"],
            &["multipart/form-data; boundary=b; x=\"\u{e9}\"".as_bytes()],
            &[b"application/xml", b"multipart/form-data; boundary=b"],
            &[b"text/plain; x=\"\xff\""],
            &[b"multipart/form-data+x; boundary=b"],
            &[b"multipart/form-data+"],
            &[b"Multipart/Mixed; boundary=b"],
            &[b"application/x-multipart-thing"],
        ] {
            assert!(post_with(content_types), "{content_types:?}");
        }
    }

    #[test]
    fn leaves_other_requests_alone() {
        for content_types in [
            &[&b"application/xml"[..]][..],
            &[b"application/octet-stream"],
            &[b"text/plain; charset=utf-8"],
            &[],
        ] {
            assert!(!post_with(content_types), "{content_types:?}");
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=b"),
        );
        assert!(!is_post_object(&Method::PUT, &headers));
    }

    #[test]
    fn rejects_everything_mime_parses_as_multipart() {
        let table = [
            "multipart/form-data",
            "multipart/form-data; boundary=b",
            "MULTIPART/FORM-DATA; boundary=b",
            "Multipart/Form-Data;boundary=b",
            "multipart/form-data+x; boundary=b",
            "multipart/form-data+",
            "multipart/form-data+json",
            "multipart/mixed; boundary=b",
            "multipart/alternative",
            "multipart/related; type=text/xml",
            "multipart/byteranges; boundary=x",
            "multipart/x-custom",
            "multipart/*",
            "multipart/form-data; charset=utf-8",
            "multipart/form-data; boundary=\"quoted value\"",
            "multipart/form-data; boundary=b; x=y; z=w",
            "multipart/form-data;boundary=b;x=\"\u{e9}\"",
            "multipart/form-data ; boundary=b",
            " multipart/form-data",
            "multipart/form-data\t; boundary=b",
            "multipart/form.data",
            "multipart/form-data!",
            "multipart/form-data#1",
            "multipart/form_data",
            "multipart/FORM-DATA+XML",
            "application/xml",
            "application/octet-stream",
            "text/plain",
            "text/plain; charset=utf-8",
            "application/x-www-form-urlencoded",
            "application/json; charset=utf-8",
            "application/x-multipart-thing",
            "image/png",
            "*/*",
            "",
        ];
        assert!(table.len() >= 30);
        for value in table {
            let parsed = value.parse::<mime::Mime>();
            if parsed.is_ok_and(|m| m.type_() == mime::MULTIPART) {
                assert!(
                    form_or_opaque(value.as_bytes()),
                    "{value:?} slips past the gate"
                );
            }
        }
    }
}
