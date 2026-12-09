use std::fmt::Write as _;
use std::fs;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::header::{
    CONNECTION, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderName, ORIGIN,
    TRANSFER_ENCODING,
};
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use http_body::Body as _;
use hyper::body::Incoming;
use hyper::server::conn::http1::Builder as ConnBuilder;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use mucket_iam::query::{
    QUERY_BODY_LIMIT, QueryError, QueryService, RequestId, failure, is_form_post, query_service,
    reject_presigned,
};
use mucket_iam::route::QueryRoute;
use mucket_iam::{Auth, Identities, PeerInfo};
use mucket_s3::addressing::{RequestTarget, request_target};
use mucket_s3::cors::{grant_for, preflight, preflight_response, probe};
use mucket_s3::http_error::error_response;
use mucket_s3::{
    ANONYMOUS_BODY_BUDGET, ANONYMOUS_BODY_TIMEOUT, Access, BodyDeadline, BodyDigestSlot,
    BodyHasher, FoldedExpectedOwner, MucketS3, PostService, RepeatedContentEncoding, S3Settings,
    StatusOverride, WebsiteService,
};
use mucket_store::{Store, StoreError, StoreOptions};
use percent_encoding::percent_decode_str;
use rand::Rng as _;
use s3s::config::{S3Config, StaticConfigProvider};
use s3s::crypto::{Checksum as _, Sha256};
use s3s::host::{DomainError, S3Host as _, SingleDomain};
use s3s::region::{InvalidRegion, Region};
use s3s::service::{S3Service, S3ServiceBuilder};
use s3s::{Body, HttpError, HttpResponse};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tracing::Instrument as _;

use crate::body_digest::DigestBody;
use crate::budget::{connection_budget, container_memory_limit};
use crate::config::{Config, MaxConnections};
use crate::idle_body::{BODY_IDLE_TIMEOUT, IdleTimeoutBody};
use crate::request_id::{MessageRewrite, rewrap_query_error, stamp_error_body_with};
use crate::website_listener::WebsiteHttpService;
use crate::write_stall::{WRITE_STALL_TIMEOUT, WriteStallIo};

const X_FORWARDED_PROTO: &str = "x-forwarded-proto";
const EXPECTED_BUCKET_OWNER: HeaderName = HeaderName::from_static("x-amz-expected-bucket-owner");
const HEALTH_PATH: &str = "/-/health";
const REQUEST_ID_ALPHABET: &[u8; 36] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const GRACEFUL_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const FORM_DATA: &[u8] = b"multipart/form-data";
const XML_BODY_LIMIT: usize = 20 * 1024 * 1024;
// The literal in MAX_MESSAGE_LENGTH_EXCEEDED.
const _: () = assert!(XML_BODY_LIMIT == 20_971_520);
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// How long an IAM or STS request may take to deliver its form body, which is read before the
/// request is authenticated.
const QUERY_BODY_TIMEOUT: Duration = Duration::from_secs(10);
const X_AMZ_CONTENT_SHA256: &str = "x-amz-content-sha256";
const X_AMZN_REQUESTID: &str = "x-amzn-requestid";
const UNSUPPORTED_QUERY_REQUEST: &str = "IAM and STS requests must be a POST with an \
     application/x-www-form-urlencoded body or a GET without a body";
const LISTEN_BACKLOG: u32 = 1024;
/// hyper's per-connection read buffer target, ~400 KiB by default (see "Memory per in-flight
/// upload" in `docs/notes.md`); hyper may overshoot it by one allocation, so the request head is
/// capped separately with `max_header_size` (431 above it).
const MAX_READ_BUFFER: usize = 64 * 1024;
const REQUEST_TIMEOUT_MESSAGE: &str = "Your socket connection to the server was not read from or written to within the timeout period.";
const MAX_MESSAGE_LENGTH_EXCEEDED: &str = concat!(
    r#"<?xml version="1.0" encoding="UTF-8"?>"#,
    "<Error><Code>MaxMessageLengthExceeded</Code>",
    "<Message>Your request was too big.</Message>",
    "<MaxMessageLengthBytes>20971520</MaxMessageLengthBytes></Error>",
);

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("opening store")]
    Store(#[from] StoreError),
    #[error("invalid MUCKET_REGION")]
    Region(#[from] InvalidRegion),
    #[error("invalid MUCKET_DOMAIN")]
    Domain(#[from] DomainError),
    #[error("binding {addr}")]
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

impl SocketBuffers {
    /// Whether the kernel applied less than Linux's doubled request to either buffer, i.e.
    /// `net.core.rmem_max` / `wmem_max` capped it.
    fn clamped(&self) -> bool {
        let wanted = 2 * u64::from(self.requested);
        self.requested > 0 && (u64::from(self.recv) < wanted || u64::from(self.send) < wanted)
    }
}

/// Two listeners, one accept loop: the API and the website share the hyper settings, the
/// connection budget, the drain and the socket-buffer setting.
pub struct Server {
    listener: TcpListener,
    local_addr: SocketAddr,
    service: HttpService,
    website_listener: TcpListener,
    website_local_addr: SocketAddr,
    website_service: WebsiteHttpService,
    store: Store,
    drain_timeout: Duration,
    header_read_timeout: Duration,
    write_stall_timeout: Duration,
    max_connections: usize,
    max_connections_source: &'static str,
    memory_limit: Option<u64>,
    socket_buffers: SocketBuffers,
    website_socket_buffers: SocketBuffers,
    anonymous_budget: Arc<Semaphore>,
    anonymous_budget_size: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Which {
    Api,
    Website,
}

impl Which {
    fn name(self) -> &'static str {
        match self {
            Which::Api => "api",
            Which::Website => "website",
        }
    }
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
        let identities = Arc::new(Identities::new(
            store.clone(),
            config.root_access_key,
            config.root_secret_key,
            config.account_id.clone(),
        ));
        let website_service = WebsiteHttpService {
            site: Arc::new(WebsiteService::new(
                store.clone(),
                &config.account_id,
                &config.website_domain,
            )),
            store: store.clone(),
            peer: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            trust_forwarded_proto: config.trust_forwarded_proto,
        };
        let settings = S3Settings {
            region: config.region,
            account_id: config.account_id,
            default_public_access_block: config.default_public_access_block,
        };
        let anonymous_budget = Arc::new(Semaphore::new(ANONYMOUS_BODY_BUDGET));
        let post = Arc::new(PostService::new(
            MucketS3::new(store.clone(), settings.clone()),
            Access::new(identities.clone(), store.clone(), anonymous_budget.clone()),
            identities.clone(),
        ));
        let mut builder = S3ServiceBuilder::new(MucketS3::new(store.clone(), settings));
        builder.set_config(Arc::new(StaticConfigProvider::new(Arc::new(s3_config(
            region,
        )))));
        builder.set_auth(Auth(identities.clone()));
        builder.set_access(Access::new(
            identities.clone(),
            store.clone(),
            anonymous_budget.clone(),
        ));
        builder.set_route(QueryRoute::new(identities.clone()));
        let host = match &config.domain {
            Some(domain) => {
                builder.set_host(SingleDomain::new(domain)?);
                Some(Arc::new(SingleDomain::new(domain)?))
            }
            None => None,
        };
        let service = HttpService {
            s3: builder.build(),
            post,
            host,
            store: store.clone(),
            peer: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            trust_forwarded_proto: config.trust_forwarded_proto,
            query_body_timeout: QUERY_BODY_TIMEOUT,
            body_idle_timeout: BODY_IDLE_TIMEOUT,
            anonymous_body_timeout: ANONYMOUS_BODY_TIMEOUT,
        };

        let (listener, socket_buffers) = bind_listener(config.api_addr, config.socket_buffer)
            .map_err(|source| ServerError::Bind {
                addr: config.api_addr,
                source,
            })?;
        let local_addr = listener.local_addr().map_err(ServerError::LocalAddr)?;
        let (website_listener, website_socket_buffers) =
            bind_listener(config.website_addr, config.socket_buffer).map_err(|source| {
                ServerError::Bind {
                    addr: config.website_addr,
                    source,
                }
            })?;
        let website_local_addr = website_listener
            .local_addr()
            .map_err(ServerError::LocalAddr)?;
        let memory_limit = container_memory_limit(|path| fs::read_to_string(path));
        let autotuning = socket_buffers.requested == 0;
        let (max_connections, max_connections_source) = connection_budget(
            config.max_connections,
            memory_limit,
            socket_buffers.recv,
            autotuning,
        );
        if config.max_connections == MaxConnections::Auto && memory_limit.is_some() && autotuning {
            tracing::warn!(
                memory_limit,
                "socket_buffer = 0 leaves kernel autotuning on: connection memory is not bounded by the memory limit"
            );
        }

        Ok(Server {
            listener,
            local_addr,
            service,
            website_listener,
            website_local_addr,
            website_service,
            store,
            drain_timeout: GRACEFUL_SHUTDOWN_TIMEOUT,
            header_read_timeout: HEADER_READ_TIMEOUT,
            write_stall_timeout: WRITE_STALL_TIMEOUT,
            max_connections,
            max_connections_source,
            memory_limit,
            socket_buffers,
            website_socket_buffers,
            anonymous_budget,
            anonymous_budget_size: ANONYMOUS_BODY_BUDGET,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn website_local_addr(&self) -> SocketAddr {
        self.website_local_addr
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
            website_listener,
            website_local_addr,
            website_service,
            store: _,
            drain_timeout,
            header_read_timeout,
            write_stall_timeout,
            max_connections,
            max_connections_source,
            memory_limit,
            socket_buffers,
            website_socket_buffers,
            anonymous_budget: _,
            anonymous_budget_size: _,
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

        for (listener, addr, buffers) in [
            ("api", local_addr, socket_buffers),
            ("website", website_local_addr, website_socket_buffers),
        ] {
            tracing::info!(
                listener,
                addr = %addr,
                max_connections,
                max_connections_source,
                memory_limit,
                socket_buffer = buffers.requested,
                autotuning = buffers.requested == 0,
                so_rcvbuf = buffers.recv,
                so_sndbuf = buffers.send,
                "listening"
            );
            if buffers.clamped() {
                tracing::warn!(
                    listener,
                    requested = buffers.requested,
                    so_rcvbuf = buffers.recv,
                    so_sndbuf = buffers.send,
                    "socket buffer capped by net.core.rmem_max / wmem_max; raise them to apply socket_buffer"
                );
            }
        }
        loop {
            let (slot, which, accepted) = tokio::select! {
                res = accept_either(&listener, &website_listener, &slots) => res,
                Some(res) = connections.join_next(), if !connections.is_empty() => {
                    log_connection_end(res);
                    continue;
                }
                () = shutdown.as_mut() => break,
            };
            let (socket, peer) = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    tracing::error!(?which, %error, "accepting connection");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                    continue;
                }
            };
            let io = TokioIo::new(WriteStallIo::new(
                socket,
                write_stall_timeout,
                which.name(),
                peer,
            ));
            match which {
                Which::Api => {
                    let conn = graceful.watch(http.serve_connection(
                        io,
                        HttpService {
                            peer: peer.ip(),
                            ..service.clone()
                        },
                    ));
                    connections.spawn(serve_until_closed(conn, slot));
                }
                Which::Website => {
                    let conn = graceful.watch(http.serve_connection(
                        io,
                        WebsiteHttpService {
                            peer: peer.ip(),
                            ..website_service.clone()
                        },
                    ));
                    connections.spawn(serve_until_closed(conn, slot));
                }
            }
        }
        drop(listener);
        drop(website_listener);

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

    /// Overrides how long an IAM or STS request may take to deliver its form body.
    #[doc(hidden)]
    pub fn set_query_body_timeout(&mut self, timeout: Duration) {
        self.service.query_body_timeout = timeout;
    }

    /// Overrides how long a request body may deliver nothing while it is being read.
    #[doc(hidden)]
    pub fn set_body_idle_timeout(&mut self, timeout: Duration) {
        self.service.body_idle_timeout = timeout;
    }

    /// Overrides how long an anonymous DeleteObjects may take to deliver its whole body.
    #[doc(hidden)]
    pub fn set_anonymous_body_timeout(&mut self, timeout: Duration) {
        self.service.anonymous_body_timeout = timeout;
    }

    /// Overrides how many anonymous DeleteObjects body bytes may be held at once; call before
    /// serving.
    #[doc(hidden)]
    pub fn set_anonymous_body_budget(&mut self, bytes: usize) {
        if bytes < self.anonymous_budget_size {
            self.anonymous_budget
                .forget_permits(self.anonymous_budget_size - bytes);
        } else {
            self.anonymous_budget
                .add_permits(bytes - self.anonymous_budget_size);
        }
        self.anonymous_budget_size = bytes;
    }

    /// Overrides how long a response write may make no progress before its connection is closed.
    #[doc(hidden)]
    pub fn set_write_stall_timeout(&mut self, timeout: Duration) {
        self.write_stall_timeout = timeout;
    }

    /// Overrides how long a POST form may take to deliver its fields before the file.
    #[doc(hidden)]
    pub fn set_post_form_timeout(&mut self, timeout: Duration) {
        Arc::get_mut(&mut self.service.post)
            .expect("the POST service is shared only once serving starts")
            .set_form_timeout(timeout);
    }

    /// Overrides how many connections are served at once.
    #[doc(hidden)]
    pub fn set_max_connections(&mut self, max: usize) {
        self.max_connections = max;
        self.max_connections_source = "setting";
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
    config.custom_route_max_body_size = Some(QUERY_BODY_LIMIT as u64);
    config.sig_v4_allowed_services = ["s3", "sts", "iam"].map(str::to_owned).to_vec();
    config.xml_max_body_size = XML_BODY_LIMIT;
    config.expected_region = Some(region);
    config
}

/// Accepts one connection on either listener once a slot is free: both listeners draw on one
/// connection budget. `TCP_NODELAY` is set on it: a response's head and body leave in separate
/// writes, and Nagle's algorithm would hold the body until the client's delayed ACK of the head
/// (about 40 ms per keep-alive request).
async fn accept_either(
    api: &TcpListener,
    website: &TcpListener,
    slots: &Arc<Semaphore>,
) -> (
    OwnedSemaphorePermit,
    Which,
    io::Result<(TcpStream, SocketAddr)>,
) {
    let slot = Arc::clone(slots)
        .acquire_owned()
        .await
        .expect("the connection semaphore is never closed");
    let (which, accepted) = tokio::select! {
        accepted = api.accept() => (Which::Api, accepted),
        accepted = website.accept() => (Which::Website, accepted),
    };
    let accepted = accepted.inspect(|(socket, _)| {
        if let Err(error) = socket.set_nodelay(true) {
            tracing::warn!(%error, "setting TCP_NODELAY");
        }
    });
    (slot, which, accepted)
}

async fn serve_until_closed<C, E>(conn: C, slot: OwnedSemaphorePermit)
where
    C: Future<Output = Result<(), E>>,
    E: std::fmt::Display,
{
    let _slot = slot;
    if let Err(error) = conn.await {
        tracing::debug!(%error, "connection closed with error");
    }
}

fn log_connection_end(res: Result<(), JoinError>) {
    if let Err(error) = res {
        tracing::error!(%error, "connection task failed");
    }
}

#[derive(Clone)]
struct HttpService {
    s3: S3Service,
    post: Arc<PostService>,
    /// The same host parser s3s routes with, so the XML-body gate agrees with routing.
    host: Option<Arc<SingleDomain>>,
    store: Store,
    /// The connection's TCP peer; the template in `Server` holds a placeholder.
    peer: IpAddr,
    trust_forwarded_proto: bool,
    query_body_timeout: Duration,
    body_idle_timeout: Duration,
    /// The whole-body deadline `Access::decide` arms for a body read before its request is
    /// decided.
    anonymous_body_timeout: Duration,
}

pub(crate) type ResponseFuture =
    Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send>>;

impl hyper::service::Service<Request<Incoming>> for HttpService {
    type Response = HttpResponse;
    type Error = HttpError;
    type Future = ResponseFuture;

    fn call(&self, mut req: Request<Incoming>) -> Self::Future {
        if req.uri().path() == HEALTH_PATH
            && (req.method() == Method::GET || req.method() == Method::HEAD)
            && virtual_host_bucket(self.host.as_deref(), req.headers()).is_none()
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
        let peer = peer_info(self.peer, req.headers(), self.trust_forwarded_proto);
        req.extensions_mut().insert(peer);
        if fold_repeated(req.headers_mut(), &EXPECTED_BUCKET_OWNER) {
            req.extensions_mut().insert(FoldedExpectedOwner);
        }
        fold_repeated_metadata(req.headers_mut());
        let vh_bucket = virtual_host_bucket(self.host.as_deref(), req.headers());
        let post_form = is_post_form(req.method(), req.headers())
            && !names_operation(req.uri(), vh_bucket.as_deref());
        if let Some(lines) = repeated_content_encoding(req.headers_mut(), post_form) {
            req.extensions_mut().insert(lines);
        }
        let rewrite = negative_presigned_expiry(req.uri()).then_some(NEGATIVE_EXPIRES);
        let is_preflight = req.method() == Method::OPTIONS;
        let query = (!is_preflight && !post_form)
            .then(|| query_service(req.headers()))
            .flatten();
        if query.is_some() {
            req.extensions_mut().insert(RequestId(request_id.clone()));
        }
        let query_body_timeout = self.query_body_timeout;
        let body_idle_timeout = self.body_idle_timeout;
        let idle = BodyDeadline::new(self.anonymous_body_timeout);
        req.extensions_mut().insert(idle.clone());
        let watched = {
            let idle = idle.clone();
            move |body: Incoming| IdleTimeoutBody::new(body, body_idle_timeout, idle.clone())
        };
        let s3 = self.s3.clone();
        let post = self.post.clone();
        let store = self.store.clone();
        let cors_probe = (!is_preflight && query.is_none() && req.headers().contains_key(ORIGIN))
            .then(|| {
                let target = request_target(vh_bucket.as_deref(), req.uri().path());
                probe(target.as_ref(), req.method(), req.headers())
            })
            .flatten();
        Box::pin(async move {
            let started = Instant::now();
            let result = async {
                let handled = async {
                    Ok::<_, HttpError>(if is_preflight {
                        let target = request_target(vh_bucket.as_deref(), req.uri().path());
                        answer_preflight(&store, target, req).await
                    } else if post_form {
                        let (mut parts, body) = req.into_parts();
                        if let Some(target) = request_target(vh_bucket.as_deref(), parts.uri.path())
                        {
                            parts.extensions.insert(target);
                        }
                        post.call(parts, Body::http_body(watched(body))).await
                    } else if query.is_some() {
                        match buffer_query_body(req, query_body_timeout).await {
                            Ok(req) => s3.call(req).await?,
                            Err(resp) => resp,
                        }
                    } else if needs_body_digest(req.method(), req.uri(), vh_bucket.as_deref()) {
                        if declared_length(req.headers())
                            .is_some_and(|len| len > XML_BODY_LIMIT as u64)
                        {
                            message_too_large()
                        } else {
                            let (mut parts, body) = req.into_parts();
                            let slot = BodyDigestSlot::default();
                            parts.extensions.insert(slot.clone());
                            let hasher = BodyHasher::new(&parts.headers);
                            let body = Body::http_body_unsync(DigestBody::new(
                                watched(body),
                                hasher,
                                slot,
                            ));
                            s3.call(Request::from_parts(parts, body)).await?
                        }
                    } else {
                        s3.call(req.map(|body| Body::http_body(watched(body))))
                            .await?
                    })
                }
                .await;
                let mut resp = if idle.timed_out() {
                    request_timeout()
                } else {
                    handled?
                };
                if let Some(StatusOverride(status)) = resp.extensions().get().copied() {
                    *resp.status_mut() = status;
                }
                let mut resp = match query {
                    Some(service) => {
                        rewrap_query_error(&method, service, resp, &request_id).await?
                    }
                    None => {
                        stamp_error_body_with(&method, resp, &request_id, &id_2, rewrite).await?
                    }
                };
                mark_partial_head(&method, &mut resp);
                if let Some(cors_probe) = &cors_probe
                    && let Some(grant) = grant_for(&store, cors_probe).await
                {
                    grant.write(resp.headers_mut(), false);
                }
                let headers = resp.headers_mut();
                headers.insert("x-amz-request-id", header_value(request_id.clone()));
                headers.insert("x-amz-id-2", header_value(id_2));
                if query.is_some() {
                    headers.insert(X_AMZN_REQUESTID, header_value(request_id.clone()));
                }
                Ok(resp)
            }
            .instrument(span)
            .await;
            let duration_ms = started.elapsed().as_millis() as u64;
            match &result {
                Ok(resp) => tracing::info!(
                    request_id = %request_id,
                    method = %method,
                    path,
                    status = resp.status().as_u16(),
                    duration_ms,
                    "request"
                ),
                Err(error) => tracing::warn!(
                    request_id = %request_id,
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

/// CORS preflight, answered before authentication and without reading the body: one
/// configuration read. A request that declares a body gets `Connection: close`, so the unread
/// bytes are never parsed as a next request.
pub(crate) async fn answer_preflight(
    store: &Store,
    target: Option<RequestTarget>,
    req: Request<Incoming>,
) -> HttpResponse {
    let (parts, body) = req.into_parts();
    drop(body);
    let answer = preflight(store, target.as_ref(), &parts.headers).await;
    let mut resp = preflight_response(&answer);
    if close_after_preflight(&parts.headers) {
        resp.headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("close"));
    }
    resp
}

/// A preflight's body (and any website request's) is never read, so a request that may carry one
/// ends its connection.
pub(crate) fn close_after_preflight(headers: &HeaderMap) -> bool {
    !declares_no_body(headers)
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

/// The POSTs handed to `PostService`: some `Content-Type` value contains `multipart/form-data`,
/// ASCII-case-insensitively. Invariant: s3s never receives a form, because it parses one
/// (buffering parts of it in memory) before authenticating it. s3s 0.17.0 form-parses a POST whose
/// single, UTF-8 `Content-Type` the `mime` parser reads as `multipart/form-data` (a `+suffix` and
/// parameters allowed); `mime` needs that literal `type/subtype` at the start of the value, so
/// this test matches a superset. Every other content type, other `multipart/*` types included,
/// goes to s3s and is routed by its query. A form to an object URL whose query names an object
/// POST operation is an ordinary request of that operation (S3 performs a CreateMultipartUpload
/// whose `Content-Type` is `multipart/form-data`), and so is one to a bucket URL whose query names
/// a bucket POST operation (`?delete`, observed); both go to s3s, which form-parses neither.
/// `PostService` answers any other form for an object URL or the service root `405` without
/// reading it.
fn is_post_form(method: &Method, headers: &HeaderMap) -> bool {
    method == Method::POST
        && headers
            .get_all(CONTENT_TYPE)
            .iter()
            .any(|value| names_form_data(value.as_bytes()))
}

/// Whether `uri`'s query, decoded the way s3s decodes it, names a POST operation on what it
/// addresses: on an object CreateMultipartUpload, CompleteMultipartUpload, RestoreObject or
/// SelectObjectContent; on a bucket DeleteObjects or a metadata configuration operation (S3 answers
/// a form POST to `?delete` as DeleteObjects).
fn names_operation(uri: &Uri, vh_bucket: Option<&str>) -> bool {
    let Some(target) = request_target(vh_bucket, uri.path()) else {
        return false;
    };
    let names: &[&str] = if target.key.is_some() {
        &["uploads", "uploadId", "restore", "select"]
    } else {
        &["delete", "metadataConfiguration", "metadataTable"]
    };
    uri.query()
        .and_then(|q| serde_urlencoded::from_str::<Vec<(String, String)>>(q).ok())
        .is_some_and(|pairs| pairs.iter().any(|(k, _)| names.contains(&k.as_str())))
}

fn names_form_data(value: &[u8]) -> bool {
    value
        .to_ascii_lowercase()
        .windows(FORM_DATA.len())
        .any(|w| w == FORM_DATA)
}

/// s3s drops the raw bytes of an XML body after parsing it, so `Content-MD5` and
/// `x-amz-checksum-*` can only be checked against a digest computed while s3s reads the body. The
/// body is wrapped for every PUT whose query, decoded the way s3s decodes it, names `tagging`,
/// every PUT to a bucket (not an object: that is a PutObject) whose query names `versioning`,
/// `policy`, `publicAccessBlock`, `cors` or `website`, and every POST whose query names `delete`, so the wrapper
/// cannot disagree with routing about percent-encoded keys.
fn needs_body_digest(method: &Method, uri: &Uri, vh_bucket: Option<&str>) -> bool {
    let has_key = |key: &str| {
        uri.query()
            .and_then(|q| serde_urlencoded::from_str::<Vec<(String, String)>>(q).ok())
            .is_some_and(|pairs| pairs.iter().any(|(k, _)| k == key))
    };
    match *method {
        Method::PUT => {
            has_key("tagging")
                || has_key("acl")
                || ((has_key("versioning")
                    || has_key("policy")
                    || has_key("publicAccessBlock")
                    || has_key("cors")
                    || has_key("website")
                    || has_key("encryption"))
                    && is_bucket_path(uri, vh_bucket))
        }
        Method::POST => has_key("delete"),
        _ => false,
    }
}

/// Whether s3s routes `uri` to a bucket rather than the service root or an object
/// (`s3s::path::parse_virtual_hosted_style`, without its name validation).
fn is_bucket_path(uri: &Uri, vh_bucket: Option<&str>) -> bool {
    let Ok(path) = percent_decode_str(uri.path()).decode_utf8() else {
        return false;
    };
    let Some(path) = path.strip_prefix('/') else {
        return false;
    };
    match vh_bucket {
        Some(_) => path.is_empty(),
        None => match path.split_once('/') {
            None => !path.is_empty(),
            Some((bucket, key)) => !bucket.is_empty() && key.is_empty(),
        },
    }
}

/// The bucket s3s takes from the `Host` header under `MUCKET_DOMAIN`. s3s falls back to the URI
/// authority only for HTTP/2 and HTTP/3; this server speaks HTTP/1 only.
fn virtual_host_bucket(host: Option<&SingleDomain>, headers: &HeaderMap) -> Option<String> {
    let host = host?;
    let mut values = headers.get_all(http::header::HOST).iter();
    let name = match (values.next(), values.next()) {
        (Some(value), None) => value.to_str().ok()?,
        (Some(_), Some(_)) => return None,
        (None, _) => return None,
    };
    if name.parse::<SocketAddr>().is_ok() || name.parse::<IpAddr>().is_ok() {
        return None;
    }
    host.parse_host_header(name)
        .ok()?
        .bucket()
        .map(str::to_owned)
}

/// Prepares an IAM or STS request for s3s, which verifies a header signature only with an
/// `x-amz-content-sha256` header that stock IAM and STS clients do not send. A form POST has its
/// body read here, before authentication (at most `QUERY_BODY_LIMIT` bytes within `timeout`), and
/// the header set to the body's SHA-256, replacing any value the client sent: a client that signed
/// another payload hash fails the signature check. A GET that declares no body gets the hash of
/// the empty body. Every other request, and any request with presigned (query-string)
/// authentication parameters, is refused here, before s3s could read or pass on a body the
/// signature does not cover.
#[expect(
    clippy::result_large_err,
    reason = "built once per request and moved straight into the response"
)]
async fn buffer_query_body(
    req: Request<Incoming>,
    timeout: Duration,
) -> Result<Request<Body>, HttpResponse> {
    let (mut parts, body) = req.into_parts();
    let Some(service) = query_service(&parts.headers) else {
        return Ok(Request::from_parts(parts, Body::from(body)));
    };
    let request_id = parts
        .extensions
        .get::<RequestId>()
        .map(|id| id.0.clone())
        .unwrap_or_default();
    let refuse = |status: StatusCode, code: &'static str, message: &str| {
        let error = QueryError::new(status, code, message);
        query_error_response(service, &error, &request_id)
    };
    if let Err(error) =
        reject_presigned(parts.uri.query()).and_then(|()| check_query_signing_date(&parts.headers))
    {
        return Err(query_error_response(service, &error, &request_id));
    }
    if !is_form_post(&parts.method, &parts.headers) {
        if parts.method == Method::GET && declares_no_body(&parts.headers) {
            set_payload_hash(&mut parts.headers, &[]);
            return Ok(Request::from_parts(parts, Body::from(body)));
        }
        return Err(refuse(
            StatusCode::BAD_REQUEST,
            "ValidationError",
            UNSUPPORTED_QUERY_REQUEST,
        ));
    }
    let too_large = || {
        refuse(
            StatusCode::BAD_REQUEST,
            "ValidationError",
            "Request body is too large",
        )
    };
    if declared_length(&parts.headers).is_some_and(|len| len > QUERY_BODY_LIMIT as u64) {
        return Err(too_large());
    }
    let declared = declared_length(&parts.headers).map_or(0, |len| len as usize);
    let read = read_limited(body, declared, QUERY_BODY_LIMIT);
    let bytes = match tokio::time::timeout(timeout, read).await {
        Ok(Ok(bytes)) => bytes,
        Ok(Err(ReadError::TooLarge)) => return Err(too_large()),
        Ok(Err(ReadError::Body(error))) => {
            tracing::debug!(%error, "reading a query-protocol body");
            return Err(refuse(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                "Request body could not be read",
            ));
        }
        Err(_) => {
            return Err(refuse(
                StatusCode::REQUEST_TIMEOUT,
                "RequestTimeout",
                "Request body was not received in time",
            ));
        }
    };
    set_payload_hash(&mut parts.headers, &bytes);
    Ok(Request::from_parts(parts, Body::from(bytes)))
}

enum ReadError {
    TooLarge,
    Body(hyper::Error),
}

async fn read_limited(
    mut body: Incoming,
    declared: usize,
    limit: usize,
) -> Result<bytes::Bytes, ReadError> {
    let mut buf = Vec::with_capacity(declared.min(limit));
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let frame = frame.map_err(ReadError::Body)?;
        if let Ok(data) = frame.into_data() {
            if buf.len() + data.len() > limit {
                return Err(ReadError::TooLarge);
            }
            buf.extend_from_slice(&data);
        }
    }
    Ok(buf.into())
}

/// A header given more than once becomes one comma-separated value: s3s refuses a repeated header
/// its operations parse, while SigV4 canonicalizes both forms alike. A value that cannot be joined
/// is left repeated. Whether it folded.
fn fold_repeated(headers: &mut HeaderMap, name: &HeaderName) -> bool {
    let values: Vec<&str> = headers
        .get_all(name)
        .iter()
        .map(|v| v.to_str().map(str::trim))
        .collect::<Result<_, _>>()
        .unwrap_or_default();
    if values.len() < 2 {
        return false;
    }
    match HeaderValue::try_from(values.join(",")) {
        Ok(joined) => {
            headers.insert(name.clone(), joined);
            true
        }
        Err(_) => false,
    }
}

/// Folds every repeated `x-amz-meta-*` header: S3 stores the values joined with "," (observed:
/// `a` and `b` are stored as `a,b`).
fn fold_repeated_metadata(headers: &mut HeaderMap) {
    let repeated: Vec<HeaderName> = headers
        .keys()
        .filter(|name| {
            name.as_str().starts_with("x-amz-meta-")
                && headers.get_all(*name).iter().nth(1).is_some()
        })
        .cloned()
        .collect();
    for name in &repeated {
        fold_repeated(headers, name);
    }
}

/// Folds a repeated `Content-Encoding` and returns its lines for the object write. A form POST
/// stores the form's `content-encoding` field, so it gets none.
fn repeated_content_encoding(
    headers: &mut HeaderMap,
    post_form: bool,
) -> Option<RepeatedContentEncoding> {
    headers.get_all(CONTENT_ENCODING).iter().nth(1)?;
    let lines: Vec<String> = headers
        .get_all(CONTENT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .map(|v| v.trim().to_owned())
        .collect();
    (fold_repeated(headers, &CONTENT_ENCODING) && !post_form)
        .then_some(RepeatedContentEncoding(lines))
}

/// HTTP/1.1 framing without a body: no `Transfer-Encoding` and no or a zero `Content-Length`.
fn declares_no_body(headers: &HeaderMap) -> bool {
    !headers.contains_key(TRANSFER_ENCODING)
        && headers
            .get_all(CONTENT_LENGTH)
            .iter()
            .all(|v| v.as_bytes() == b"0")
}

fn set_payload_hash(headers: &mut HeaderMap, body: &[u8]) {
    let hex = Sha256::checksum(body)
        .iter()
        .fold(String::with_capacity(64), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        });
    headers.insert(X_AMZ_CONTENT_SHA256, header_value(hex));
}

/// IAM and STS take the signing time from `x-amz-date`, or from a `Date` in ISO 8601 basic format;
/// any other `Date`, and neither header, is 400 IncompleteSignature (observed on AWS), where S3
/// accepts an HTTP date.
fn check_query_signing_date(headers: &HeaderMap) -> Result<(), QueryError> {
    if headers.contains_key("x-amz-date") {
        return Ok(());
    }
    let message = match headers.get(http::header::DATE) {
        Some(date) if is_iso8601_basic(date.as_bytes()) => return Ok(()),
        Some(date) => format!(
            "Date must be in ISO-8601 'basic format'. Got '{}'. See http://en.wikipedia.org/wiki/ISO_8601",
            String::from_utf8_lossy(date.as_bytes())
        ),
        None => {
            let authorization = headers
                .get(http::header::AUTHORIZATION)
                .map_or(&b""[..], HeaderValue::as_bytes);
            format!(
                "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header. (Hashed with SHA-256 and encoded with Base64) Authorization={}",
                BASE64.encode(Sha256::checksum(authorization))
            )
        }
    };
    Err(QueryError::new(
        StatusCode::BAD_REQUEST,
        "IncompleteSignature",
        message,
    ))
}

/// `YYYYMMDDTHHMMSSZ`.
fn is_iso8601_basic(value: &[u8]) -> bool {
    value.len() == 16
        && value.iter().enumerate().all(|(i, b)| match i {
            8 => *b == b'T',
            15 => *b == b'Z',
            _ => b.is_ascii_digit(),
        })
}

fn query_error_response(
    service: QueryService,
    error: &QueryError,
    request_id: &str,
) -> HttpResponse {
    let mut resp = HttpResponse::new(Body::from(failure(service, error, request_id)));
    *resp.status_mut() = error.status;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/xml"));
    headers.insert(CONNECTION, HeaderValue::from_static("close"));
    resp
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

/// S3's message for a presigned URL whose `X-Amz-Expires` is negative (observed, 2026-12-03). s3s
/// answers the same code, after the same earlier checks, with a generic message.
const NEGATIVE_EXPIRES: MessageRewrite = MessageRewrite {
    code: "AuthorizationQueryParametersError",
    message: "X-Amz-Expires must be non-negative",
};

/// A SigV4 presigned URL whose single `X-Amz-Expires` is a negative number. Only a query with a
/// value starting `-` or `%2D` can have one, so other queries are not parsed.
fn negative_presigned_expiry(uri: &Uri) -> bool {
    let Some(query) = uri
        .query()
        .filter(|q| ["=-", "=%2D", "=%2d"].iter().any(|v| q.contains(v)))
    else {
        return false;
    };
    let pairs: Vec<(String, String)> = serde_urlencoded::from_str(query).unwrap_or_default();
    let value = |name: &str| {
        let mut values = pairs
            .iter()
            .filter(|(n, _)| n == name)
            .map(|(_, v)| v.as_str());
        match (values.next(), values.next()) {
            (Some(v), None) => Some(v),
            _ => None,
        }
    };
    value("X-Amz-Signature").is_some()
        && value("X-Amz-Algorithm") == Some("AWS4-HMAC-SHA256")
        && value("X-Amz-Expires")
            .and_then(|v| v.parse::<i64>().ok())
            .is_some_and(|v| v < 0)
}

/// S3's answer to a request body that stopped arriving; the rest of the body is never read, so
/// the connection ends with the response.
fn request_timeout() -> HttpResponse {
    let mut resp = error_response(
        StatusCode::BAD_REQUEST,
        "RequestTimeout",
        REQUEST_TIMEOUT_MESSAGE,
        &[],
    );
    resp.headers_mut()
        .insert(CONNECTION, HeaderValue::from_static("close"));
    resp
}

fn health() -> HttpResponse {
    let mut resp = HttpResponse::new(Body::from("ok".to_owned()));
    *resp.status_mut() = StatusCode::OK;
    resp
}

pub(crate) fn new_request_id() -> String {
    let mut rng = rand::rng();
    (0..16)
        .map(|_| char::from(REQUEST_ID_ALPHABET[rng.random_range(0..REQUEST_ID_ALPHABET.len())]))
        .collect()
}

pub(crate) fn new_id_2() -> String {
    let mut bytes = [0u8; 32];
    rand::rng().fill(&mut bytes);
    BASE64.encode(bytes)
}

/// `X-Forwarded-Proto` only decides `secure`, and only when trusted; the address is always the TCP peer's.
pub(crate) fn peer_info(
    peer: IpAddr,
    headers: &HeaderMap,
    trust_forwarded_proto: bool,
) -> PeerInfo {
    let secure = trust_forwarded_proto
        && headers
            .get(X_FORWARDED_PROTO)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(',').next())
            .is_some_and(|proto| proto.trim().eq_ignore_ascii_case("https"));
    PeerInfo {
        addr: peer.to_canonical(),
        secure,
    }
}

pub(crate) fn header_value(value: String) -> HeaderValue {
    HeaderValue::try_from(value).expect("request ids are visible ASCII")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_negative_presigned_expiry_is_caught() {
        let url = |expires: &str| -> Uri {
            format!(
                "/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires={expires}&X-Amz-Signature=00"
            )
            .parse()
            .unwrap()
        };
        assert!(negative_presigned_expiry(&url("-1000")));
        assert!(negative_presigned_expiry(&url("-1")));
        assert!(negative_presigned_expiry(&url("%2D1")));
        assert!(negative_presigned_expiry(&url("%2d1")));
        for expires in ["0", "-0", "1", "604801", "soon", "", "-1.5"] {
            assert!(!negative_presigned_expiry(&url(expires)), "{expires}");
        }
        for uri in [
            "/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=-1&X-Amz-Expires=-1&X-Amz-Signature=00",
            "/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=-1&X-Amz-Signature=00&X-Amz-Signature=00",
            "/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=-1",
            "/b/k?X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Expires=-1&X-Amz-Signature=00",
            "/b/k",
        ] {
            assert!(!negative_presigned_expiry(&uri.parse().unwrap()), "{uri}");
        }
    }

    #[test]
    fn repeated_header_values_are_folded() {
        let fold = |values: &[&'static str]| {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append(EXPECTED_BUCKET_OWNER, HeaderValue::from_static(value));
            }
            let folded = fold_repeated(&mut headers, &EXPECTED_BUCKET_OWNER);
            assert_eq!(folded, values.len() > 1);
            headers
                .get_all(&EXPECTED_BUCKET_OWNER)
                .iter()
                .map(|v| v.to_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert!(fold(&[]).is_empty());
        assert_eq!(fold(&["1"]), ["1"]);
        assert_eq!(fold(&["1", " 2 ", ""]), ["1,2,"]);
    }

    #[test]
    fn query_signing_date() {
        let check = |pairs: &[(&'static str, &'static str)]| {
            let mut headers = HeaderMap::new();
            for (name, value) in pairs {
                headers.insert(*name, HeaderValue::from_static(value));
            }
            check_query_signing_date(&headers).map_err(|e| (e.code, e.message))
        };
        assert!(check(&[("x-amz-date", "20261207T054420Z")]).is_ok());
        assert!(
            check(&[
                ("x-amz-date", "20261207T054420Z"),
                ("date", "Mon, 07 Dec 2026 05:44:20 GMT")
            ])
            .is_ok()
        );
        assert!(check(&[("date", "20261207T054420Z")]).is_ok());
        assert_eq!(
            check(&[("date", "Mon, 07 Dec 2026 05:44:20 GMT")]),
            Err((
                "IncompleteSignature",
                "Date must be in ISO-8601 'basic format'. Got 'Mon, 07 Dec 2026 05:44:20 GMT'. See http://en.wikipedia.org/wiki/ISO_8601".into()
            ))
        );
        let (code, message) = check(&[("authorization", "AWS4-HMAC-SHA256 x")]).unwrap_err();
        assert_eq!(code, "IncompleteSignature");
        assert_eq!(
            message,
            format!(
                "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header. (Hashed with SHA-256 and encoded with Base64) Authorization={}",
                BASE64.encode(Sha256::checksum(b"AWS4-HMAC-SHA256 x"))
            )
        );
    }

    #[test]
    fn repeated_metadata_is_folded() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-amz-meta-m", "a"),
            ("x-amz-meta-m", " b"),
            ("x-amz-meta-n", "c"),
            ("x-amz-tagging", "t=1"),
            ("x-amz-tagging", "u=2"),
        ] {
            headers.append(name, HeaderValue::from_static(value));
        }
        fold_repeated_metadata(&mut headers);
        let values = |name| {
            headers
                .get_all(name)
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(values("x-amz-meta-m"), ["a,b"]);
        assert_eq!(values("x-amz-meta-n"), ["c"]);
        assert_eq!(values("x-amz-tagging"), ["t=1", "u=2"]);
    }

    #[test]
    fn form_posts_get_no_repeated_content_encoding() {
        let lines = |values: &[&'static str], post_form| {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append(CONTENT_ENCODING, HeaderValue::from_static(value));
            }
            let lines = repeated_content_encoding(&mut headers, post_form).map(|r| r.0);
            (lines, headers.get_all(CONTENT_ENCODING).iter().count())
        };
        assert_eq!(
            lines(&["deflate", " gzip"], false),
            (Some(vec!["deflate".to_owned(), "gzip".to_owned()]), 1)
        );
        assert_eq!(lines(&["deflate", "gzip"], true), (None, 1));
        assert_eq!(lines(&["gzip"], false), (None, 1));
    }

    #[test]
    fn startup_errors_print_their_cause_once() {
        let error = anyhow::Error::from(ServerError::from(StoreError::Locked));
        assert_eq!(
            format!("{error:#}"),
            "opening store: data directory is in use by another process"
        );
    }

    #[test]
    fn preflight_body_closes_the_connection() {
        let headers = |pairs: &[(&'static str, &'static str)]| {
            let mut map = HeaderMap::new();
            for (name, value) in pairs {
                map.append(*name, HeaderValue::from_static(value));
            }
            map
        };
        for (pairs, close) in [
            (&[][..], false),
            (&[("content-length", "0")][..], false),
            (
                &[("content-length", "0"), ("content-length", "0")][..],
                false,
            ),
            (&[("content-length", "5")][..], true),
            (
                &[("content-length", "0"), ("content-length", "5")][..],
                true,
            ),
            (&[("content-length", "00")][..], true),
            (&[("transfer-encoding", "chunked")][..], true),
            (
                &[("content-length", "0"), ("transfer-encoding", "chunked")][..],
                true,
            ),
        ] {
            assert_eq!(close_after_preflight(&headers(pairs)), close, "{pairs:?}");
        }
    }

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
    async fn accepted_connections_have_nodelay() {
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let (api, _) = bind_listener(loopback, 0).unwrap();
        let (website, _) = bind_listener(loopback, 0).unwrap();
        let slots = Arc::new(Semaphore::new(2));
        for (listener, expected) in [(&api, Which::Api), (&website, Which::Website)] {
            let client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (_slot, which, accepted) = accept_either(&api, &website, &slots).await;
            assert_eq!(which, expected);
            assert!(accepted.unwrap().0.nodelay().unwrap());
            drop(client);
        }
    }

    /// Both listeners come from `bind_listener` with the same setting.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn website_socket_buffers_follow_the_setting() {
        let requested = 128 * 1024;
        let rmem_max = proc_u32("/proc/sys/net/core/rmem_max");
        let wmem_max = proc_u32("/proc/sys/net/core/wmem_max");
        if rmem_max < requested || wmem_max < requested {
            eprintln!("skipped: rmem_max {rmem_max} or wmem_max {wmem_max} below {requested}");
            return;
        }
        let data_dir = tempfile::tempdir().unwrap();
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let server = Server::bind(Config {
            root_access_key: "ak".to_owned(),
            root_secret_key: "sk".to_owned(),
            data_dir: data_dir.path().to_path_buf(),
            region: "us-east-1".to_owned(),
            domain: None,
            api_addr: loopback,
            website_addr: loopback,
            website_domain: "s3-website.localhost".to_owned(),
            fsync: false,
            log_format: crate::LogFormat::Text,
            socket_buffer: requested,
            account_id: "123456789012".to_owned(),
            trust_forwarded_proto: false,
            default_public_access_block: true,
            log_s3s_debug: false,
            bootstrap: None,
            max_connections: MaxConnections::Auto,
        })
        .await
        .unwrap();
        let doubled = 2 * requested;
        assert_eq!(
            accepted_buffers(&server.website_listener).await,
            (doubled, doubled)
        );
        assert_eq!(
            (
                server.website_socket_buffers.recv,
                server.website_socket_buffers.send
            ),
            (doubled, doubled)
        );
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
        is_post_form(&Method::POST, &headers)
    }

    #[test]
    fn body_digest_applies_to_xml_bodies_only() {
        let uri = |s: &str| s.parse::<Uri>().unwrap();
        assert!(needs_body_digest(&Method::PUT, &uri("/b?tagging"), None));
        assert!(needs_body_digest(
            &Method::PUT,
            &uri("/b/k?versionId=1&tagging="),
            None
        ));
        assert!(needs_body_digest(&Method::POST, &uri("/b?delete"), None));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b/k"), None));
        assert!(!needs_body_digest(
            &Method::PUT,
            &uri("/b/k?x-id=PutObject"),
            None
        ));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?tagging"), None));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?%74agging"), None));
        assert!(!needs_body_digest(
            &Method::POST,
            &uri("/b?%74aggingx"),
            None
        ));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b?taggingx"), None));
        assert!(!needs_body_digest(&Method::PUT, &uri("/b/k?delete"), None));
        assert!(!needs_body_digest(
            &Method::POST,
            &uri("/b/k?tagging"),
            None
        ));
        assert!(needs_body_digest(&Method::POST, &uri("/b?%64elete"), None));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?versioning"), None));
        assert!(!needs_body_digest(
            &Method::GET,
            &uri("/b?versioning"),
            None
        ));
        assert!(!needs_body_digest(
            &Method::PUT,
            &uri("/b/k?versionId=1"),
            None
        ));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?policy"), None));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?policy"), None));
        assert!(!needs_body_digest(&Method::DELETE, &uri("/b?policy"), None));
        assert!(!needs_body_digest(
            &Method::PUT,
            &uri("/b?policyStatus"),
            None
        ));
        assert!(needs_body_digest(
            &Method::PUT,
            &uri("/b?publicAccessBlock"),
            None
        ));
        assert!(!needs_body_digest(
            &Method::GET,
            &uri("/b?publicAccessBlock"),
            None
        ));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?cors"), None));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?cors"), None));
        assert!(!needs_body_digest(&Method::DELETE, &uri("/b?cors"), None));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?website"), None));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?website"), None));
        assert!(!needs_body_digest(
            &Method::DELETE,
            &uri("/b?website"),
            None
        ));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?encryption"), None));
        assert!(needs_body_digest(&Method::PUT, &uri("/b?acl"), None));
        assert!(needs_body_digest(&Method::PUT, &uri("/b/k?acl"), None));
        assert!(!needs_body_digest(&Method::GET, &uri("/b?acl"), None));
        assert!(!needs_body_digest(
            &Method::GET,
            &uri("/b?encryption"),
            None
        ));
        assert!(!needs_body_digest(
            &Method::DELETE,
            &uri("/b?encryption"),
            None
        ));
        assert!(!needs_body_digest(
            &Method::PUT,
            &uri("/b/k?encryption"),
            None
        ));
    }

    #[test]
    fn versioning_digest_only_at_bucket_level() {
        let put = |path: &str, vh_bucket: Option<&str>| {
            needs_body_digest(&Method::PUT, &path.parse::<Uri>().unwrap(), vh_bucket)
        };
        assert!(put("/b?versioning", None));
        assert!(put("/b/?versioning", None));
        assert!(!put("/b/k?versioning", None));
        assert!(!put("/b%2Fk?versioning", None));
        assert!(!put("/?versioning", None));
        assert!(put("/?versioning", Some("b")));
        assert!(!put("/k?versioning", Some("b")));
        assert!(put("/b?policy", None));
        assert!(put("/b/?policy", None));
        assert!(!put("/b/k?policy", None));
        assert!(!put("/?policy", None));
        assert!(put("/?policy", Some("b")));
        assert!(!put("/k?policy", Some("b")));
        assert!(put("/b?publicAccessBlock", None));
        assert!(!put("/b/k?publicAccessBlock", None));
        assert!(put("/?publicAccessBlock", Some("b")));
        assert!(!put("/k?publicAccessBlock", Some("b")));
        assert!(put("/b?cors", None));
        assert!(put("/b/?cors", None));
        assert!(!put("/b/k?cors", None));
        assert!(put("/?cors", Some("b")));
        assert!(!put("/k?cors", Some("b")));
        assert!(put("/b?website", None));
        assert!(put("/b/?website", None));
        assert!(!put("/b/k?website", None));
        assert!(put("/?website", Some("b")));
        assert!(!put("/k?website", Some("b")));
        assert!(put("/b/k?tagging", None));
        assert!(put("/k?tagging", Some("b")));
    }

    #[test]
    fn virtual_host_bucket_follows_the_domain() {
        let domain = SingleDomain::new("s3.example.com").unwrap();
        let bucket = |domain: Option<&SingleDomain>, host: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(http::header::HOST, HeaderValue::from_str(host).unwrap());
            virtual_host_bucket(domain, &headers)
        };
        assert_eq!(
            bucket(Some(&domain), "b.s3.example.com").as_deref(),
            Some("b")
        );
        assert_eq!(bucket(Some(&domain), "s3.example.com:9000"), None);
        assert_eq!(bucket(Some(&domain), "127.0.0.1:9000"), None);
        assert_eq!(bucket(None, "b.s3.example.com"), None);
        assert_eq!(
            bucket(Some(&domain), "b.s3.example.com:9000").as_deref(),
            Some("b")
        );
        assert_eq!(
            bucket(Some(&domain), "other.example").as_deref(),
            Some("other.example")
        );
        assert_eq!(
            bucket(Some(&domain), "B.S3.Example.Com:9000").as_deref(),
            Some("b.s3.example.com:9000")
        );
        assert_eq!(bucket(Some(&domain), "[::1]:9000"), None);
        assert_eq!(bucket(Some(&domain), "10.0.0.1"), None);
    }

    #[test]
    fn clamped_socket_buffers_are_detected() {
        let buffers = |requested, recv, send| SocketBuffers {
            requested,
            recv,
            send,
        };
        assert!(!buffers(262_144, 524_288, 524_288).clamped());
        assert!(!buffers(0, 131_072, 16_384).clamped());
        assert!(buffers(262_144, 425_984, 524_288).clamped());
        assert!(buffers(262_144, 524_288, 425_984).clamped());
        assert!(buffers(262_144, 524_287, 524_288).clamped());
    }

    #[test]
    fn no_bucket_from_an_absolute_form_uri_without_host() {
        let domain = SingleDomain::new("s3.example.com").unwrap();
        assert_eq!(virtual_host_bucket(Some(&domain), &HeaderMap::new()), None);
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
            &[b"multipart/form-data; x=\"\xff\""],
            &[b"multipart/form-data+x; boundary=b"],
            &[b"multipart/form-data+"],
        ] {
            assert!(post_with(content_types), "{content_types:?}");
        }
    }

    #[test]
    fn post_forms_are_dispatched() {
        for content_types in [
            &[&b"multipart/form-data+x; boundary=b"[..]][..],
            &[b"multipart/form-data"],
            &[b"application/xml", b"multipart/form-data; boundary=b"],
            &["multipart/form-data; boundary=b; x=\"\u{e9}\"".as_bytes()],
            &[b"multipart/form-data; boundary=b"],
        ] {
            assert!(post_with(content_types), "{content_types:?}");
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=b"),
        );
        assert!(!is_post_form(&Method::PUT, &headers));
        assert!(!post_with(&[b"application/xml"]));
    }

    #[test]
    fn operations_are_not_forms() {
        let uri = |s: &str| s.parse::<Uri>().unwrap();
        assert!(names_operation(&uri("/b/k?uploads"), None));
        assert!(names_operation(&uri("/b/k?uploadId=1"), None));
        assert!(names_operation(&uri("/k?uploads="), Some("b")));
        assert!(names_operation(&uri("/b?delete"), None));
        assert!(names_operation(&uri("/b/?delete="), None));
        assert!(names_operation(&uri("/?delete"), Some("b")));
        assert!(!names_operation(&uri("/b/k"), None));
        assert!(!names_operation(&uri("/b/k?acl"), None));
        assert!(!names_operation(&uri("/b/k?delete"), None));
        assert!(!names_operation(&uri("/b?uploads"), None));
        assert!(!names_operation(&uri("/b/?uploads"), None));
        assert!(!names_operation(&uri("/?uploads"), Some("b")));
        assert!(!names_operation(&uri("/?uploads"), None));
        assert!(!names_operation(&uri("/?delete"), None));
    }

    #[test]
    fn leaves_other_requests_alone() {
        for content_types in [
            &[&b"application/xml"[..]][..],
            &[b"application/octet-stream"],
            &[b"text/plain; charset=utf-8"],
            &[b"text/plain; x=\"\xff\""],
            &[b"Multipart/Mixed; boundary=b"],
            &[b"multipart/related; type=text/xml"],
            &[b"application/x-multipart-thing"],
            &[],
        ] {
            assert!(!post_with(content_types), "{content_types:?}");
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("multipart/form-data; boundary=b"),
        );
        assert!(!is_post_form(&Method::PUT, &headers));
    }

    #[test]
    fn takes_everything_mime_parses_as_form_data() {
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
            if parsed.is_ok_and(|m| m.type_() == mime::MULTIPART && m.subtype() == mime::FORM_DATA)
            {
                assert!(
                    names_form_data(value.as_bytes()),
                    "{value:?} slips past the gate"
                );
            }
        }
    }

    #[test]
    fn peer_info_rules() {
        let v4: IpAddr = "10.0.0.1".parse().unwrap();
        let mapped: IpAddr = "::ffff:10.0.0.1".parse().unwrap();
        let none = HeaderMap::new();
        assert_eq!(peer_info(mapped, &none, false).addr, v4);
        assert_eq!(peer_info(mapped, &none, true).addr, v4);
        let v6: IpAddr = "2001:db8::1".parse().unwrap();
        assert_eq!(peer_info(v6, &none, false).addr, v6);

        let proto = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("x-forwarded-proto", HeaderValue::from_str(value).unwrap());
            headers
        };
        assert_eq!(
            peer_info(v4, &proto("https"), false),
            PeerInfo {
                addr: v4,
                secure: false
            }
        );
        assert!(peer_info(v4, &proto("https"), true).secure);
        assert!(peer_info(v4, &proto("HTTPS, http"), true).secure);
        assert!(peer_info(v4, &proto(" https "), true).secure);
        assert!(!peer_info(v4, &proto("http"), true).secure);
        assert!(!peer_info(v4, &proto("http, https"), true).secure);
        assert!(!peer_info(v4, &none, true).secure);

        let mut two = proto("http");
        two.append("x-forwarded-proto", HeaderValue::from_static("https"));
        assert!(!peer_info(v4, &two, true).secure);
    }
}
