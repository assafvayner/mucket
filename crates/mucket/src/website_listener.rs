use std::net::IpAddr;
use std::sync::Arc;
use std::time::Instant;

use http::header::{CONNECTION, CONTENT_LENGTH, ORIGIN};
use http::{HeaderValue, Method, Request, StatusCode};
use hyper::body::Incoming;
use mucket_s3::addressing::request_target;
use mucket_s3::cors::{Preflight, grant_for, preflight, preflight_response, probe};
use mucket_s3::{WebsiteRequest, WebsiteService};
use mucket_store::Store;
use s3s::{HttpError, HttpResponse};
use tracing::Instrument as _;

use crate::request_id::stamp_error_body;
use crate::server::{
    ResponseFuture, close_after_preflight, header_value, new_id_2, new_request_id, peer_info,
};

/// The REST answer to a preflight, except that an allowed one is `204 No Content` on the website
/// endpoint (observed on AWS 2026-11-30).
fn website_preflight_response(answer: &Preflight) -> HttpResponse {
    let mut resp = preflight_response(answer);
    if matches!(answer, Preflight::Allowed(_)) {
        *resp.status_mut() = StatusCode::NO_CONTENT;
        resp.headers_mut().remove(CONTENT_LENGTH);
    }
    resp
}

/// The website listener's service: nothing but `WebsiteService`, CORS and the request ids. The
/// request body is never read.
#[derive(Clone)]
pub(crate) struct WebsiteHttpService {
    pub(crate) site: Arc<WebsiteService>,
    pub(crate) store: Store,
    /// The connection's TCP peer; the template in `Server` holds a placeholder.
    pub(crate) peer: IpAddr,
    pub(crate) trust_forwarded_proto: bool,
}

impl hyper::service::Service<Request<Incoming>> for WebsiteHttpService {
    type Response = HttpResponse;
    type Error = HttpError;
    type Future = ResponseFuture;

    fn call(&self, req: Request<Incoming>) -> Self::Future {
        let request_id = new_request_id();
        let id_2 = new_id_2();
        let method = req.method().clone();
        let path = req.uri().path().to_owned();
        let span = tracing::info_span!(
            "request",
            listener = "website",
            request_id = %request_id,
            method = %method,
            path = %path,
        );
        let peer = peer_info(self.peer, req.headers(), self.trust_forwarded_proto);
        let site = self.site.clone();
        let store = self.store.clone();
        Box::pin(async move {
            let started = Instant::now();
            let resp = async {
                let (parts, body) = req.into_parts();
                drop(body);
                let close = close_after_preflight(&parts.headers);
                let req = WebsiteRequest {
                    method: parts.method,
                    uri: parts.uri,
                    headers: parts.headers,
                    peer,
                    request_id: request_id.clone(),
                    host_id: id_2.clone(),
                };
                let mut resp = match site.host_bucket(&req) {
                    Err(page) => *page,
                    Ok(bucket) => {
                        let target = bucket.and_then(|bucket| request_target(Some(&bucket), &path));
                        if req.method == Method::OPTIONS {
                            let answer = preflight(&store, target.as_ref(), &req.headers).await;
                            stamp_error_body(
                                &req.method,
                                website_preflight_response(&answer),
                                &request_id,
                                &id_2,
                            )
                            .await?
                        } else {
                            let cors_probe = req
                                .headers
                                .contains_key(ORIGIN)
                                .then(|| probe(target.as_ref(), &req.method, &req.headers))
                                .flatten();
                            let mut resp = site.call(req).await;
                            if let Some(cors_probe) = &cors_probe
                                && let Some(grant) = grant_for(&store, cors_probe).await
                            {
                                grant.write(resp.headers_mut(), false);
                            }
                            resp
                        }
                    }
                };
                let headers = resp.headers_mut();
                if close {
                    headers.insert(CONNECTION, HeaderValue::from_static("close"));
                }
                headers.insert("x-amz-request-id", header_value(request_id.clone()));
                headers.insert("x-amz-id-2", header_value(id_2));
                Ok::<_, HttpError>(resp)
            }
            .instrument(span)
            .await?;
            tracing::info!(
                listener = "website",
                request_id,
                method = %method,
                path,
                status = resp.status().as_u16(),
                duration_ms = started.elapsed().as_millis() as u64,
                "request"
            );
            Ok(resp)
        })
    }
}
