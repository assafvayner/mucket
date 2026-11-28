use std::net::IpAddr;
use std::sync::Arc;
use std::time::Instant;

use http::header::{CONNECTION, HOST, ORIGIN};
use http::{HeaderMap, HeaderValue, Method, Request};
use hyper::body::Incoming;
use mucket_s3::addressing::{RequestTarget, request_target, website_bucket, website_host};
use mucket_s3::cors::{grant_for, probe};
use mucket_s3::{WebsiteRequest, WebsiteService};
use mucket_store::Store;
use s3s::{HttpError, HttpResponse};
use tracing::Instrument as _;

use crate::server::{
    ResponseFuture, answer_preflight, close_after_preflight, header_value, new_id_2,
    new_request_id, peer_info,
};

/// The website listener's service: nothing but `WebsiteService`, CORS and the request ids. The
/// request body is never read.
#[derive(Clone)]
pub(crate) struct WebsiteHttpService {
    pub(crate) site: Arc<WebsiteService>,
    pub(crate) store: Store,
    /// Lowercased `MUCKET_WEBSITE_DOMAIN`, for the bucket a CORS check reads.
    pub(crate) domain: Arc<str>,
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
        let target = website_target(&self.domain, req.headers(), &path);
        let is_preflight = method == Method::OPTIONS;
        let cors_probe = (!is_preflight && req.headers().contains_key(ORIGIN))
            .then(|| probe(target.as_ref(), &method, req.headers()))
            .flatten();
        let site = self.site.clone();
        let store = self.store.clone();
        Box::pin(async move {
            let started = Instant::now();
            let resp = async {
                let mut resp = if is_preflight {
                    answer_preflight(&store, target, req).await
                } else {
                    let (parts, body) = req.into_parts();
                    drop(body);
                    let close = close_after_preflight(&parts.headers);
                    let mut resp = site
                        .call(WebsiteRequest {
                            method: parts.method,
                            uri: parts.uri,
                            headers: parts.headers,
                            peer,
                            request_id: request_id.clone(),
                            host_id: id_2.clone(),
                        })
                        .await;
                    if close {
                        resp.headers_mut()
                            .insert(CONNECTION, HeaderValue::from_static("close"));
                    }
                    resp
                };
                if let Some(cors_probe) = &cors_probe
                    && let Some(grant) = grant_for(&store, cors_probe).await
                {
                    grant.write(resp.headers_mut(), false);
                }
                let headers = resp.headers_mut();
                headers.insert("x-amz-request-id", header_value(request_id.clone()));
                headers.insert("x-amz-id-2", header_value(id_2));
                resp
            }
            .instrument(span)
            .await;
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

/// The bucket and key a CORS check on the website listener reads: the bucket the single `Host`
/// header names (as `WebsiteService` resolves it), the key from the path. No `Host` → none.
fn website_target(domain: &str, headers: &HeaderMap, path: &str) -> Option<RequestTarget> {
    let mut hosts = headers.get_all(HOST).iter();
    let host = match (hosts.next(), hosts.next()) {
        (Some(host), None) => host.to_str().ok()?,
        _ => return None,
    };
    let bucket = website_bucket(domain, &website_host(host));
    request_target(Some(&bucket), path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cors_target_follows_the_host() {
        let target = |hosts: &[&'static str], path: &str| {
            let mut headers = HeaderMap::new();
            for host in hosts {
                headers.append(HOST, HeaderValue::from_static(host));
            }
            website_target("s3-website.localhost", &headers, path)
                .map(|t| (t.bucket, t.key.unwrap_or_default()))
        };
        let pair = |b: &str, k: &str| Some((b.to_owned(), k.to_owned()));
        assert_eq!(
            target(&["site.s3-website.localhost:9001"], "/a%20b"),
            pair("site", "a b")
        );
        assert_eq!(
            target(&["Site.S3-Website.Localhost."], "/"),
            pair("site", "")
        );
        assert_eq!(
            target(&["www.example.com"], "/k"),
            pair("www.example.com", "k")
        );
        assert_eq!(target(&[], "/k"), None);
        assert_eq!(target(&["a.s3-website.localhost", "b.example"], "/k"), None);
        assert_eq!(
            target(&["site.s3-website.localhost"], "/%zz"),
            pair("site", "%zz")
        );
        assert_eq!(target(&["site.s3-website.localhost"], "/%ff"), None);
    }
}
