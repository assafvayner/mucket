use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{Extensions, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use http_body_util::Full;
use s3s::route::S3Route;
use s3s::{Body, S3Error, S3Request, S3Response, S3Result};

use crate::eval::{Caller, Context};
use crate::identity::{Identities, PeerInfo};
use crate::query::{
    Params, QUERY_BODY_LIMIT, QueryError, QueryService, RequestId, failure, is_form_post,
    query_service, reject_presigned, success, valid_action_name,
};
use crate::{iam_api, sts_api};

const X_AMZN_REQUESTID: &str = "x-amzn-requestid";
const X_AMZ_CONTENT_SHA256: &str = "x-amz-content-sha256";

/// The IAM and STS query-protocol endpoint, matched on the credential scope of a SigV4 header
/// signature. s3s verifies a query-string signature in preference to that header, so a request
/// that also carries presigned parameters is refused here (and in the HTTP layer); otherwise s3s
/// has verified the header signature over the form body before `call` runs.
pub struct QueryRoute {
    identities: Arc<Identities>,
}

impl QueryRoute {
    pub fn new(identities: Arc<Identities>) -> Self {
        Self { identities }
    }
}

/// One authenticated, authorized IAM or STS request.
pub(crate) struct Call<'a> {
    pub identities: &'a Identities,
    pub caller: Caller,
    pub params: Params,
    pub context: Context,
    pub now: SystemTime,
}

#[async_trait::async_trait]
impl S3Route for QueryRoute {
    fn is_match(
        &self,
        _method: &Method,
        _uri: &Uri,
        headers: &HeaderMap,
        _extensions: &mut Extensions,
    ) -> bool {
        query_service(headers).is_some()
    }

    async fn call(&self, req: S3Request<Body>) -> S3Result<S3Response<Body>> {
        let Some(service) = query_service(&req.headers) else {
            return Err(s3s::s3_error!(InternalError));
        };
        let request_id = req
            .extensions
            .get::<RequestId>()
            .map(|id| id.0.clone())
            .unwrap_or_default();
        let (action, result) = self.answer(service, req).await;
        let logged = if action.is_empty() {
            "<missing>"
        } else if valid_action_name(&action) {
            action.as_str()
        } else {
            "<invalid>"
        };
        let (status, body) = match &result {
            Ok(inner) => (
                StatusCode::OK,
                success(service, &action, inner.as_deref(), &request_id),
            ),
            Err(error) => (error.status, failure(service, error, &request_id)),
        };
        tracing::info!(
            service = ?service,
            action = logged,
            status = status.as_u16(),
            "query-protocol request"
        );
        // A boxed body: s3s logs every response at debug, and its `Debug` prints a `Body::from`
        // body's bytes, which here hold minted secret keys and session tokens.
        let mut resp = S3Response::new(Body::http_body(Full::new(Bytes::from(body))));
        resp.status = Some(status);
        resp.headers
            .insert(CONTENT_TYPE, HeaderValue::from_static("text/xml"));
        if let Ok(id) = HeaderValue::try_from(request_id) {
            resp.headers.insert(X_AMZN_REQUESTID, id);
        }
        Ok(resp)
    }
}

impl QueryRoute {
    /// The action name (empty when missing) and its outcome.
    async fn answer(
        &self,
        service: QueryService,
        mut req: S3Request<Body>,
    ) -> (String, Result<Option<String>, QueryError>) {
        let (Some(_), Some(peer)) = (
            req.extensions.get::<RequestId>(),
            req.extensions.get::<PeerInfo>().copied(),
        ) else {
            tracing::error!("query-protocol request without a request id or peer");
            return (
                String::new(),
                Err(QueryError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    "The request processing has failed because of an unknown error.",
                )),
            );
        };
        if let Err(e) = check_framing(&req) {
            return (String::new(), Err(e));
        }
        let body = match req.input.store_all_limited(QUERY_BODY_LIMIT).await {
            Ok(body) if req.method == Method::GET && !body.is_empty() => {
                return (String::new(), Err(unsupported_request()));
            }
            Ok(body) => body,
            Err(e) => {
                tracing::debug!(error = %e, "reading a query-protocol body");
                return (
                    String::new(),
                    Err(QueryError::validation("Request body could not be read")),
                );
            }
        };
        let params = match Params::parse(req.uri.query(), &body) {
            Ok(params) => params,
            Err(e) => return (String::new(), Err(e)),
        };
        let action = params.get("Action").unwrap_or_default().to_owned();
        if !action.is_empty() && !valid_action_name(&action) {
            return (
                action,
                Err(QueryError::new(
                    StatusCode::BAD_REQUEST,
                    "InvalidAction",
                    "The action name is not valid",
                )),
            );
        }
        let result = self.authorized(service, &req, peer, params, &action).await;
        (action, result)
    }

    async fn authorized(
        &self,
        service: QueryService,
        req: &S3Request<Body>,
        peer: PeerInfo,
        params: Params,
        action: &str,
    ) -> Result<Option<String>, QueryError> {
        if action.is_empty() {
            return Err(QueryError::new(
                StatusCode::BAD_REQUEST,
                "MissingAction",
                "Missing Action",
            ));
        }
        if let Some(version) = params.get("Version")
            && version != service.version()
        {
            return Err(QueryError::new(
                StatusCode::BAD_REQUEST,
                "InvalidAction",
                format!("Could not find operation {action} for version {version}"),
            ));
        }
        let now = SystemTime::now();
        let caller = self
            .identities
            .caller(req.credentials.as_ref(), &req.headers, &req.uri, now)
            .await
            .map_err(|e| from_s3_error(&e))?;
        // AWS refuses GetSessionToken credentials (without MFA, which Mucket does not issue) at
        // IAM as an invalid token (observed 2026-11-30); role sessions keep AccessDenied (unverified).
        if service == QueryService::Iam
            && matches!(
                caller,
                Caller::User {
                    temporary: true,
                    ..
                }
            )
        {
            return Err(QueryError::invalid_client_token_id());
        }
        if service == QueryService::Iam && !matches!(caller, Caller::Root) {
            let arn = caller
                .arn(self.identities.account_id())
                .unwrap_or_else(|| "anonymous".to_owned());
            return Err(QueryError::new(
                StatusCode::FORBIDDEN,
                "AccessDenied",
                format!("User: {arn} is not authorized to perform: iam:{action}"),
            ));
        }
        let call = Call {
            identities: &self.identities,
            caller,
            params,
            context: Context {
                source_ip: peer.addr,
                secure_transport: peer.secure,
                extra: Vec::new(),
            },
            now,
        };
        match service {
            QueryService::Iam => iam_api::dispatch(&call, action).await,
            QueryService::Sts => sts_api::dispatch(&call, action).await,
        }
    }
}

/// Only a form POST or a GET whose header signature covers the SHA-256 of the body: never
/// presigned parameters, `UNSIGNED-PAYLOAD` or a streaming payload, whose body the signature does
/// not bind.
fn check_framing(req: &S3Request<Body>) -> Result<(), QueryError> {
    reject_presigned(req.uri.query())?;
    if req.method != Method::GET && !is_form_post(&req.method, &req.headers) {
        return Err(unsupported_request());
    }
    let mut hashes = req.headers.get_all(X_AMZ_CONTENT_SHA256).iter();
    match (hashes.next(), hashes.next()) {
        (Some(hash), None)
            if hash.len() == 64 && hash.as_bytes().iter().all(u8::is_ascii_hexdigit) =>
        {
            Ok(())
        }
        _ => Err(QueryError::validation(
            "x-amz-content-sha256 must be the SHA-256 of the request body",
        )),
    }
}

fn unsupported_request() -> QueryError {
    QueryError::validation(
        "IAM and STS requests must be a POST with an application/x-www-form-urlencoded body or a \
         GET without a body",
    )
}

/// An error of `Identities::caller` under the code map of `rewrap_s3_error`; the only other code
/// it produces is `InternalError`.
fn from_s3_error(e: &S3Error) -> QueryError {
    QueryError::authentication(e.code().as_str()).unwrap_or_else(QueryError::service_failure)
}
