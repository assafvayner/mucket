//! The website endpoint: a `GET` or `HEAD` served from a bucket's website configuration, always
//! as the anonymous caller through the bucket policy. Every object read (page, index document,
//! the probe behind a directory redirect, error document) is decided before the store is asked
//! about the key. Failures answer S3's HTML error pages.

use std::fmt::Display;
use std::ops::Range as ByteRange;
use std::sync::Arc;
use std::time::SystemTime;

use http::header::{
    CONTENT_LENGTH, CONTENT_TYPE, HOST, IF_MATCH, IF_MODIFIED_SINCE, IF_NONE_MATCH,
    IF_UNMODIFIED_SINCE, LOCATION, RANGE,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use mucket_iam::{ConditionKey, Decision, PeerInfo};
use mucket_store::{Bucket, ObjectReader, ObjectVersion, Store, StoreError, VersionSelector};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode_str, utf8_percent_encode};
use s3s::Body;
use s3s::dto::{Range, StreamingBlob, Timestamp, TimestampFormat};

use crate::access::Authz;
use crate::addressing::{website_bucket, website_host};
use crate::object_headers::{
    Conditionals, ObjectHeaders, Precondition, header_list, last_modified, not_modified,
    resolve_range, stored_redirect, website_header_value,
};
use crate::object_ops::READ_CHUNK;
use crate::website::{MAX_KEY_LEN, WebsiteConfig};
use crate::website_route::{
    Redirection, Via, directory_redirect, index_key, matching_rule, object_redirect, redirect_all,
    rule_redirect,
};

const HTML: &str = "text/html; charset=utf-8";
const ERROR_CODE: &str = "x-amz-error-code";
const ERROR_MESSAGE: &str = "x-amz-error-message";
const ERROR_DETAIL_KEY: &str = "x-amz-error-detail-key";
/// Control characters and `%` itself, so the header value decodes back to the key.
const DETAIL_KEY_ENCODE: &AsciiSet = &CONTROLS.add(b'%');
const DOCUMENT_ERROR_HEADING: &str =
    "<h3>An Error Occurred While Attempting to Retrieve a Custom Error Document</h3>\n";

type Response = http::Response<Body>;

pub struct WebsiteRequest {
    pub method: Method,
    pub uri: Uri,
    pub headers: HeaderMap,
    pub peer: PeerInfo,
    pub request_id: String,
    pub host_id: String,
}

pub struct WebsiteService {
    store: Store,
    account_id: Arc<str>,
    domain: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PageError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: &'static str,
    pub details: Vec<(&'static str, String)>,
    pub document_error: Option<Box<PageError>>,
}

impl PageError {
    fn new(status: StatusCode, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
            details: Vec::new(),
            document_error: None,
        }
    }

    fn detail(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.details.push((name, value.into()));
        self
    }

    fn no_such_bucket(bucket: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "NoSuchBucket",
            "The specified bucket does not exist",
        )
        .detail("BucketName", bucket)
    }

    fn no_such_website_configuration(bucket: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "NoSuchWebsiteConfiguration",
            "The specified bucket does not have a website configuration",
        )
        .detail("BucketName", bucket)
    }

    fn no_such_key(key: &str) -> Self {
        Self::new(
            StatusCode::NOT_FOUND,
            "NoSuchKey",
            "The specified key does not exist.",
        )
        .detail("Key", key)
    }

    fn access_denied() -> Self {
        Self::new(StatusCode::FORBIDDEN, "AccessDenied", "Access Denied")
    }

    fn method_not_allowed(method: &Method) -> Self {
        Self::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "MethodNotAllowed",
            "The specified method is not allowed against this resource.",
        )
        .detail("Method", method.as_str())
        .detail("ResourceType", "OBJECT")
    }

    fn precondition_failed() -> Self {
        Self::new(
            StatusCode::PRECONDITION_FAILED,
            "PreconditionFailed",
            "At least one of the pre-conditions you specified did not hold",
        )
    }

    fn invalid_range() -> Self {
        Self::new(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "InvalidRange",
            "The requested range is not satisfiable",
        )
    }

    fn invalid_uri() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "InvalidURI",
            "Couldn't parse the specified URI.",
        )
    }

    fn key_too_long() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "KeyTooLongError",
            "Your key is too long",
        )
    }

    fn internal_error() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "We encountered an internal error. Please try again.",
        )
    }

    fn with_document_error(mut self, err: PageError) -> Self {
        self.document_error = Some(Box::new(err));
        self
    }

    fn key(&self) -> Option<&str> {
        self.details
            .iter()
            .find(|(name, _)| *name == "Key")
            .map(|(_, value)| value.as_str())
    }
}

/// The answer to a key lookup that was allowed or refused.
enum Lookup {
    Found(Box<(ObjectVersion, Option<ObjectReader>)>),
    Denied,
    /// Absent, to a caller allowed to read the key: `NoSuchKey` on the website endpoint, which
    /// does not ask for `s3:ListBucket` as the REST endpoint does.
    Absent,
}

/// One request's view of the bucket: who asks, under which policy.
struct Site<'a, D> {
    req: &'a WebsiteRequest,
    bucket: &'a Bucket,
    decide: D,
    head: bool,
}

impl WebsiteService {
    pub fn new(store: Store, account_id: &str, website_domain: &str) -> Self {
        Self {
            store,
            account_id: Arc::from(account_id),
            domain: website_domain.to_ascii_lowercase(),
        }
    }

    /// Never reads a request body. The caller adds `x-amz-request-id` and `x-amz-id-2`.
    pub async fn call(&self, req: WebsiteRequest) -> Response {
        let head = req.method == Method::HEAD;
        let result = if head || req.method == Method::GET {
            self.serve(&req, head).await
        } else {
            Err(PageError::method_not_allowed(&req.method))
        };
        result.unwrap_or_else(|err| page_response(&err, &req, head))
    }

    /// The bucket `call` resolves from the request's `Host`; `Ok(None)` without one. `Err` is the
    /// `400 InvalidURI` page `call` answers for a `Host` it refuses.
    pub fn host_bucket(&self, req: &WebsiteRequest) -> Result<Option<String>, Box<Response>> {
        match served_host(&req.headers) {
            Ok(host) => Ok(host.map(|host| website_bucket(&self.domain, &host))),
            Err(err) => Err(Box::new(page_response(
                &err,
                req,
                req.method == Method::HEAD,
            ))),
        }
    }

    async fn serve(&self, req: &WebsiteRequest, head: bool) -> Result<Response, PageError> {
        let host = served_host(&req.headers)?;
        let key = request_key(req.uri.path())?;
        let Some(host) = host else {
            return Err(PageError::no_such_bucket(""));
        };
        let via = Via::new(req.peer.secure, &host).ok_or_else(PageError::invalid_uri)?;
        let name = website_bucket(&self.domain, &host);
        let bucket = match self.store.get_bucket(&name).await {
            Ok(bucket) => bucket,
            Err(StoreError::NoSuchBucket) => return Err(PageError::no_such_bucket(&name)),
            Err(error) => return Err(internal(req, &name, error)),
        };
        let config = match self.store.bucket_website(&bucket).await {
            Ok(Some(text)) => WebsiteConfig::from_json(&text).map_err(|error| {
                tracing::error!(
                    request_id = %req.request_id,
                    bucket = %name,
                    %error,
                    "stored website configuration does not parse"
                );
                PageError::internal_error()
            })?,
            Ok(None) => return Err(PageError::no_such_website_configuration(&name)),
            Err(error) => return Err(internal(req, &name, error)),
        };

        if let Some(target) = &config.redirect_all {
            return redirect(req, &name, &redirect_all(target, req.uri.path(), &via));
        }
        if let Some(rule) = matching_rule(&config.rules, &key, None) {
            return redirect(req, &name, &rule_redirect(rule, &key, &via));
        }
        let Some(suffix) = config.index_suffix.as_deref() else {
            return Err(internal(req, &name, "website configuration without index"));
        };
        let authz = Authz::anonymous(req.peer, self.account_id.clone());
        let site = Site {
            req,
            bucket: &bucket,
            decide: authz.decider(&bucket),
            head,
        };
        let target = index_key(&key, suffix).unwrap_or_else(|| key.clone());
        let error = match self.lookup(&site, &target).await? {
            Lookup::Found(found) => {
                let (version, reader) = *found;
                return site.object(version, reader);
            }
            Lookup::Denied => PageError::access_denied(),
            Lookup::Absent => {
                if !key.is_empty()
                    && !key.ends_with('/')
                    && self.directory_exists(&site, &key, suffix).await?
                {
                    return redirect(req, &name, &directory_redirect(&key));
                }
                PageError::no_such_key(&target)
            }
        };

        if let Some(rule) = matching_rule(&config.rules, &key, Some(error.status.as_u16())) {
            return redirect(req, &name, &rule_redirect(rule, &key, &via));
        }
        let Some(error_key) = config.error_key.as_deref() else {
            return Err(error);
        };
        match self.lookup(&site, error_key).await? {
            Lookup::Found(found) => match stored_redirect(&found.0) {
                Some(location) => redirect(req, &name, &object_redirect(location)),
                None => {
                    let (version, reader) = *found;
                    let mut resp = site.body(&version, reader, None)?;
                    *resp.status_mut() = error.status;
                    // Answered as the HTML page is (unverified for an error document): a HEAD
                    // gets x-amz-error-* and no Content-Type or Content-Length, a GET neither.
                    if head {
                        let headers = resp.headers_mut();
                        headers.remove(CONTENT_TYPE);
                        headers.remove(CONTENT_LENGTH);
                        error_headers(headers, &error);
                    }
                    Ok(resp)
                }
            },
            Lookup::Denied => Err(error.with_document_error(PageError::access_denied())),
            Lookup::Absent => Err(error.with_document_error(PageError::no_such_key(error_key))),
        }
    }

    /// The latest version of `key` if the anonymous caller may read it; bytes are opened for
    /// `GET` only.
    async fn lookup<D>(&self, site: &Site<'_, D>, key: &str) -> Result<Lookup, PageError>
    where
        D: Fn(&str, Option<&str>, &[(ConditionKey, String)]) -> Decision,
    {
        if (site.decide)("s3:GetObject", Some(key), &[]) != Decision::Allow {
            return Ok(Lookup::Denied);
        }
        let found = if site.head {
            self.store
                .head_object(site.bucket, key, &VersionSelector::Latest)
                .await
                .map(|version| (version, None))
        } else {
            self.store
                .get_object(site.bucket, key, &VersionSelector::Latest)
                .await
                .map(|(version, reader)| (version, Some(reader)))
        };
        match found {
            Ok(found) => Ok(Lookup::Found(Box::new(found))),
            Err(StoreError::NoSuchKey | StoreError::DeleteMarker { .. }) => Ok(Lookup::Absent),
            Err(StoreError::NoSuchBucket) => Err(PageError::no_such_bucket(&site.bucket.name)),
            Err(error) => Err(internal(site.req, &site.bucket.name, error)),
        }
    }

    /// Whether `<key>/<suffix>` is readable and exists: the `302` to `<key>/`.
    async fn directory_exists<D>(
        &self,
        site: &Site<'_, D>,
        key: &str,
        suffix: &str,
    ) -> Result<bool, PageError>
    where
        D: Fn(&str, Option<&str>, &[(ConditionKey, String)]) -> Decision,
    {
        let probe = format!("{key}/{suffix}");
        if (site.decide)("s3:GetObject", Some(&probe), &[]) != Decision::Allow {
            return Ok(false);
        }
        match self
            .store
            .head_object(site.bucket, &probe, &VersionSelector::Latest)
            .await
        {
            Ok(_) => Ok(true),
            Err(StoreError::NoSuchKey | StoreError::DeleteMarker { .. }) => Ok(false),
            Err(StoreError::NoSuchBucket) => Err(PageError::no_such_bucket(&site.bucket.name)),
            Err(error) => Err(internal(site.req, &site.bucket.name, error)),
        }
    }
}

impl<D> Site<'_, D>
where
    D: Fn(&str, Option<&str>, &[(ConditionKey, String)]) -> Decision,
{
    /// The page itself: its redirect, else conditionals and `Range`, then the bytes.
    fn object(
        &self,
        version: ObjectVersion,
        reader: Option<ObjectReader>,
    ) -> Result<Response, PageError> {
        if let Some(location) = stored_redirect(&version) {
            return redirect(self.req, &self.bucket.name, &object_redirect(location));
        }
        let headers = &self.req.headers;
        let if_match = header_list(headers, IF_MATCH);
        let if_none_match = header_list(headers, IF_NONE_MATCH);
        let if_modified_since = http_date(headers, IF_MODIFIED_SINCE);
        let if_unmodified_since = http_date(headers, IF_UNMODIFIED_SINCE);
        let conditionals = Conditionals {
            if_match: if_match.as_deref(),
            if_none_match: if_none_match.as_deref(),
            if_modified_since: if_modified_since.as_ref(),
            if_unmodified_since: if_unmodified_since.as_ref(),
        };
        let now = Timestamp::from(SystemTime::now());
        match conditionals.evaluate(&version.etag, &last_modified(&version), &now) {
            Precondition::Proceed => {}
            Precondition::NotModified => {
                let err = not_modified(&version, None)
                    .map_err(|error| internal(self.req, &self.bucket.name, error))?;
                let mut resp = Response::new(Body::empty());
                *resp.status_mut() = StatusCode::NOT_MODIFIED;
                for (name, value) in err.headers().into_iter().flatten() {
                    if let Some(value) = value.to_str().ok().and_then(website_header_value) {
                        resp.headers_mut().insert(name, value);
                    }
                }
                return Ok(resp);
            }
            Precondition::Failed => return Err(PageError::precondition_failed()),
        }
        let range = resolve_range(request_range(headers).as_ref(), version.size)
            .map_err(|_| PageError::invalid_range())?;
        let partial = range.is_some();
        let mut resp = self.body(&version, reader, range)?;
        if partial {
            *resp.status_mut() = StatusCode::PARTIAL_CONTENT;
        }
        Ok(resp)
    }

    /// `200` with the object's headers and the bytes of `reader` (none for `HEAD`).
    fn body(
        &self,
        version: &ObjectVersion,
        reader: Option<ObjectReader>,
        range: Option<ByteRange<u64>>,
    ) -> Result<Response, PageError> {
        let headers = ObjectHeaders::new(version, range.as_ref(), Default::default(), None)
            .map_err(|error| internal(self.req, &self.bucket.name, error))?
            .into_http_headers();
        let body = match reader {
            Some(reader) => {
                let bytes = range.unwrap_or(0..version.size);
                StreamingBlob::wrap(reader.into_stream(bytes, READ_CHUNK)).into()
            }
            None => Body::empty(),
        };
        let mut resp = Response::new(body);
        *resp.headers_mut() = headers;
        Ok(resp)
    }
}

fn internal(req: &WebsiteRequest, bucket: &str, error: impl Display) -> PageError {
    tracing::error!(
        request_id = %req.request_id,
        bucket,
        %error,
        "website request failed"
    );
    PageError::internal_error()
}

/// A 302 carries `x-amz-error-code: Found` and `x-amz-error-message: Resource Found` on GET and
/// HEAD; its GET body is the "302 Moved Temporarily" page with Code Found and Message Resource
/// Found, and its HEAD has no Content-Length (observed for the directory redirect, runs 6 and 7).
/// Unverified: a routing rule's 302 answers the same way; other statuses carry no `x-amz-error-*`
/// and an empty body.
fn redirect(req: &WebsiteRequest, bucket: &str, to: &Redirection) -> Result<Response, PageError> {
    let location =
        HeaderValue::from_str(&to.location).map_err(|error| internal(req, bucket, error))?;
    let found = to.status == StatusCode::FOUND;
    let page = (found && req.method != Method::HEAD).then(|| {
        error_page(
            &PageError::new(StatusCode::FOUND, "Found", "Resource Found"),
            &req.request_id,
            &req.host_id,
        )
    });
    let page_len = page.as_ref().map(String::len);
    let mut resp = Response::new(page.map_or_else(Body::empty, Body::from));
    *resp.status_mut() = to.status;
    let headers = resp.headers_mut();
    headers.insert(LOCATION, location);
    if found {
        headers.insert(ERROR_CODE, HeaderValue::from_static("Found"));
        headers.insert(ERROR_MESSAGE, HeaderValue::from_static("Resource Found"));
    }
    match page_len {
        Some(len) => {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static(HTML));
            headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
        }
        None if !found => {
            headers.insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
        }
        None => {}
    }
    Ok(resp)
}

/// The `Host` header, normalised: `None` when absent; more than one, one that is not text, or one
/// that is not a host name is refused.
fn served_host(headers: &HeaderMap) -> Result<Option<String>, PageError> {
    let mut values = headers.get_all(HOST).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(PageError::invalid_uri());
    }
    let host = website_host(value.to_str().map_err(|_| PageError::invalid_uri())?);
    if Via::new(false, &host).is_none() {
        return Err(PageError::invalid_uri());
    }
    Ok(Some(host))
}

/// The percent-decoded path without its leading `/`; the query string plays no part.
fn request_key(path: &str) -> Result<String, PageError> {
    let raw = path.strip_prefix('/').ok_or_else(PageError::invalid_uri)?;
    let key = percent_decode_str(raw)
        .decode_utf8()
        .map_err(|_| PageError::invalid_uri())?;
    if key.len() > MAX_KEY_LEN {
        return Err(PageError::key_too_long());
    }
    Ok(key.into_owned())
}

fn http_date(headers: &HeaderMap, name: HeaderName) -> Option<Timestamp> {
    let value = headers.get(name)?.to_str().ok()?;
    Timestamp::parse(TimestampFormat::HttpDate, value).ok()
}

fn request_range(headers: &HeaderMap) -> Option<Range> {
    Range::parse(headers.get(RANGE)?.to_str().ok()?).ok()
}

fn error_headers(headers: &mut HeaderMap, err: &PageError) {
    headers.insert(ERROR_CODE, HeaderValue::from_static(err.code));
    headers.insert(ERROR_MESSAGE, HeaderValue::from_static(err.message));
    if let Some(key) = err.key()
        && let Ok(value) =
            HeaderValue::from_str(&utf8_percent_encode(key, DETAIL_KEY_ENCODE).to_string())
    {
        headers.insert(ERROR_DETAIL_KEY, value);
    }
}

/// S3 answers a HEAD error with `x-amz-error-*` headers and no Content-Type or Content-Length,
/// and a GET error with the HTML page and no `x-amz-error-*` headers.
fn page_response(err: &PageError, req: &WebsiteRequest, head: bool) -> Response {
    if head {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = err.status;
        error_headers(resp.headers_mut(), err);
        return resp;
    }
    let page = error_page(err, &req.request_id, &req.host_id);
    let len = page.len();
    let mut resp = Response::new(Body::from(page));
    *resp.status_mut() = err.status;
    let headers = resp.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(HTML));
    headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    resp
}

/// `&` `<` `>` `"` `'` as character references.
pub(crate) fn html_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// The reason phrases of S3's pages (302 and 416 keep their RFC 2616 names).
fn reason(status: StatusCode) -> &'static str {
    match status {
        StatusCode::FOUND => "Moved Temporarily",
        StatusCode::RANGE_NOT_SATISFIABLE => "Requested Range Not Satisfiable",
        status => status.canonical_reason().unwrap_or(""),
    }
}

fn push_item(out: &mut String, name: &str, value: &str) {
    out.push_str("<li>");
    out.push_str(name);
    out.push_str(": ");
    out.push_str(&html_escape(value));
    out.push_str("</li>\n");
}

fn push_error(out: &mut String, err: &PageError) {
    push_item(out, "Code", err.code);
    push_item(out, "Message", err.message);
    for (name, value) in &err.details {
        push_item(out, name, value);
    }
}

pub(crate) fn error_page(err: &PageError, request_id: &str, host_id: &str) -> String {
    let title = format!("{} {}", err.status.as_u16(), reason(err.status));
    let mut out =
        format!("<html>\n<head><title>{title}</title></head>\n<body>\n<h1>{title}</h1>\n<ul>\n");
    push_error(&mut out, err);
    push_item(&mut out, "RequestId", request_id);
    push_item(&mut out, "HostId", host_id);
    out.push_str("</ul>\n");
    if let Some(doc) = &err.document_error {
        out.push_str(DOCUMENT_ERROR_HEADING);
        out.push_str("<ul>\n");
        push_error(&mut out, doc);
        out.push_str("</ul>\n");
    }
    out.push_str("<hr/>\n</body>\n</html>\n");
    out
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use futures_util::StreamExt;
    use mucket_iam::{ACCOUNT_PLACEHOLDER, Policy, PolicyKind};
    use mucket_store::{ObjectMeta, PublicAccessBlock, StoreOptions};
    use tempfile::TempDir;

    use super::*;
    use crate::object_headers::WEBSITE_REDIRECT_LOCATION;
    use crate::website::{RedirectAll, RoutingRule, RuleRedirect};

    const ACCOUNT: &str = "123456789012";
    const DOMAIN: &str = "s3-website.localhost";
    const HELLO_ETAG: &str = "\"5d41402abc4b2a76b9719d911017c592\"";

    struct TestSite {
        _dir: TempDir,
        store: Store,
        service: WebsiteService,
    }

    struct Answer {
        status: StatusCode,
        headers: HeaderMap,
        body: Vec<u8>,
    }

    impl Answer {
        fn text(&self) -> String {
            String::from_utf8(self.body.clone()).unwrap()
        }

        fn header(&self, name: &str) -> &str {
            self.headers
                .get(name)
                .unwrap_or_else(|| panic!("no {name} header"))
                .to_str()
                .unwrap()
        }
    }

    async fn site() -> TestSite {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        TestSite {
            _dir: dir,
            service: WebsiteService::new(store.clone(), ACCOUNT, DOMAIN),
            store,
        }
    }

    fn index_config() -> WebsiteConfig {
        WebsiteConfig {
            index_suffix: Some("index.html".to_owned()),
            error_key: None,
            redirect_all: None,
            rules: Vec::new(),
        }
    }

    fn rule(prefix: Option<&str>, error: Option<u16>, redirect: RuleRedirect) -> RoutingRule {
        RoutingRule {
            key_prefix: prefix.map(str::to_owned),
            error_code: error,
            redirect,
        }
    }

    fn to_key(key: &str) -> RuleRedirect {
        RuleRedirect {
            protocol: None,
            host_name: None,
            replace_key_prefix_with: None,
            replace_key_with: Some(key.to_owned()),
            http_redirect_code: None,
        }
    }

    fn allow(actions: &[&str], resources: &[&str]) -> String {
        statement("Allow", actions, resources)
    }

    fn statement(effect: &str, actions: &[&str], resources: &[&str]) -> String {
        format!(
            r#"{{"Effect":"{effect}","Principal":"*","Action":{},"Resource":{}}}"#,
            serde_json::to_string(actions).unwrap(),
            serde_json::to_string(resources).unwrap()
        )
    }

    /// W: bucket "w", index "index.html", public s3:GetObject, objects `index.html`,
    /// `docs/index.html`, `a.txt` ("hello"), `plain`.
    async fn w() -> TestSite {
        let site = site().await;
        site.website("w", index_config()).await;
        site.public("w", &["s3:GetObject"]).await;
        site.put("w", "index.html", b"home", Some("text/html"), None)
            .await;
        site.put("w", "docs/index.html", b"docs", Some("text/html"), None)
            .await;
        site.put("w", "a.txt", b"hello", Some("text/plain"), None)
            .await;
        site.put("w", "plain", b"plain", None, None).await;
        site
    }

    fn peer() -> PeerInfo {
        PeerInfo {
            addr: IpAddr::from(Ipv4Addr::new(203, 0, 113, 7)),
            secure: false,
        }
    }

    impl TestSite {
        async fn bucket(&self, name: &str) -> Bucket {
            match self.store.get_bucket(name).await {
                Ok(bucket) => bucket,
                Err(_) => self.store.create_bucket(name).await.unwrap(),
            }
        }

        async fn put(
            &self,
            bucket: &str,
            key: &str,
            bytes: &[u8],
            content_type: Option<&str>,
            redirect: Option<&str>,
        ) {
            let bucket = self.bucket(bucket).await;
            let mut writer = self.store.begin_blob().await.unwrap();
            writer.write(bytes).await.unwrap();
            let blob = writer.finish().await.unwrap();
            let meta = ObjectMeta {
                content_type: content_type.map(str::to_owned),
                headers: redirect
                    .map(|r| (WEBSITE_REDIRECT_LOCATION.to_owned(), r.to_owned()))
                    .into_iter()
                    .collect(),
                ..Default::default()
            };
            self.store
                .put_object(&bucket, key, blob, meta)
                .await
                .unwrap();
        }

        async fn policy(&self, bucket: &str, statements: &[String]) {
            let json = format!(
                r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
                statements.join(",")
            );
            let policy = Policy::parse(&json, PolicyKind::Bucket { bucket }, ACCOUNT).unwrap();
            let bucket = self.bucket(bucket).await;
            self.store
                .set_bucket_policy(&bucket, Some(policy.to_json(ACCOUNT_PLACEHOLDER)))
                .await
                .unwrap();
        }

        async fn public(&self, bucket: &str, actions: &[&str]) {
            let resources = [
                format!("arn:aws:s3:::{bucket}"),
                format!("arn:aws:s3:::{bucket}/*"),
            ];
            let resources: Vec<&str> = resources.iter().map(String::as_str).collect();
            self.policy(bucket, &[allow(actions, &resources)]).await;
        }

        async fn website(&self, bucket: &str, config: WebsiteConfig) {
            let bucket = self.bucket(bucket).await;
            self.store
                .set_bucket_website(&bucket, Some(config.to_json()))
                .await
                .unwrap();
        }

        async fn req(
            &self,
            method: Method,
            host: Option<&str>,
            path: &str,
            headers: &[(&str, &str)],
        ) -> Answer {
            self.req_from(peer(), method, host, path, headers).await
        }

        async fn req_from(
            &self,
            peer: PeerInfo,
            method: Method,
            host: Option<&str>,
            path: &str,
            headers: &[(&str, &str)],
        ) -> Answer {
            let mut map = HeaderMap::new();
            if let Some(host) = host {
                map.insert(HOST, HeaderValue::from_str(host).unwrap());
            }
            for (name, value) in headers {
                map.append(
                    HeaderName::from_bytes(name.as_bytes()).unwrap(),
                    HeaderValue::from_str(value).unwrap(),
                );
            }
            let resp = self
                .service
                .call(WebsiteRequest {
                    method,
                    uri: path.parse().unwrap(),
                    headers: map,
                    peer,
                    request_id: "RID".to_owned(),
                    host_id: "HID".to_owned(),
                })
                .await;
            let (parts, mut body) = resp.into_parts();
            let mut bytes = Vec::new();
            while let Some(chunk) = body.next().await {
                bytes.extend_from_slice(&chunk.unwrap());
            }
            Answer {
                status: parts.status,
                headers: parts.headers,
                body: bytes,
            }
        }

        async fn with(&self, method: Method, path: &str, headers: &[(&str, &str)]) -> Answer {
            self.req(method, Some(&format!("w.{DOMAIN}")), path, headers)
                .await
        }

        async fn get(&self, path: &str) -> Answer {
            self.with(Method::GET, path, &[]).await
        }
    }

    fn page(err: &PageError) -> String {
        error_page(err, "RID", "HID")
    }

    fn assert_page(answer: &Answer, err: &PageError) {
        assert_eq!(answer.status, err.status, "{}", answer.text());
        assert_eq!(answer.text(), page(err));
        assert_eq!(answer.header("content-type"), "text/html; charset=utf-8");
        for name in [ERROR_CODE, ERROR_MESSAGE, ERROR_DETAIL_KEY] {
            assert!(answer.headers.get(name).is_none(), "{name}");
        }
    }

    fn assert_head_page(answer: &Answer, err: &PageError) {
        assert_eq!(answer.status, err.status);
        assert!(answer.body.is_empty());
        for name in ["content-type", "content-length"] {
            assert!(answer.headers.get(name).is_none(), "{name}");
        }
        assert_eq!(answer.header(ERROR_CODE), err.code);
        assert_eq!(answer.header(ERROR_MESSAGE), err.message);
    }

    fn assert_body(answer: &Answer, status: StatusCode, body: &str) {
        assert_eq!(answer.status, status, "{}", answer.text());
        assert_eq!(answer.text(), body);
    }

    #[tokio::test]
    async fn host_bucket_follows_the_handler() {
        let site = site().await;
        let request = |method: Method, hosts: &[&str]| {
            let mut headers = HeaderMap::new();
            for host in hosts {
                headers.append(HOST, HeaderValue::from_str(host).unwrap());
            }
            WebsiteRequest {
                method,
                uri: "/k".parse().unwrap(),
                headers,
                peer: peer(),
                request_id: "RID".to_owned(),
                host_id: "HID".to_owned(),
            }
        };
        let bucket = |hosts: &[&str]| {
            site.service
                .host_bucket(&request(Method::OPTIONS, hosts))
                .map_err(|resp| resp.status())
        };
        assert_eq!(
            bucket(&["Site.S3-Website.Localhost.:9001"]),
            Ok(Some("site".to_owned()))
        );
        assert_eq!(
            bucket(&["www.example.com"]),
            Ok(Some("www.example.com".to_owned()))
        );
        assert_eq!(bucket(&[]), Ok(None));
        for hosts in [
            &["evil.com/x"][..],
            &["a@b.example"],
            &["h:99999"],
            &["a.s3-website.localhost", "b.example"],
        ] {
            assert_eq!(bucket(hosts), Err(StatusCode::BAD_REQUEST), "{hosts:?}");
        }

        let options = site
            .service
            .host_bucket(&request(Method::OPTIONS, &["evil.com/x"]))
            .unwrap_err();
        let get = site.req(Method::GET, Some("evil.com/x"), "/k", &[]).await;
        assert_eq!(options.headers(), &get.headers);
        assert_eq!(body_of(*options).await, get.body);
        assert_eq!(get.text(), page(&PageError::invalid_uri()));

        let head = site
            .service
            .host_bucket(&request(Method::HEAD, &["evil.com/x"]))
            .unwrap_err();
        assert_eq!(head.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body_of(*head).await, b"");
    }

    async fn body_of(resp: Response) -> Vec<u8> {
        let (_, mut body) = resp.into_parts();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk.unwrap());
        }
        bytes
    }

    #[tokio::test]
    async fn pages_for_missing_bucket_and_configuration() {
        let site = site().await;
        let nope = site
            .req(Method::GET, Some(&format!("nope.{DOMAIN}")), "/", &[])
            .await;
        assert_page(&nope, &PageError::no_such_bucket("nope"));
        let nope_head = site
            .req(Method::HEAD, Some(&format!("nope.{DOMAIN}")), "/", &[])
            .await;
        assert_head_page(&nope_head, &PageError::no_such_bucket("nope"));
        assert_eq!(
            nope_head.header(ERROR_MESSAGE),
            "The specified bucket does not exist"
        );
        assert!(nope.text().contains("<li>BucketName: nope</li>"));

        site.bucket("plainbucket").await;
        for path in ["/", "/k"] {
            let answer = site
                .req(
                    Method::GET,
                    Some(&format!("plainbucket.{DOMAIN}")),
                    path,
                    &[],
                )
                .await;
            assert_page(
                &answer,
                &PageError::no_such_website_configuration("plainbucket"),
            );
        }

        let outside = site
            .req(Method::GET, Some("www.example.com"), "/", &[])
            .await;
        assert_page(&outside, &PageError::no_such_bucket("www.example.com"));

        let absent = site.req(Method::GET, None, "/", &[]).await;
        assert_page(&absent, &PageError::no_such_bucket(""));
        for host in ["evil.com/x", "a@b.example", "h:99999"] {
            let answer = site.req(Method::GET, Some(host), "/", &[]).await;
            assert_page(&answer, &PageError::invalid_uri());
        }
    }

    #[tokio::test]
    async fn corrupt_configuration_is_internal_error() {
        let site = w().await;
        let bucket = site.bucket("w").await;
        site.store
            .set_bucket_website(&bucket, Some(r#"{"index_suffix":"""#.to_owned()))
            .await
            .unwrap();
        assert_page(&site.get("/a.txt").await, &PageError::internal_error());
        let invalid = r#"{"index_suffix":null,"error_key":null,"redirect_all":null,"rules":[]}"#;
        site.store
            .set_bucket_website(&bucket, Some(invalid.to_owned()))
            .await
            .unwrap();
        assert_page(&site.get("/a.txt").await, &PageError::internal_error());
    }

    #[tokio::test]
    async fn serves_index_and_objects() {
        let site = w().await;
        let root = site.get("/").await;
        assert_body(&root, StatusCode::OK, "home");
        assert_eq!(root.header("content-type"), "text/html");
        assert_eq!(root.header("content-length"), "4");
        assert!(root.header("etag").starts_with('"'));
        assert!(root.header("last-modified").ends_with(" GMT"));
        assert!(root.headers.get("x-amz-version-id").is_none());
        assert_body(&site.get("/docs/").await, StatusCode::OK, "docs");
        let a = site.get("/a.txt").await;
        assert_body(&a, StatusCode::OK, "hello");
        assert_eq!(a.header("etag"), HELLO_ETAG);
        assert_eq!(a.header("accept-ranges"), "bytes");
        assert_body(&site.get("/a%2Etxt").await, StatusCode::OK, "hello");
        let ignored = site
            .get("/a.txt?versionId=x&response-content-type=text/css")
            .await;
        assert_body(&ignored, StatusCode::OK, "hello");
        assert_eq!(ignored.header("content-type"), "text/plain");
        let head = site.with(Method::HEAD, "/a.txt", &[]).await;
        assert_body(&head, StatusCode::OK, "");
        assert_eq!(head.header("content-length"), "5");
        assert_eq!(head.header("etag"), HELLO_ETAG);
        let upper = site
            .req(
                Method::GET,
                Some("W.S3-Website.Localhost.:9001"),
                "/a.txt",
                &[],
            )
            .await;
        assert_body(&upper, StatusCode::OK, "hello");
    }

    #[tokio::test]
    async fn directory_without_slash_redirects() {
        let site = w().await;
        let docs = site.get("/docs").await;
        assert_body(
            &docs,
            StatusCode::FOUND,
            "<html>\n<head><title>302 Moved Temporarily</title></head>\n<body>\n<h1>302 Moved Temporarily</h1>\n<ul>\n<li>Code: Found</li>\n<li>Message: Resource Found</li>\n<li>RequestId: RID</li>\n<li>HostId: HID</li>\n</ul>\n<hr/>\n</body>\n</html>\n",
        );
        assert_eq!(docs.header("location"), "/docs/");
        assert_body(&site.get("/plain").await, StatusCode::OK, "plain");
        assert_page(&site.get("/nodir").await, &PageError::no_such_key("nodir"));
        site.put("w", "a b/index.html", b"spaced", None, None).await;
        let spaced = site.get("/a%20b").await;
        assert_eq!(spaced.status, StatusCode::FOUND);
        assert_eq!(spaced.header("location"), "/a%20b/");
        let head = site.with(Method::HEAD, "/docs", &[]).await;
        assert_body(&head, StatusCode::FOUND, "");
        assert_eq!(head.header("location"), "/docs/");
        for answer in [&docs, &head] {
            assert_eq!(answer.header(ERROR_CODE), "Found");
            assert_eq!(answer.header(ERROR_MESSAGE), "Resource Found");
        }
        assert_eq!(docs.header("content-type"), HTML);
        assert_eq!(docs.header("content-length"), docs.body.len().to_string());
        assert!(head.headers.get(CONTENT_TYPE).is_none());
        assert!(head.headers.get(CONTENT_LENGTH).is_none());
    }

    #[tokio::test]
    async fn directory_probe_needs_permission() {
        let site = w().await;
        site.policy("w", &[allow(&["s3:GetObject"], &["arn:aws:s3:::w/docs"])])
            .await;
        let docs = site.get("/docs").await;
        assert_page(&docs, &PageError::no_such_key("docs"));
        assert!(docs.headers.get("location").is_none());
        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        site.policy(
            "w",
            &[
                allow(
                    &["s3:GetObject", "s3:ListBucket"],
                    &["arn:aws:s3:::w", "arn:aws:s3:::w/*"],
                ),
                statement(
                    "Deny",
                    &["s3:GetObject"],
                    &["arn:aws:s3:::w/docs/index.html"],
                ),
            ],
        )
        .await;
        assert_page(&site.get("/docs").await, &PageError::no_such_key("docs"));
    }

    #[tokio::test]
    async fn website_reads_need_public_get_object() {
        let site = site().await;
        site.website("w", index_config()).await;
        site.put("w", "index.html", b"home", None, None).await;
        site.put("w", "a.txt", b"hello", None, None).await;
        site.put("w", "pub/x", b"x", None, None).await;
        let private = site.get("/").await;
        assert_page(&private, &PageError::access_denied());
        assert!(private.text().contains("<li>Code: AccessDenied</li>"));
        assert!(private.text().contains("<li>Message: Access Denied</li>"));
        assert!(!private.text().contains("Key:"));
        assert!(private.headers.get("x-amz-error-detail-key").is_none());

        site.policy("w", &[allow(&["s3:GetObject"], &["arn:aws:s3:::w/pub/*"])])
            .await;
        assert_body(&site.get("/pub/x").await, StatusCode::OK, "x");
        assert_page(&site.get("/a.txt").await, &PageError::access_denied());

        site.policy(
            "w",
            &[
                allow(&["s3:GetObject"], &["arn:aws:s3:::w/*"]),
                statement("Deny", &["s3:GetObject"], &["arn:aws:s3:::w/a.txt"]),
            ],
        )
        .await;
        assert_body(&site.get("/pub/x").await, StatusCode::OK, "x");
        assert_page(&site.get("/a.txt").await, &PageError::access_denied());
    }

    #[tokio::test]
    async fn source_ip_and_transport_conditions_apply() {
        let site = w().await;
        let conditioned = |condition: &str| {
            format!(
                r#"{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::w/*","Condition":{condition}}}"#
            )
        };
        site.policy(
            "w",
            &[conditioned(
                r#"{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#,
            )],
        )
        .await;
        assert_body(&site.get("/a.txt").await, StatusCode::OK, "hello");
        site.policy(
            "w",
            &[conditioned(
                r#"{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
            )],
        )
        .await;
        assert_page(&site.get("/a.txt").await, &PageError::access_denied());
        site.policy(
            "w",
            &[conditioned(r#"{"Bool":{"aws:SecureTransport":"true"}}"#)],
        )
        .await;
        assert_page(&site.get("/a.txt").await, &PageError::access_denied());
    }

    #[tokio::test]
    async fn restrict_public_buckets_closes_the_website() {
        let site = w().await;
        let bucket = site.bucket("w").await;
        site.store
            .set_public_access_block(
                &bucket,
                Some(PublicAccessBlock {
                    block_public_acls: false,
                    ignore_public_acls: false,
                    block_public_policy: false,
                    restrict_public_buckets: true,
                }),
            )
            .await
            .unwrap();
        assert_page(&site.get("/").await, &PageError::access_denied());
        assert_page(&site.get("/a.txt").await, &PageError::access_denied());
    }

    #[tokio::test]
    async fn missing_key_is_no_such_key_where_get_object_is_allowed() {
        let site = w().await;
        site.policy(
            "w",
            &[
                allow(&["s3:GetObject"], &["arn:aws:s3:::w/a.txt"]),
                allow(&["s3:ListBucket"], &["arn:aws:s3:::w"]),
            ],
        )
        .await;
        assert_page(&site.get("/missing").await, &PageError::access_denied());
        site.public("w", &["s3:GetObject"]).await;
        let missing = site.get("/missing").await;
        assert_page(&missing, &PageError::no_such_key("missing"));
        assert!(missing.text().contains("<li>Key: missing</li>"));
        let missing_head = site.with(Method::HEAD, "/missing", &[]).await;
        assert_head_page(&missing_head, &PageError::no_such_key("missing"));
        assert_eq!(missing_head.header(ERROR_DETAIL_KEY), "missing");
        assert_page(
            &site.get("/nodir/").await,
            &PageError::no_such_key("nodir/index.html"),
        );

        let bucket = site.bucket("w").await;
        site.store
            .set_bucket_versioning(&bucket, true)
            .await
            .unwrap();
        let bucket = site.bucket("w").await;
        site.store
            .delete_object(&bucket, "a.txt", &VersionSelector::Latest)
            .await
            .unwrap();
        assert_page(&site.get("/a.txt").await, &PageError::no_such_key("a.txt"));
    }

    #[tokio::test]
    async fn error_document_is_served_with_the_original_status() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                error_key: Some("err.html".to_owned()),
                ..index_config()
            },
        )
        .await;
        site.put("w", "err.html", b"custom", Some("text/x-custom"), None)
            .await;
        let without_list = site.get("/missing").await;
        assert_body(&without_list, StatusCode::NOT_FOUND, "custom");
        let head_code = async || {
            site.with(Method::HEAD, "/missing", &[])
                .await
                .header(ERROR_CODE)
                .to_owned()
        };
        assert_eq!(head_code().await, "NoSuchKey");
        site.policy(
            "w",
            &[allow(&["s3:GetObject"], &["arn:aws:s3:::w/err.html"])],
        )
        .await;
        let denied = site.get("/missing").await;
        assert_body(&denied, StatusCode::FORBIDDEN, "custom");
        assert_eq!(head_code().await, "AccessDenied");

        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        let missing = site.get("/missing").await;
        assert_body(&missing, StatusCode::NOT_FOUND, "custom");
        assert_eq!(missing.header("content-type"), "text/x-custom");
        assert_eq!(missing.header("content-length"), "6");
        for name in [ERROR_CODE, ERROR_MESSAGE, ERROR_DETAIL_KEY] {
            assert!(missing.headers.get(name).is_none(), "{name}");
        }
        let head = site.with(Method::HEAD, "/missing", &[]).await;
        assert_head_page(&head, &PageError::no_such_key("missing"));
        assert_eq!(head.header(ERROR_DETAIL_KEY), "missing");

        let failed = site
            .with(Method::GET, "/a.txt", &[("if-match", "\"other\"")])
            .await;
        assert_page(&failed, &PageError::precondition_failed());
    }

    #[tokio::test]
    async fn error_document_needs_permission_too() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                error_key: Some("err.html".to_owned()),
                ..index_config()
            },
        )
        .await;
        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        let missing = site.get("/missing").await;
        let expected = PageError::no_such_key("missing")
            .with_document_error(PageError::no_such_key("err.html"));
        assert_page(&missing, &expected);
        assert!(missing.text().contains(
            "</ul>\n<h3>An Error Occurred While Attempting to Retrieve a Custom Error Document</h3>\n<ul>\n<li>Code: NoSuchKey</li>\n<li>Message: The specified key does not exist.</li>\n<li>Key: err.html</li>\n</ul>\n<hr/>\n"
        ));

        site.put("w", "err.html", b"custom", None, None).await;
        site.policy(
            "w",
            &[
                allow(&["s3:GetObject"], &["arn:aws:s3:::w/pub/*"]),
                allow(&["s3:ListBucket"], &["arn:aws:s3:::w"]),
            ],
        )
        .await;
        site.put("w", "pub/index.html", b"p", None, None).await;
        assert_page(
            &site.get("/pub/missing").await,
            &PageError::no_such_key("pub/missing").with_document_error(PageError::access_denied()),
        );

        let bucket = site.bucket("w").await;
        site.store
            .delete_object(&bucket, "index.html", &VersionSelector::Latest)
            .await
            .unwrap();
        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        assert_body(&site.get("/").await, StatusCode::NOT_FOUND, "custom");
        site.store
            .delete_object(&bucket, "err.html", &VersionSelector::Latest)
            .await
            .unwrap();
        assert_page(
            &site.get("/").await,
            &PageError::no_such_key("index.html")
                .with_document_error(PageError::no_such_key("err.html")),
        );
    }

    #[tokio::test]
    async fn resolution_order() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                index_suffix: None,
                error_key: None,
                redirect_all: Some(RedirectAll {
                    host_name: "example.com".to_owned(),
                    protocol: None,
                }),
                rules: Vec::new(),
            },
        )
        .await;
        for path in ["/", "/a.txt", "/missing/x?y=1"] {
            let answer = site.get(path).await;
            assert_body(&answer, StatusCode::MOVED_PERMANENTLY, "");
            let path = path.split('?').next().unwrap();
            assert_eq!(
                answer.header("location"),
                format!("http://example.com{path}")
            );
        }

        site.put("w", "docs/r", b"r", None, Some("/object-target"))
            .await;
        site.website(
            "w",
            WebsiteConfig {
                rules: vec![rule(
                    Some("docs/"),
                    None,
                    RuleRedirect {
                        protocol: None,
                        host_name: None,
                        replace_key_prefix_with: Some("documents/".to_owned()),
                        replace_key_with: None,
                        http_redirect_code: None,
                    },
                )],
                ..index_config()
            },
        )
        .await;
        let host = format!("http://w.{DOMAIN}");
        let docs = site.get("/docs/index.html").await;
        assert_body(&docs, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(
            docs.header("location"),
            format!("{host}/documents/index.html")
        );
        let r = site.get("/docs/r").await;
        assert_eq!(r.header("location"), format!("{host}/documents/r"));

        site.put("w", "err.html", b"custom", None, None).await;
        site.website(
            "w",
            WebsiteConfig {
                error_key: Some("err.html".to_owned()),
                rules: vec![rule(None, Some(404), to_key("missing.html"))],
                ..index_config()
            },
        )
        .await;
        site.policy(
            "w",
            &[allow(&["s3:GetObject"], &["arn:aws:s3:::w/err.html"])],
        )
        .await;
        assert_body(&site.get("/nope").await, StatusCode::FORBIDDEN, "custom");
        site.public("w", &["s3:GetObject"]).await;
        let nope = site.get("/nope").await;
        assert_body(&nope, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(nope.header("location"), format!("{host}/missing.html"));

        site.website(
            "w",
            WebsiteConfig {
                rules: vec![rule(Some("index"), None, to_key("elsewhere"))],
                ..index_config()
            },
        )
        .await;
        assert_body(&site.get("/").await, StatusCode::OK, "home");
        assert_eq!(
            site.get("/index.html").await.status,
            StatusCode::MOVED_PERMANENTLY
        );
    }

    #[tokio::test]
    async fn redirect_all_reads_no_object() {
        let site = site().await;
        site.website(
            "w",
            WebsiteConfig {
                index_suffix: None,
                error_key: None,
                redirect_all: Some(RedirectAll {
                    host_name: "example.com".to_owned(),
                    protocol: None,
                }),
                rules: Vec::new(),
            },
        )
        .await;
        let answer = site.get("/never/stored").await;
        assert_eq!(answer.status, StatusCode::MOVED_PERMANENTLY);
        assert_eq!(answer.header("location"), "http://example.com/never/stored");
    }

    #[tokio::test]
    async fn object_redirects() {
        let site = w().await;
        site.put("w", "old", b"", None, Some("/new.html")).await;
        site.put("w", "abs", b"", None, Some("https://example.com/x"))
            .await;
        let old = site.get("/old").await;
        assert_body(&old, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(old.header("location"), "/new.html");
        assert_eq!(
            site.get("/abs").await.header("location"),
            "https://example.com/x"
        );
        let head = site.with(Method::HEAD, "/old", &[]).await;
        assert_body(&head, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(head.header("location"), "/new.html");
        let conditional = site
            .with(Method::GET, "/old", &[("if-match", "\"other\"")])
            .await;
        assert_eq!(conditional.status, StatusCode::MOVED_PERMANENTLY);

        site.website(
            "w",
            WebsiteConfig {
                error_key: Some("err.html".to_owned()),
                ..index_config()
            },
        )
        .await;
        site.put("w", "err.html", b"custom", None, Some("/sorry.html"))
            .await;
        let missing = site.get("/missing").await;
        assert_body(&missing, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(missing.header("location"), "/sorry.html");
    }

    #[tokio::test]
    async fn conditionals_and_ranges() {
        let site = w().await;
        let none_match = site
            .with(Method::GET, "/a.txt", &[("if-none-match", HELLO_ETAG)])
            .await;
        assert_body(&none_match, StatusCode::NOT_MODIFIED, "");
        assert_eq!(none_match.header("etag"), HELLO_ETAG);
        let future = site
            .with(
                Method::GET,
                "/a.txt",
                &[("if-modified-since", "Fri, 01 Jan 2100 00:00:00 GMT")],
            )
            .await;
        assert_body(&future, StatusCode::OK, "hello");
        let unparsed = site
            .with(Method::GET, "/a.txt", &[("if-modified-since", "tomorrow")])
            .await;
        assert_body(&unparsed, StatusCode::OK, "hello");
        let past = site
            .with(
                Method::GET,
                "/a.txt",
                &[("if-unmodified-since", "Thu, 01 Jan 1970 00:00:00 GMT")],
            )
            .await;
        assert_page(&past, &PageError::precondition_failed());
        let failed = site
            .with(Method::GET, "/a.txt", &[("if-match", "\"other\"")])
            .await;
        assert_page(&failed, &PageError::precondition_failed());

        let range = site
            .with(Method::GET, "/a.txt", &[("range", "bytes=1-3")])
            .await;
        assert_body(&range, StatusCode::PARTIAL_CONTENT, "ell");
        assert_eq!(range.header("content-range"), "bytes 1-3/5");
        assert_eq!(range.header("content-length"), "3");
        let unsatisfiable = site
            .with(Method::GET, "/a.txt", &[("range", "bytes=9-10")])
            .await;
        assert_page(&unsatisfiable, &PageError::invalid_range());
        assert!(
            unsatisfiable
                .text()
                .starts_with("<html>\n<head><title>416 Requested Range Not Satisfiable</title>")
        );
        let nonsense = site
            .with(Method::GET, "/a.txt", &[("range", "nonsense")])
            .await;
        assert_body(&nonsense, StatusCode::OK, "hello");
        let head = site
            .with(Method::HEAD, "/a.txt", &[("range", "bytes=1-3")])
            .await;
        assert_body(&head, StatusCode::PARTIAL_CONTENT, "");
        assert_eq!(head.header("content-length"), "3");
    }

    #[tokio::test]
    async fn methods() {
        let site = w().await;
        for method in [Method::POST, Method::PUT, Method::DELETE] {
            let answer = site.with(method.clone(), "/a.txt", &[]).await;
            assert_page(&answer, &PageError::method_not_allowed(&method));
            assert!(answer.text().contains("<li>Code: MethodNotAllowed</li>"));
            assert!(answer.text().contains(&format!(
                "<li>Method: {method}</li>\n<li>ResourceType: OBJECT</li>\n"
            )));
        }
        let nope = site
            .req(Method::POST, Some(&format!("nope.{DOMAIN}")), "/a.txt", &[])
            .await;
        assert_page(&nope, &PageError::method_not_allowed(&Method::POST));
        assert_page(
            &site.get("/-/health").await,
            &PageError::no_such_key("-/health"),
        );
        let head = site
            .req(Method::HEAD, Some(&format!("nope.{DOMAIN}")), "/", &[])
            .await;
        assert_head_page(&head, &PageError::no_such_bucket("nope"));
    }

    #[test]
    fn error_page_shape() {
        assert_eq!(
            error_page(&PageError::no_such_key("index.html"), "RID", "HID"),
            "<html>\n<head><title>404 Not Found</title></head>\n<body>\n<h1>404 Not Found</h1>\n<ul>\n<li>Code: NoSuchKey</li>\n<li>Message: The specified key does not exist.</li>\n<li>Key: index.html</li>\n<li>RequestId: RID</li>\n<li>HostId: HID</li>\n</ul>\n<hr/>\n</body>\n</html>\n"
        );
        let with_document = error_page(
            &PageError::no_such_key("index.html")
                .with_document_error(PageError::no_such_key("error.html")),
            "RID",
            "HID",
        );
        let (_, after) = with_document.split_once("</ul>\n").unwrap();
        assert_eq!(
            after,
            "<h3>An Error Occurred While Attempting to Retrieve a Custom Error Document</h3>\n<ul>\n<li>Code: NoSuchKey</li>\n<li>Message: The specified key does not exist.</li>\n<li>Key: error.html</li>\n</ul>\n<hr/>\n</body>\n</html>\n"
        );
        let method = error_page(&PageError::method_not_allowed(&Method::POST), "RID", "HID");
        assert!(method.starts_with(
            "<html>\n<head><title>405 Method Not Allowed</title></head>\n<body>\n<h1>405 Method Not Allowed</h1>\n"
        ));
        assert!(method.contains(
            "<li>Method: POST</li>\n<li>ResourceType: OBJECT</li>\n<li>RequestId: RID</li>\n"
        ));
        let bucket = error_page(&PageError::no_such_bucket("<b>"), "RID", "HID");
        assert!(bucket.contains("<li>BucketName: &lt;b&gt;</li>\n"));
    }

    #[tokio::test]
    async fn error_page_escapes_html() {
        let site = w().await;
        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        let hostile = site.get("/%3Cscript%3Ealert(1)%3C%2Fscript%3E").await;
        assert_eq!(hostile.status, StatusCode::NOT_FOUND);
        assert!(
            hostile
                .text()
                .contains("&lt;script&gt;alert(1)&lt;/script&gt;")
        );
        assert!(!hostile.text().contains("<script>"));
        let detail_key = async |path: &str| {
            site.with(Method::HEAD, path, &[])
                .await
                .header(ERROR_DETAIL_KEY)
                .to_owned()
        };
        assert_eq!(
            detail_key("/%3Cscript%3Ealert(1)%3C%2Fscript%3E").await,
            "<script>alert(1)</script>"
        );
        let quoted = site.get("/a%22b'c&d%0D%0Ae%C3%A9").await;
        assert!(
            quoted
                .text()
                .contains("<li>Key: a&quot;b&#39;c&amp;d\r\ne\u{e9}</li>")
        );
        assert_eq!(
            detail_key("/a%22b'c&d%0D%0Ae%C3%A9").await,
            "a\"b'c&d%0D%0Ae%C3%A9"
        );
        let percent = site.get("/100%25%2541").await;
        assert_page(&percent, &PageError::no_such_key("100%%41"));
        assert_eq!(detail_key("/100%25%2541").await, "100%25%2541");
        assert_eq!(html_escape("a&b<c>\"d'"), "a&amp;b&lt;c&gt;&quot;d&#39;");
        assert_page(&site.get("/%ff").await, &PageError::invalid_uri());
    }

    #[tokio::test]
    async fn long_keys_are_refused_before_routing() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                rules: vec![rule(Some(""), None, to_key("x"))],
                ..index_config()
            },
        )
        .await;
        let longest = format!("/{}", "k".repeat(MAX_KEY_LEN));
        assert_eq!(
            site.get(&longest).await.status,
            StatusCode::MOVED_PERMANENTLY
        );
        let too_long = format!("/{}", "%41".repeat(MAX_KEY_LEN + 1));
        assert_page(&site.get(&too_long).await, &PageError::key_too_long());
        let encoded_longest = format!("/{}", "%41".repeat(MAX_KEY_LEN));
        assert_eq!(
            site.get(&encoded_longest).await.status,
            StatusCode::MOVED_PERMANENTLY
        );
        let raw_too_long = format!("/{}", "a".repeat(MAX_KEY_LEN + 1));
        assert_page(&site.get(&raw_too_long).await, &PageError::key_too_long());
    }

    #[tokio::test]
    async fn explicit_deny_matches_the_peer_address() {
        let site = w().await;
        let deny_from = |cidr: &str| {
            format!(
                r#"{{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::w/*","Condition":{{"IpAddress":{{"aws:SourceIp":"{cidr}"}}}}}}"#
            )
        };
        let allow_all = allow(&["s3:GetObject"], &["arn:aws:s3:::w/*"]);
        site.policy("w", &[allow_all.clone(), deny_from("203.0.113.7/32")])
            .await;
        assert_page(&site.get("/a.txt").await, &PageError::access_denied());
        assert_page(&site.get("/").await, &PageError::access_denied());
        site.policy("w", &[allow_all, deny_from("10.0.0.0/8")])
            .await;
        assert_body(&site.get("/a.txt").await, StatusCode::OK, "hello");
    }

    #[tokio::test]
    async fn two_host_headers_are_a_bad_request() {
        let site = w().await;
        let host = format!("w.{DOMAIN}");
        let answer = site
            .req(Method::GET, Some(&host), "/a.txt", &[("host", &host)])
            .await;
        assert_page(&answer, &PageError::invalid_uri());
    }

    #[tokio::test]
    async fn secure_requests_redirect_to_https() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                rules: vec![rule(Some("old/"), None, to_key("new.html"))],
                ..index_config()
            },
        )
        .await;
        let secure = PeerInfo {
            secure: true,
            ..peer()
        };
        let host = format!("w.{DOMAIN}");
        let answer = site
            .req_from(secure, Method::GET, Some(&host), "/old/x", &[])
            .await;
        assert_body(&answer, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(
            answer.header("location"),
            format!("https://{host}/new.html")
        );
        let plain = site.get("/old/x").await;
        assert_eq!(plain.header("location"), format!("http://{host}/new.html"));
    }

    #[tokio::test]
    async fn routing_rule_on_access_denied() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                rules: vec![rule(None, Some(403), to_key("denied.html"))],
                ..index_config()
            },
        )
        .await;
        site.policy("w", &[allow(&["s3:GetObject"], &["arn:aws:s3:::w/a.txt"])])
            .await;
        let missing = site.get("/missing").await;
        assert_body(&missing, StatusCode::MOVED_PERMANENTLY, "");
        assert_eq!(
            missing.header("location"),
            format!("http://w.{DOMAIN}/denied.html")
        );
        assert_body(&site.get("/a.txt").await, StatusCode::OK, "hello");
        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        assert_page(
            &site.get("/missing").await,
            &PageError::no_such_key("missing"),
        );
    }

    #[tokio::test]
    async fn latest_delete_marker_is_absent_everywhere() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                error_key: Some("err.html".to_owned()),
                ..index_config()
            },
        )
        .await;
        site.put("w", "err.html", b"custom", None, None).await;
        site.public("w", &["s3:GetObject", "s3:ListBucket"]).await;
        let bucket = site.bucket("w").await;
        site.store
            .set_bucket_versioning(&bucket, true)
            .await
            .unwrap();
        let bucket = site.bucket("w").await;
        for key in ["a.txt", "docs/index.html"] {
            site.store
                .delete_object(&bucket, key, &VersionSelector::Latest)
                .await
                .unwrap();
        }
        assert_body(&site.get("/a.txt").await, StatusCode::NOT_FOUND, "custom");
        let head = site.with(Method::HEAD, "/a.txt", &[]).await;
        assert_body(&head, StatusCode::NOT_FOUND, "");
        assert_eq!(head.header("x-amz-error-code"), "NoSuchKey");
        let docs = site.get("/docs").await;
        assert_body(&docs, StatusCode::NOT_FOUND, "custom");
        assert!(docs.headers.get(ERROR_DETAIL_KEY).is_none());
        assert!(docs.headers.get("location").is_none());
        let docs_head = site.with(Method::HEAD, "/docs", &[]).await;
        assert_eq!(docs_head.header(ERROR_DETAIL_KEY), "docs");

        site.store
            .delete_object(&bucket, "err.html", &VersionSelector::Latest)
            .await
            .unwrap();
        assert_page(
            &site.get("/a.txt").await,
            &PageError::no_such_key("a.txt")
                .with_document_error(PageError::no_such_key("err.html")),
        );
    }

    #[tokio::test]
    async fn error_document_missing_shows_only_where_get_object_is_allowed() {
        let site = w().await;
        site.website(
            "w",
            WebsiteConfig {
                error_key: Some("err.html".to_owned()),
                ..index_config()
            },
        )
        .await;
        site.put("w", "err.html", b"custom", None, None).await;
        site.policy(
            "w",
            &[
                allow(&["s3:GetObject"], &["arn:aws:s3:::w/*"]),
                statement("Deny", &["s3:GetObject"], &["arn:aws:s3:::w/err.html"]),
            ],
        )
        .await;
        let denied = site.get("/missing").await;
        let bucket = site.bucket("w").await;
        site.store
            .delete_object(&bucket, "err.html", &VersionSelector::Latest)
            .await
            .unwrap();
        site.public("w", &["s3:GetObject"]).await;
        let missing = site.get("/missing").await;
        assert_page(
            &denied,
            &PageError::no_such_key("missing").with_document_error(PageError::access_denied()),
        );
        assert_page(
            &missing,
            &PageError::no_such_key("missing")
                .with_document_error(PageError::no_such_key("err.html")),
        );
    }

    #[tokio::test]
    async fn denied_key_does_not_probe_a_public_index() {
        let site = w().await;
        site.policy(
            "w",
            &[allow(
                &["s3:GetObject"],
                &["arn:aws:s3:::w/docs/index.html"],
            )],
        )
        .await;
        assert_body(&site.get("/docs/").await, StatusCode::OK, "docs");
        let docs = site.get("/docs").await;
        assert_page(&docs, &PageError::access_denied());
        assert!(docs.headers.get("location").is_none());
    }

    #[tokio::test]
    async fn not_modified_maps_stored_headers_like_200() {
        let site = w().await;
        let bucket = site.bucket("w").await;
        let mut writer = site.store.begin_blob().await.unwrap();
        writer.write(b"hello").await.unwrap();
        let blob = writer.finish().await.unwrap();
        let meta = ObjectMeta {
            headers: [("cache-control".to_owned(), "max-age=1,\tpublic".to_owned())].into(),
            ..Default::default()
        };
        site.store
            .put_object(&bucket, "t.txt", blob, meta)
            .await
            .unwrap();
        let ok = site.get("/t.txt").await;
        let not_modified = site
            .with(Method::GET, "/t.txt", &[("if-none-match", HELLO_ETAG)])
            .await;
        assert_body(&not_modified, StatusCode::NOT_MODIFIED, "");
        for resp in [&ok, &not_modified] {
            assert_eq!(resp.header("cache-control"), "max-age=1, public");
        }
    }

    #[tokio::test]
    async fn head_conditionals() {
        let site = w().await;
        let not_modified = site
            .with(Method::HEAD, "/a.txt", &[("if-none-match", HELLO_ETAG)])
            .await;
        assert_body(&not_modified, StatusCode::NOT_MODIFIED, "");
        assert_eq!(not_modified.header("etag"), HELLO_ETAG);
        let failed = site
            .with(Method::HEAD, "/a.txt", &[("if-match", "\"other\"")])
            .await;
        assert_head_page(&failed, &PageError::precondition_failed());
    }

    #[tokio::test]
    async fn store_error_is_internal_error() {
        let site = w().await;
        rusqlite::Connection::open(site._dir.path().join("meta.sqlite"))
            .unwrap()
            .execute("UPDATE buckets SET website = X'00' WHERE name = 'w'", [])
            .unwrap();
        let bucket = site.bucket("w").await;
        assert!(site.store.bucket_website(&bucket).await.is_err());
        assert_page(&site.get("/a.txt").await, &PageError::internal_error());
        let head = site.with(Method::HEAD, "/a.txt", &[]).await;
        assert_body(&head, StatusCode::INTERNAL_SERVER_ERROR, "");
        assert_eq!(head.header("x-amz-error-code"), "InternalError");
    }
}
