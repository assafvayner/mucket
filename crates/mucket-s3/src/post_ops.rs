//! POST Object: browser form uploads ("POST design" of the Plan 5 design). s3s never sees a form:
//! the HTTP layer hands every POST with a multipart (or opaque) `Content-Type` to [`PostService`].

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll, ready};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use http::header::{CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, HOST, LOCATION};
use http::request::Parts;
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use mucket_iam::{Auth, Identities, PeerInfo};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use s3s::auth::{Credentials, S3Auth as _};
use s3s::dto::{
    ChecksumAlgorithm, ObjectCannedACL, PutObjectInput, PutObjectOutput, ServerSideEncryption,
    StorageClass, StreamingBlob, Tagging,
};
use s3s::path::S3Path;
use s3s::xml::Deserialize as _;
use s3s::{Body, S3Error, S3Request, S3Result, s3_error};
use s3s_sigv4::{AmzDate, CredentialV4, calculate_signature};
use subtle::ConstantTimeEq as _;

use crate::addressing::RequestTarget;
use crate::checksum::requested_algorithm;
use crate::http_error::{escape_into, s3_error_response_with};
use crate::object_headers::is_header_text;
use crate::post_form::{
    BodyError, FieldClass, FormError, PostForm, boundary, classify_field, read_form,
};
use crate::post_policy::{SizeRange, check_policy};
use crate::{Access, MucketS3, object_ops, tagging};

pub(crate) const MAX_POST_OBJECT_SIZE: u64 = 5 * 1024 * 1024 * 1024;
pub const POST_FORM_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const SIZE_TOO_LARGE: u8 = 1;
pub(crate) const SIZE_TOO_SMALL: u8 = 2;
const ALGORITHM: &str = "AWS4-HMAC-SHA256";
/// Any of these makes a form signed; all but the token are then required.
/// The fields that make a form signed; a session token alone does not.
const SIGNING_FIELDS: [&str; 5] = [
    "policy",
    "x-amz-algorithm",
    "x-amz-credential",
    "x-amz-date",
    "x-amz-signature",
];
const MAX_REDIRECT_LEN: usize = 2048;
/// Fields stored as object headers or read as request headers whose value must be header text.
const STORED_TEXT_FIELDS: [&str; 11] = [
    "content-type",
    "cache-control",
    "content-disposition",
    "content-encoding",
    "content-language",
    "expires",
    "content-md5",
    "x-amz-storage-class",
    "x-amz-website-redirect-location",
    "x-amz-server-side-encryption",
    "acl",
];
const SECURITY_TOKEN: &str = "x-amz-security-token";
/// Query parameters of presigned (query-string) authentication, compared ASCII-case-insensitively.
const QUERY_AUTH_PARAMS: [&str; 5] = [
    "x-amz-algorithm",
    "x-amz-credential",
    "x-amz-signature",
    "awsaccesskeyid",
    "signature",
];
/// Every byte except the unreserved characters.
const QUERY_VALUE: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');
const CHECKSUM_FIELDS: [&str; 5] = [
    "x-amz-checksum-crc32",
    "x-amz-checksum-crc32c",
    "x-amz-checksum-crc64nvme",
    "x-amz-checksum-sha1",
    "x-amz-checksum-sha256",
];

/// An error answer, with the elements S3 adds after `Message` to some POST refusals.
struct Refusal {
    error: S3Error,
    detail: Vec<(&'static str, String)>,
}

impl From<S3Error> for Refusal {
    fn from(error: S3Error) -> Self {
        Self {
            error,
            detail: Vec::new(),
        }
    }
}

pub struct PostService {
    s3: MucketS3,
    access: Access,
    identities: Arc<Identities>,
    form_timeout: Duration,
}

impl PostService {
    pub fn new(s3: MucketS3, access: Access, identities: Arc<Identities>) -> Self {
        Self {
            s3,
            access,
            identities,
            form_timeout: POST_FORM_TIMEOUT,
        }
    }

    #[doc(hidden)]
    pub fn set_form_timeout(&mut self, timeout: Duration) {
        self.form_timeout = timeout;
    }

    /// Answers one POST whose `Content-Type` the HTTP layer took for a form; the bucket URL comes
    /// as a [`RequestTarget`] in the extensions, next to the connection's [`PeerInfo`]. Errors
    /// close the connection: the body may be left unread.
    pub async fn call(&self, parts: Parts, body: Body) -> http::Response<Body> {
        match self.post(parts, body).await {
            Ok(resp) => resp,
            Err(Refusal { error, detail }) => {
                let detail: Vec<(&str, &str)> = detail
                    .iter()
                    .map(|(name, value)| (*name, value.as_str()))
                    .collect();
                let mut resp = s3_error_response_with(&error, &detail);
                resp.headers_mut()
                    .insert(CONNECTION, HeaderValue::from_static("close"));
                resp
            }
        }
    }

    async fn post(&self, mut parts: Parts, body: Body) -> Result<http::Response<Body>, Refusal> {
        let Some(target) = parts
            .extensions
            .get::<RequestTarget>()
            .filter(|t| t.key.is_none())
            .cloned()
        else {
            return Err(s3_error!(
                MethodNotAllowed,
                "The specified method is not allowed against this resource."
            )
            .into());
        };
        if !s3s::path::check_bucket_name(&target.bucket) {
            return Err(s3_error!(InvalidBucketName).into());
        }
        check_no_request_auth(&parts.headers, &parts.uri)?;
        let boundary = boundary(&parts.headers).map_err(FormError::into_s3)?;
        if !parts.headers.contains_key(CONTENT_LENGTH) {
            return Err(s3_error!(
                MissingContentLength,
                "You must provide the Content-Length HTTP header."
            )
            .into());
        }
        let mut form = tokio::time::timeout(self.form_timeout, read_form(body, &boundary))
            .await
            .map_err(|_| {
                s3_error!(
                    RequestTimeout,
                    "Your socket connection to the server was not read from or written to within the timeout period."
                )
            })?
            .map_err(FormError::into_s3)?;
        if let Some((name, _)) = form
            .fields
            .iter()
            .find(|(name, value)| classify_field(name, value) == FieldClass::Unsupported)
        {
            return Err(
                s3_error!(NotImplemented, "POST form field {name} is not supported").into(),
            );
        }
        if form.key_parts > 1 {
            return Err(Refusal {
                error: s3_error!(
                    InvalidArgument,
                    "POST only supports one key parameter per request."
                ),
                detail: vec![
                    ("ArgumentName", "key".to_owned()),
                    ("ArgumentValue", form.key_parts.to_string()),
                ],
            });
        }
        form.expand_filename();
        let key = match form.get("key") {
            Some(key) if !key.is_empty() => key.to_owned(),
            _ => return Err(missing_field("key").into()),
        };
        let uri = path_only(&parts.uri)?;
        let credentials = self.authenticate(&form, &uri).await?;
        // `$bucket` in the policy is the request's bucket, and the policy is checked before a
        // bucket field naming another bucket (observed).
        let range = match (&credentials, form.get("policy")) {
            (Some(_), Some(policy)) => {
                check_policy(policy, &form.fields, &target.bucket, SystemTime::now())?
            }
            _ => None,
        };
        if form.get("bucket").is_some_and(|b| b != target.bucket) {
            return Err(invalid_field("bucket").into());
        }
        sanitize_content_type(&mut form.fields);
        check_stored_fields(&form.fields)?;
        let tagging = form.get("tagging").map(form_tagging).transpose()?;
        let algorithm = checksum_algorithm_field(&form.fields)?.map(str::to_owned);
        let view = header_view(
            &parts.headers,
            &form,
            tagging.as_deref(),
            algorithm.as_deref(),
        )?;
        self.access
            .decide(
                "PostObject",
                &S3Path::object(&target.bucket, &key),
                credentials.as_ref(),
                &uri,
                &view,
                &mut parts.extensions,
            )
            .await?;

        let PostForm { fields, file, .. } = form;
        let (guard, verdict) = SizeGuard::new(file, file_range(range, MAX_POST_OBJECT_SIZE));
        let input = put_input(
            &fields,
            &target.bucket,
            &key,
            tagging,
            algorithm,
            StreamingBlob::wrap(guard),
        );
        let secure = parts
            .extensions
            .get::<PeerInfo>()
            .is_some_and(|peer| peer.secure);
        let req = S3Request {
            input,
            method: Method::POST,
            uri,
            headers: view,
            extensions: parts.extensions,
            credentials,
            region: None,
            service: None,
            trailing_headers: None,
        };
        let written = object_ops::put_object(&self.s3, req).await;
        match verdict.load(Ordering::Acquire) {
            SIZE_TOO_LARGE => {
                return Err(s3_error!(
                    EntityTooLarge,
                    "Your proposed upload exceeds the maximum allowed object size."
                )
                .into());
            }
            SIZE_TOO_SMALL => {
                return Err(s3_error!(
                    EntityTooSmall,
                    "Your proposed upload is smaller than the minimum allowed object size."
                )
                .into());
            }
            _ => {}
        }
        let output = written?.output;
        let location = object_location(&parts.headers, secure, &target, &key);
        Ok(success(&fields, &target.bucket, &key, location, &output))
    }

    /// The caller of a signed form, `None` for an anonymous one. The signature covers the policy
    /// field exactly as sent; the session token (`x-amz-security-token` field, never the query) is
    /// checked here, as on the header path, before any policy condition.
    async fn authenticate(
        &self,
        form: &PostForm,
        uri: &Uri,
    ) -> Result<Option<Credentials>, Refusal> {
        if !SIGNING_FIELDS.iter().any(|name| form.get(name).is_some()) {
            return Ok(None);
        }
        let field = |name: &'static str| form.get(name).ok_or_else(|| missing_field(name));
        let policy = field("policy")?;
        let algorithm = field("x-amz-algorithm")?;
        let credential = field("x-amz-credential")?;
        let date = field("x-amz-date")?;
        let signature = field("x-amz-signature")?;
        if algorithm != ALGORITHM {
            return Err(invalid_field("x-amz-algorithm").into());
        }
        let credential_field = credential;
        let credential = CredentialV4::parse(credential)
            .ok()
            .filter(|c| c.aws_service == "s3")
            .ok_or_else(|| invalid_field("x-amz-credential"))?;
        let amz_date = AmzDate::parse(date).map_err(|_| invalid_field("x-amz-date"))?;
        if credential.aws_region != self.s3.region {
            return Err(Refusal {
                error: s3_error!(
                    InvalidArgument,
                    "the region '{}' is wrong; expecting '{}'",
                    credential.aws_region,
                    self.s3.region
                ),
                detail: vec![
                    ("ArgumentName", "X-Amz-Credential".to_owned()),
                    ("ArgumentValue", credential_field.to_owned()),
                    ("Region", self.s3.region.clone()),
                ],
            });
        }
        if credential.date != amz_date.fmt_date().as_str() {
            return Err(s3_error!(SignatureDoesNotMatch).into());
        }
        let secret = Auth(self.identities.clone())
            .get_secret_key(credential.access_key_id)
            .await?;
        let expected =
            calculate_signature(policy, secret.expose(), &amz_date, &self.s3.region, "s3");
        if !bool::from(expected.as_bytes().ct_eq(signature.as_bytes())) {
            return Err(s3_error!(SignatureDoesNotMatch).into());
        }
        let credentials = Credentials {
            access_key: credential.access_key_id.to_owned(),
            secret_key: secret,
        };
        let mut token = HeaderMap::new();
        if let Some(value) = form.get(SECURITY_TOKEN) {
            token.insert(SECURITY_TOKEN, field_header(SECURITY_TOKEN, value)?);
        }
        self.identities
            .caller(
                Some(&credentials),
                &token,
                &path_only(uri)?,
                SystemTime::now(),
            )
            .await?;
        Ok(Some(credentials))
    }
}

/// A form authenticates itself; an `Authorization` header (`InvalidRequest`, observed) or
/// query-string authentication (`InvalidArgument`, unverified) on it would be a second
/// credential. `X-Amz-Security-Token` alone is not query authentication (the query does not apply
/// to a form). Decided from the request head, before any of the body is read.
fn check_no_request_auth(headers: &HeaderMap, uri: &Uri) -> S3Result<()> {
    let query_auth = uri.query().is_some_and(|query| {
        query.split('&').any(|pair| {
            let name = pair.split_once('=').map_or(pair, |(name, _)| name);
            let name = percent_encoding::percent_decode_str(name).decode_utf8_lossy();
            QUERY_AUTH_PARAMS
                .iter()
                .any(|param| name.eq_ignore_ascii_case(param))
        })
    });
    let message = "Only one auth mechanism allowed; a POST form is authenticated by its policy fields, not by an Authorization header or query-string authentication";
    if headers.contains_key(http::header::AUTHORIZATION) {
        return Err(s3_error!(InvalidRequest, "{message}"));
    }
    if query_auth {
        return Err(s3_error!(InvalidArgument, "{message}"));
    }
    Ok(())
}

/// The request URI without its query: nothing in the query applies to a form.
fn path_only(uri: &Uri) -> S3Result<Uri> {
    Uri::builder()
        .path_and_query(uri.path())
        .build()
        .map_err(|_| s3_error!(InvalidURI))
}

fn missing_field(name: &str) -> S3Error {
    s3_error!(
        InvalidArgument,
        "Bucket POST must contain a field named '{name}'.  If it is specified, please check the order of the fields."
    )
}

fn invalid_field(name: &str) -> S3Error {
    s3_error!(InvalidArgument, "Invalid value for POST form field {name}")
}

fn field_header(name: &str, value: &str) -> S3Result<HeaderValue> {
    HeaderValue::from_str(value).map_err(|_| invalid_field(name))
}

/// The `tagging` field's `<Tagging>` document as an `x-amz-tagging` value.
fn form_tagging(xml: &str) -> S3Result<String> {
    let mut d = s3s::xml::Deserializer::new(xml.as_bytes());
    let parsed = Tagging::deserialize(&mut d)
        .and_then(|t| d.expect_eof().map(|()| t))
        .map_err(|_| s3_error!(MalformedXML))?;
    let pairs = tagging::pairs(parsed.tag_set)?;
    serde_urlencoded::to_string(pairs).map_err(|_| s3_error!(MalformedXML))
}

/// The `x-amz-checksum-algorithm` field when it selects the checksum: only on a form without a
/// checksum value field. With one, the value field's algorithm is the one computed, verified,
/// stored and returned, whatever algorithm the field names (AWS accepts SHA256 with a CRC32
/// value); the name must still be an algorithm.
fn checksum_algorithm_field(fields: &[(String, String)]) -> S3Result<Option<&str>> {
    let Some((_, algorithm)) = fields
        .iter()
        .find(|(name, _)| name == "x-amz-checksum-algorithm")
    else {
        return Ok(None);
    };
    if fields
        .iter()
        .any(|(name, _)| CHECKSUM_FIELDS.contains(&name.as_str()))
    {
        requested_algorithm(algorithm)?;
        return Ok(None);
    }
    Ok(Some(algorithm))
}

/// The headers authorization and put_object read: `host` and `content-type` from the request, the
/// rest from the form. Nothing else of the request applies, `x-amz-expected-bucket-owner`
/// included.
fn header_view(
    headers: &HeaderMap,
    form: &PostForm,
    tagging: Option<&str>,
    checksum_algorithm: Option<&str>,
) -> S3Result<HeaderMap> {
    let mut view = HeaderMap::new();
    for name in [HOST, CONTENT_TYPE] {
        for value in headers.get_all(&name) {
            view.append(name.clone(), value.clone());
        }
    }
    for field in [SECURITY_TOKEN, "x-amz-storage-class"] {
        if let Some(value) = form.get(field) {
            view.insert(field, field_header(field, value)?);
        }
    }
    if let Some(algorithm) = checksum_algorithm {
        view.insert(
            "x-amz-sdk-checksum-algorithm",
            field_header("x-amz-checksum-algorithm", algorithm)?,
        );
    }
    if let Some(tagging) = tagging {
        view.insert("x-amz-tagging", field_header("tagging", tagging)?);
    }
    Ok(view)
}

/// The size range the file must fall in: the policy's `content-length-range`, capped at `limit`.
fn file_range(policy: Option<SizeRange>, limit: u64) -> SizeRange {
    let range = policy.unwrap_or(SizeRange { min: 0, max: limit });
    SizeRange {
        min: range.min,
        max: range.max.min(limit),
    }
}

/// S3 stores a Content-Type field with each CR and each LF replaced by a space (observed:
/// `text/plain\r\nx: y` is stored as `text/plain  x: y`); every other control byte is still
/// refused by `check_stored_fields`. Applied after the policy check, which sees the field as sent
/// (unverified: AWS's order is unobserved).
fn sanitize_content_type(fields: &mut [(String, String)]) {
    for (name, value) in fields {
        if name == "content-type" && value.contains(['\r', '\n']) {
            *value = value.replace(['\r', '\n'], " ");
        }
    }
}

/// Fields stored as object headers must be renderable as response headers, as a request header
/// carrying them would have had to be: system headers visible ASCII (space and tab allowed),
/// `x-amz-meta-<name>` a header name with a non-empty `<name>` and a value that is a header value
/// (non-ASCII is RFC 2047-encoded on the way out). The value is never echoed. A Content-MD5 or
/// checksum value that is not header text gets S3's answer for an invalid one (observed); every
/// other field 400 InvalidArgument, where S3 accepts some of them (deviation
/// post-unrenderable-fields).
fn check_stored_fields(fields: &[(String, String)]) -> S3Result<()> {
    for (name, value) in fields {
        let ok = if let Some(meta) = name.strip_prefix("x-amz-meta-") {
            !meta.is_empty()
                && HeaderName::from_bytes(name.as_bytes()).is_ok()
                && HeaderValue::from_str(value).is_ok()
        } else if STORED_TEXT_FIELDS.contains(&name.as_str()) || name.starts_with("x-amz-checksum-")
        {
            is_header_text(value)
        } else {
            true
        };
        if ok {
            continue;
        }
        if name == "content-md5" {
            return Err(s3_error!(
                InvalidDigest,
                "The Content-MD5 you specified was invalid."
            ));
        }
        if CHECKSUM_FIELDS.contains(&name.as_str()) {
            return Err(s3_error!(
                InvalidRequest,
                "Value for {name} header is invalid."
            ));
        }
        return Err(invalid_field(name));
    }
    Ok(())
}

fn put_input(
    fields: &[(String, String)],
    bucket: &str,
    key: &str,
    tagging: Option<String>,
    checksum_algorithm: Option<String>,
    body: StreamingBlob,
) -> PutObjectInput {
    let get = |name: &str| {
        fields
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    };
    let metadata: HashMap<String, String> = fields
        .iter()
        .filter_map(|(name, value)| {
            name.strip_prefix("x-amz-meta-")
                .map(|meta| (meta.to_owned(), value.clone()))
        })
        .collect();
    let [crc32, crc32c, crc64nvme, sha1, sha256] = CHECKSUM_FIELDS.map(get);
    PutObjectInput {
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        body: Some(body),
        content_type: get("content-type"),
        cache_control: get("cache-control"),
        content_disposition: get("content-disposition"),
        content_encoding: get("content-encoding"),
        content_language: get("content-language"),
        expires: get("expires"),
        content_md5: get("content-md5"),
        metadata: (!metadata.is_empty()).then_some(metadata),
        storage_class: get("x-amz-storage-class").map(StorageClass::from),
        website_redirect_location: get("x-amz-website-redirect-location"),
        server_side_encryption: get("x-amz-server-side-encryption").map(ServerSideEncryption::from),
        acl: get("acl").map(ObjectCannedACL::from),
        tagging,
        checksum_algorithm: checksum_algorithm.map(ChecksumAlgorithm::from),
        checksum_crc32: crc32,
        checksum_crc32c: crc32c,
        checksum_crc64nvme: crc64nvme,
        checksum_sha1: sha1,
        checksum_sha256: sha256,
        ..Default::default()
    }
}

/// `<scheme>://<Host>/<bucket>/<key>` (virtual host: without `/<bucket>`); a path when the request
/// has no usable `Host`. The key is percent-encoded, `/` included (observed).
fn object_location(headers: &HeaderMap, secure: bool, target: &RequestTarget, key: &str) -> String {
    let key = utf8_percent_encode(key, QUERY_VALUE);
    let path = if target.virtual_host {
        format!("/{key}")
    } else {
        format!("/{}/{key}", target.bucket)
    };
    let mut hosts = headers.get_all(HOST).iter();
    match (hosts.next().and_then(|h| h.to_str().ok()), hosts.next()) {
        (Some(host), None) if !host.is_empty() && host.bytes().all(|b| b.is_ascii_graphic()) => {
            let scheme = if secure { "https" } else { "http" };
            format!("{scheme}://{host}{path}")
        }
        _ => path,
    }
}

fn success(
    fields: &[(String, String)],
    bucket: &str,
    key: &str,
    location: String,
    output: &PutObjectOutput,
) -> http::Response<Body> {
    let get = |name: &str| {
        fields
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    };
    let etag = output.e_tag.as_ref().and_then(|e| e.to_http_header().ok());
    let etag_text = etag
        .as_ref()
        .and_then(|e| e.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let redirect = get("success_action_redirect")
        .or_else(|| get("redirect"))
        .and_then(|url| success_redirect(url, bucket, key, &etag_text));
    let (status, body, location) = match (redirect, get("success_action_status")) {
        (Some(url), _) => (StatusCode::SEE_OTHER, None, url),
        (None, Some("200")) => (StatusCode::OK, None, location),
        (None, Some("201")) => (
            StatusCode::CREATED,
            Some(post_response_xml(&location, bucket, key, &etag_text)),
            location,
        ),
        (None, _) => (StatusCode::NO_CONTENT, None, location),
    };
    let mut resp = http::Response::new(Body::empty());
    *resp.status_mut() = status;
    let headers = resp.headers_mut();
    if let Some(etag) = etag {
        headers.insert(http::header::ETAG, etag);
    }
    if let Ok(location) = HeaderValue::try_from(location) {
        headers.insert(LOCATION, location);
    }
    let mut put = |name: &'static str, value: Option<&str>| {
        if let Some(value) = value.and_then(|v| HeaderValue::from_str(v).ok()) {
            headers.insert(name, value);
        }
    };
    // A POST null version omits x-amz-version-id, as PutObject does and unlike CopyObject
    // (observed after Enabled -> Suspended).
    put(
        "x-amz-version-id",
        output.version_id.as_deref().filter(|id| *id != "null"),
    );
    put(
        "x-amz-server-side-encryption",
        output.server_side_encryption.as_ref().map(|s| s.as_str()),
    );
    put("x-amz-checksum-crc32", output.checksum_crc32.as_deref());
    put("x-amz-checksum-crc32c", output.checksum_crc32c.as_deref());
    put(
        "x-amz-checksum-crc64nvme",
        output.checksum_crc64nvme.as_deref(),
    );
    put("x-amz-checksum-sha1", output.checksum_sha1.as_deref());
    put("x-amz-checksum-sha256", output.checksum_sha256.as_deref());
    put(
        "x-amz-checksum-type",
        output.checksum_type.as_ref().map(|t| t.as_str()),
    );
    match body {
        Some(xml) => {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
            headers.insert(CONTENT_LENGTH, HeaderValue::from(xml.len()));
            *resp.body_mut() = Body::from(xml);
        }
        None => {
            headers.insert(CONTENT_LENGTH, HeaderValue::from(0));
        }
    }
    resp
}

/// The `303` target of `success_action_redirect`: `url` (an absolute `http`/`https` URL of at
/// most 2,048 visible ASCII characters) with `bucket`, `key` and `etag` appended to its query.
/// `None`: S3 "acts as if the field is not present", except that `redirect`, read only when
/// `success_action_redirect` is absent, is not tried in its place (observed).
pub(crate) fn success_redirect(url: &str, bucket: &str, key: &str, etag: &str) -> Option<String> {
    if url.len() > MAX_REDIRECT_LEN || !url.bytes().all(|b| b.is_ascii_graphic()) {
        return None;
    }
    let (base, fragment) = match url.split_once('#') {
        Some((base, fragment)) => (base, Some(fragment)),
        None => (url, None),
    };
    let uri: Uri = base.parse().ok()?;
    let http = uri
        .scheme_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("http") || s.eq_ignore_ascii_case("https"));
    if !http || uri.host().is_none_or(str::is_empty) {
        return None;
    }
    let separator = match base.find('?') {
        None => "?",
        Some(_) if base.ends_with(['?', '&']) => "",
        Some(_) => "&",
    };
    let encode = |value: &str| utf8_percent_encode(value, QUERY_VALUE).to_string();
    let mut out = format!(
        "{base}{separator}bucket={}&key={}&etag={}",
        encode(bucket),
        encode(key),
        encode(etag)
    );
    if let Some(fragment) = fragment {
        out.push('#');
        out.push_str(fragment);
    }
    Some(out)
}

/// The `201` body.
pub(crate) fn post_response_xml(location: &str, bucket: &str, key: &str, etag: &str) -> String {
    let mut xml = String::from(r#"<?xml version="1.0" encoding="UTF-8"?><PostResponse>"#);
    for (name, value) in [
        ("Location", location),
        ("Bucket", bucket),
        ("Key", key),
        ("ETag", etag),
    ] {
        xml.push('<');
        xml.push_str(name);
        xml.push('>');
        escape_into(&mut xml, value);
        xml.push_str("</");
        xml.push_str(name);
        xml.push('>');
    }
    xml.push_str("</PostResponse>");
    xml
}

/// Why a guarded file stream failed.
#[derive(Debug)]
pub(crate) enum FileError {
    TooLarge,
    TooSmall,
    Body(BodyError),
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileError::TooLarge => f.write_str("file larger than the allowed maximum"),
            FileError::TooSmall => f.write_str("file smaller than the allowed minimum"),
            FileError::Body(e) => write!(f, "reading the file: {e}"),
        }
    }
}

impl std::error::Error for FileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FileError::Body(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

/// Enforces a size range on the file stream while it flows: the chunk that would pass `max` is
/// not passed on, an end below `min` is an error; `verdict` records which.
pub(crate) struct SizeGuard<S> {
    inner: S,
    range: SizeRange,
    seen: u64,
    verdict: Arc<AtomicU8>,
    done: bool,
}

impl<S: Stream<Item = Result<Bytes, BodyError>> + Unpin> SizeGuard<S> {
    pub(crate) fn new(inner: S, range: SizeRange) -> (Self, Arc<AtomicU8>) {
        let verdict = Arc::new(AtomicU8::new(0));
        let guard = Self {
            inner,
            range,
            seen: 0,
            verdict: verdict.clone(),
            done: false,
        };
        (guard, verdict)
    }

    fn fail(&mut self, verdict: u8, err: FileError) -> Poll<Option<Result<Bytes, FileError>>> {
        self.verdict.store(verdict, Ordering::Release);
        self.done = true;
        Poll::Ready(Some(Err(err)))
    }
}

impl<S: Stream<Item = Result<Bytes, BodyError>> + Unpin> Stream for SizeGuard<S> {
    type Item = Result<Bytes, FileError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        match ready!(self.inner.poll_next_unpin(cx)) {
            Some(Ok(chunk)) => {
                self.seen = self.seen.saturating_add(chunk.len() as u64);
                if self.seen > self.range.max {
                    return self.fail(SIZE_TOO_LARGE, FileError::TooLarge);
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Some(Err(e)) => Poll::Ready(Some(Err(FileError::Body(e)))),
            None if self.seen < self.range.min => self.fail(SIZE_TOO_SMALL, FileError::TooSmall),
            None => {
                self.done = true;
                Poll::Ready(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::stream;

    use super::*;

    type Chunks = stream::Iter<std::vec::IntoIter<Result<Bytes, BodyError>>>;

    #[test]
    fn a_query_token_alone_is_not_query_authentication() {
        let check = |query: &str| {
            let uri: Uri = format!("/b?{query}").parse().unwrap();
            check_no_request_auth(&HeaderMap::new(), &uri).map_err(|e| e.code().clone())
        };
        assert_eq!(check("X-Amz-Security-Token=abc"), Ok(()));
        for query in ["X-Amz-Signature=00", "X-Amz-Credential=a", "Signature=x"] {
            assert_eq!(
                check(query),
                Err(s3s::S3ErrorCode::InvalidArgument),
                "{query}"
            );
        }
    }

    fn chunks(items: Vec<Result<&'static [u8], &'static str>>) -> Chunks {
        stream::iter(
            items
                .into_iter()
                .map(|item| {
                    item.map(Bytes::from_static)
                        .map_err(|e| BodyError::from(e.to_owned()))
                })
                .collect::<Vec<_>>(),
        )
    }

    async fn run(
        items: Vec<Result<&'static [u8], &'static str>>,
        min: u64,
        max: u64,
    ) -> (Vec<Result<Bytes, String>>, u8) {
        let (guard, verdict) = SizeGuard::new(chunks(items), SizeRange { min, max });
        let out = guard
            .map(|item| item.map_err(|e| e.to_string()))
            .collect()
            .await;
        (out, verdict.load(Ordering::Acquire))
    }

    fn ok(bytes: &'static [u8]) -> Result<Bytes, String> {
        Ok(Bytes::from_static(bytes))
    }

    #[tokio::test]
    async fn size_guard() {
        let (out, verdict) = run(vec![Ok(b"ab"), Ok(b"cd")], 3, 5).await;
        assert_eq!(out, [ok(b"ab"), ok(b"cd")]);
        assert_eq!(verdict, 0);

        let (out, verdict) = run(vec![Ok(b"abc"), Ok(b"def"), Ok(b"g")], 3, 5).await;
        assert_eq!(out.len(), 2);
        assert_eq!(out[0], ok(b"abc"));
        assert!(out[1].is_err());
        assert_eq!(verdict, SIZE_TOO_LARGE);

        let (out, verdict) = run(vec![Ok(b"ab")], 3, 5).await;
        assert_eq!(out.len(), 2);
        assert_eq!(out[0], ok(b"ab"));
        assert!(out[1].is_err());
        assert_eq!(verdict, SIZE_TOO_SMALL);

        let (out, verdict) = run(vec![], 0, 0).await;
        assert!(out.is_empty());
        assert_eq!(verdict, 0);

        let (out, verdict) = run(vec![Ok(b"a"), Err("reset")], 0, 5).await;
        assert_eq!(out[0], ok(b"a"));
        assert!(out[1].as_ref().unwrap_err().contains("reset"));
        assert_eq!(verdict, 0);

        let (out, verdict) = run(vec![Ok(b"abcde")], 5, 5).await;
        assert_eq!(out, [ok(b"abcde")]);
        assert_eq!(verdict, 0);
    }

    #[tokio::test]
    async fn default_cap_applies_without_a_range() {
        assert_eq!(file_range(None, 10), SizeRange { min: 0, max: 10 });
        assert_eq!(
            file_range(Some(SizeRange { min: 5, max: 100 }), 10),
            SizeRange { min: 5, max: 10 }
        );
        assert_eq!(
            file_range(Some(SizeRange { min: 1, max: 3 }), 10),
            SizeRange { min: 1, max: 3 }
        );
        let range = file_range(None, 4);
        let (out, verdict) = run(vec![Ok(b"abc"), Ok(b"de")], range.min, range.max).await;
        assert_eq!(out[0], ok(b"abc"));
        assert!(out[1].is_err());
        assert_eq!(verdict, SIZE_TOO_LARGE);
        assert_eq!(file_range(None, MAX_POST_OBJECT_SIZE).max, 5 << 30);
    }

    #[test]
    fn unrenderable_fields() {
        let field = |name: &str, value: &str| vec![(name.to_owned(), value.to_owned())];
        let mut crlf = field("content-type", "text/plain\r\nx: y");
        sanitize_content_type(&mut crlf);
        assert_eq!(crlf, field("content-type", "text/plain  x: y"));
        assert!(check_stored_fields(&crlf).is_ok());
        let mut ctl = field("content-type", "text/plain\u{1}");
        sanitize_content_type(&mut ctl);
        let code = |fields: &[(String, String)]| {
            check_stored_fields(fields).err().map(|e| e.code().clone())
        };
        assert_eq!(code(&ctl), Some(s3s::S3ErrorCode::InvalidArgument));
        let mut meta = field("x-amz-meta-m", "a\r\nb");
        sanitize_content_type(&mut meta);
        assert_eq!(code(&meta), Some(s3s::S3ErrorCode::InvalidArgument));
        assert_eq!(
            code(&field("content-md5", "\u{e9}")),
            Some(s3s::S3ErrorCode::InvalidDigest)
        );
        assert_eq!(
            code(&field("x-amz-checksum-crc32", "AAAA\r\n")),
            Some(s3s::S3ErrorCode::InvalidRequest)
        );
        assert_eq!(
            code(&field("x-amz-storage-class", "STANDARD\u{1}")),
            Some(s3s::S3ErrorCode::InvalidArgument)
        );
    }

    #[test]
    fn redirects() {
        let r = |url| success_redirect(url, "b", "a b/c", "\"abc\"");
        assert_eq!(
            r("https://app.example/done").as_deref(),
            Some("https://app.example/done?bucket=b&key=a%20b%2Fc&etag=%22abc%22")
        );
        assert_eq!(
            r("https://app.example/done?x=1").as_deref(),
            Some("https://app.example/done?x=1&bucket=b&key=a%20b%2Fc&etag=%22abc%22")
        );
        assert_eq!(
            r("HTTP://app.example/done#top").as_deref(),
            Some("HTTP://app.example/done?bucket=b&key=a%20b%2Fc&etag=%22abc%22#top")
        );
        for bad in [
            "not a url",
            "/relative",
            "javascript:alert(1)",
            "ftp://x/y",
            "https://a.example/\r\nX: y",
            "https://a.example/\u{e9}",
            "https:///x",
            "",
        ] {
            assert_eq!(r(bad), None, "{bad:?}");
        }
        let long = format!("https://a.example/{}", "x".repeat(MAX_REDIRECT_LEN));
        assert_eq!(r(&long), None);
    }

    #[test]
    fn post_response_body() {
        let xml = post_response_xml("http://h/b/k%20x", "b", "k x", "\"e\"");
        let doc = roxmltree::Document::parse(&xml).unwrap();
        let root = doc.root_element();
        assert_eq!(root.tag_name().name(), "PostResponse");
        let children: Vec<(&str, &str)> = root
            .children()
            .filter(roxmltree::Node::is_element)
            .map(|n| (n.tag_name().name(), n.text().unwrap_or_default()))
            .collect();
        assert_eq!(
            children,
            [
                ("Location", "http://h/b/k%20x"),
                ("Bucket", "b"),
                ("Key", "k x"),
                ("ETag", "\"e\""),
            ]
        );
        let xml = post_response_xml("l", "b", "<a&b>", "e");
        let doc = roxmltree::Document::parse(&xml).unwrap();
        let key = doc
            .root_element()
            .children()
            .find(|n| n.tag_name().name() == "Key")
            .unwrap();
        assert_eq!(key.text(), Some("<a&b>"));
        let xml = post_response_xml("l", "b", "a\u{1}\t\r\n\u{ffff}z", "e");
        let doc = roxmltree::Document::parse(&xml).unwrap();
        let key = doc
            .root_element()
            .children()
            .find(|n| n.tag_name().name() == "Key")
            .unwrap();
        assert_eq!(key.text(), Some("a%01\t\r\n%EF%BF%BFz"));
    }
}
