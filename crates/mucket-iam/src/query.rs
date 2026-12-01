use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{HeaderMap, Method, StatusCode};
use mucket_store::StoreError;
use quick_xml::Reader;
use quick_xml::escape::unescape;
use quick_xml::events::Event;

const XML_DECL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>"#;
const FORM_URLENCODED: &str = "application/x-www-form-urlencoded";
const SIGV4_SCHEME: &str = "AWS4-HMAC-SHA256";
const CREDENTIAL: &str = "Credential=";
const SCOPE_TERMINATOR: &str = "aws4_request";
const INVALID_CLIENT_TOKEN_ID: &str = "The security token included in the request is invalid.";
const EXPIRED_TOKEN: &str = "The security token included in the request is expired";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryService {
    Iam,
    Sts,
}

impl QueryService {
    pub fn namespace(self) -> &'static str {
        match self {
            QueryService::Iam => "https://iam.amazonaws.com/doc/2010-05-08/",
            QueryService::Sts => "https://sts.amazonaws.com/doc/2011-06-15/",
        }
    }

    pub fn version(self) -> &'static str {
        match self {
            QueryService::Iam => "2010-05-08",
            QueryService::Sts => "2011-06-15",
        }
    }
}

/// The query-protocol service named by the credential scope of the request's only `Authorization`
/// header, when that header is a SigV4 header signature.
///
/// A superset of what s3s-sigv4 parses: the scheme is split off at any ASCII whitespace (s3s
/// takes a token and then one or more spaces or tabs), compared ignoring case and leading
/// whitespace, and the service is read both the way s3s reads it (the fourth `/`-separated field
/// after `Credential=`) and from the right of the credential. Every header s3s would verify under
/// an `iam` or `sts` scope is therefore found here and goes through the bounded body read of the
/// HTTP layer, never through s3s's own unbounded read for `sts`.
pub fn query_service(headers: &HeaderMap) -> Option<QueryService> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return None;
    };
    let (scheme, rest) = std::str::from_utf8(value.as_bytes())
        .ok()?
        .trim_start()
        .split_once(|c: char| c.is_ascii_whitespace())?;
    if !scheme.eq_ignore_ascii_case(SIGV4_SCHEME) {
        return None;
    }
    let credential = &rest[rest.find(CREDENTIAL)? + CREDENTIAL.len()..];
    [
        scope_service_from_left(credential),
        scope_service_from_right(credential),
    ]
    .into_iter()
    .flatten()
    .find_map(|service| match service {
        "iam" => Some(QueryService::Iam),
        "sts" => Some(QueryService::Sts),
        _ => None,
    })
}

/// s3s's reading: key, date, region and service each end at a `/`, then `aws4_request`.
fn scope_service_from_left(credential: &str) -> Option<&str> {
    let mut fields = credential.splitn(5, '/');
    let service = fields.nth(3)?;
    fields
        .next()?
        .starts_with(SCOPE_TERMINATOR)
        .then_some(service)
}

fn scope_service_from_right(credential: &str) -> Option<&str> {
    let credential = credential
        .split(|c: char| c == ',' || c.is_ascii_whitespace())
        .next()
        .unwrap_or_default();
    let mut scope = credential.rsplitn(5, '/');
    let (Some(SCOPE_TERMINATOR), Some(service), Some(_region), Some(_date), Some(_key)) = (
        scope.next(),
        scope.next(),
        scope.next(),
        scope.next(),
        scope.next(),
    ) else {
        return None;
    };
    Some(service)
}

/// Refuses query-string (presigned) authentication parameters on an IAM or STS request: s3s
/// verifies a query signature in preference to the `Authorization` header, so such a request would
/// be authenticated by a signature that does not cover the form body. A query that is not
/// URL-encoded is refused too.
pub fn reject_presigned(query: Option<&str>) -> Result<(), QueryError> {
    let Some(query) = query else {
        return Ok(());
    };
    let pairs: Vec<(String, String)> = serde_urlencoded::from_str(query)
        .map_err(|_| QueryError::validation("The request parameters are not URL-encoded"))?;
    if pairs.iter().any(|(name, _)| {
        PRESIGNED_PARAMETERS
            .iter()
            .any(|p| name.eq_ignore_ascii_case(p))
    }) {
        return Err(QueryError::validation(
            "IAM and STS requests must be signed with an Authorization header, not in the query \
             string",
        ));
    }
    Ok(())
}

const PRESIGNED_PARAMETERS: [&str; 3] = ["X-Amz-Signature", "X-Amz-Credential", "X-Amz-Algorithm"];

/// An IAM or STS action name as AWS spells them: 1 to 64 ASCII letters and digits.
pub fn valid_action_name(name: &str) -> bool {
    (1..=64).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// A POST whose only `Content-Type` is `application/x-www-form-urlencoded` (parameters ignored).
pub fn is_form_post(method: &Method, headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    method == Method::POST
        && value
            .to_str()
            .ok()
            .and_then(|v| v.split(';').next())
            .is_some_and(|media| media.trim().eq_ignore_ascii_case(FORM_URLENCODED))
}

pub const QUERY_BODY_LIMIT: usize = 40 * 1024;

/// The request id of the HTTP exchange, inserted into the request extensions by the HTTP layer.
#[derive(Clone, Debug)]
pub struct RequestId(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl QueryError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    pub fn validation(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "ValidationError", message)
    }

    pub(crate) fn service_failure() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "ServiceFailure",
            "The request processing has failed because of an unknown error.",
        )
    }

    pub(crate) fn invalid_client_token_id() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "InvalidClientTokenId",
            INVALID_CLIENT_TOKEN_ID,
        )
    }

    /// The IAM/STS form of an S3 authentication error code; `None` for other codes.
    pub(crate) fn authentication(s3_code: &str) -> Option<Self> {
        match s3_code {
            "InvalidAccessKeyId" | "InvalidToken" => Some(Self::invalid_client_token_id()),
            "ExpiredToken" => Some(Self::new(
                StatusCode::FORBIDDEN,
                "ExpiredToken",
                EXPIRED_TOKEN,
            )),
            "RequestTimeTooSkewed" => Some(Self::new(
                StatusCode::FORBIDDEN,
                "SignatureDoesNotMatch",
                "Signature expired: the request time is too far from the server time",
            )),
            _ => None,
        }
    }

    pub fn not_implemented(what: &str) -> Self {
        Self::new(
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
            format!("{what} is not implemented"),
        )
    }
}

impl From<StoreError> for QueryError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::NoSuchEntity => Self::new(
                StatusCode::NOT_FOUND,
                "NoSuchEntity",
                "The entity cannot be found.",
            ),
            StoreError::EntityAlreadyExists => Self::new(
                StatusCode::CONFLICT,
                "EntityAlreadyExists",
                "The entity already exists.",
            ),
            StoreError::DeleteConflict(what) => Self::new(
                StatusCode::CONFLICT,
                "DeleteConflict",
                format!("Cannot delete entity, must delete {what} first."),
            ),
            StoreError::LimitExceeded => Self::new(
                StatusCode::CONFLICT,
                "LimitExceeded",
                "A quota was exceeded.",
            ),
            e => {
                tracing::error!(error = %e, "store error in a query-protocol request");
                Self::service_failure()
            }
        }
    }
}

/// The request parameters: the query string and the form body, each name at most once.
pub struct Params {
    values: BTreeMap<String, String>,
}

impl Params {
    /// Refuses a parameter named twice, within one source or across both.
    pub fn parse(query: Option<&str>, body: &[u8]) -> Result<Params, QueryError> {
        let malformed = |_| QueryError::validation("The request parameters are not URL-encoded");
        let mut pairs: Vec<(String, String)> = match query {
            Some(query) => serde_urlencoded::from_str(query).map_err(malformed)?,
            None => Vec::new(),
        };
        pairs.extend(
            serde_urlencoded::from_bytes::<Vec<(String, String)>>(body).map_err(malformed)?,
        );
        let mut values = BTreeMap::new();
        for (name, value) in pairs {
            if values.contains_key(&name) {
                return Err(QueryError::validation(format!(
                    "Parameter {name} is given more than once"
                )));
            }
            values.insert(name, value);
        }
        Ok(Params { values })
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    pub fn require(&self, name: &str) -> Result<&str, QueryError> {
        self.get(name)
            .ok_or_else(|| QueryError::validation(format!("{name} is required")))
    }

    /// Refuses every parameter besides `Action`, `Version` and `allowed`.
    pub fn only(&self, allowed: &[&str]) -> Result<(), QueryError> {
        match self.values.keys().find(|name| {
            !matches!(name.as_str(), "Action" | "Version") && !allowed.contains(&name.as_str())
        }) {
            Some(name) => Err(QueryError::not_implemented(name)),
            None => Ok(()),
        }
    }
}

const HEX: &[u8; 16] = b"0123456789ABCDEF";

/// `<name>text</name>`, with `&`, `<`, `>` and `"` escaped and `'` left as is, as AWS writes text.
/// Text that echoes a caller's input stays well-formed XML 1.0: tab, LF and CR become character
/// references, and the characters XML cannot hold (other C0 controls, U+FFFE, U+FFFF) are
/// percent-encoded as UTF-8 bytes, as `mucket_s3::http_error` does for S3 errors.
pub fn elem(name: &str, text: &str) -> String {
    let mut out = String::with_capacity(2 * name.len() + text.len() + 5);
    out.push('<');
    out.push_str(name);
    out.push('>');
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\t' => out.push_str("&#x9;"),
            '\n' => out.push_str("&#xA;"),
            '\r' => out.push_str("&#xD;"),
            c if c < ' ' || c == '\u{fffe}' || c == '\u{ffff}' => {
                let mut buf = [0u8; 4];
                for b in c.encode_utf8(&mut buf).bytes() {
                    out.push('%');
                    out.push(char::from(HEX[usize::from(b >> 4)]));
                    out.push(char::from(HEX[usize::from(b & 0xf)]));
                }
            }
            c => out.push(c),
        }
    }
    out.push_str("</");
    out.push_str(name);
    out.push('>');
    out
}

/// `YYYY-MM-DDThh:mm:ssZ`, truncated to whole seconds.
pub fn iso8601(time: SystemTime) -> String {
    let secs = time.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let (days, rem) = (secs / 86_400, secs % 86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Gregorian date of a day count since 1970-01-01 (H. Hinnant's `civil_from_days`).
fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    (year, month, day)
}

pub fn success(
    service: QueryService,
    action: &str,
    result: Option<&str>,
    request_id: &str,
) -> Vec<u8> {
    let result = result
        .map(|inner| format!("<{action}Result>{inner}</{action}Result>"))
        .unwrap_or_default();
    format!(
        "{XML_DECL}<{action}Response xmlns=\"{ns}\">{result}<ResponseMetadata>{id}</ResponseMetadata></{action}Response>",
        ns = service.namespace(),
        id = elem("RequestId", request_id),
    )
    .into_bytes()
}

pub fn failure(service: QueryService, error: &QueryError, request_id: &str) -> Vec<u8> {
    error_document(
        service,
        error.status,
        error.code,
        &error.message,
        request_id,
    )
}

fn error_document(
    service: QueryService,
    status: StatusCode,
    code: &str,
    message: &str,
    request_id: &str,
) -> Vec<u8> {
    let kind = if status.is_server_error() {
        "Receiver"
    } else {
        "Sender"
    };
    format!(
        "{XML_DECL}<ErrorResponse xmlns=\"{ns}\"><Error>{kind}{code}{message}</Error>{id}</ErrorResponse>",
        ns = service.namespace(),
        kind = elem("Type", kind),
        code = elem("Code", code),
        message = elem("Message", message),
        id = elem("RequestId", request_id),
    )
    .into_bytes()
}

/// The query-protocol form of an S3 `<Error>` document s3s produced for an IAM or STS request,
/// with the authentication codes IAM and STS use; `None` for any other document.
pub fn rewrap_s3_error(
    service: QueryService,
    status: StatusCode,
    body: &[u8],
    request_id: &str,
) -> Option<(StatusCode, Vec<u8>)> {
    let (code, message) = s3_error_fields(body)?;
    Some(match QueryError::authentication(&code) {
        Some(e) => (e.status, failure(service, &e, request_id)),
        None => (
            status,
            error_document(service, status, &code, &message, request_id),
        ),
    })
}

/// `Code` and `Message` of a well-formed document whose root is `Error`.
fn s3_error_fields(body: &[u8]) -> Option<(String, String)> {
    let mut reader = Reader::from_reader(body);
    let (mut code, mut message) = (String::new(), String::new());
    let mut path: Vec<String> = Vec::new();
    let mut saw_root = false;
    loop {
        let field = match path.get(1).map(String::as_str) {
            Some("Code") if path.len() == 2 => Some(&mut code),
            Some("Message") if path.len() == 2 => Some(&mut message),
            _ => None,
        };
        match reader.read_event().ok()? {
            Event::Eof => break,
            Event::Start(start) => {
                let name = start.name().as_ref().to_owned();
                if path.is_empty() {
                    if saw_root || name != "Error" {
                        return None;
                    }
                    saw_root = true;
                }
                path.push(name);
            }
            Event::Empty(_) if path.is_empty() => return None,
            Event::End(_) => {
                path.pop()?;
            }
            Event::Text(text) => {
                if let Some(field) = field {
                    field.push_str(&text.xml10_content());
                }
            }
            Event::GeneralRef(entity) => {
                if let Some(field) = field {
                    field.push('&');
                    field.push_str(entity.as_ref());
                    field.push(';');
                }
            }
            _ => {}
        }
    }
    if !saw_root || !path.is_empty() {
        return None;
    }
    let code = unescape(&code).ok()?.into_owned();
    let message = unescape(&message).ok()?.into_owned();
    (!code.is_empty()).then_some((code, message))
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use http::HeaderValue;
    use http::header::AUTHORIZATION;

    use super::*;

    const DECL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>"#;

    #[test]
    fn elements_escape_text_as_aws_does() {
        assert_eq!(
            elem("Message", r#"Value '{"a":1}' <&>"#),
            "<Message>Value '{&quot;a&quot;:1}' &lt;&amp;&gt;</Message>"
        );
        assert_eq!(
            elem("Message", "a\u{1}b\tc\nd\u{ffff}"),
            "<Message>a%01b&#x9;c&#xA;d%EF%BF%BF</Message>"
        );
        assert_eq!(elem("M", "x\u{0}\u{1f}"), "<M>x%00%1F</M>");
    }

    fn with_auth(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(AUTHORIZATION, HeaderValue::from_str(value).unwrap());
        }
        headers
    }

    fn scoped(credential: &str) -> String {
        format!(
            "AWS4-HMAC-SHA256 Credential={credential}, SignedHeaders=host;x-amz-date, Signature=ab"
        )
    }

    #[test]
    fn service_from_authorization() {
        let service = |credential: &str| query_service(&with_auth(&[&scoped(credential)]));
        assert_eq!(
            service("AKIDEXAMPLE/20261127/us-east-1/iam/aws4_request"),
            Some(QueryService::Iam)
        );
        assert_eq!(
            service("AKIDEXAMPLE/20261127/us-east-1/sts/aws4_request"),
            Some(QueryService::Sts)
        );
        assert_eq!(
            service("AKIDEXAMPLE/20261127/us-east-1/s3/aws4_request"),
            None
        );
        assert_eq!(
            service("AKID/EX/AMPLE/20261127/us-east-1/iam/aws4_request"),
            Some(QueryService::Iam)
        );
        assert_eq!(
            query_service(&with_auth(&[
                "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261127/us-east-1/iam/aws4_request,SignedHeaders=host,Signature=ab"
            ])),
            Some(QueryService::Iam)
        );
        assert_eq!(query_service(&HeaderMap::new()), None);
        let iam = scoped("AKIDEXAMPLE/20261127/us-east-1/iam/aws4_request");
        assert_eq!(query_service(&with_auth(&[&iam, &iam])), None);
        assert_eq!(query_service(&with_auth(&["AWS AKID:sig"])), None);
        assert_eq!(
            query_service(&with_auth(&[
                "AWS4-HMAC-SHA1 Credential=AKIDEXAMPLE/20261127/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=ab"
            ])),
            None
        );
        assert_eq!(service("AKIDEXAMPLE/20261127/us-east-1/iam/other"), None);
        assert_eq!(service("iam/aws4_request"), None);
    }

    #[test]
    fn scheme_separator_is_any_whitespace() {
        let sts = "Credential=AKIDEXAMPLE/20261127/us-east-1/sts/aws4_request, SignedHeaders=host;x-amz-date, Signature=ab";
        for value in [
            format!("AWS4-HMAC-SHA256 {sts}"),
            format!("AWS4-HMAC-SHA256\t{sts}"),
            format!("AWS4-HMAC-SHA256   {sts}"),
            format!("AWS4-HMAC-SHA256\t \t{sts}"),
            format!(" AWS4-HMAC-SHA256 {sts}"),
            format!("\tAWS4-HMAC-SHA256\t{sts}"),
            format!("aws4-hmac-sha256 {sts}"),
            format!("Aws4-Hmac-Sha256\t{sts}"),
            "AWS4-HMAC-SHA256\tCredential=AK ID/20261127/us-east-1/sts/aws4_request,SignedHeaders=host,Signature=ab".to_owned(),
            "AWS4-HMAC-SHA256 Credential=AKID/20261127/us east-1/sts/aws4_request,SignedHeaders=host,Signature=ab".to_owned(),
        ] {
            assert_eq!(
                query_service(&with_auth(&[&value])),
                Some(QueryService::Sts),
                "{value:?}"
            );
        }
        for value in [
            format!("AWS4-HMAC-SHA256{sts}"),
            format!("AWS4-HMAC-SHA256X {sts}"),
            format!("AWS4-ECDSA-P256-SHA256 {sts}"),
        ] {
            assert_eq!(query_service(&with_auth(&[&value])), None, "{value:?}");
        }
    }

    /// s3s reads the header with `str::from_utf8`, so any UTF-8 is as good as ASCII to it; a
    /// value that is not UTF-8 is no header to s3s (anonymous, no body read before the decision).
    #[test]
    fn header_is_read_as_utf8() {
        let utf8 = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(
                AUTHORIZATION,
                HeaderValue::from_bytes(value.as_bytes()).unwrap(),
            );
            query_service(&headers)
        };
        assert_eq!(
            utf8(
                "AWS4-HMAC-SHA256 Credential=AKID/20261127/us-east-1/sts/aws4_request, SignedHeaders=host;x-amz-dé, Signature=ab"
            ),
            Some(QueryService::Sts)
        );
        assert_eq!(
            utf8(
                "AWS4-HMAC-SHA256 Credential=AKÏD/20261127/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=ab"
            ),
            Some(QueryService::Iam)
        );
        assert_eq!(
            utf8(
                "AWS4-HMAC-SHA256 Credential=AKID/20261127/ü/sts/aws4_request,SignedHeaders=host,Signature=ab"
            ),
            Some(QueryService::Sts)
        );
        let mut invalid = HeaderMap::new();
        invalid.insert(
            AUTHORIZATION,
            HeaderValue::from_bytes(
                b"AWS4-HMAC-SHA256 Credential=AKID/20261127/us-east-1/sts/aws4_request, SignedHeaders=host;x-\xff, Signature=ab",
            )
            .unwrap(),
        );
        assert_eq!(query_service(&invalid), None);
    }

    #[test]
    fn presigned_parameters_are_refused() {
        for query in [
            "X-Amz-Signature=00",
            "Action=GetCallerIdentity&X-Amz-Credential=a",
            "x-amz-algorithm=AWS4-HMAC-SHA256",
            "X%2DAmz%2DSignature=00",
            "%58-amz-SIGNATURE=00",
        ] {
            let e = reject_presigned(Some(query)).unwrap_err();
            assert_eq!(
                (e.status, e.code),
                (StatusCode::BAD_REQUEST, "ValidationError"),
                "{query}"
            );
        }
        for query in [
            None,
            Some(""),
            Some("Action=GetCallerIdentity&Version=2011-06-15"),
            Some("X-Amz-Date=20261127T000000Z&X-Amz-Security-Token=t"),
        ] {
            assert!(reject_presigned(query).is_ok(), "{query:?}");
        }
    }

    #[test]
    fn action_names_are_alphanumeric() {
        for name in ["GetUser", "A", &"A".repeat(64)] {
            assert!(valid_action_name(name), "{name}");
        }
        for name in [
            "",
            "Get User",
            "Foo\n2026-01-01T00:00:00Z INFO forged",
            "Get-User",
            &"A".repeat(65),
            "GetÜser",
        ] {
            assert!(!valid_action_name(name), "{name:?}");
        }
    }

    #[test]
    fn params_merge() {
        let params = Params::parse(Some("Action=A&X=2"), b"Y=%7B%22a%22%3A1%7D").unwrap();
        assert_eq!(params.get("Action"), Some("A"));
        assert_eq!(params.get("X"), Some("2"));
        assert_eq!(params.get("Y"), Some(r#"{"a":1}"#));
        let missing = params.require("Z").unwrap_err();
        assert_eq!(missing.status, StatusCode::BAD_REQUEST);
        assert_eq!(missing.code, "ValidationError");
        assert_eq!(params.require("X"), Ok("2"));
        let extra = params.only(&["X"]).unwrap_err();
        assert_eq!(extra.status, StatusCode::NOT_IMPLEMENTED);
        assert_eq!(extra.code, "NotImplemented");
        assert!(extra.message.contains('Y'), "{}", extra.message);
        assert_eq!(params.only(&["X", "Y"]), Ok(()));
        for (query, body) in [
            (Some("Action=A&X=1"), &b"X=2"[..]),
            (Some("X=1&X=1"), b""),
            (None, b"X=1&Action=A&X=2"),
        ] {
            let e = Params::parse(query, body).err().expect("duplicate refused");
            assert_eq!(
                (e.status, e.code),
                (StatusCode::BAD_REQUEST, "ValidationError"),
                "{query:?} {body:?}"
            );
        }
    }

    #[test]
    fn form_post_detection() {
        let headers = |values: &[&str]| {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append(CONTENT_TYPE, HeaderValue::from_str(value).unwrap());
            }
            headers
        };
        let form = headers(&["application/x-www-form-urlencoded; charset=utf-8"]);
        assert!(is_form_post(&Method::POST, &form));
        assert!(is_form_post(
            &Method::POST,
            &headers(&["Application/X-WWW-Form-Urlencoded"])
        ));
        assert!(!is_form_post(&Method::PUT, &form));
        assert!(!is_form_post(&Method::POST, &headers(&["text/plain"])));
        assert!(!is_form_post(&Method::POST, &headers(&[])));
        assert!(!is_form_post(
            &Method::POST,
            &headers(&[
                "application/x-www-form-urlencoded",
                "application/x-www-form-urlencoded"
            ])
        ));
    }

    #[test]
    fn envelopes_are_exact() {
        assert_eq!(
            String::from_utf8(success(QueryService::Iam, "DeleteUser", None, "R1")).unwrap(),
            format!(
                "{DECL}<DeleteUserResponse xmlns=\"https://iam.amazonaws.com/doc/2010-05-08/\">\
                 <ResponseMetadata><RequestId>R1</RequestId></ResponseMetadata></DeleteUserResponse>"
            )
        );
        assert_eq!(
            String::from_utf8(success(
                QueryService::Iam,
                "DeleteUser",
                Some("<A>1</A>"),
                "R1"
            ))
            .unwrap(),
            format!(
                "{DECL}<DeleteUserResponse xmlns=\"https://iam.amazonaws.com/doc/2010-05-08/\">\
                 <DeleteUserResult><A>1</A></DeleteUserResult>\
                 <ResponseMetadata><RequestId>R1</RequestId></ResponseMetadata></DeleteUserResponse>"
            )
        );
        let denied = QueryError::new(StatusCode::FORBIDDEN, "AccessDenied", "no <b>");
        assert_eq!(
            String::from_utf8(failure(QueryService::Sts, &denied, "R2")).unwrap(),
            format!(
                "{DECL}<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\
                 <Error><Type>Sender</Type><Code>AccessDenied</Code><Message>no &lt;b&gt;</Message></Error>\
                 <RequestId>R2</RequestId></ErrorResponse>"
            )
        );
        let internal = QueryError::new(StatusCode::INTERNAL_SERVER_ERROR, "ServiceFailure", "x");
        let body = String::from_utf8(failure(QueryService::Iam, &internal, "R3")).unwrap();
        assert!(body.contains("<Type>Receiver</Type>"), "{body}");
        assert_eq!(elem("N", "a&b"), "<N>a&amp;b</N>");
        assert_eq!(QueryService::Iam.version(), "2010-05-08");
        assert_eq!(QueryService::Sts.version(), "2011-06-15");
    }

    #[test]
    fn rewrap_maps_codes() {
        let s3 = |code: &str| {
            format!("{DECL}<Error><Code>{code}</Code><Message>m &amp; n</Message></Error>")
        };
        let rewrap = |status: StatusCode, body: &str| {
            rewrap_s3_error(QueryService::Iam, status, body.as_bytes(), "R")
                .map(|(status, body)| (status, String::from_utf8(body).unwrap()))
        };

        let (status, body) = rewrap(StatusCode::FORBIDDEN, &s3("InvalidAccessKeyId")).unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            body,
            format!(
                "{DECL}<ErrorResponse xmlns=\"https://iam.amazonaws.com/doc/2010-05-08/\">\
                 <Error><Type>Sender</Type><Code>InvalidClientTokenId</Code>\
                 <Message>The security token included in the request is invalid.</Message></Error>\
                 <RequestId>R</RequestId></ErrorResponse>"
            )
        );
        let (status, body) = rewrap(StatusCode::BAD_REQUEST, &s3("InvalidToken")).unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body.contains("<Code>InvalidClientTokenId</Code>"), "{body}");

        let (status, body) = rewrap(StatusCode::FORBIDDEN, &s3("SignatureDoesNotMatch")).unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(
            body.contains("<Code>SignatureDoesNotMatch</Code>"),
            "{body}"
        );
        assert!(body.contains("<Message>m &amp; n</Message>"), "{body}");

        let (status, body) = rewrap(StatusCode::FORBIDDEN, &s3("RequestTimeTooSkewed")).unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(
            body.contains("<Code>SignatureDoesNotMatch</Code>"),
            "{body}"
        );

        let (status, body) = rewrap(StatusCode::BAD_REQUEST, &s3("ExpiredToken")).unwrap();
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body.contains("<Code>ExpiredToken</Code>"), "{body}");
        assert!(
            body.contains(
                "<Message>The security token included in the request is expired</Message>"
            ),
            "{body}"
        );

        let (status, body) = rewrap(
            StatusCode::BAD_REQUEST,
            &format!("{DECL}<Error><Code>InvalidRequest</Code></Error>"),
        )
        .unwrap();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body.contains("<Message></Message>"), "{body}");

        assert_eq!(
            rewrap(
                StatusCode::OK,
                &format!("{DECL}<ListAllMyBucketsResult></ListAllMyBucketsResult>")
            ),
            None
        );
        assert_eq!(rewrap(StatusCode::BAD_REQUEST, "not xml"), None);
        assert_eq!(
            rewrap(
                StatusCode::FORBIDDEN,
                &format!("{DECL}<ErrorResponse><Error><Code>X</Code></Error></ErrorResponse>")
            ),
            None
        );
    }

    #[test]
    fn iso8601_format() {
        assert_eq!(
            iso8601(UNIX_EPOCH + Duration::from_millis(1900)),
            "1970-01-01T00:00:01Z"
        );
        assert_eq!(
            iso8601(UNIX_EPOCH + Duration::from_secs(1_795_780_800)),
            "2026-11-27T12:00:00Z"
        );
        assert_eq!(
            iso8601(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00Z"
        );
    }

    #[test]
    fn store_errors_map_to_iam_codes() {
        let e = QueryError::from(StoreError::NoSuchEntity);
        assert_eq!((e.status, e.code), (StatusCode::NOT_FOUND, "NoSuchEntity"));
        let e = QueryError::from(StoreError::EntityAlreadyExists);
        assert_eq!(
            (e.status, e.code),
            (StatusCode::CONFLICT, "EntityAlreadyExists")
        );
        let e = QueryError::from(StoreError::DeleteConflict("access keys"));
        assert_eq!((e.status, e.code), (StatusCode::CONFLICT, "DeleteConflict"));
        assert_eq!(
            e.message,
            "Cannot delete entity, must delete access keys first."
        );
        let e = QueryError::from(StoreError::LimitExceeded);
        assert_eq!((e.status, e.code), (StatusCode::CONFLICT, "LimitExceeded"));
        let e = QueryError::from(StoreError::Locked);
        assert_eq!(
            (e.status, e.code),
            (StatusCode::INTERNAL_SERVER_ERROR, "ServiceFailure")
        );
    }
}
