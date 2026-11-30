//! Bucket CORS: the stored model, PutBucketCors validation, the rule matcher shared by preflight
//! and actual requests, the preflight answer and the grant of an actual request (one
//! configuration read each).

use http::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE,
    ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, CONTENT_LENGTH, HeaderName,
    ORIGIN, VARY,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use mucket_store::{Store, StoreError};
use s3s::dto::{CORSConfiguration, CORSRule};
use s3s::{Body, S3Result, s3_error};
use serde::{Deserialize, Serialize};

use crate::addressing::RequestTarget;
use crate::http_error::error_response;

pub const MAX_CORS_RULES: usize = 100;
pub const MAX_CORS_ID_LEN: usize = 255;
pub const CORS_METHODS: [&str; 5] = ["GET", "PUT", "POST", "DELETE", "HEAD"];
pub const CORS_VARY: &str = "Origin, Access-Control-Request-Headers, Access-Control-Request-Method";
/// An `Access-Control-Request-Headers` value longer than this matches no rule.
pub const MAX_REQUEST_HEADERS_LEN: usize = 8_192;
/// More non-empty names than this in `Access-Control-Request-Headers` match no rule.
pub const MAX_REQUEST_HEADER_NAMES: usize = 64;

const ORIGIN_NEEDED: &str = "Insufficient information. Origin request header needed.";
const BUCKET_NOT_FOUND: &str = "CORSResponse: Bucket not found";
const CORS_NOT_ENABLED: &str = "CORSResponse: CORS is not enabled for this bucket.";
const NOT_ALLOWED: &str = "CORSResponse: This CORS request is not allowed. This is usually because \
     the evalution of Origin, request method / Access-Control-Request-Method or \
     Access-Control-Request-Headers are not whitelisted by the resource's CORS spec.";

const MALFORMED_XML: &str =
    "The XML you provided was not well-formed or did not validate against our published schema";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorsRule {
    pub id: Option<String>,
    pub allowed_origins: Vec<String>,
    pub allowed_methods: Vec<String>,
    pub allowed_headers: Vec<String>,
    pub expose_headers: Vec<String>,
    pub max_age_seconds: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorsConfig {
    pub rules: Vec<CorsRule>,
}

impl CorsConfig {
    /// Schema-level failures (`MalformedXML`) of every rule are checked before the value-level
    /// ones (`InvalidRequest`), each pass in document order.
    pub fn from_dto(dto: &CORSConfiguration) -> S3Result<CorsConfig> {
        let rules = &dto.cors_rules;
        if rules.is_empty() || rules.len() > MAX_CORS_RULES {
            return Err(s3_error!(MalformedXML, "{MALFORMED_XML}"));
        }
        let mut parsed = Vec::with_capacity(rules.len());
        for rule in rules {
            if rule.allowed_origins.is_empty()
                || rule.allowed_methods.is_empty()
                || rule
                    .id
                    .as_ref()
                    .is_some_and(|id| id.chars().count() > MAX_CORS_ID_LEN)
            {
                return Err(s3_error!(MalformedXML, "{MALFORMED_XML}"));
            }
            let max_age_seconds = match rule.max_age_seconds {
                None => None,
                Some(age) => Some(
                    u32::try_from(age).map_err(|_| s3_error!(MalformedXML, "{MALFORMED_XML}"))?,
                ),
            };
            parsed.push(CorsRule {
                id: rule.id.clone(),
                allowed_origins: rule.allowed_origins.clone(),
                allowed_methods: rule.allowed_methods.clone(),
                allowed_headers: rule.allowed_headers.clone().unwrap_or_default(),
                expose_headers: rule.expose_headers.clone().unwrap_or_default(),
                max_age_seconds,
            });
        }
        for rule in &parsed {
            if let Some(m) = rule
                .allowed_methods
                .iter()
                .find(|m| !CORS_METHODS.contains(&m.as_str()))
            {
                return Err(s3_error!(
                    InvalidRequest,
                    "Found unsupported HTTP method in CORS config. Unsupported method is {m}"
                ));
            }
            if let Some(o) = rule.allowed_origins.iter().find(|o| wildcards(o) > 1) {
                return Err(s3_error!(
                    InvalidRequest,
                    "AllowedOrigin \"{o}\" can not have more than one wildcard."
                ));
            }
            if let Some(h) = rule.allowed_headers.iter().find(|h| wildcards(h) > 1) {
                return Err(s3_error!(
                    InvalidRequest,
                    "AllowedHeader \"{h}\" can not have more than one wildcard."
                ));
            }
            if let Some(h) = rule.expose_headers.iter().find(|h| wildcards(h) > 0) {
                return Err(s3_error!(
                    InvalidRequest,
                    "ExposeHeader \"{h}\" contains wildcard. We currently do not support wildcard for ExposeHeader."
                ));
            }
        }
        Ok(CorsConfig { rules: parsed })
    }

    pub fn to_dto(&self) -> Vec<CORSRule> {
        let non_empty = |list: &Vec<String>| (!list.is_empty()).then(|| list.clone());
        self.rules
            .iter()
            .map(|rule| CORSRule {
                allowed_headers: non_empty(&rule.allowed_headers),
                allowed_methods: rule.allowed_methods.clone(),
                allowed_origins: rule.allowed_origins.clone(),
                expose_headers: non_empty(&rule.expose_headers),
                id: rule.id.clone(),
                max_age_seconds: rule
                    .max_age_seconds
                    .map(|age| i32::try_from(age).unwrap_or(i32::MAX)),
            })
            .collect()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("CorsConfig has only string and integer members")
    }

    pub fn from_json(text: &str) -> Result<CorsConfig, serde_json::Error> {
        serde_json::from_str(text)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CorsRequest<'a> {
    pub origin: &'a str,
    pub method: &'a str,
    /// Raw `Access-Control-Request-Headers`.
    pub request_headers: Option<&'a str>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CorsGrant {
    pub allow_origin: String,
    pub allow_credentials: bool,
    pub allow_methods: String,
    pub allow_headers: Option<String>,
    pub expose_headers: Option<String>,
    pub max_age: Option<u32>,
}

/// The first rule whose origin, method and every requested header match. Work is bounded by the
/// stored configuration and by `MAX_REQUEST_HEADERS_LEN` / `MAX_REQUEST_HEADER_NAMES`; each pattern
/// comparison is linear in the pattern's length.
pub fn evaluate(config: &CorsConfig, request: &CorsRequest<'_>) -> Option<CorsGrant> {
    let requested = requested_headers(request.request_headers)?;
    config.rules.iter().find_map(|rule| {
        if !rule.allowed_methods.iter().any(|m| m == request.method) {
            return None;
        }
        let origin = rule
            .allowed_origins
            .iter()
            .find(|pattern| wildcard_match(pattern, request.origin, false))?;
        let headers_match = requested.iter().all(|name| {
            rule.allowed_headers
                .iter()
                .any(|pattern| wildcard_match(pattern, name, true))
        });
        if !headers_match {
            return None;
        }
        let any_origin = origin == "*";
        Some(CorsGrant {
            allow_origin: if any_origin {
                "*".to_owned()
            } else {
                request.origin.to_owned()
            },
            allow_credentials: !any_origin,
            allow_methods: rule.allowed_methods.join(", "),
            allow_headers: (!requested.is_empty()).then(|| requested.join(", ")),
            expose_headers: (!rule.expose_headers.is_empty())
                .then(|| rule.expose_headers.join(", ")),
            max_age: rule.max_age_seconds,
        })
    })
}

impl CorsGrant {
    /// Sets the `Access-Control-*` headers (`Allow-Headers` only on a preflight) and appends
    /// `CORS_VARY` to `Vary`. A value that is not a valid header value is skipped.
    pub fn write(&self, headers: &mut HeaderMap, preflight: bool) {
        let mut set = |name: HeaderName, value: &str| {
            if let Ok(value) = HeaderValue::from_str(value) {
                headers.insert(name, value);
            }
        };
        set(ACCESS_CONTROL_ALLOW_ORIGIN, &self.allow_origin);
        if self.allow_credentials {
            set(ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        }
        set(ACCESS_CONTROL_ALLOW_METHODS, &self.allow_methods);
        if preflight && let Some(allow) = &self.allow_headers {
            set(ACCESS_CONTROL_ALLOW_HEADERS, allow);
        }
        if let Some(expose) = &self.expose_headers {
            set(ACCESS_CONTROL_EXPOSE_HEADERS, expose);
        }
        if let Some(age) = self.max_age {
            set(ACCESS_CONTROL_MAX_AGE, &age.to_string());
        }
        headers.append(VARY, HeaderValue::from_static(CORS_VARY));
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResourceType {
    Bucket,
    Object,
}

impl ResourceType {
    pub fn as_str(self) -> &'static str {
        match self {
            ResourceType::Bucket => "BUCKET",
            ResourceType::Object => "OBJECT",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Preflight {
    Allowed(CorsGrant),
    Denied {
        status: StatusCode,
        code: &'static str,
        message: &'static str,
        method: Option<String>,
        resource_type: Option<ResourceType>,
    },
}

/// Answers an `OPTIONS` request with at most one `Store::bucket_cors` read. A missing or empty
/// `Origin` is S3's `400`; a missing bucket is S3's "Bucket not found"; no configuration, a stored
/// document that does not parse and a store error are all "CORS is not enabled" (the last two
/// logged), so they cannot be told apart. A header value that is not visible ASCII matches nothing.
pub async fn preflight(
    store: &Store,
    target: Option<&RequestTarget>,
    headers: &HeaderMap,
) -> Preflight {
    let Some(origin) = headers.get(ORIGIN).filter(|v| !v.is_empty()) else {
        return Preflight::Denied {
            status: StatusCode::BAD_REQUEST,
            code: "BadRequest",
            message: ORIGIN_NEEDED,
            method: None,
            resource_type: None,
        };
    };
    let request_method =
        visible(headers.get(ACCESS_CONTROL_REQUEST_METHOD)).filter(|m| !m.is_empty());
    let shown_method = shown_method(request_method).to_owned();
    let forbidden = |message, method: String, resource_type| Preflight::Denied {
        status: StatusCode::FORBIDDEN,
        code: "AccessForbidden",
        message,
        method: Some(method),
        resource_type: Some(resource_type),
    };
    let Some(target) = target else {
        return forbidden(BUCKET_NOT_FOUND, "OPTIONS".to_owned(), ResourceType::Bucket);
    };
    let stored = match store.bucket_cors(&target.bucket).await {
        Ok(stored) => stored,
        Err(StoreError::NoSuchBucket) => {
            return forbidden(BUCKET_NOT_FOUND, shown_method, ResourceType::Bucket);
        }
        Err(error) => {
            tracing::error!(bucket = %target.bucket, %error, "reading bucket cors for a preflight");
            None
        }
    };
    let config = stored.and_then(|text| {
        CorsConfig::from_json(&text)
            .inspect_err(|error| {
                tracing::error!(bucket = %target.bucket, %error, "stored bucket cors does not parse");
            })
            .ok()
    });
    let Some(config) = config else {
        return forbidden(CORS_NOT_ENABLED, shown_method, ResourceType::Bucket);
    };
    let resource_type = if target.key.is_some() {
        ResourceType::Object
    } else {
        ResourceType::Bucket
    };
    let request_headers = headers.get(ACCESS_CONTROL_REQUEST_HEADERS);
    let grant = match (
        visible(Some(origin)),
        request_method,
        visible(request_headers),
    ) {
        (Some(origin), Some(method), headers_value)
            if request_headers.is_none() || headers_value.is_some() =>
        {
            evaluate(
                &config,
                &CorsRequest {
                    origin,
                    method,
                    request_headers: headers_value,
                },
            )
        }
        _ => None,
    };
    match grant {
        Some(grant) => Preflight::Allowed(grant),
        None => forbidden(NOT_ALLOWED, shown_method, resource_type),
    }
}

/// A cross-origin request that names a bucket, remembered so its response can carry the grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CorsProbe {
    pub bucket: String,
    pub origin: String,
    pub method: String,
    pub request_headers: Option<String>,
}

/// `None` without a target or without a non-empty visible-ASCII `Origin`, so a request without
/// `Origin` costs no store read. The method is `Access-Control-Request-Method` when present, else
/// the request's; an opaque `Access-Control-Request-Method` or `-Headers` matches nothing.
pub fn probe(
    target: Option<&RequestTarget>,
    method: &Method,
    headers: &HeaderMap,
) -> Option<CorsProbe> {
    let origin = visible(headers.get(ORIGIN)).filter(|o| !o.is_empty())?;
    let target = target?;
    let request_method = headers.get(ACCESS_CONTROL_REQUEST_METHOD);
    let method = match request_method.filter(|m| !m.is_empty()) {
        None => method.as_str(),
        Some(_) => visible(request_method)?,
    };
    let request_headers = headers.get(ACCESS_CONTROL_REQUEST_HEADERS);
    let request_headers = match request_headers {
        None => None,
        Some(_) => Some(visible(request_headers)?.to_owned()),
    };
    Some(CorsProbe {
        bucket: target.bucket.clone(),
        origin: origin.to_owned(),
        method: method.to_owned(),
        request_headers,
    })
}

/// One `Store::bucket_cors` read. A missing bucket, no configuration, an unparseable document
/// (logged at debug) and a store error (logged) give no grant.
pub async fn grant_for(store: &Store, probe: &CorsProbe) -> Option<CorsGrant> {
    let stored = match store.bucket_cors(&probe.bucket).await {
        Ok(stored) => stored?,
        Err(StoreError::NoSuchBucket) => return None,
        Err(error) => {
            tracing::error!(bucket = %probe.bucket, %error, "reading bucket cors for a response");
            return None;
        }
    };
    let config = CorsConfig::from_json(&stored)
        .inspect_err(|error| {
            tracing::debug!(bucket = %probe.bucket, %error, "stored bucket cors does not parse");
        })
        .ok()?;
    evaluate(
        &config,
        &CorsRequest {
            origin: &probe.origin,
            method: &probe.method,
            request_headers: probe.request_headers.as_deref(),
        },
    )
}

pub fn preflight_response(answer: &Preflight) -> http::Response<Body> {
    match answer {
        Preflight::Allowed(grant) => {
            let mut resp = http::Response::new(Body::empty());
            let headers = resp.headers_mut();
            headers.insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
            grant.write(headers, true);
            resp
        }
        Preflight::Denied {
            status,
            code,
            message,
            method,
            resource_type,
        } => {
            let mut extra = Vec::with_capacity(2);
            if let Some(method) = method {
                extra.push(("Method", method.as_str()));
            }
            if let Some(resource_type) = resource_type {
                extra.push(("ResourceType", resource_type.as_str()));
            }
            error_response(*status, code, message, &extra)
        }
    }
}

const MAX_SHOWN_METHOD_LEN: usize = 32;

/// The method echoed in a denied preflight's `<Method>`: the requested method when it is an HTTP
/// token of at most 32 characters, else `OPTIONS`, so the error body stays small.
fn shown_method(request_method: Option<&str>) -> &str {
    let token = |m: &str| {
        m.len() <= MAX_SHOWN_METHOD_LEN
            && m.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    };
    request_method.filter(|m| token(m)).unwrap_or("OPTIONS")
}

/// The value when every byte is visible ASCII or a space.
fn visible(value: Option<&HeaderValue>) -> Option<&str> {
    let value = value?;
    value
        .as_bytes()
        .iter()
        .all(|&b| b.is_ascii_graphic() || b == b' ')
        .then(|| value.to_str().ok())
        .flatten()
}

fn wildcards(s: &str) -> usize {
    s.bytes().filter(|&b| b == b'*').count()
}

/// Requested names, trimmed, empties dropped, ASCII-lowercased; `None` when over the caps.
fn requested_headers(raw: Option<&str>) -> Option<Vec<String>> {
    let Some(raw) = raw else {
        return Some(Vec::new());
    };
    if raw.len() > MAX_REQUEST_HEADERS_LEN {
        return None;
    }
    let mut names = Vec::new();
    for name in raw.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        if names.len() == MAX_REQUEST_HEADER_NAMES {
            return None;
        }
        names.push(name.to_ascii_lowercase());
    }
    Some(names)
}

/// `value` equals `pattern`, except that the first `*` of `pattern` stands for any run of bytes
/// (also empty); anything after it is literal. `fold` compares ASCII case-insensitively.
fn wildcard_match(pattern: &str, value: &str, fold: bool) -> bool {
    let (pattern, value) = (pattern.as_bytes(), value.as_bytes());
    let same = |a: &[u8], b: &[u8]| {
        if fold {
            a.eq_ignore_ascii_case(b)
        } else {
            a == b
        }
    };
    match pattern.iter().position(|&b| b == b'*') {
        None => same(pattern, value),
        Some(star) => {
            let (prefix, suffix) = (&pattern[..star], &pattern[star + 1..]);
            value.len() >= prefix.len() + suffix.len()
                && same(prefix, &value[..prefix.len()])
                && same(suffix, &value[value.len() - suffix.len()..])
        }
    }
}

#[cfg(test)]
mod tests {
    use http::header::CONTENT_LENGTH;
    use mucket_store::StoreOptions;

    use super::*;

    fn rule(origins: &[&str], methods: &[&str], headers: &[&str]) -> CorsRule {
        CorsRule {
            id: None,
            allowed_origins: origins.iter().map(|s| (*s).to_owned()).collect(),
            allowed_methods: methods.iter().map(|s| (*s).to_owned()).collect(),
            allowed_headers: headers.iter().map(|s| (*s).to_owned()).collect(),
            expose_headers: Vec::new(),
            max_age_seconds: None,
        }
    }

    fn cfg(rules: Vec<CorsRule>) -> CorsConfig {
        CorsConfig { rules }
    }

    fn ask(
        cfg: &CorsConfig,
        origin: &str,
        method: &str,
        headers: Option<&str>,
    ) -> Option<CorsGrant> {
        evaluate(
            cfg,
            &CorsRequest {
                origin,
                method,
                request_headers: headers,
            },
        )
    }

    fn dto_rule(origins: &[&str], methods: &[&str]) -> CORSRule {
        CORSRule {
            allowed_origins: origins.iter().map(|s| (*s).to_owned()).collect(),
            allowed_methods: methods.iter().map(|s| (*s).to_owned()).collect(),
            ..CORSRule::default()
        }
    }

    fn dto(rules: Vec<CORSRule>) -> CORSConfiguration {
        CORSConfiguration { cors_rules: rules }
    }

    fn err(rules: Vec<CORSRule>) -> (String, String) {
        let e = CorsConfig::from_dto(&dto(rules)).unwrap_err();
        (
            e.code().as_str().to_owned(),
            e.message().unwrap_or_default().to_owned(),
        )
    }

    const MALFORMED: &str =
        "The XML you provided was not well-formed or did not validate against our published schema";

    // unverified: every rule's schema failures (MalformedXML) are reported before any value failure
    // (InvalidRequest); AWS's order across rules is not recorded.
    #[test]
    fn validation_rows() {
        let ok = || dto_rule(&["*"], &["GET"]);
        let malformed = |rules: Vec<CORSRule>| {
            assert_eq!(
                err(rules),
                ("MalformedXML".to_owned(), MALFORMED.to_owned())
            );
        };
        malformed(vec![]);
        malformed(vec![ok(); 101]);
        malformed(vec![dto_rule(&[], &["GET"])]);
        malformed(vec![dto_rule(&["*"], &[])]);
        malformed(vec![CORSRule {
            id: Some("i".repeat(256)),
            ..ok()
        }]);
        malformed(vec![CORSRule {
            max_age_seconds: Some(-1),
            ..ok()
        }]);
        malformed(vec![dto_rule(&["*"], &["PATCH"]), dto_rule(&[], &["GET"])]);

        assert_eq!(
            CorsConfig::from_dto(&dto(vec![ok(); 100]))
                .unwrap()
                .rules
                .len(),
            100
        );
        let long_id = CorsConfig::from_dto(&dto(vec![CORSRule {
            id: Some("é".repeat(255)),
            max_age_seconds: Some(0),
            ..ok()
        }]))
        .unwrap();
        assert_eq!(long_id.rules[0].max_age_seconds, Some(0));

        let (code, message) = err(vec![dto_rule(&["*"], &["PATCH"])]);
        assert_eq!(code, "InvalidRequest");
        assert!(
            message.ends_with("Unsupported method is PATCH"),
            "{message}"
        );
        assert_eq!(
            message,
            "Found unsupported HTTP method in CORS config. Unsupported method is PATCH"
        );
        assert_eq!(err(vec![dto_rule(&["*"], &["get"])]).0, "InvalidRequest");
        assert_eq!(
            err(vec![dto_rule(&["http://*.a.*"], &["GET"])]),
            (
                "InvalidRequest".to_owned(),
                r#"AllowedOrigin "http://*.a.*" can not have more than one wildcard."#.to_owned()
            )
        );
        assert_eq!(
            err(vec![CORSRule {
                allowed_headers: Some(vec!["x-*-*".to_owned()]),
                ..ok()
            }]),
            (
                "InvalidRequest".to_owned(),
                r#"AllowedHeader "x-*-*" can not have more than one wildcard."#.to_owned()
            )
        );
        assert_eq!(
            err(vec![CORSRule {
                expose_headers: Some(vec!["x-amz-*".to_owned()]),
                ..ok()
            }]),
            (
                "InvalidRequest".to_owned(),
                r#"ExposeHeader "x-amz-*" contains wildcard. We currently do not support wildcard for ExposeHeader."#
                    .to_owned()
            )
        );
        assert!(
            CorsConfig::from_dto(&dto(vec![dto_rule(&["*", "https://a.example"], &["GET"])]))
                .is_ok()
        );
        assert!(CorsConfig::from_dto(&dto(vec![dto_rule(&[""], &CORS_METHODS)])).is_ok());
    }

    #[test]
    fn from_dto_keeps_every_member() {
        let parsed = CorsConfig::from_dto(&dto(vec![CORSRule {
            allowed_headers: Some(vec!["x-AMZ-Meta-A".to_owned()]),
            expose_headers: Some(vec!["ETag".to_owned()]),
            id: Some("r1".to_owned()),
            max_age_seconds: Some(3000),
            ..dto_rule(&["HTTP://A.example"], &["PUT", "GET"])
        }]))
        .unwrap();
        assert_eq!(
            parsed.rules,
            vec![CorsRule {
                id: Some("r1".to_owned()),
                allowed_origins: vec!["HTTP://A.example".to_owned()],
                allowed_methods: vec!["PUT".to_owned(), "GET".to_owned()],
                allowed_headers: vec!["x-AMZ-Meta-A".to_owned()],
                expose_headers: vec!["ETag".to_owned()],
                max_age_seconds: Some(3000),
            }]
        );
    }

    #[test]
    fn json_round_trip_keeps_bytes() {
        let c = cfg(vec![
            CorsRule {
                id: Some("r1".to_owned()),
                expose_headers: vec!["ETag".to_owned()],
                max_age_seconds: Some(3000),
                ..rule(&["HTTP://A.example"], &["GET", "PUT"], &["x-AMZ-Meta-A"])
            },
            rule(&["*"], &["HEAD"], &[]),
        ]);
        assert_eq!(CorsConfig::from_json(&c.to_json()).unwrap(), c);

        let rules = c.to_dto();
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0].id.as_deref(), Some("r1"));
        assert_eq!(
            rules[0].allowed_headers,
            Some(vec!["x-AMZ-Meta-A".to_owned()])
        );
        assert_eq!(rules[0].expose_headers, Some(vec!["ETag".to_owned()]));
        assert_eq!(rules[0].max_age_seconds, Some(3000));
        assert_eq!(
            rules[0].allowed_origins,
            vec!["HTTP://A.example".to_owned()]
        );
        assert_eq!(
            rules[0].allowed_methods,
            vec!["GET".to_owned(), "PUT".to_owned()]
        );
        assert_eq!(rules[1].allowed_headers, None);
        assert_eq!(rules[1].expose_headers, None);
        assert_eq!(rules[1].id, None);
        assert_eq!(rules[1].max_age_seconds, None);
        assert_eq!(CorsConfig::from_dto(&dto(rules)).unwrap(), c);
    }

    #[test]
    fn origin_matching() {
        let matches = |pattern: &str, origin: &str| {
            ask(
                &cfg(vec![rule(&[pattern], &["GET"], &[])]),
                origin,
                "GET",
                None,
            )
            .is_some()
        };
        assert!(matches("*", "https://anything.example"));
        assert!(matches("*", ""));
        assert!(matches("https://a.example", "https://a.example"));
        assert!(!matches("https://a.example", "http://a.example"));
        assert!(!matches("https://a.example", "https://a.example/"));
        assert!(!matches("https://a.example", "HTTPS://A.EXAMPLE"));
        assert!(matches("http://*.example.com", "http://x.example.com"));
        assert!(matches("http://*.example.com", "http://.example.com"));
        assert!(!matches("http://*.example.com", "http://example.com"));
        assert!(!matches("http://*.example.com", "https://x.example.com"));
        assert!(matches("http://a*", "http://a"));
        assert!(!matches("ab*ba", "aba"));
        assert!(!matches("http://a?", "http://ab"));
        assert!(matches(
            "https://*.example.com",
            "https://evil.com/.example.com"
        ));
        assert!(!matches(
            "https://*.example.com",
            "https://a.example.com.evil.com"
        ));
        assert!(matches("*://example.com", "https://example.com"));
    }

    #[test]
    fn later_wildcards_are_literal() {
        assert!(wildcard_match("a*b*", "axb*", false));
        assert!(!wildcard_match("a*b*", "axbz", false));
    }

    #[test]
    fn method_matching_is_exact() {
        let c = cfg(vec![rule(&["*"], &["GET", "PUT"], &[])]);
        assert!(ask(&c, "o", "GET", None).is_some());
        assert!(ask(&c, "o", "PUT", None).is_some());
        assert!(ask(&c, "o", "get", None).is_none());
        assert!(ask(&c, "o", "DELETE", None).is_none());
    }

    #[test]
    fn every_requested_header_must_match() {
        let c = cfg(vec![rule(&["*"], &["GET"], &["content-type", "x-amz-*"])]);
        assert!(ask(&c, "o", "GET", Some("Content-Type")).is_some());
        assert!(ask(&c, "o", "GET", Some("x-AMZ-date,CONTENT-TYPE")).is_some());
        assert!(ask(&c, "o", "GET", Some("x-amz-date, authorization")).is_none());
        assert!(ask(&c, "o", "GET", Some(" , ")).is_some());
        assert!(ask(&c, "o", "GET", None).is_some());

        let mixed = cfg(vec![rule(&["*"], &["GET"], &["Content-Type", "X-Amz-*"])]);
        assert!(ask(&mixed, "o", "GET", Some("content-type,x-amz-date")).is_some());

        let none = cfg(vec![rule(&["*"], &["GET"], &[])]);
        assert!(ask(&none, "o", "GET", None).is_some());
        assert!(ask(&none, "o", "GET", Some("x-a")).is_none());

        let any = cfg(vec![rule(&["*"], &["GET"], &["*"])]);
        assert!(ask(&any, "o", "GET", Some("x-a, Authorization,content-type")).is_some());
    }

    #[test]
    fn requested_header_list_is_capped() {
        let any = cfg(vec![rule(&["*"], &["GET"], &["*"])]);
        let names = |n: usize| {
            (0..n)
                .map(|i| format!("x-h{i}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        assert!(ask(&any, "o", "GET", Some(&names(MAX_REQUEST_HEADER_NAMES))).is_some());
        assert!(ask(&any, "o", "GET", Some(&names(MAX_REQUEST_HEADER_NAMES + 1))).is_none());

        let exact = "x".repeat(MAX_REQUEST_HEADERS_LEN);
        assert!(ask(&any, "o", "GET", Some(&exact)).is_some());
        let long = "x".repeat(MAX_REQUEST_HEADERS_LEN + 1);
        assert!(ask(&any, "o", "GET", Some(&long)).is_none());
        let commas = ",".repeat(MAX_REQUEST_HEADERS_LEN);
        assert!(ask(&any, "o", "GET", Some(&commas)).is_some());
    }

    #[test]
    fn first_matching_rule_wins() {
        let c = cfg(vec![
            CorsRule {
                max_age_seconds: Some(10),
                ..rule(&["https://a.example"], &["GET"], &[])
            },
            CorsRule {
                max_age_seconds: Some(20),
                ..rule(&["*"], &["GET", "PUT"], &[])
            },
        ]);
        let first = ask(&c, "https://a.example", "GET", None).unwrap();
        assert_eq!(first.max_age, Some(10));
        assert_eq!(first.allow_origin, "https://a.example");
        assert!(first.allow_credentials);
        assert_eq!(first.allow_methods, "GET");

        let second = ask(&c, "https://a.example", "PUT", None).unwrap();
        assert_eq!(second.max_age, Some(20));
        assert_eq!(second.allow_origin, "*");
        assert!(!second.allow_credentials);
        assert_eq!(second.allow_methods, "GET, PUT");

        assert_eq!(ask(&c, "https://b.example", "DELETE", None), None);
    }

    #[test]
    fn a_rule_that_fails_on_headers_falls_through() {
        let c = cfg(vec![
            CorsRule {
                max_age_seconds: Some(1),
                ..rule(&["*"], &["GET"], &["x-a"])
            },
            CorsRule {
                max_age_seconds: Some(2),
                ..rule(&["*"], &["GET"], &["x-a", "x-b"])
            },
        ]);
        assert_eq!(ask(&c, "o", "GET", Some("x-a")).unwrap().max_age, Some(1));
        assert_eq!(
            ask(&c, "o", "GET", Some("x-a,x-b")).unwrap().max_age,
            Some(2)
        );
    }

    #[test]
    fn first_matching_origin_entry_decides_the_echo() {
        let echo = cfg(vec![rule(&["https://a.example", "*"], &["GET"], &[])]);
        let grant = ask(&echo, "https://a.example", "GET", None).unwrap();
        assert_eq!(grant.allow_origin, "https://a.example");
        assert!(grant.allow_credentials);
        assert_eq!(
            ask(&echo, "https://b.example", "GET", None)
                .unwrap()
                .allow_origin,
            "*"
        );
    }

    #[test]
    fn grant_fields() {
        let c = cfg(vec![rule(&["*"], &["GET"], &["*"])]);
        assert_eq!(
            ask(&c, "o", "GET", Some("X-B, x-a"))
                .unwrap()
                .allow_headers
                .as_deref(),
            Some("x-b, x-a")
        );
        assert_eq!(ask(&c, "o", "GET", None).unwrap().allow_headers, None);
        assert_eq!(ask(&c, "o", "GET", Some(" ,")).unwrap().allow_headers, None);
        assert_eq!(ask(&c, "o", "GET", None).unwrap().expose_headers, None);
        assert_eq!(ask(&c, "o", "GET", None).unwrap().max_age, None);

        let exposing = cfg(vec![CorsRule {
            expose_headers: vec!["ETag".to_owned(), "x-amz-request-id".to_owned()],
            ..rule(&["*"], &["GET"], &[])
        }]);
        assert_eq!(
            ask(&exposing, "o", "GET", None)
                .unwrap()
                .expose_headers
                .as_deref(),
            Some("ETag, x-amz-request-id")
        );

        let pattern = cfg(vec![rule(&["http://*.example.com"], &["GET"], &[])]);
        let grant = ask(&pattern, "http://x.example.com", "GET", None).unwrap();
        assert_eq!(grant.allow_origin, "http://x.example.com");
        assert!(grant.allow_credentials);
    }

    fn grant(allow_origin: &str) -> CorsGrant {
        CorsGrant {
            allow_origin: allow_origin.to_owned(),
            allow_credentials: allow_origin != "*",
            allow_methods: "GET, PUT".to_owned(),
            allow_headers: Some("x-a, x-b".to_owned()),
            expose_headers: Some("ETag".to_owned()),
            max_age: Some(3000),
        }
    }

    fn values(headers: &HeaderMap, name: &str) -> Vec<String> {
        headers
            .get_all(name)
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn write_headers() {
        let mut pre = HeaderMap::new();
        grant("https://a.example").write(&mut pre, true);
        assert_eq!(
            values(&pre, "access-control-allow-origin"),
            ["https://a.example"]
        );
        assert_eq!(values(&pre, "access-control-allow-methods"), ["GET, PUT"]);
        assert_eq!(values(&pre, "access-control-allow-headers"), ["x-a, x-b"]);
        assert_eq!(values(&pre, "access-control-expose-headers"), ["ETag"]);
        assert_eq!(values(&pre, "access-control-max-age"), ["3000"]);
        assert_eq!(values(&pre, "access-control-allow-credentials"), ["true"]);
        assert_eq!(values(&pre, "vary"), [CORS_VARY]);
        assert_eq!(pre.len(), 7);

        let mut actual = HeaderMap::new();
        actual.insert("vary", HeaderValue::from_static("Accept-Encoding"));
        grant("https://a.example").write(&mut actual, false);
        assert!(actual.get("access-control-allow-headers").is_none());
        assert_eq!(values(&actual, "vary"), ["Accept-Encoding", CORS_VARY]);
        assert_eq!(
            values(&actual, "access-control-allow-origin"),
            ["https://a.example"]
        );

        let mut star = HeaderMap::new();
        grant("*").write(&mut star, true);
        assert_eq!(values(&star, "access-control-allow-origin"), ["*"]);
        assert!(star.get("access-control-allow-credentials").is_none());

        let mut minimal = HeaderMap::new();
        CorsGrant {
            allow_headers: None,
            expose_headers: None,
            max_age: None,
            ..grant("*")
        }
        .write(&mut minimal, true);
        assert_eq!(minimal.len(), 3);

        let mut replaced = HeaderMap::new();
        replaced.insert(
            "access-control-allow-origin",
            HeaderValue::from_static("stale"),
        );
        grant("https://a.example").write(&mut replaced, false);
        assert_eq!(
            values(&replaced, "access-control-allow-origin"),
            ["https://a.example"]
        );
    }

    #[test]
    fn invalid_header_values_are_skipped() {
        let mut headers = HeaderMap::new();
        CorsGrant {
            allow_origin: "bad\norigin".to_owned(),
            ..grant("x")
        }
        .write(&mut headers, true);
        assert!(headers.get("access-control-allow-origin").is_none());
        assert_eq!(
            values(&headers, "access-control-allow-methods"),
            ["GET, PUT"]
        );
    }

    const NOT_ALLOWED_PREFIX: &str = "CORSResponse: This CORS request is not allowed.";

    fn hdr(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    fn object(bucket: &str, key: &str) -> RequestTarget {
        RequestTarget {
            bucket: bucket.to_owned(),
            key: Some(key.to_owned()),
            virtual_host: false,
        }
    }

    fn bucket_url(bucket: &str) -> RequestTarget {
        RequestTarget {
            bucket: bucket.to_owned(),
            key: None,
            virtual_host: false,
        }
    }

    async fn cors_store() -> (Store, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        let b = store.create_bucket("b").await.unwrap();
        let config = cfg(vec![rule(
            &["https://a.example"],
            &["GET", "PUT"],
            &["x-amz-*"],
        )]);
        store
            .set_bucket_cors(&b, Some(config.to_json()))
            .await
            .unwrap();
        store.create_bucket("plain").await.unwrap();
        let broken = store.create_bucket("broken").await.unwrap();
        store
            .set_bucket_cors(&broken, Some("{broken".to_owned()))
            .await
            .unwrap();
        (store, dir)
    }

    #[track_caller]
    fn denied(
        answer: &Preflight,
    ) -> (
        StatusCode,
        &'static str,
        &'static str,
        Option<&str>,
        Option<ResourceType>,
    ) {
        match answer {
            Preflight::Denied {
                status,
                code,
                message,
                method,
                resource_type,
            } => (*status, *code, *message, method.as_deref(), *resource_type),
            Preflight::Allowed(grant) => panic!("allowed: {grant:?}"),
        }
    }

    #[tokio::test]
    async fn preflight_answers() {
        let (store, _dir) = cors_store().await;
        let ask = hdr(&[
            ("origin", "https://a.example"),
            ("access-control-request-method", "PUT"),
            ("access-control-request-headers", "X-Amz-Date"),
        ]);
        let expected = Preflight::Allowed(CorsGrant {
            allow_origin: "https://a.example".to_owned(),
            allow_credentials: true,
            allow_methods: "GET, PUT".to_owned(),
            allow_headers: Some("x-amz-date".to_owned()),
            expose_headers: None,
            max_age: None,
        });
        assert_eq!(
            preflight(&store, Some(&object("b", "k")), &ask).await,
            expected
        );
        assert_eq!(
            preflight(&store, Some(&bucket_url("b")), &ask).await,
            expected
        );
    }

    #[tokio::test]
    async fn preflight_denials() {
        let (store, _dir) = cors_store().await;
        let origin = ("origin", "https://a.example");
        let put = ("access-control-request-method", "PUT");
        let forbidden = StatusCode::FORBIDDEN;

        for target in [Some(object("b", "k")), Some(object("nope", "k")), None] {
            for headers in [hdr(&[put]), hdr(&[("origin", ""), put])] {
                assert_eq!(
                    denied(&preflight(&store, target.as_ref(), &headers).await),
                    (
                        StatusCode::BAD_REQUEST,
                        "BadRequest",
                        "Insufficient information. Origin request header needed.",
                        None,
                        None
                    ),
                    "{target:?} {headers:?}"
                );
            }
        }

        let not_found = (
            forbidden,
            "AccessForbidden",
            "CORSResponse: Bucket not found",
            Some("OPTIONS"),
            Some(ResourceType::Bucket),
        );
        assert_eq!(
            denied(&preflight(&store, None, &hdr(&[origin, put])).await),
            not_found
        );
        assert_eq!(
            denied(&preflight(&store, Some(&object("nope", "k")), &hdr(&[origin, put])).await),
            (
                forbidden,
                "AccessForbidden",
                "CORSResponse: Bucket not found",
                Some("PUT"),
                Some(ResourceType::Bucket),
            )
        );

        let not_enabled = |method| {
            (
                forbidden,
                "AccessForbidden",
                "CORSResponse: CORS is not enabled for this bucket.",
                Some(method),
                Some(ResourceType::Bucket),
            )
        };
        for bucket in ["plain", "broken"] {
            assert_eq!(
                denied(&preflight(&store, Some(&object(bucket, "k")), &hdr(&[origin, put])).await),
                not_enabled("PUT"),
                "{bucket}"
            );
            assert_eq!(
                denied(&preflight(&store, Some(&object(bucket, "k")), &hdr(&[origin])).await),
                not_enabled("OPTIONS"),
                "{bucket}"
            );
        }

        let not_allowed = |answer: &Preflight, method: &str, resource: ResourceType| {
            let (status, code, message, m, r) = denied(answer);
            assert_eq!((status, code), (forbidden, "AccessForbidden"));
            assert!(message.starts_with(NOT_ALLOWED_PREFIX), "{message}");
            assert!(message.contains("evalution"), "{message}");
            assert_eq!((m, r), (Some(method), Some(resource)));
        };
        let k = object("b", "k");
        let evil = hdr(&[
            ("origin", "https://evil.example"),
            ("access-control-request-method", "GET"),
        ]);
        not_allowed(
            &preflight(&store, Some(&k), &evil).await,
            "GET",
            ResourceType::Object,
        );
        not_allowed(
            &preflight(&store, Some(&bucket_url("b")), &evil).await,
            "GET",
            ResourceType::Bucket,
        );
        not_allowed(
            &preflight(
                &store,
                Some(&k),
                &hdr(&[origin, ("access-control-request-method", "DELETE")]),
            )
            .await,
            "DELETE",
            ResourceType::Object,
        );
        not_allowed(
            &preflight(
                &store,
                Some(&k),
                &hdr(&[
                    origin,
                    put,
                    ("access-control-request-headers", "authorization"),
                ]),
            )
            .await,
            "PUT",
            ResourceType::Object,
        );
        not_allowed(
            &preflight(&store, Some(&k), &hdr(&[origin])).await,
            "OPTIONS",
            ResourceType::Object,
        );
    }

    #[tokio::test]
    async fn preflight_opaque_header_values_match_nothing() {
        let (store, _dir) = cors_store().await;
        let k = object("b", "k");
        let opaque = HeaderValue::from_bytes(b"https://a.example\xff").unwrap();
        let mut origin = hdr(&[("access-control-request-method", "PUT")]);
        origin.insert("origin", opaque.clone());
        let mut method = hdr(&[("origin", "https://a.example")]);
        method.insert(
            "access-control-request-method",
            HeaderValue::from_bytes(b"PUT\xff").unwrap(),
        );
        let mut headers = hdr(&[
            ("origin", "https://a.example"),
            ("access-control-request-method", "PUT"),
        ]);
        headers.insert(
            "access-control-request-headers",
            HeaderValue::from_bytes(b"x-amz-date\xff").unwrap(),
        );
        for (what, ask, method_field) in [
            ("origin", origin, "PUT"),
            ("method", method, "OPTIONS"),
            ("headers", headers, "PUT"),
        ] {
            let answer = preflight(&store, Some(&k), &ask).await;
            let (status, code, message, m, r) = denied(&answer);
            assert_eq!(
                (status, code),
                (StatusCode::FORBIDDEN, "AccessForbidden"),
                "{what}"
            );
            assert!(message.starts_with(NOT_ALLOWED_PREFIX), "{what}: {message}");
            assert_eq!(
                (m, r),
                (Some(method_field), Some(ResourceType::Object)),
                "{what}"
            );
        }
    }

    #[tokio::test]
    async fn preflight_store_error_is_not_enabled() {
        let (store, dir) = cors_store().await;
        rusqlite::Connection::open(dir.path().join("meta.sqlite"))
            .unwrap()
            .execute("UPDATE buckets SET cors = X'00' WHERE name = 'b'", [])
            .unwrap();
        assert!(store.bucket_cors("b").await.is_err());
        let ask = hdr(&[
            ("origin", "https://a.example"),
            ("access-control-request-method", "PUT"),
        ]);
        assert_eq!(
            denied(&preflight(&store, Some(&object("b", "k")), &ask).await),
            (
                StatusCode::FORBIDDEN,
                "AccessForbidden",
                "CORSResponse: CORS is not enabled for this bucket.",
                Some("PUT"),
                Some(ResourceType::Bucket),
            )
        );
    }

    #[tokio::test]
    async fn preflight_method_echo_is_capped() {
        let (store, _dir) = cors_store().await;
        let k = object("b", "k");
        let longest = "M".repeat(MAX_SHOWN_METHOD_LEN);
        let too_long = "M".repeat(MAX_SHOWN_METHOD_LEN + 1);
        for (method, shown) in [
            ("DELETE", "DELETE"),
            (longest.as_str(), longest.as_str()),
            (too_long.as_str(), "OPTIONS"),
            ("GE T", "OPTIONS"),
            ("<GET>", "OPTIONS"),
        ] {
            let ask = hdr(&[
                ("origin", "https://a.example"),
                ("access-control-request-method", method),
            ]);
            let answer = preflight(&store, Some(&k), &ask).await;
            let (status, _, _, m, _) = denied(&answer);
            assert_eq!(
                (status, m),
                (StatusCode::FORBIDDEN, Some(shown)),
                "{method}"
            );
        }
    }

    #[tokio::test]
    async fn preflight_origin_pins() {
        let (store, _dir) = cors_store().await;
        let k = object("b", "k");
        let put = ("access-control-request-method", "PUT");
        let first_allowed = hdr(&[
            ("origin", "https://a.example"),
            ("origin", "https://evil.example"),
            put,
        ]);
        assert!(matches!(
            preflight(&store, Some(&k), &first_allowed).await,
            Preflight::Allowed(grant) if grant.allow_origin == "https://a.example"
        ));
        let first_denied = hdr(&[
            ("origin", "https://evil.example"),
            ("origin", "https://a.example"),
            put,
        ]);
        let inner_space = hdr(&[("origin", "https://a .example"), put]);
        for ask in [first_denied, inner_space] {
            let (status, _, message, _, _) = denied(&preflight(&store, Some(&k), &ask).await);
            assert_eq!(status, StatusCode::FORBIDDEN, "{ask:?}");
            assert!(message.starts_with(NOT_ALLOWED_PREFIX), "{ask:?}");
        }
        assert_eq!(
            probe(
                Some(&k),
                &Method::GET,
                &hdr(&[("origin", "https://x"), ("origin", "https://y")])
            )
            .map(|p| p.origin),
            Some("https://x".to_owned())
        );
        assert_eq!(
            probe(
                Some(&k),
                &Method::GET,
                &hdr(&[("origin", "https://a .example")])
            )
            .map(|p| p.origin),
            Some("https://a .example".to_owned())
        );
    }

    #[tokio::test]
    async fn preflight_responses() {
        let grant = CorsGrant {
            allow_origin: "https://a.example".to_owned(),
            allow_credentials: true,
            allow_methods: "GET".to_owned(),
            allow_headers: None,
            expose_headers: None,
            max_age: None,
        };
        let mut ok = preflight_response(&Preflight::Allowed(grant));
        assert_eq!(ok.status(), StatusCode::OK);
        assert_eq!(ok.headers()[CONTENT_LENGTH], "0");
        assert_eq!(
            ok.headers()[ACCESS_CONTROL_ALLOW_ORIGIN],
            "https://a.example"
        );
        assert_eq!(ok.headers()[VARY], CORS_VARY);
        assert!(ok.body_mut().bytes().unwrap().is_empty());

        let mut no = preflight_response(&Preflight::Denied {
            status: StatusCode::FORBIDDEN,
            code: "AccessForbidden",
            message: "m",
            method: Some("PUT".to_owned()),
            resource_type: Some(ResourceType::Object),
        });
        assert_eq!(no.status(), StatusCode::FORBIDDEN);
        assert!(no.headers().get(VARY).is_none());
        assert_eq!(
            no.body_mut().bytes().unwrap(),
            concat!(
                r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessForbidden</Code>"#,
                "<Message>m</Message><Method>PUT</Method><ResourceType>OBJECT</ResourceType></Error>"
            )
        );
        let mut bad = preflight_response(&Preflight::Denied {
            status: StatusCode::BAD_REQUEST,
            code: "BadRequest",
            message: "m",
            method: None,
            resource_type: None,
        });
        assert_eq!(
            bad.body_mut().bytes().unwrap(),
            concat!(
                r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>BadRequest</Code>"#,
                "<Message>m</Message></Error>"
            )
        );
    }

    #[test]
    fn probe_rules() {
        let target = object("b", "k");
        let origin = ("origin", "https://a.example");
        assert_eq!(probe(Some(&target), &Method::GET, &hdr(&[])), None);
        assert_eq!(probe(None, &Method::GET, &hdr(&[origin])), None);
        assert_eq!(
            probe(Some(&target), &Method::GET, &hdr(&[("origin", "")])),
            None
        );
        let mut opaque = HeaderMap::new();
        opaque.insert(ORIGIN, HeaderValue::from_bytes(b"https://\xff").unwrap());
        assert_eq!(probe(Some(&target), &Method::GET, &opaque), None);
        assert_eq!(
            probe(Some(&target), &Method::GET, &hdr(&[origin])),
            Some(CorsProbe {
                bucket: "b".to_owned(),
                origin: "https://a.example".to_owned(),
                method: "GET".to_owned(),
                request_headers: None,
            })
        );
        assert_eq!(
            probe(
                Some(&bucket_url("b")),
                &Method::HEAD,
                &hdr(&[origin, ("access-control-request-method", "PUT")])
            )
            .map(|p| p.method),
            Some("PUT".to_owned())
        );
        assert_eq!(
            probe(
                Some(&target),
                &Method::GET,
                &hdr(&[origin, ("access-control-request-method", "")])
            )
            .map(|p| p.method),
            Some("GET".to_owned())
        );
        assert_eq!(
            probe(
                Some(&target),
                &Method::GET,
                &hdr(&[origin, ("access-control-request-headers", "X-Amz-Date")])
            )
            .and_then(|p| p.request_headers),
            Some("X-Amz-Date".to_owned())
        );
    }

    #[tokio::test]
    async fn grant_for_is_silent_on_errors() {
        let (store, _dir) = cors_store().await;
        let ask = |bucket: &str, method: &str, request_headers: Option<&str>| CorsProbe {
            bucket: bucket.to_owned(),
            origin: "https://a.example".to_owned(),
            method: method.to_owned(),
            request_headers: request_headers.map(str::to_owned),
        };
        assert_eq!(grant_for(&store, &ask("nope", "GET", None)).await, None);
        assert_eq!(grant_for(&store, &ask("plain", "GET", None)).await, None);
        assert_eq!(grant_for(&store, &ask("broken", "GET", None)).await, None);
        assert_eq!(grant_for(&store, &ask("b", "DELETE", None)).await, None);
        assert_eq!(
            grant_for(&store, &ask("b", "GET", Some("x-other"))).await,
            None
        );
        assert_eq!(
            grant_for(&store, &ask("b", "GET", None)).await,
            Some(CorsGrant {
                allow_origin: "https://a.example".to_owned(),
                allow_credentials: true,
                allow_methods: "GET, PUT".to_owned(),
                allow_headers: None,
                expose_headers: None,
                max_age: None,
            })
        );
    }

    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self, bound: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ((self.0 >> 33) as usize) % bound
        }

        fn text(&mut self, alphabet: &[u8], max_len: usize) -> Vec<u8> {
            let len = self.next(max_len + 1);
            (0..len)
                .map(|_| alphabet[self.next(alphabet.len())])
                .collect()
        }
    }

    fn reference_glob(pattern: &[u8], value: &[u8], fold: bool) -> bool {
        let same = |a: u8, b: u8| {
            if fold {
                a.eq_ignore_ascii_case(&b)
            } else {
                a == b
            }
        };
        match pattern.split_first() {
            None => value.is_empty(),
            Some((b'*', rest)) => {
                (0..=value.len()).any(|i| reference_glob(rest, &value[i..], fold))
            }
            Some((&p, rest)) => value
                .split_first()
                .is_some_and(|(&v, tail)| same(p, v) && reference_glob(rest, tail, fold)),
        }
    }

    #[test]
    fn single_wildcard_agrees_with_reference() {
        let mut rng = Lcg(0x5eed);
        for _ in 0..20_000 {
            let mut pattern = rng.text(b"aAb.", 6);
            if rng.next(3) > 0 {
                let at = rng.next(pattern.len() + 1);
                pattern.insert(at, b'*');
            }
            let value = rng.text(b"aAb.*", 8);
            let pattern = String::from_utf8(pattern).unwrap();
            let value = String::from_utf8(value).unwrap();
            assert_eq!(
                wildcard_match(&pattern, &value, false),
                reference_glob(pattern.as_bytes(), value.as_bytes(), false),
                "case-sensitive {pattern:?} vs {value:?}"
            );
            assert_eq!(
                wildcard_match(&pattern, &value, true),
                reference_glob(pattern.as_bytes(), value.as_bytes(), true),
                "case-insensitive {pattern:?} vs {value:?}"
            );
        }
    }
}
