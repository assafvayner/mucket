//! Bucket CORS: the stored model, PutBucketCors validation and the rule matcher shared by preflight
//! and actual requests. Pure: no I/O.

use http::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE, HeaderName,
    VARY,
};
use http::{HeaderMap, HeaderValue};
use s3s::dto::{CORSConfiguration, CORSRule};
use s3s::{S3Result, s3_error};
use serde::{Deserialize, Serialize};

pub const MAX_CORS_RULES: usize = 100;
pub const MAX_CORS_ID_LEN: usize = 255;
pub const CORS_METHODS: [&str; 5] = ["GET", "PUT", "POST", "DELETE", "HEAD"];
pub const CORS_VARY: &str = "Origin, Access-Control-Request-Headers, Access-Control-Request-Method";
/// An `Access-Control-Request-Headers` value longer than this matches no rule.
pub const MAX_REQUEST_HEADERS_LEN: usize = 8_192;
/// More non-empty names than this in `Access-Control-Request-Headers` match no rule.
pub const MAX_REQUEST_HEADER_NAMES: usize = 64;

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
