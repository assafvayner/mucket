//! Bucket website configuration: the stored model and PutBucketWebsite validation.
//!
//! Every value the website endpoint may later put in a `Location` header is checked here:
//! `HostName` is visible ASCII; keys, prefixes and the index suffix are any text without a
//! control character (the endpoint percent-encodes them).

use s3s::dto::{
    Condition, ErrorDocument, GetBucketWebsiteOutput, IndexDocument, Redirect,
    RedirectAllRequestsTo, RoutingRule as DtoRule, WebsiteConfiguration,
};
use s3s::{S3Result, s3_error};
use serde::{Deserialize, Serialize};

pub const MAX_ROUTING_RULES: usize = 50;
pub const MAX_KEY_LEN: usize = 1_024;
pub const MAX_HOST_NAME_LEN: usize = 255;
pub const REDIRECT_CODES: [u16; 7] = [301, 302, 303, 304, 305, 307, 308];

const MALFORMED_XML: &str =
    "The XML you provided was not well-formed or did not validate against our published schema";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Http,
    Https,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Http => "http",
            Protocol::Https => "https",
        }
    }

    fn parse(value: &s3s::dto::Protocol) -> S3Result<Protocol> {
        match value.as_str() {
            "http" => Ok(Protocol::Http),
            "https" => Ok(Protocol::Https),
            _ => Err(s3_error!(
                InvalidRequest,
                "Invalid protocol, protocol can be http or https. If not defined the protocol will be selected automatically."
            )),
        }
    }

    fn to_dto(self) -> s3s::dto::Protocol {
        s3s::dto::Protocol::from_static(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedirectAll {
    pub host_name: String,
    pub protocol: Option<Protocol>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleRedirect {
    pub protocol: Option<Protocol>,
    pub host_name: Option<String>,
    pub replace_key_prefix_with: Option<String>,
    pub replace_key_with: Option<String>,
    pub http_redirect_code: Option<u16>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingRule {
    pub key_prefix: Option<String>,
    pub error_code: Option<u16>,
    pub redirect: RuleRedirect,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebsiteConfig {
    pub index_suffix: Option<String>,
    pub error_key: Option<String>,
    pub redirect_all: Option<RedirectAll>,
    pub rules: Vec<RoutingRule>,
}

impl WebsiteConfig {
    /// The rows of "Validation" in order; each row is checked over the whole document before the
    /// next, so the first failing row wins.
    pub fn from_dto(dto: &WebsiteConfiguration) -> S3Result<WebsiteConfig> {
        if let Some(all) = &dto.redirect_all_requests_to {
            if dto.index_document.is_some()
                || dto.error_document.is_some()
                || dto.routing_rules.is_some()
            {
                return Err(s3_error!(
                    InvalidArgument,
                    "RedirectAllRequestsTo cannot be provided in conjunction with other Routing Rules."
                ));
            }
            if !valid_host_name(&all.host_name) {
                return Err(malformed());
            }
            let protocol = all.protocol.as_ref().map(Protocol::parse).transpose()?;
            return Ok(WebsiteConfig {
                index_suffix: None,
                error_key: None,
                redirect_all: Some(RedirectAll {
                    host_name: all.host_name.clone(),
                    protocol,
                }),
                rules: Vec::new(),
            });
        }
        let Some(index) = &dto.index_document else {
            return Err(s3_error!(
                InvalidArgument,
                "A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty"
            ));
        };
        if index.suffix.contains('/') || !valid_key(&index.suffix) {
            return Err(s3_error!(
                InvalidArgument,
                "The IndexDocument Suffix is not well formed"
            ));
        }
        let rules: &[DtoRule] = dto.routing_rules.as_deref().unwrap_or_default();
        if dto
            .error_document
            .as_ref()
            .is_some_and(|e| !valid_key(&e.key))
            || dto.routing_rules.as_ref().is_some_and(Vec::is_empty)
            || rules.iter().any(|r| !well_formed(r))
        {
            return Err(malformed());
        }
        let protocols = rules
            .iter()
            .map(|r| {
                r.redirect
                    .protocol
                    .as_ref()
                    .map(Protocol::parse)
                    .transpose()
            })
            .collect::<S3Result<Vec<_>>>()?;
        if rules.iter().any(|r| {
            r.redirect.replace_key_prefix_with.is_some() && r.redirect.replace_key_with.is_some()
        }) {
            return Err(s3_error!(
                InvalidRequest,
                "You can only define ReplaceKeyPrefix or ReplaceKey but not both."
            ));
        }
        if rules.iter().any(|r| {
            r.condition.as_ref().is_some_and(|c| {
                c.key_prefix_equals.is_none() && c.http_error_code_returned_equals.is_none()
            })
        }) {
            return Err(s3_error!(
                InvalidRequest,
                "Condition cannot be empty. To redirect all requests without a condition, the condition element shouldn't be present."
            ));
        }
        let mut redirect_codes = Vec::with_capacity(rules.len());
        for rule in rules {
            let code = match &rule.redirect.http_redirect_code {
                None => None,
                Some(v) => Some(
                    three_digits(v)
                        .filter(|c| REDIRECT_CODES.contains(c))
                        .ok_or_else(|| {
                            s3_error!(
                                InvalidRequest,
                                "The provided HTTP redirect code ({v}) is not valid. Valid codes are 3XX except 300."
                            )
                        })?,
                ),
            };
            redirect_codes.push(code);
        }
        let mut error_codes = Vec::with_capacity(rules.len());
        for rule in rules {
            let code = match rule
                .condition
                .as_ref()
                .and_then(|c| c.http_error_code_returned_equals.as_ref())
            {
                None => None,
                Some(v) => Some(
                    three_digits(v)
                        .filter(|c| (400..=599).contains(c))
                        .ok_or_else(|| {
                            s3_error!(
                                InvalidRequest,
                                "The provided HTTP error code ({v}) is not valid. Valid codes are 4XX or 5XX."
                            )
                        })?,
                ),
            };
            error_codes.push(code);
        }
        if rules.len() > MAX_ROUTING_RULES {
            return Err(s3_error!(
                InvalidRequest,
                "{} routing rules provided, the number of routing rules in a website configuration is limited to {MAX_ROUTING_RULES}.",
                rules.len()
            ));
        }
        let rules = rules
            .iter()
            .zip(protocols)
            .zip(redirect_codes)
            .zip(error_codes)
            .map(|(((rule, protocol), http_redirect_code), error_code)| {
                let redirect = &rule.redirect;
                RoutingRule {
                    key_prefix: rule
                        .condition
                        .as_ref()
                        .and_then(|c| c.key_prefix_equals.clone()),
                    error_code,
                    redirect: RuleRedirect {
                        protocol,
                        host_name: redirect.host_name.clone(),
                        replace_key_prefix_with: redirect.replace_key_prefix_with.clone(),
                        replace_key_with: redirect.replace_key_with.clone(),
                        http_redirect_code,
                    },
                }
            })
            .collect();
        Ok(WebsiteConfig {
            index_suffix: Some(index.suffix.clone()),
            error_key: dto.error_document.as_ref().map(|e| e.key.clone()),
            redirect_all: None,
            rules,
        })
    }

    pub fn to_output(&self) -> GetBucketWebsiteOutput {
        GetBucketWebsiteOutput {
            error_document: self.error_key.clone().map(|key| ErrorDocument { key }),
            index_document: self
                .index_suffix
                .clone()
                .map(|suffix| IndexDocument { suffix }),
            redirect_all_requests_to: self.redirect_all.as_ref().map(|all| RedirectAllRequestsTo {
                host_name: all.host_name.clone(),
                protocol: all.protocol.map(Protocol::to_dto),
            }),
            routing_rules: (!self.rules.is_empty())
                .then(|| self.rules.iter().map(RoutingRule::to_dto).collect()),
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("website configuration serializes")
    }

    pub fn from_json(text: &str) -> Result<WebsiteConfig, serde_json::Error> {
        serde_json::from_str(text)
    }
}

impl RoutingRule {
    fn to_dto(&self) -> DtoRule {
        let condition =
            (self.key_prefix.is_some() || self.error_code.is_some()).then(|| Condition {
                http_error_code_returned_equals: self.error_code.map(|c| c.to_string()),
                key_prefix_equals: self.key_prefix.clone(),
            });
        let r = &self.redirect;
        DtoRule {
            condition,
            redirect: Redirect {
                host_name: r.host_name.clone(),
                http_redirect_code: r.http_redirect_code.map(|c| c.to_string()),
                protocol: r.protocol.map(Protocol::to_dto),
                replace_key_prefix_with: r.replace_key_prefix_with.clone(),
                replace_key_with: r.replace_key_with.clone(),
            },
        }
    }
}

fn malformed() -> s3s::S3Error {
    s3_error!(MalformedXML, "{MALFORMED_XML}")
}

/// Schema-level checks of one rule: a `Redirect` with at least one child and bounded values
/// without control characters.
fn well_formed(rule: &DtoRule) -> bool {
    let r = &rule.redirect;
    let has_child = r.host_name.is_some()
        || r.http_redirect_code.is_some()
        || r.protocol.is_some()
        || r.replace_key_prefix_with.is_some()
        || r.replace_key_with.is_some();
    let optional_key = |v: &Option<String>| v.as_deref().is_none_or(bounded_text);
    has_child
        && r.host_name.as_deref().is_none_or(valid_host_name)
        && optional_key(&r.replace_key_prefix_with)
        && optional_key(&r.replace_key_with)
        && rule
            .condition
            .as_ref()
            .is_none_or(|c| optional_key(&c.key_prefix_equals))
}

/// Non-empty, at most `MAX_KEY_LEN` bytes, no control character.
fn valid_key(key: &str) -> bool {
    !key.is_empty() && bounded_text(key)
}

fn bounded_text(text: &str) -> bool {
    text.len() <= MAX_KEY_LEN && !text.chars().any(char::is_control)
}

/// Non-empty, at most `MAX_HOST_NAME_LEN` bytes of visible ASCII.
fn valid_host_name(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= MAX_HOST_NAME_LEN
        && host.bytes().all(|b| b.is_ascii_graphic())
}

fn three_digits(value: &str) -> Option<u16> {
    (value.len() == 3 && value.bytes().all(|b| b.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

#[cfg(test)]
mod tests {
    use s3s::S3ErrorCode;

    use super::*;

    fn index(suffix: &str) -> Option<IndexDocument> {
        Some(IndexDocument {
            suffix: suffix.to_owned(),
        })
    }

    fn error_doc(key: &str) -> Option<ErrorDocument> {
        Some(ErrorDocument {
            key: key.to_owned(),
        })
    }

    fn all(host: &str, protocol: Option<&str>) -> Option<RedirectAllRequestsTo> {
        Some(RedirectAllRequestsTo {
            host_name: host.to_owned(),
            protocol: protocol.map(|p| s3s::dto::Protocol::from(p.to_owned())),
        })
    }

    fn redirect() -> Redirect {
        Redirect {
            host_name: None,
            http_redirect_code: None,
            protocol: None,
            replace_key_prefix_with: None,
            replace_key_with: None,
        }
    }

    fn host_redirect(host: &str) -> Redirect {
        Redirect {
            host_name: Some(host.to_owned()),
            ..redirect()
        }
    }

    fn rule(prefix: Option<&str>, error: Option<&str>, redirect: Redirect) -> DtoRule {
        let condition = (prefix.is_some() || error.is_some()).then(|| Condition {
            http_error_code_returned_equals: error.map(str::to_owned),
            key_prefix_equals: prefix.map(str::to_owned),
        });
        DtoRule {
            condition,
            redirect,
        }
    }

    fn config(index_suffix: Option<&str>, rules: Option<Vec<DtoRule>>) -> WebsiteConfiguration {
        WebsiteConfiguration {
            error_document: None,
            index_document: index_suffix.and_then(index),
            redirect_all_requests_to: None,
            routing_rules: rules,
        }
    }

    fn with_rule(rule: DtoRule) -> WebsiteConfiguration {
        config(Some("index.html"), Some(vec![rule]))
    }

    #[track_caller]
    fn refused(dto: &WebsiteConfiguration, code: S3ErrorCode, message: Option<&str>) {
        let err = WebsiteConfig::from_dto(dto).expect_err("refused");
        assert_eq!(err.code(), &code, "{dto:?}");
        if let Some(message) = message {
            assert_eq!(err.message(), Some(message), "{dto:?}");
        }
    }

    #[track_caller]
    fn accepted(dto: &WebsiteConfiguration) -> WebsiteConfig {
        WebsiteConfig::from_dto(dto).unwrap_or_else(|e| panic!("{dto:?}: {e:?}"))
    }

    #[test]
    fn validation_rows() {
        use S3ErrorCode::{InvalidArgument, InvalidRequest, MalformedXML};
        const CONJUNCTION: &str =
            "RedirectAllRequestsTo cannot be provided in conjunction with other Routing Rules.";
        const NO_INDEX: &str =
            "A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty";
        const SUFFIX: &str = "The IndexDocument Suffix is not well formed";
        const PROTOCOL: &str = "Invalid protocol, protocol can be http or https. If not defined the protocol will be selected automatically.";
        const BOTH_REPLACE: &str =
            "You can only define ReplaceKeyPrefix or ReplaceKey but not both.";
        const EMPTY_CONDITION: &str = "Condition cannot be empty. To redirect all requests without a condition, the condition element shouldn't be present.";
        let redirect_all = WebsiteConfiguration {
            redirect_all_requests_to: all("example.com", None),
            ..config(None, None)
        };

        for other in [
            WebsiteConfiguration {
                index_document: index("index.html"),
                ..redirect_all.clone()
            },
            WebsiteConfiguration {
                error_document: error_doc("e.html"),
                ..redirect_all.clone()
            },
            WebsiteConfiguration {
                routing_rules: Some(vec![rule(None, None, host_redirect("h"))]),
                ..redirect_all.clone()
            },
        ] {
            refused(&other, InvalidArgument, Some(CONJUNCTION));
        }
        refused(&config(None, None), InvalidArgument, Some(NO_INDEX));
        refused(
            &WebsiteConfiguration {
                error_document: error_doc("e.html"),
                ..config(None, None)
            },
            InvalidArgument,
            Some(NO_INDEX),
        );
        for suffix in ["", "a/b", "a\nb", &"s".repeat(1_025)] {
            refused(&config(Some(suffix), None), InvalidArgument, Some(SUFFIX));
        }
        for key in ["", &"k".repeat(1_025), "e\r\n.html"] {
            refused(
                &WebsiteConfiguration {
                    error_document: error_doc(key),
                    ..config(Some("index.html"), None)
                },
                MalformedXML,
                None,
            );
        }
        for host in ["", "a b", "h\r\nx", "hé", &"h".repeat(256)] {
            refused(
                &WebsiteConfiguration {
                    redirect_all_requests_to: all(host, None),
                    ..config(None, None)
                },
                MalformedXML,
                None,
            );
            refused(
                &with_rule(rule(None, None, host_redirect(host))),
                MalformedXML,
                None,
            );
        }
        refused(
            &config(Some("index.html"), Some(vec![])),
            MalformedXML,
            None,
        );
        refused(&with_rule(rule(None, None, redirect())), MalformedXML, None);
        for long in ["k".repeat(1_025), "a\u{7}b".to_owned()] {
            refused(
                &with_rule(rule(
                    None,
                    None,
                    Redirect {
                        replace_key_with: Some(long.clone()),
                        ..redirect()
                    },
                )),
                MalformedXML,
                None,
            );
            refused(
                &with_rule(rule(
                    None,
                    None,
                    Redirect {
                        replace_key_prefix_with: Some(long.clone()),
                        ..redirect()
                    },
                )),
                MalformedXML,
                None,
            );
            refused(
                &with_rule(rule(Some(&long), None, host_redirect("h"))),
                MalformedXML,
                None,
            );
        }
        refused(
            &with_rule(rule(
                None,
                None,
                Redirect {
                    protocol: Some(s3s::dto::Protocol::from("ftp".to_owned())),
                    ..redirect()
                },
            )),
            InvalidRequest,
            Some(PROTOCOL),
        );
        refused(
            &WebsiteConfiguration {
                redirect_all_requests_to: all("example.com", Some("ftp")),
                ..config(None, None)
            },
            InvalidRequest,
            Some(PROTOCOL),
        );
        refused(
            &with_rule(rule(
                None,
                None,
                Redirect {
                    replace_key_prefix_with: Some("a/".to_owned()),
                    replace_key_with: Some("b".to_owned()),
                    ..redirect()
                },
            )),
            InvalidRequest,
            Some(BOTH_REPLACE),
        );
        refused(
            &with_rule(DtoRule {
                condition: Some(Condition {
                    http_error_code_returned_equals: None,
                    key_prefix_equals: None,
                }),
                redirect: host_redirect("h"),
            }),
            InvalidRequest,
            Some(EMPTY_CONDITION),
        );
        for code in ["300", "314", "399", "200", "abc", "400", "+301", "0301"] {
            refused(
                &with_rule(rule(
                    None,
                    None,
                    Redirect {
                        http_redirect_code: Some(code.to_owned()),
                        ..redirect()
                    },
                )),
                InvalidRequest,
                Some(&format!(
                    "The provided HTTP redirect code ({code}) is not valid. Valid codes are 3XX except 300."
                )),
            );
        }
        for code in ["399", "600", "x"] {
            refused(
                &with_rule(rule(None, Some(code), host_redirect("h"))),
                InvalidRequest,
                Some(&format!(
                    "The provided HTTP error code ({code}) is not valid. Valid codes are 4XX or 5XX."
                )),
            );
        }
        let many = |n: usize| {
            config(
                Some("index.html"),
                Some(
                    (0..n)
                        .map(|i| rule(Some(&format!("p{i}/")), None, host_redirect("h")))
                        .collect(),
                ),
            )
        };
        let err = WebsiteConfig::from_dto(&many(51)).unwrap_err();
        assert_eq!(err.code(), &InvalidRequest);
        assert_eq!(
            err.message(),
            Some(
                "51 routing rules provided, the number of routing rules in a website configuration is limited to 50."
            )
        );

        assert_eq!(
            accepted(&config(Some("index.html"), None)),
            WebsiteConfig {
                index_suffix: Some("index.html".to_owned()),
                error_key: None,
                redirect_all: None,
                rules: vec![],
            }
        );
        let with_error = accepted(&WebsiteConfiguration {
            error_document: error_doc("e.html"),
            ..config(Some("index.html"), None)
        });
        assert_eq!(with_error.error_key.as_deref(), Some("e.html"));
        assert_eq!(
            accepted(&WebsiteConfiguration {
                redirect_all_requests_to: all("example.com", None),
                ..config(None, None)
            })
            .redirect_all,
            Some(RedirectAll {
                host_name: "example.com".to_owned(),
                protocol: None,
            })
        );
        assert_eq!(
            accepted(&WebsiteConfiguration {
                redirect_all_requests_to: all("example.com:8080", Some("https")),
                ..config(None, None)
            })
            .redirect_all,
            Some(RedirectAll {
                host_name: "example.com:8080".to_owned(),
                protocol: Some(Protocol::Https),
            })
        );
        assert_eq!(accepted(&many(50)).rules.len(), 50);
        for code in [301, 302, 303, 304, 305, 307, 308] {
            let c = accepted(&with_rule(rule(
                None,
                None,
                Redirect {
                    http_redirect_code: Some(code.to_string()),
                    ..redirect()
                },
            )));
            assert_eq!(c.rules[0].redirect.http_redirect_code, Some(code));
        }
        for code in [404, 503] {
            let c = accepted(&with_rule(rule(
                None,
                Some(&code.to_string()),
                host_redirect("h"),
            )));
            assert_eq!(c.rules[0].error_code, Some(code));
        }
        let unconditional = accepted(&with_rule(rule(None, None, host_redirect("h"))));
        assert_eq!(unconditional.rules[0].key_prefix, None);
        assert_eq!(unconditional.rules[0].error_code, None);
        let unicode = accepted(&WebsiteConfiguration {
            error_document: error_doc("erreur/é.html"),
            ..with_rule(rule(
                Some("ü/"),
                None,
                Redirect {
                    replace_key_prefix_with: Some("ö/".to_owned()),
                    ..redirect()
                },
            ))
        });
        assert_eq!(unicode.error_key.as_deref(), Some("erreur/é.html"));
        assert_eq!(
            unicode.rules[0].redirect.replace_key_prefix_with.as_deref(),
            Some("ö/")
        );
        let empty_prefix = accepted(&with_rule(rule(
            Some("docs/"),
            None,
            Redirect {
                replace_key_prefix_with: Some(String::new()),
                ..redirect()
            },
        )));
        assert_eq!(
            empty_prefix.rules[0]
                .redirect
                .replace_key_prefix_with
                .as_deref(),
            Some("")
        );
    }

    #[test]
    fn dto_and_json_round_trip() {
        let dto = WebsiteConfiguration {
            error_document: error_doc("err/404.html"),
            index_document: index("index.html"),
            redirect_all_requests_to: None,
            routing_rules: Some(vec![
                rule(
                    Some("docs/"),
                    None,
                    Redirect {
                        host_name: Some("h.example".to_owned()),
                        http_redirect_code: Some("302".to_owned()),
                        protocol: Some(s3s::dto::Protocol::from_static(s3s::dto::Protocol::HTTPS)),
                        replace_key_prefix_with: Some("documents/".to_owned()),
                        replace_key_with: None,
                    },
                ),
                rule(
                    None,
                    Some("404"),
                    Redirect {
                        replace_key_with: Some("missing.html".to_owned()),
                        ..redirect()
                    },
                ),
            ]),
        };
        let c = accepted(&dto);
        assert_eq!(c.rules.len(), 2);
        assert_eq!(
            c.rules[0],
            RoutingRule {
                key_prefix: Some("docs/".to_owned()),
                error_code: None,
                redirect: RuleRedirect {
                    protocol: Some(Protocol::Https),
                    host_name: Some("h.example".to_owned()),
                    replace_key_prefix_with: Some("documents/".to_owned()),
                    replace_key_with: None,
                    http_redirect_code: Some(302),
                },
            }
        );
        let out = c.to_output();
        assert_eq!(out.error_document, dto.error_document);
        assert_eq!(out.index_document, dto.index_document);
        assert_eq!(out.redirect_all_requests_to, None);
        assert_eq!(out.routing_rules, dto.routing_rules);
        assert_eq!(WebsiteConfig::from_json(&c.to_json()).unwrap(), c);

        let all_https = accepted(&WebsiteConfiguration {
            redirect_all_requests_to: all("example.com", Some("https")),
            ..config(None, None)
        });
        assert_eq!(
            WebsiteConfig::from_json(&all_https.to_json()).unwrap(),
            all_https
        );
        let out = all_https.to_output();
        assert_eq!(
            out.redirect_all_requests_to,
            all("example.com", Some("https"))
        );
        assert_eq!(out.index_document, None);

        let index_only = accepted(&config(Some("index.html"), None)).to_output();
        assert_eq!(index_only.index_document, index("index.html"));
        assert!(index_only.error_document.is_none());
        assert!(index_only.redirect_all_requests_to.is_none());
        assert!(index_only.routing_rules.is_none());
    }
}
