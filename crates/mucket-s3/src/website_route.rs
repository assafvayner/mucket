//! Website routing: which routing rule applies to a request, and the `Location` of every redirect
//! the website endpoint answers. Pure; the handler does the lookups.
//!
//! A `Location` is built only from validated parts: the protocol (an enum or the connection's
//! scheme), a host that passed [`Via::new`] or a stored `HostName` (both the website model's
//! `valid_host_name` grammar), and a path in which every byte of a key outside the unreserved characters
//! and `/` is percent-encoded. A key can therefore never add a query, a fragment, an authority or
//! a header line.

use http::StatusCode;

use crate::addressing::encode_key_path;
use crate::website::{RedirectAll, RoutingRule, valid_host_name};

/// How the request reached the website listener.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Via<'a> {
    secure: bool,
    host: &'a str,
}

impl<'a> Via<'a> {
    /// `host` is the request's `Host` normalised by `addressing::website_host` (the string the
    /// bucket was taken from), port included. It must match the stored `HostName` grammar
    /// (`website::valid_host_name`) and be lowercase; anything else (userinfo, a path, spaces,
    /// non-ASCII, a port above 65535, a non-normalised host) is refused.
    pub(crate) fn new(secure: bool, host: &'a str) -> Option<Via<'a>> {
        (valid_host_name(host) && !host.bytes().any(|b| b.is_ascii_uppercase()))
            .then_some(Via { secure, host })
    }

    fn scheme(&self) -> &'static str {
        if self.secure { "https" } else { "http" }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Redirection {
    pub status: StatusCode,
    pub location: String,
}

/// The first rule in document order that applies. `error` None: before the lookup, only rules
/// without `HttpErrorCodeReturnedEquals`; `Some(status)`: after a failed lookup, only rules whose
/// error code is `status`. An absent `KeyPrefixEquals` matches every key.
pub(crate) fn matching_rule<'c>(
    rules: &'c [RoutingRule],
    key: &str,
    error: Option<u16>,
) -> Option<&'c RoutingRule> {
    rules.iter().find(|rule| {
        rule.error_code == error
            && rule
                .key_prefix
                .as_deref()
                .is_none_or(|prefix| key.starts_with(prefix))
    })
}

pub(crate) fn rule_redirect(rule: &RoutingRule, key: &str, via: &Via<'_>) -> Redirection {
    let redirect = &rule.redirect;
    let new_key = match (
        &redirect.replace_key_with,
        &redirect.replace_key_prefix_with,
    ) {
        (Some(replacement), _) => replacement.clone(),
        (None, Some(prefix)) => {
            let rest = rule
                .key_prefix
                .as_deref()
                .and_then(|matched| key.strip_prefix(matched))
                .unwrap_or(key);
            format!("{prefix}{rest}")
        }
        (None, None) => key.to_owned(),
    };
    let scheme = redirect
        .protocol
        .map_or_else(|| via.scheme(), |protocol| protocol.as_str());
    let host = redirect.host_name.as_deref().unwrap_or(via.host);
    let status = redirect
        .http_redirect_code
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::MOVED_PERMANENTLY);
    Redirection {
        status,
        location: format!("{scheme}://{host}/{}", encode_key_path(&new_key)),
    }
}

/// `raw_path` is the request path as sent, without the query (which S3 drops here).
pub(crate) fn redirect_all(target: &RedirectAll, raw_path: &str, via: &Via<'_>) -> Redirection {
    let scheme = target
        .protocol
        .map_or_else(|| via.scheme(), |protocol| protocol.as_str());
    let path = reencode_path(raw_path);
    let slash = if path.starts_with('/') { "" } else { "/" };
    Redirection {
        status: StatusCode::MOVED_PERMANENTLY,
        location: format!("{scheme}://{}{slash}{path}", target.host_name),
    }
}

/// `/<key>/`, relative (`/` for the empty key). A leading `/` of the key is encoded so the value
/// never starts with `//` (a protocol-relative URL naming another host).
pub(crate) fn directory_redirect(key: &str) -> Redirection {
    if key.is_empty() {
        return Redirection {
            status: StatusCode::FOUND,
            location: "/".to_owned(),
        };
    }
    let encoded = encode_key_path(key);
    let encoded = match encoded.strip_prefix('/') {
        Some(rest) => format!("%2F{rest}"),
        None => encoded,
    };
    Redirection {
        status: StatusCode::FOUND,
        location: format!("/{encoded}/"),
    }
}

/// An object's stored redirect location, validated as visible ASCII when it was written.
pub(crate) fn object_redirect(location: &str) -> Redirection {
    Redirection {
        status: StatusCode::MOVED_PERMANENTLY,
        location: location.to_owned(),
    }
}

pub(crate) fn index_key(key: &str, suffix: &str) -> Option<String> {
    (key.is_empty() || key.ends_with('/')).then(|| format!("{key}{suffix}"))
}

/// Keeps `/`, unreserved characters, the other path characters of RFC 3986 (`!$&'()*+,;=:@`)
/// and well-formed `%XX` escapes; percent-encodes every other byte, so `?`, `#`, a stray `%`,
/// spaces, control characters and non-ASCII cannot change the URL or the header.
fn reencode_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let escape = b == b'%'
            && bytes.get(i + 1).is_some_and(u8::is_ascii_hexdigit)
            && bytes.get(i + 2).is_some_and(u8::is_ascii_hexdigit);
        if escape {
            out.push_str(&raw[i..i + 3]);
            i += 3;
            continue;
        }
        if b.is_ascii_alphanumeric() || b"-._~/!$&'()*+,;=:@".contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;
    use percent_encoding::percent_decode_str;

    use super::*;
    use crate::website::{Protocol, RuleRedirect};

    fn r(prefix: Option<&str>, error: Option<u16>, redirect: RuleRedirect) -> RoutingRule {
        RoutingRule {
            key_prefix: prefix.map(str::to_owned),
            error_code: error,
            redirect,
        }
    }

    fn redirect() -> RuleRedirect {
        RuleRedirect {
            protocol: None,
            host_name: None,
            replace_key_prefix_with: None,
            replace_key_with: None,
            http_redirect_code: None,
        }
    }

    fn host(name: &str) -> RuleRedirect {
        RuleRedirect {
            host_name: Some(name.to_owned()),
            ..redirect()
        }
    }

    fn via(secure: bool, host: &str) -> Via<'_> {
        Via::new(secure, host).expect("valid host")
    }

    fn redirection(status: u16, location: &str) -> Redirection {
        Redirection {
            status: StatusCode::from_u16(status).unwrap(),
            location: location.to_owned(),
        }
    }

    fn assert_header_safe(location: &str) {
        assert!(
            location.bytes().all(|b| (0x21..=0x7E).contains(&b)),
            "{location:?}"
        );
        assert!(HeaderValue::from_str(location).is_ok(), "{location:?}");
    }

    #[test]
    fn prefix_rules_apply_before_lookup_only_without_error_code() {
        let rules = [
            r(Some("docs/"), None, host("r0")),
            r(Some("docs/"), Some(404), host("r1")),
            r(None, Some(403), host("r2")),
            r(None, None, host("r3")),
        ];
        let cases: [(&str, Option<u16>, Option<usize>); 7] = [
            ("docs/a", None, Some(0)),
            ("img/a", None, Some(3)),
            ("docs/a", Some(404), Some(1)),
            ("img/a", Some(404), None),
            ("x", Some(403), Some(2)),
            ("docs/a", Some(403), Some(2)),
            ("docs/a", Some(500), None),
        ];
        for (key, error, expected) in cases {
            let found = matching_rule(&rules, key, error).map(|rule| rule as *const RoutingRule);
            let expected = expected.map(|i| &rules[i] as *const RoutingRule);
            assert_eq!(found, expected, "{key:?} {error:?}");
        }
        let index_only = [r(Some("index"), None, host("h"))];
        assert!(matching_rule(&index_only, "", None).is_none());
        assert!(matching_rule(&[], "a", None).is_none());
        assert!(matching_rule(&[], "a", Some(404)).is_none());
    }

    #[test]
    fn first_rule_in_document_order() {
        let rules = [
            r(Some("a"), None, host("first")),
            r(Some("ab"), None, host("second")),
        ];
        let found = matching_rule(&rules, "abc", None).unwrap();
        assert_eq!(found.redirect.host_name.as_deref(), Some("first"));
        let reversed = [
            r(Some("ab"), None, host("second")),
            r(Some("a"), None, host("first")),
        ];
        let found = matching_rule(&reversed, "abc", None).unwrap();
        assert_eq!(found.redirect.host_name.as_deref(), Some("second"));
        let empty_prefix = [
            r(Some(""), None, host("all")),
            r(Some("a"), None, host("a")),
        ];
        let found = matching_rule(&empty_prefix, "", None).unwrap();
        assert_eq!(found.redirect.host_name.as_deref(), Some("all"));
    }

    #[test]
    fn rule_locations() {
        let plain = via(false, "site.example:9001");
        let secure = via(true, "site.example:9001");
        let key = "docs/a b.html";
        let with = |prefix: Option<&str>, redirect: RuleRedirect| r(prefix, None, redirect);
        let cases: Vec<(RoutingRule, &Via<'_>, Redirection)> = vec![
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        replace_key_prefix_with: Some("documents/".into()),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(301, "http://site.example:9001/documents/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        replace_key_with: Some("error.html".into()),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(301, "http://site.example:9001/error.html"),
            ),
            (
                with(Some("docs/"), host("h.example")),
                &plain,
                redirection(301, "http://h.example/docs/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        protocol: Some(Protocol::Https),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(301, "https://site.example:9001/docs/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        http_redirect_code: Some(307),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(307, "http://site.example:9001/docs/a%20b.html"),
            ),
            (
                with(Some("docs/"), host("h.example")),
                &secure,
                redirection(301, "https://h.example/docs/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        protocol: Some(Protocol::Http),
                        ..redirect()
                    },
                ),
                &secure,
                redirection(301, "http://site.example:9001/docs/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        replace_key_prefix_with: Some(String::new()),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(301, "http://site.example:9001/a%20b.html"),
            ),
            (
                with(
                    None,
                    RuleRedirect {
                        replace_key_prefix_with: Some("x/".into()),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(301, "http://site.example:9001/x/docs/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        replace_key_with: Some(String::new()),
                        ..redirect()
                    },
                ),
                &plain,
                redirection(301, "http://site.example:9001/"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        protocol: Some(Protocol::Https),
                        host_name: Some("h.example:8443".into()),
                        replace_key_prefix_with: Some("é/".into()),
                        replace_key_with: None,
                        http_redirect_code: Some(302),
                    },
                ),
                &plain,
                redirection(302, "https://h.example:8443/%C3%A9/a%20b.html"),
            ),
            (
                with(
                    Some("docs/"),
                    RuleRedirect {
                        protocol: Some(Protocol::Http),
                        host_name: Some("h.example".into()),
                        replace_key_prefix_with: None,
                        replace_key_with: Some("new key?#.html".into()),
                        http_redirect_code: Some(308),
                    },
                ),
                &secure,
                redirection(308, "http://h.example/new%20key%3F%23.html"),
            ),
        ];
        for (rule, via, expected) in cases {
            assert_eq!(rule_redirect(&rule, key, via), expected, "{rule:?}");
        }
        for code in crate::website::REDIRECT_CODES {
            let rule = r(
                None,
                Some(404),
                RuleRedirect {
                    http_redirect_code: Some(code),
                    ..redirect()
                },
            );
            assert_eq!(rule_redirect(&rule, "k", &plain).status.as_u16(), code);
        }
        let error_rule = r(
            Some("docs/"),
            Some(404),
            RuleRedirect {
                replace_key_prefix_with: Some("d/".into()),
                ..redirect()
            },
        );
        assert_eq!(
            rule_redirect(&error_rule, key, &plain),
            redirection(301, "http://site.example:9001/d/a%20b.html")
        );
    }

    #[test]
    fn redirect_all_locations() {
        let plain = via(false, "site.example:9001");
        let secure = via(true, "site.example:9001");
        let http = RedirectAll {
            host_name: "example.com".into(),
            protocol: None,
        };
        let https = RedirectAll {
            host_name: "example.com".into(),
            protocol: Some(Protocol::Https),
        };
        assert_eq!(
            redirect_all(&http, "/a%20b/c", &plain),
            redirection(301, "http://example.com/a%20b/c")
        );
        assert_eq!(
            redirect_all(&https, "/a%20b/c", &plain),
            redirection(301, "https://example.com/a%20b/c")
        );
        assert_eq!(
            redirect_all(&http, "/", &plain),
            redirection(301, "http://example.com/")
        );
        assert_eq!(
            redirect_all(&http, "/x", &secure),
            redirection(301, "https://example.com/x")
        );
        let forced_http = RedirectAll {
            host_name: "example.com:8080".into(),
            protocol: Some(Protocol::Http),
        };
        assert_eq!(
            redirect_all(&forced_http, "/x", &secure),
            redirection(301, "http://example.com:8080/x")
        );
        let hostile = [
            ("", "http://example.com/"),
            ("@evil.com/x", "http://example.com/@evil.com/x"),
            ("//evil.com/x", "http://example.com//evil.com/x"),
            ("/a?b#c", "http://example.com/a%3Fb%23c"),
            ("/a%zz%2", "http://example.com/a%25zz%252"),
            (
                "/a%0d%0aSet-Cookie:x",
                "http://example.com/a%0d%0aSet-Cookie:x",
            ),
            ("/a\r\nX: y", "http://example.com/a%0D%0AX:%20y"),
            ("/é \\\"<>", "http://example.com/%C3%A9%20%5C%22%3C%3E"),
            ("/a(1)!$&'*+,;=:@~", "http://example.com/a(1)!$&'*+,;=:@~"),
        ];
        for (raw, expected) in hostile {
            let got = redirect_all(&http, raw, &plain);
            assert_eq!(got, redirection(301, expected), "{raw:?}");
            assert_redirect_all_path(&got, "http://example.com/", raw);
        }
    }

    #[test]
    fn locations_are_encoded() {
        let plain = via(false, "site.example:9001");
        let rule = r(None, None, redirect());
        let injected = rule_redirect(&rule, "a\r\nSet-Cookie: x", &plain);
        assert!(injected.location.contains("%0D%0A"));
        assert!(!injected.location.chars().any(char::is_control));
        assert_eq!(
            injected.location,
            "http://site.example:9001/a%0D%0ASet-Cookie%3A%20x"
        );
        assert_eq!(
            directory_redirect("a b/é"),
            redirection(302, "/a%20b/%C3%A9/")
        );
        assert_eq!(
            directory_redirect("/evil.com"),
            redirection(302, "/%2Fevil.com/")
        );
        assert_eq!(
            directory_redirect("//evil.com"),
            redirection(302, "/%2F/evil.com/")
        );
        assert_eq!(
            directory_redirect("\\evil.com"),
            redirection(302, "/%5Cevil.com/")
        );
        assert_eq!(directory_redirect(""), redirection(302, "/"));
        assert_eq!(object_redirect("/x"), redirection(301, "/x"));
        assert_eq!(
            object_redirect("https://example.com/a"),
            redirection(301, "https://example.com/a")
        );
        for location in [
            injected.location,
            directory_redirect("a b/é").location,
            directory_redirect("/evil.com").location,
            object_redirect("/x").location,
        ] {
            assert_header_safe(&location);
        }
    }

    #[test]
    fn index_keys() {
        assert_eq!(index_key("", "index.html"), Some("index.html".into()));
        assert_eq!(index_key("a/", "index.html"), Some("a/index.html".into()));
        assert_eq!(index_key("a", "index.html"), None);
        assert_eq!(index_key("a/b", "index.html"), None);
        assert_eq!(index_key("é/", "ïndex.html"), Some("é/ïndex.html".into()));
    }

    #[test]
    fn via_hosts() {
        for ok in [
            "site.example",
            "site.example:9001",
            "b.s3-website.localhost:1",
            "127.0.0.1:9001",
            "[::1]",
            "[::1]:9001",
            "[2001:db8::1]:443",
            "[::ffff:1.2.3.4]",
            "a_b-c.example",
            "h:0",
            "h:65535",
            "[::1]:65535",
        ] {
            assert!(Via::new(false, ok).is_some(), "{ok:?}");
        }
        for bad in [
            "",
            ":9001",
            "h:",
            "h:123456",
            "h:9x",
            "h:1:2",
            "evil.com/x",
            "user@evil.com",
            "b.example:9001@evil.com",
            "a b",
            "h\r\nX: y",
            "hé.example",
            "h?x",
            "h#x",
            "h\\x",
            "[::1",
            "[]",
            "[::1]x",
            "[::1]:",
            "[v1.x]",
            "h%2f",
            "h:65536",
            "h:99999",
            "[::1]:65536",
            "[:::]",
            "[.]",
            "[1.2.3.4]",
            "[::1]:9001]",
            "..",
            ".h",
            "h.",
            "h.:9001",
            "a..b",
            "a~b",
            "Site.example",
            "UPPER.example:65535",
            "[::A]",
        ] {
            assert!(Via::new(false, bad).is_none(), "{bad:?}");
        }
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    const PIECES: &[&str] = &[
        "a",
        "Z",
        "0",
        "-",
        ".",
        "_",
        "~",
        "/",
        "//",
        "..",
        "../",
        " ",
        "%",
        "%0d%0a",
        "%2F",
        "%zz",
        "?",
        "#",
        "&",
        "=",
        "+",
        ":",
        "@",
        "\\",
        "\"",
        "'",
        "<",
        ">",
        "\r",
        "\n",
        "\r\n",
        "\t",
        "\0",
        "\x7f",
        "\u{85}",
        "é",
        "日本",
        "😀",
        "\u{202e}",
        "\u{feff}",
        "Set-Cookie: x",
        "http://evil.com",
        "index.html",
    ];

    fn generated(rng: &mut Rng) -> String {
        let len = rng.below(12);
        (0..len).map(|_| PIECES[rng.below(PIECES.len())]).collect()
    }

    /// Exact scheme and authority; the path decodes to the bytes the raw path decodes to.
    fn assert_redirect_all_path(redirection: &Redirection, base: &str, raw: &str) {
        assert_header_safe(&redirection.location);
        let path = redirection
            .location
            .strip_prefix(base)
            .expect(&redirection.location);
        assert!(!path.contains(['?', '#', '\\']), "{raw:?}");
        let raw = raw.strip_prefix('/').unwrap_or(raw);
        assert_eq!(
            percent_decode_str(path).collect::<Vec<u8>>(),
            percent_decode_str(raw).collect::<Vec<u8>>(),
            "{raw:?}"
        );
    }

    fn decoded(path: &str) -> String {
        percent_decode_str(path).decode_utf8().unwrap().into_owned()
    }

    #[test]
    fn generated_keys_never_escape_the_location() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let plain = via(false, "site.example:9001");
        let base = "http://site.example:9001/";
        for _ in 0..5_000 {
            let key = generated(&mut rng);
            let replacement = generated(&mut rng);

            let keep = rule_redirect(&r(None, None, redirect()), &key, &plain);
            assert_header_safe(&keep.location);
            let path = keep.location.strip_prefix(base).expect(&keep.location);
            assert!(!path.contains(['?', '#']), "{key:?}");
            assert_eq!(decoded(path), key);

            let replace = rule_redirect(
                &r(
                    Some(""),
                    Some(404),
                    RuleRedirect {
                        replace_key_with: Some(replacement.clone()),
                        ..redirect()
                    },
                ),
                &key,
                &plain,
            );
            assert_header_safe(&replace.location);
            let path = replace
                .location
                .strip_prefix(base)
                .expect(&replace.location);
            assert_eq!(decoded(path), replacement);

            let prefixed = rule_redirect(
                &r(
                    None,
                    None,
                    RuleRedirect {
                        replace_key_prefix_with: Some(replacement.clone()),
                        host_name: Some("h.example".into()),
                        ..redirect()
                    },
                ),
                &key,
                &plain,
            );
            assert_header_safe(&prefixed.location);
            let path = prefixed
                .location
                .strip_prefix("http://h.example/")
                .expect(&prefixed.location);
            assert_eq!(decoded(path), format!("{replacement}{key}"));

            let directory = directory_redirect(&key);
            assert_header_safe(&directory.location);
            assert!(directory.location.starts_with('/'));
            assert!(!directory.location.starts_with("//"));
            assert!(!directory.location.contains(['?', '#', '\\']));
            if key.is_empty() {
                assert_eq!(directory.location, "/");
            } else {
                let inner = &directory.location[1..directory.location.len() - 1];
                assert_eq!(decoded(inner), key);
            }

            let all = redirect_all(
                &RedirectAll {
                    host_name: "example.com".into(),
                    protocol: None,
                },
                &key,
                &plain,
            );
            assert_redirect_all_path(&all, "http://example.com/", &key);
        }
    }
}
