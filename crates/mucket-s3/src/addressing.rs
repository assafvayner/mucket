//! Which bucket and key a request names, for the requests the HTTP layer answers itself (CORS
//! preflight). The virtual-host bucket comes from s3s's own host parser, so this agrees with routing.

use std::borrow::Cow;

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

/// Every byte except the unreserved characters and `/`.
const KEY_PATH: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~')
    .remove(b'/');

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestTarget {
    pub bucket: String,
    pub key: Option<String>,
    pub virtual_host: bool,
}

/// `vh_bucket` is the bucket s3s takes from the `Host` header (`None`: path-style). The path is
/// percent-decoded as s3s decodes it: a malformed escape stays literal, a non-UTF-8 result names no
/// target. A path-style bucket segment holding a `%` (a malformed escape or `%25`) names no target,
/// as does a path-style request for the service root. An empty key is the bucket URL.
pub fn request_target(vh_bucket: Option<&str>, path: &str) -> Option<RequestTarget> {
    let path = decode(path)?;
    let path = path.strip_prefix('/')?;
    let non_empty = |key: &str| (!key.is_empty()).then(|| key.to_owned());
    match vh_bucket {
        Some(bucket) => Some(RequestTarget {
            bucket: bucket.to_owned(),
            key: non_empty(path),
            virtual_host: true,
        }),
        None => {
            let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
            (!bucket.is_empty() && !bucket.contains('%')).then(|| RequestTarget {
                bucket: bucket.to_owned(),
                key: non_empty(key),
                virtual_host: false,
            })
        }
    }
}

/// A key as a URL path: every byte percent-encoded except `A-Z a-z 0-9 - . _ ~` and `/`.
pub fn encode_key_path(key: &str) -> String {
    utf8_percent_encode(key, KEY_PATH).to_string()
}

/// A website request's `Host` normalised: lowercased, one trailing dot of the name removed
/// (FQDN form), port kept. Pass the result to both [`website_bucket`] and `Via::new`.
pub fn website_host(host: &str) -> String {
    let name = strip_port(host);
    let port = &host[name.len()..];
    let name = name.strip_suffix('.').unwrap_or(name);
    format!("{}{port}", name.to_ascii_lowercase())
}

/// The bucket a website request names: `<label>.<website_domain>` (case-insensitive, port and one
/// trailing dot ignored) → the label; any other host → the normalised host without its port (S3's
/// CNAME rule).
pub fn website_bucket(website_domain: &str, host: &str) -> String {
    let host = website_host(host);
    let host = strip_port(&host);
    let domain = website_domain.to_ascii_lowercase();
    match host
        .strip_suffix(domain.as_str())
        .and_then(|label| label.strip_suffix('.'))
    {
        Some(label) if !label.is_empty() => label.to_owned(),
        _ => host.to_owned(),
    }
}

/// Removes a trailing `:<digits>`; a bracketed IP literal keeps its inner colons.
fn strip_port(host: &str) -> &str {
    match host.rsplit_once(':') {
        Some((name, port))
            if !port.is_empty()
                && port.bytes().all(|b| b.is_ascii_digit())
                && (!name.contains(':') || name.ends_with(']')) =>
        {
            name
        }
        _ => host,
    }
}

fn decode(path: &str) -> Option<String> {
    percent_decode_str(path)
        .decode_utf8()
        .ok()
        .map(Cow::into_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(bucket: &str, key: Option<&str>, virtual_host: bool) -> Option<RequestTarget> {
        Some(RequestTarget {
            bucket: bucket.to_owned(),
            key: key.map(str::to_owned),
            virtual_host,
        })
    }

    #[test]
    fn key_path_encoding() {
        assert_eq!(encode_key_path("a b/c+d/é?#"), "a%20b/c%2Bd/%C3%A9%3F%23");
        assert_eq!(encode_key_path(""), "");
        assert_eq!(encode_key_path("~._-"), "~._-");
        assert_eq!(encode_key_path("a\r\n%"), "a%0D%0A%25");
    }

    #[test]
    fn website_buckets() {
        let domain = "s3-website.localhost";
        let cases = [
            ("My-Bucket.s3-website.localhost:9001", "my-bucket"),
            ("a.b.s3-website.localhost", "a.b"),
            ("s3-website.localhost", "s3-website.localhost"),
            ("www.example.com:80", "www.example.com"),
            ("b.S3-Website.LocalHost", "b"),
            (".s3-website.localhost", ".s3-website.localhost"),
            ("bs3-website.localhost", "bs3-website.localhost"),
            (
                "b.s3-website.localhost.evil.com",
                "b.s3-website.localhost.evil.com",
            ),
            ("b.s3-website.localhost:x", "b.s3-website.localhost:x"),
            ("b.s3-website.localhost:", "b.s3-website.localhost:"),
            ("[::1]:9001", "[::1]"),
            ("[::1]", "[::1]"),
            ("::1", "::1"),
        ];
        for (host, bucket) in cases {
            assert_eq!(website_bucket(domain, host), bucket, "{host:?}");
        }
        assert_eq!(website_bucket("Web.Example", "b.web.example"), "b");
        assert_eq!(website_bucket(domain, "b.s3-website.localhost."), "b");
        assert_eq!(website_bucket(domain, "B.s3-website.localhost.:9001"), "b");
        assert_eq!(
            website_bucket(domain, "www.example.com."),
            "www.example.com"
        );
        assert_eq!(
            website_bucket(domain, "www.example.com.."),
            "www.example.com."
        );
    }

    #[test]
    fn website_hosts() {
        let cases = [
            ("Site.Example:9001", "site.example:9001"),
            ("site.example.", "site.example"),
            ("site.example.:9001", "site.example:9001"),
            ("site.example..", "site.example."),
            ("[::1]:9001", "[::1]:9001"),
            ("h:x", "h:x"),
            ("", ""),
        ];
        for (host, normalised) in cases {
            assert_eq!(website_host(host), normalised, "{host:?}");
        }
    }

    #[test]
    fn targets() {
        assert_eq!(
            request_target(None, "/b/k%20x/y"),
            target("b", Some("k x/y"), false)
        );
        assert_eq!(request_target(None, "/b"), target("b", None, false));
        assert_eq!(request_target(None, "/b/"), target("b", None, false));
        assert_eq!(
            request_target(None, "/b//k"),
            target("b", Some("/k"), false)
        );
        assert_eq!(request_target(None, "/"), None);
        assert_eq!(request_target(None, "//k"), None);
        assert_eq!(request_target(None, ""), None);

        assert_eq!(
            request_target(Some("b"), "/k"),
            target("b", Some("k"), true)
        );
        assert_eq!(request_target(Some("b"), "/"), target("b", None, true));
        assert_eq!(
            request_target(Some("b"), "/d/k%2Fx"),
            target("b", Some("d/k/x"), true)
        );
        assert_eq!(
            request_target(Some("other.example"), "/b"),
            target("other.example", Some("b"), true)
        );

        assert_eq!(request_target(None, "/b/%ff"), None);
        assert_eq!(request_target(None, "/%zz"), None);
        assert_eq!(request_target(None, "/%zz/k"), None);
        assert_eq!(request_target(None, "/%+1/k"), None);
        assert_eq!(
            request_target(None, "/b/%2"),
            target("b", Some("%2"), false)
        );
        assert_eq!(
            request_target(None, "/b/%zz"),
            target("b", Some("%zz"), false)
        );
        assert_eq!(
            request_target(None, "/b/%+1"),
            target("b", Some("%+1"), false)
        );
        assert_eq!(
            request_target(None, "/b/a%+fb%20"),
            target("b", Some("a%+fb "), false)
        );
        assert_eq!(
            request_target(Some("b"), "/%zz%41"),
            target("b", Some("%zzA"), true)
        );
        assert_eq!(request_target(Some("b"), "/%e9"), None);
        assert_eq!(
            request_target(None, "/b/%C3%A9"),
            target("b", Some("é"), false)
        );
    }
}
