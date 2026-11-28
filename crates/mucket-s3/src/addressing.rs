//! Which bucket and key a request names, for the requests the HTTP layer answers itself (CORS
//! preflight). The virtual-host bucket comes from s3s's own host parser, so this agrees with routing.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestTarget {
    pub bucket: String,
    pub key: Option<String>,
    pub virtual_host: bool,
}

/// `vh_bucket` is the bucket s3s takes from the `Host` header (`None`: path-style). The path is
/// percent-decoded strictly: a malformed escape or a non-UTF-8 result names no target, as does a
/// path-style request for the service root. An empty key is the bucket URL.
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
            (!bucket.is_empty()).then(|| RequestTarget {
                bucket: bucket.to_owned(),
                key: non_empty(key),
                virtual_host: false,
            })
        }
    }
}

fn decode(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes.get(i + 1..i + 3)?;
            let hex = std::str::from_utf8(hex).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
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
        assert_eq!(request_target(None, "/b/%2"), None);
        assert_eq!(request_target(Some("b"), "/%e9"), None);
        assert_eq!(
            request_target(None, "/b/%C3%A9"),
            target("b", Some("é"), false)
        );
    }
}
