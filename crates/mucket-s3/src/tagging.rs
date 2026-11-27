use std::collections::BTreeMap;

use percent_encoding::percent_decode_str;
use s3s::dto::{Tag, TagSet};
use s3s::{S3Error, S3ErrorCode, S3Result, s3_error};

pub(crate) const MAX_OBJECT_TAGS: usize = 10;
pub(crate) const MAX_BUCKET_TAGS: usize = 50;
const MAX_KEY_UNITS: usize = 128;
const MAX_VALUE_UNITS: usize = 256;
const RESERVED_PREFIX: &str = "aws:";
const HEADER_MESSAGE: &str = "The header 'x-amz-tagging' shall be encoded as UTF-8 then URLEncoded URL query parameters without tag name duplicates.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TagSource {
    ObjectBody,
    ObjectHeader,
    BucketBody,
}

fn bad_request(message: &'static str) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::Custom("BadRequest".into()), message);
    err.set_status_code(http::StatusCode::BAD_REQUEST);
    err
}

fn invalid_header() -> S3Error {
    s3_error!(InvalidArgument, "{HEADER_MESSAGE}")
}

fn decode(raw: &str) -> Option<String> {
    let spaced = raw.replace('+', " ");
    percent_decode_str(&spaced)
        .decode_utf8()
        .ok()
        .map(std::borrow::Cow::into_owned)
}

pub(crate) fn parse_tagging_header(value: &str) -> S3Result<BTreeMap<String, String>> {
    let mut tags = BTreeMap::new();
    for pair in value.split('&').filter(|p| !p.is_empty()) {
        let (key, val) = pair.split_once('=').unwrap_or((pair, ""));
        let (Some(key), Some(val)) = (decode(key), decode(val)) else {
            return Err(invalid_header());
        };
        if tags.insert(key, val).is_some() {
            return Err(invalid_header());
        }
    }
    Ok(tags)
}

fn allowed(c: char) -> bool {
    c.is_alphanumeric() || (c.is_whitespace() && !c.is_control()) || "_.:/=+-@".contains(c)
}

fn invalid_tag(detail: &str) -> S3Error {
    s3_error!(InvalidTag, "{detail}")
}

pub(crate) fn validate_tags(
    pairs: Vec<(String, String)>,
    source: TagSource,
) -> S3Result<BTreeMap<String, String>> {
    let limit = match source {
        TagSource::ObjectBody | TagSource::ObjectHeader => MAX_OBJECT_TAGS,
        TagSource::BucketBody => MAX_BUCKET_TAGS,
    };
    if pairs.len() > limit {
        return Err(match source {
            TagSource::ObjectBody => invalid_tag("Object tags cannot be greater than 10"),
            TagSource::ObjectHeader => bad_request("Object tags cannot be greater than 10"),
            TagSource::BucketBody => bad_request("Bucket tag count cannot be greater than 50"),
        });
    }
    let mut tags = BTreeMap::new();
    for (key, value) in pairs {
        if key.is_empty() || key.encode_utf16().count() > MAX_KEY_UNITS {
            return Err(invalid_tag(
                "The TagKey you have provided is invalid: it must be 1 to 128 characters",
            ));
        }
        if value.encode_utf16().count() > MAX_VALUE_UNITS {
            return Err(invalid_tag(
                "The TagValue you have provided is invalid: it must be at most 256 characters",
            ));
        }
        if !key.chars().chain(value.chars()).all(allowed) {
            return Err(invalid_tag(
                "The TagKey or TagValue you have provided contains an invalid character",
            ));
        }
        if key.starts_with(RESERVED_PREFIX) {
            return Err(invalid_tag("Your TagKey cannot be prefixed with aws:"));
        }
        if tags.insert(key, value).is_some() {
            return Err(invalid_tag(
                "Cannot provide multiple Tags with the same key",
            ));
        }
    }
    Ok(tags)
}

pub(crate) fn pairs(tag_set: TagSet) -> S3Result<Vec<(String, String)>> {
    tag_set
        .into_iter()
        .map(|Tag { key, value }| match (key, value) {
            (Some(key), Some(value)) => Ok((key, value)),
            _ => Err(s3_error!(MalformedXML)),
        })
        .collect()
}

pub(crate) fn tag_set(tags: &BTreeMap<String, String>) -> TagSet {
    tags.iter()
        .map(|(key, value)| Tag {
            key: Some(key.clone()),
            value: Some(value.clone()),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs_of(n: usize) -> Vec<(String, String)> {
        (0..n).map(|i| (format!("k{i}"), "v".to_owned())).collect()
    }

    fn one(key: &str, value: &str) -> Vec<(String, String)> {
        vec![(key.to_owned(), value.to_owned())]
    }

    fn code(result: S3Result<BTreeMap<String, String>>) -> String {
        result.unwrap_err().code().as_str().to_owned()
    }

    #[test]
    fn parses_header() {
        let tags = parse_tagging_header("a=1&b=x%20y&c").unwrap();
        assert_eq!(
            tags,
            BTreeMap::from([
                ("a".to_owned(), "1".to_owned()),
                ("b".to_owned(), "x y".to_owned()),
                ("c".to_owned(), String::new()),
            ])
        );
        let plus = parse_tagging_header("a+b=c+d").unwrap();
        assert_eq!(plus["a b"], "c d");
    }

    #[test]
    fn rejects_duplicate_header_keys() {
        assert_eq!(code(parse_tagging_header("a=1&a=2")), "InvalidArgument");
        assert_eq!(code(parse_tagging_header("a=1&a")), "InvalidArgument");
        assert_eq!(code(parse_tagging_header("a=%ff")), "InvalidArgument");
    }

    #[test]
    fn limits() {
        assert!(validate_tags(pairs_of(10), TagSource::ObjectBody).is_ok());
        assert_eq!(
            code(validate_tags(pairs_of(11), TagSource::ObjectBody)),
            "InvalidTag"
        );
        assert_eq!(
            code(validate_tags(pairs_of(11), TagSource::ObjectHeader)),
            "BadRequest"
        );
        assert!(validate_tags(pairs_of(50), TagSource::BucketBody).is_ok());
        assert_eq!(
            code(validate_tags(pairs_of(51), TagSource::BucketBody)),
            "BadRequest"
        );

        let ok = |k: &str, v: &str| validate_tags(one(k, v), TagSource::ObjectBody).is_ok();
        assert!(ok(&"k".repeat(128), &"v".repeat(256)));
        assert!(!ok(&"k".repeat(129), "v"));
        assert!(!ok("k", &"v".repeat(257)));
        assert!(!ok("", "v"));
        assert!(ok(&"\u{1d49c}".repeat(64), ""));
        assert!(!ok(&"\u{1d49c}".repeat(65), ""));
        assert!(ok("ключ", "значение"));
        assert!(!ok("a*b", "v"));
        assert!(!ok("k", "a*b"));
        assert!(!ok("aws:x", "v"));
        for control in ["a\tb", "a\nb", "a\rb", "a\u{85}b"] {
            assert!(!ok(control, "v"), "key {control:?}");
            assert!(!ok("k", control), "value {control:?}");
        }
        assert!(ok("a b\u{a0}c", "x y"));
        assert!(ok("a b_c.d:e/f=g+h-i@j", "v"));
        for bad in [
            validate_tags(one("a*b", "v"), TagSource::ObjectBody),
            validate_tags(one("aws:x", "v"), TagSource::BucketBody),
            validate_tags(
                vec![("a".into(), "1".into()), ("a".into(), "2".into())],
                TagSource::ObjectBody,
            ),
        ] {
            assert_eq!(code(bad), "InvalidTag");
        }
    }

    #[test]
    fn bad_request_has_status_400() {
        let err = validate_tags(pairs_of(11), TagSource::ObjectHeader).unwrap_err();
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
    }
}
