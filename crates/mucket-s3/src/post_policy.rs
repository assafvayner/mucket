//! POST policy verification ("POST design" step 7 of the Plan 5 design).

use std::time::SystemTime;

use http::StatusCode;
use s3s::dto::Timestamp;
use s3s::post_policy::{PostPolicy, PostPolicyCondition};
use s3s::{S3Error, S3ErrorCode, S3Result};

/// The `content-length-range` of a policy, inclusive; the caller enforces it on the file stream
/// (`EntityTooLarge` / `EntityTooSmall`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SizeRange {
    pub min: u64,
    pub max: u64,
}

fn denied(message: String) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::AccessDenied, message);
    err.set_status_code(StatusCode::FORBIDDEN);
    err
}

fn json_string(s: &str) -> String {
    serde_json::Value::from(s).to_string()
}

fn condition_failed(operator: &str, field: &str, value: &str) -> S3Error {
    denied(format!(
        "Invalid according to Policy: Policy Condition failed: [{}, {}, {}]",
        json_string(operator),
        json_string(&format!("${field}")),
        json_string(value),
    ))
}

fn exempt(name: &str) -> bool {
    matches!(name, "x-amz-signature" | "file" | "policy") || name.starts_with("x-ignore-")
}

/// Verifies a signed form's policy against its fields (lowercased names, `${filename}` already
/// expanded) and the URL bucket, in this order: the document (`InvalidPolicyDocument`), its
/// expiration, every `eq` / `starts-with` condition (one on a field absent from the form fails,
/// also with an empty prefix — research row 24; `bucket` is the URL bucket; `starts-with` on
/// `content-type` applies to each `,`-separated element), then every
/// field outside the exempt set needs a condition on its name, and so does `bucket` when the form
/// has no such field (`AccessDenied`). Returns the intersection of the `content-length-range`
/// conditions.
pub(crate) fn check_policy(
    policy_b64: &str,
    fields: &[(String, String)],
    bucket: &str,
    now: SystemTime,
) -> S3Result<Option<SizeRange>> {
    let policy = PostPolicy::from_base64(policy_b64).map_err(|_| {
        let mut err = S3Error::with_message(
            S3ErrorCode::InvalidPolicyDocument,
            "Invalid Policy: Invalid JSON.",
        );
        err.set_status_code(StatusCode::BAD_REQUEST);
        err
    })?;
    if Timestamp::from(now) >= policy.expiration {
        return Err(denied(
            "Invalid according to Policy: Policy expired.".to_owned(),
        ));
    }
    let value = |field: &str| -> Option<&str> {
        if field == "bucket" {
            return Some(bucket);
        }
        fields
            .iter()
            .find(|(n, _)| n == field)
            .map(|(_, v)| v.as_str())
    };
    let mut range: Option<SizeRange> = None;
    for condition in &policy.conditions {
        match condition {
            PostPolicyCondition::Eq { field, value: want } => {
                if value(field) != Some(want.as_str()) {
                    return Err(condition_failed("eq", field, want));
                }
            }
            PostPolicyCondition::StartsWith { field, prefix } => {
                let holds = match value(field) {
                    None => false,
                    Some(actual) if field == "content-type" => {
                        actual.split(',').all(|v| v.starts_with(prefix.as_str()))
                    }
                    Some(actual) => actual.starts_with(prefix.as_str()),
                };
                if !holds {
                    return Err(condition_failed("starts-with", field, prefix));
                }
            }
            PostPolicyCondition::ContentLengthRange { min, max } => {
                range = Some(match range {
                    Some(r) => SizeRange {
                        min: r.min.max(*min),
                        max: r.max.min(*max),
                    },
                    None => SizeRange {
                        min: *min,
                        max: *max,
                    },
                });
            }
        }
    }
    let covered = |name: &str| {
        policy.conditions.iter().any(|c| match c {
            PostPolicyCondition::Eq { field, .. }
            | PostPolicyCondition::StartsWith { field, .. } => field == name,
            PostPolicyCondition::ContentLengthRange { .. } => false,
        })
    };
    if let Some(name) = fields
        .iter()
        .map(|(name, _)| name.as_str())
        .chain(["bucket"])
        .find(|name| !exempt(name) && !covered(name))
    {
        return Err(denied(format!(
            "Invalid according to Policy: Extra input fields: {name}"
        )));
    }
    Ok(range)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use s3s::dto::{Timestamp, TimestampFormat};
    use s3s::{S3Error, S3ErrorCode};

    use super::*;

    const T: Duration = Duration::from_secs(1_800_000_000);

    fn at(offset: i64) -> SystemTime {
        let base = UNIX_EPOCH + T;
        if offset >= 0 {
            base + Duration::from_secs(offset.unsigned_abs())
        } else {
            base - Duration::from_secs(offset.unsigned_abs())
        }
    }

    fn policy(expiration: SystemTime, conditions: &str) -> String {
        let mut exp = Vec::new();
        Timestamp::from(expiration)
            .format(TimestampFormat::DateTime, &mut exp)
            .unwrap();
        let exp = String::from_utf8(exp).unwrap();
        STANDARD.encode(format!(
            r#"{{"expiration":"{exp}","conditions":{conditions}}}"#
        ))
    }

    fn f(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn check_raw(conds: &str, fields: &[(&str, &str)]) -> S3Result<Option<SizeRange>> {
        check_policy(&policy(at(3600), conds), &f(fields), "bkt", at(0))
    }

    /// `check_raw` with a `{"bucket":"bkt"}` condition first.
    fn check(conds: &str, fields: &[(&str, &str)]) -> S3Result<Option<SizeRange>> {
        let rest = conds.strip_prefix('[').unwrap().trim_start();
        let separator = if rest.starts_with(']') { "" } else { "," };
        check_raw(&format!(r#"[{{"bucket":"bkt"}}{separator}{rest}"#), fields)
    }

    fn ok(conds: &str, fields: &[(&str, &str)]) -> Option<SizeRange> {
        check(conds, fields).unwrap()
    }

    fn err(conds: &str, fields: &[(&str, &str)]) -> S3Error {
        check(conds, fields).unwrap_err()
    }

    fn assert_denied(e: &S3Error, message: &str) {
        assert_eq!(*e.code(), S3ErrorCode::AccessDenied);
        assert_eq!(e.status_code().map(|s| s.as_u16()), Some(403));
        assert_eq!(e.message(), Some(message));
    }

    fn failed(condition: &str) -> String {
        format!("Invalid according to Policy: Policy Condition failed: {condition}")
    }

    #[test]
    fn conditions() {
        assert_eq!(ok(r#"[{"key":"a"}]"#, &[("key", "a")]), None);
        assert_denied(
            &err(r#"[["eq","$key","a"]]"#, &[("key", "b")]),
            &failed(r#"["eq", "$key", "a"]"#),
        );
        ok(r#"[["starts-with","$key","user/"]]"#, &[("key", "user/x")]);
        assert_denied(
            &err(r#"[["starts-with","$key","user/"]]"#, &[("key", "other")]),
            &failed(r#"["starts-with", "$key", "user/"]"#),
        );
        ok(r#"[["starts-with","$key",""]]"#, &[("key", "anything")]);
        ok(r#"[["starts-with","$utf8",""]]"#, &[("utf8", "")]);
        assert_denied(
            &err(r#"[["starts-with","$utf8",""]]"#, &[]),
            &failed(r#"["starts-with", "$utf8", ""]"#),
        );
        assert_denied(
            &err(r#"[["eq","$x-amz-meta-b",""]]"#, &[]),
            &failed(r#"["eq", "$x-amz-meta-b", ""]"#),
        );
        ok(r#"[["eq","$x-amz-meta-b",""]]"#, &[("x-amz-meta-b", "")]);
        ok(r#"[["eq","$Key","a"]]"#, &[("key", "a")]);
        ok(r#"[{"bucket":"bkt"}]"#, &[]);
        assert_denied(
            &err(r#"[{"bucket":"other"}]"#, &[]),
            &failed(r#"["eq", "$bucket", "other"]"#),
        );
        assert_denied(
            &err(r#"[["eq","$x-amz-meta-a","1"]]"#, &[]),
            &failed(r#"["eq", "$x-amz-meta-a", "1"]"#),
        );
        ok(
            r#"[["starts-with","$content-type","image/"]]"#,
            &[("content-type", "image/png,image/jpeg")],
        );
        assert_denied(
            &err(
                r#"[["starts-with","$content-type","image/"]]"#,
                &[("content-type", "image/png,text/plain")],
            ),
            &failed(r#"["starts-with", "$content-type", "image/"]"#),
        );
        ok(
            r#"[["starts-with","$x-amz-meta-a","a"]]"#,
            &[("x-amz-meta-a", "a,b")],
        );
        assert_denied(
            &err(r#"[["eq","$key","a\"b"]]"#, &[("key", "x")]),
            &failed(r#"["eq", "$key", "a\"b"]"#),
        );
    }

    #[test]
    fn uncovered_field_is_refused() {
        assert_denied(
            &err(r#"[{"key":"a"}]"#, &[("key", "a"), ("x-amz-meta-a", "1")]),
            "Invalid according to Policy: Extra input fields: x-amz-meta-a",
        );
        ok(
            r#"[{"key":"a"}]"#,
            &[
                ("key", "a"),
                ("x-amz-signature", "s"),
                ("policy", "p"),
                ("x-ignore-foo", "f"),
                ("file", "f"),
            ],
        );
        for name in [
            "x-amz-algorithm",
            "x-amz-credential",
            "x-amz-date",
            "x-amz-security-token",
            "success_action_status",
            "content-type",
            "submit",
        ] {
            assert_denied(
                &err(r#"[{"key":"a"}]"#, &[("key", "a"), (name, "")]),
                &format!("Invalid according to Policy: Extra input fields: {name}"),
            );
        }
        ok(
            r#"[{"key":"a"},["starts-with","$x-amz-meta-a",""]]"#,
            &[("key", "a"), ("x-amz-meta-a", "1")],
        );
        ok(
            r#"[{"key":"a"},["content-length-range",0,1]]"#,
            &[("key", "a")],
        );
        assert_denied(
            &err(
                r#"[{"key":"a"},["content-length-range",0,1]]"#,
                &[("key", "a"), ("content-length-range", "1")],
            ),
            "Invalid according to Policy: Extra input fields: content-length-range",
        );
    }

    #[test]
    fn bucket_needs_a_condition() {
        let extra = "Invalid according to Policy: Extra input fields: bucket";
        assert_denied(
            &check_raw(r#"[{"key":"a"}]"#, &[("key", "a")]).unwrap_err(),
            extra,
        );
        assert_denied(
            &check_raw(r#"[{"key":"a"}]"#, &[("key", "a"), ("bucket", "bkt")]).unwrap_err(),
            extra,
        );
        assert_denied(&check_raw("[]", &[]).unwrap_err(), extra);
        check_raw(r#"[["starts-with","$bucket",""]]"#, &[]).unwrap();
        check_raw(r#"[{"bucket":"bkt"},{"key":"a"}]"#, &[("key", "a")]).unwrap();
        // unverified: a form field without a condition is named before the bucket.
        assert_denied(
            &check_raw(r#"[{"key":"a"}]"#, &[("key", "a"), ("x-amz-meta-a", "1")]).unwrap_err(),
            "Invalid according to Policy: Extra input fields: x-amz-meta-a",
        );
    }

    #[test]
    fn expired_policy_is_refused() {
        let expired = "Invalid according to Policy: Policy expired.";
        let fields = f(&[("key", "a")]);
        let conds = r#"[{"bucket":"bkt"},{"key":"a"}]"#;
        assert_denied(
            &check_policy(&policy(at(0), conds), &fields, "bkt", at(0)).unwrap_err(),
            expired,
        );
        assert_denied(
            &check_policy(&policy(at(-1), conds), &fields, "bkt", at(0)).unwrap_err(),
            expired,
        );
        check_policy(&policy(at(1), conds), &fields, "bkt", at(0)).unwrap();
        assert_denied(
            &check_policy(&policy(at(-1), r#"[{"key":"b"}]"#), &fields, "bkt", at(0)).unwrap_err(),
            expired,
        );
    }

    #[test]
    fn size_ranges() {
        assert_eq!(
            ok(r#"[["content-length-range", 5, 10]]"#, &[]),
            Some(SizeRange { min: 5, max: 10 })
        );
        assert_eq!(
            ok(
                r#"[["content-length-range", 5, 10],["content-length-range", 8, 20]]"#,
                &[]
            ),
            Some(SizeRange { min: 8, max: 10 })
        );
        assert_eq!(ok("[]", &[]), None);
    }

    #[test]
    fn invalid_documents() {
        let json = |doc: &str| STANDARD.encode(doc);
        let docs = [
            "!!!".to_owned(),
            json("not json"),
            json(r#"{"conditions":[]}"#),
            json(r#"{"expiration":"yesterday","conditions":[]}"#),
            policy(at(3600), r#"[["like","$key","a"]]"#),
            policy(at(3600), r#"[["content-length-range", 10, 5]]"#),
            policy(at(3600), r#"[["content-length-range", -1, 5]]"#),
            policy(at(3600), r#"[["eq","$key"]]"#),
            policy(at(3600), r#"[{"key":"a","acl":"b"}]"#),
            policy(at(3600), r#"[{"key":1}]"#),
            policy(at(3600), r#"{"key":"a"}"#),
            STANDARD.encode([0xff, 0xfe]),
        ];
        for doc in docs {
            let e = check_policy(&doc, &f(&[]), "bkt", at(0)).unwrap_err();
            assert_eq!(*e.code(), S3ErrorCode::InvalidPolicyDocument, "{doc}");
            assert_eq!(e.status_code().map(|s| s.as_u16()), Some(400));
            assert_eq!(e.message(), Some("Invalid Policy: Invalid JSON."));
        }
    }
}
