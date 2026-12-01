use http::{HeaderMap, Uri};
use mucket_iam::ConditionKey;
use s3s::{S3Result, s3_error};

use crate::list_ops::parse_max_keys;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scope {
    Service,
    Bucket,
    Object,
}

#[derive(Debug)]
pub(crate) struct ActionRule {
    pub op: &'static str,
    pub scope: Scope,
    pub plain: &'static [&'static str],
    pub versioned: &'static [&'static str],
    pub tagging: Option<&'static str>,
    pub needs_bucket: bool,
    pub deferred: bool,
}

const fn row(op: &'static str, scope: Scope, plain: &'static [&'static str]) -> ActionRule {
    ActionRule {
        op,
        scope,
        plain,
        versioned: &[],
        tagging: None,
        needs_bucket: true,
        deferred: false,
    }
}

const fn versioned(
    op: &'static str,
    plain: &'static [&'static str],
    versioned: &'static [&'static str],
) -> ActionRule {
    ActionRule {
        versioned,
        ..row(op, Scope::Object, plain)
    }
}

const fn tagged(op: &'static str) -> ActionRule {
    ActionRule {
        tagging: Some("s3:PutObjectTagging"),
        ..row(op, Scope::Object, &["s3:PutObject"])
    }
}

pub(crate) const ACTIONS: &[ActionRule] = &[
    row(
        "AbortMultipartUpload",
        Scope::Object,
        &["s3:AbortMultipartUpload"],
    ),
    row("CompleteMultipartUpload", Scope::Object, &["s3:PutObject"]),
    tagged("CopyObject"),
    ActionRule {
        needs_bucket: false,
        ..row("CreateBucket", Scope::Bucket, &["s3:CreateBucket"])
    },
    tagged("CreateMultipartUpload"),
    row("DeleteBucket", Scope::Bucket, &["s3:DeleteBucket"]),
    row("DeleteBucketCors", Scope::Bucket, &["s3:PutBucketCORS"]),
    row(
        "DeleteBucketEncryption",
        Scope::Bucket,
        &["s3:PutEncryptionConfiguration"],
    ),
    row(
        "DeleteBucketPolicy",
        Scope::Bucket,
        &["s3:DeleteBucketPolicy"],
    ),
    row(
        "DeleteBucketTagging",
        Scope::Bucket,
        &["s3:PutBucketTagging"],
    ),
    row(
        "DeleteBucketWebsite",
        Scope::Bucket,
        &["s3:DeleteBucketWebsite"],
    ),
    versioned(
        "DeleteObject",
        &["s3:DeleteObject"],
        &["s3:DeleteObjectVersion"],
    ),
    versioned(
        "DeleteObjectTagging",
        &["s3:DeleteObjectTagging"],
        &["s3:DeleteObjectVersionTagging"],
    ),
    ActionRule {
        deferred: true,
        ..row("DeleteObjects", Scope::Bucket, &[])
    },
    row(
        "DeletePublicAccessBlock",
        Scope::Bucket,
        &["s3:PutBucketPublicAccessBlock"],
    ),
    row(
        "GetBucketAccelerateConfiguration",
        Scope::Bucket,
        &["s3:GetAccelerateConfiguration"],
    ),
    row("GetBucketAcl", Scope::Bucket, &["s3:GetBucketAcl"]),
    row("GetBucketCors", Scope::Bucket, &["s3:GetBucketCORS"]),
    row(
        "GetBucketEncryption",
        Scope::Bucket,
        &["s3:GetEncryptionConfiguration"],
    ),
    row(
        "GetBucketLifecycleConfiguration",
        Scope::Bucket,
        &["s3:GetLifecycleConfiguration"],
    ),
    row(
        "GetBucketLocation",
        Scope::Bucket,
        &["s3:GetBucketLocation"],
    ),
    row("GetBucketLogging", Scope::Bucket, &["s3:GetBucketLogging"]),
    row(
        "GetBucketNotificationConfiguration",
        Scope::Bucket,
        &["s3:GetBucketNotification"],
    ),
    row(
        "GetBucketOwnershipControls",
        Scope::Bucket,
        &["s3:GetBucketOwnershipControls"],
    ),
    row("GetBucketPolicy", Scope::Bucket, &["s3:GetBucketPolicy"]),
    row(
        "GetBucketPolicyStatus",
        Scope::Bucket,
        &["s3:GetBucketPolicyStatus"],
    ),
    row(
        "GetBucketReplication",
        Scope::Bucket,
        &["s3:GetReplicationConfiguration"],
    ),
    row(
        "GetBucketRequestPayment",
        Scope::Bucket,
        &["s3:GetBucketRequestPayment"],
    ),
    row("GetBucketTagging", Scope::Bucket, &["s3:GetBucketTagging"]),
    row(
        "GetBucketVersioning",
        Scope::Bucket,
        &["s3:GetBucketVersioning"],
    ),
    row("GetBucketWebsite", Scope::Bucket, &["s3:GetBucketWebsite"]),
    versioned("GetObject", &["s3:GetObject"], &["s3:GetObjectVersion"]),
    versioned(
        "GetObjectAcl",
        &["s3:GetObjectAcl"],
        &["s3:GetObjectVersionAcl"],
    ),
    versioned(
        "GetObjectAttributes",
        &["s3:GetObject", "s3:GetObjectAttributes"],
        &["s3:GetObjectVersion", "s3:GetObjectVersionAttributes"],
    ),
    row(
        "GetObjectLockConfiguration",
        Scope::Bucket,
        &["s3:GetBucketObjectLockConfiguration"],
    ),
    versioned(
        "GetObjectTagging",
        &["s3:GetObjectTagging"],
        &["s3:GetObjectVersionTagging"],
    ),
    row(
        "GetPublicAccessBlock",
        Scope::Bucket,
        &["s3:GetBucketPublicAccessBlock"],
    ),
    row("HeadBucket", Scope::Bucket, &["s3:ListBucket"]),
    versioned("HeadObject", &["s3:GetObject"], &["s3:GetObjectVersion"]),
    ActionRule {
        needs_bucket: false,
        ..row("ListBuckets", Scope::Service, &["s3:ListAllMyBuckets"])
    },
    row(
        "ListMultipartUploads",
        Scope::Bucket,
        &["s3:ListBucketMultipartUploads"],
    ),
    row(
        "ListObjectVersions",
        Scope::Bucket,
        &["s3:ListBucketVersions"],
    ),
    row("ListObjects", Scope::Bucket, &["s3:ListBucket"]),
    row("ListObjectsV2", Scope::Bucket, &["s3:ListBucket"]),
    row("ListParts", Scope::Object, &["s3:ListMultipartUploadParts"]),
    tagged("PostObject"),
    row("PutBucketAcl", Scope::Bucket, &["s3:PutBucketAcl"]),
    row("PutBucketCors", Scope::Bucket, &["s3:PutBucketCORS"]),
    row(
        "PutBucketEncryption",
        Scope::Bucket,
        &["s3:PutEncryptionConfiguration"],
    ),
    row("PutBucketPolicy", Scope::Bucket, &["s3:PutBucketPolicy"]),
    row("PutBucketTagging", Scope::Bucket, &["s3:PutBucketTagging"]),
    row(
        "PutBucketVersioning",
        Scope::Bucket,
        &["s3:PutBucketVersioning"],
    ),
    row("PutBucketWebsite", Scope::Bucket, &["s3:PutBucketWebsite"]),
    tagged("PutObject"),
    // AWS run 3 authorized a versionId by s3:PutObjectAcl alone; the op then always fails 400.
    versioned("PutObjectAcl", &["s3:PutObjectAcl"], &["s3:PutObjectAcl"]),
    versioned(
        "PutObjectTagging",
        &["s3:PutObjectTagging"],
        &["s3:PutObjectVersionTagging"],
    ),
    row(
        "PutPublicAccessBlock",
        Scope::Bucket,
        &["s3:PutBucketPublicAccessBlock"],
    ),
    row("UploadPart", Scope::Object, &["s3:PutObject"]),
    row("UploadPartCopy", Scope::Object, &["s3:PutObject"]),
];

const LIST_OPS: &[&str] = &["ListObjectVersions", "ListObjects", "ListObjectsV2"];
const STORAGE_CLASS_OPS: &[&str] = &[
    "CopyObject",
    "CreateMultipartUpload",
    "PostObject",
    "PutObject",
];

pub(crate) fn rule(op: &str) -> Option<&'static ActionRule> {
    ACTIONS
        .binary_search_by(|r| r.op.cmp(op))
        .ok()
        .and_then(|i| ACTIONS.get(i))
}

/// The actions the request needs on its own resource (the destination for a copy). Empty for a
/// deferred operation, which is decided per entry by its handler.
pub(crate) fn request_actions(
    rule: &ActionRule,
    has_version_id: bool,
    has_tagging: bool,
) -> Vec<&'static str> {
    let base = if has_version_id && !rule.versioned.is_empty() {
        rule.versioned
    } else {
        rule.plain
    };
    let mut actions = base.to_vec();
    if has_tagging && let Some(tagging) = rule.tagging {
        actions.push(tagging);
    }
    actions
}

/// The action a copy (CopyObject, UploadPartCopy) needs on its source object, decided under the
/// source bucket's policy.
pub(crate) fn copy_source_action(source_has_version_id: bool) -> &'static str {
    if source_has_version_id {
        "s3:GetObjectVersion"
    } else {
        "s3:GetObject"
    }
}

pub(crate) fn bucket_arn(bucket: &str) -> String {
    format!("arn:aws:s3:::{bucket}")
}

pub(crate) fn object_arn(bucket: &str, key: &str) -> String {
    format!("arn:aws:s3:::{bucket}/{key}")
}

/// A request's query pairs, decoded once per request.
pub(crate) struct Query(Vec<(String, String)>);

impl Query {
    pub(crate) fn parse(uri: &Uri) -> Self {
        Self(
            uri.query()
                .and_then(|q| serde_urlencoded::from_str(q).ok())
                .unwrap_or_default(),
        )
    }

    pub(crate) fn first(&self, name: &str) -> Option<&str> {
        self.values(name).next()
    }

    fn values<'a>(&'a self, name: &str) -> impl Iterator<Item = &'a str> {
        self.0
            .iter()
            .filter(move |(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

pub(crate) fn has_version_id(query: &Query) -> bool {
    query.first("versionId").is_some()
}

pub(crate) fn has_tagging(headers: &HeaderMap) -> bool {
    headers
        .get_all("x-amz-tagging")
        .iter()
        .any(|v| !v.is_empty())
}

/// What a query parameter given more than once means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Repeats {
    /// 400 InvalidRequest, as the operation answers.
    Refuse,
    /// Its first value; for an anonymous caller, whose repeated parameter is refused only once
    /// the request is authorized.
    First,
}

fn single_query<'a>(query: &'a Query, name: &str, repeats: Repeats) -> S3Result<Option<&'a str>> {
    let mut values = query.values(name);
    let first = values.next();
    if repeats == Repeats::Refuse && values.next().is_some() {
        return Err(s3_error!(InvalidRequest, "duplicate query: {name}"));
    }
    Ok(first)
}

fn max_keys(value: &str) -> S3Result<i32> {
    value
        .parse::<i32>()
        .map_err(|_| s3_error!(InvalidArgument, "invalid query: max-keys: {value}"))
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> S3Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(s3_error!(InvalidRequest, "duplicate header: {name}"));
    }
    if first.is_empty() {
        return Ok(None);
    }
    first
        .to_str()
        .map(Some)
        .map_err(|_| s3_error!(InvalidArgument, "invalid header: {name}: {first:?}"))
}

/// S3 refuses a negative `max-keys` on ListObjectVersions only after finding the bucket.
pub(crate) fn check_versions_max_keys(query: &Query, repeats: Repeats) -> S3Result<()> {
    if let Some(value) = single_query(query, "max-keys", repeats)? {
        parse_max_keys(Some(max_keys(value)?))?;
    }
    Ok(())
}

/// The S3 condition keys the request carries, each at most once. A value the operation itself
/// would refuse (a repeated pair or header, an invalid `max-keys`) is refused here with the same
/// error and in s3s's order, before authorization, except a repeated query parameter under
/// [`Repeats::First`]; ListObjectVersions' negative `max-keys` is refused by
/// [`check_versions_max_keys`] once the bucket is found. `s3:max-keys` is the request's number,
/// not the page size the handler clamps it to.
pub(crate) fn condition_extras(
    op: &str,
    query: &Query,
    headers: &HeaderMap,
    repeats: Repeats,
) -> S3Result<Vec<(ConditionKey, String)>> {
    let mut extras = Vec::new();
    if LIST_OPS.contains(&op) {
        let delimiter = single_query(query, "delimiter", repeats)?;
        let max_keys = single_query(query, "max-keys", repeats)?
            .map(max_keys)
            .transpose()?;
        let prefix = single_query(query, "prefix", repeats)?;
        if let Some(n) = max_keys
            && op != "ListObjectVersions"
        {
            parse_max_keys(Some(n))?;
        }
        if let Some(prefix) = prefix {
            extras.push((ConditionKey::S3Prefix, prefix.to_owned()));
        }
        if let Some(delimiter) = delimiter {
            extras.push((ConditionKey::S3Delimiter, delimiter.to_owned()));
        }
        if let Some(n) = max_keys {
            extras.push((ConditionKey::S3MaxKeys, n.to_string()));
        }
    }
    if STORAGE_CLASS_OPS.contains(&op)
        && let Some(class) = single_header(headers, "x-amz-storage-class")?
    {
        extras.push((ConditionKey::S3StorageClass, class.to_owned()));
    }
    if rule(op).is_some_and(|r| !r.versioned.is_empty())
        && let Some(version_id) = single_query(query, "versionId", repeats)?
    {
        extras.push((ConditionKey::S3VersionId, version_id.to_owned()));
    }
    Ok(extras)
}

/// The repeated query parameters [`condition_extras`] lets through under [`Repeats::First`],
/// refused in its order once an anonymous request is authorized.
pub(crate) fn refuse_repeats(op: &str, query: &Query) -> S3Result<()> {
    if LIST_OPS.contains(&op) {
        for name in ["delimiter", "max-keys", "prefix"] {
            single_query(query, name, Repeats::Refuse)?;
        }
    }
    if rule(op).is_some_and(|r| !r.versioned.is_empty()) {
        single_query(query, "versionId", Repeats::Refuse)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;
    use s3s::S3ErrorCode;

    use super::*;
    use crate::op_table::{OP_TABLE, Support};

    fn query(s: &str) -> Query {
        Query::parse(&s.parse().unwrap())
    }

    fn extras(op: &str, u: &str) -> Vec<(ConditionKey, String)> {
        condition_extras(op, &query(u), &HeaderMap::new(), Repeats::Refuse).unwrap()
    }

    fn extras_err(op: &str, u: &str, headers: &HeaderMap) -> S3ErrorCode {
        condition_extras(op, &query(u), headers, Repeats::Refuse)
            .unwrap_err()
            .code()
            .clone()
    }

    fn storage_class(values: &[&[u8]]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for v in values {
            headers.append("x-amz-storage-class", HeaderValue::from_bytes(v).unwrap());
        }
        headers
    }

    fn owned(pairs: &[(ConditionKey, &str)]) -> Vec<(ConditionKey, String)> {
        pairs.iter().map(|(k, v)| (*k, (*v).to_owned())).collect()
    }

    #[test]
    fn every_supported_op_has_an_action() {
        for (op, support) in OP_TABLE {
            match support {
                Support::Implemented | Support::Stubbed => {
                    let r = rule(op).unwrap_or_else(|| panic!("{op} has no ACTIONS row"));
                    assert!(r.deferred || !r.plain.is_empty(), "{op} has no action");
                }
                Support::NotImplemented => {
                    assert!(rule(op).is_none(), "{op} is not implemented but has a row");
                }
            }
        }
    }

    #[test]
    fn table_is_sorted_and_unique() {
        for pair in ACTIONS.windows(2) {
            assert!(pair[0].op < pair[1].op, "{} !< {}", pair[0].op, pair[1].op);
        }
    }

    #[test]
    fn every_action_is_a_known_s3_action() {
        for r in ACTIONS {
            for action in r.plain.iter().chain(r.versioned).chain(&r.tagging) {
                let name = action.strip_prefix("s3:").unwrap();
                assert!(mucket_iam::S3_ACTIONS.contains(&name), "{action}");
            }
        }
        for action in [copy_source_action(false), copy_source_action(true)] {
            let name = action.strip_prefix("s3:").unwrap();
            assert!(mucket_iam::S3_ACTIONS.contains(&name), "{action}");
        }
    }

    #[test]
    fn rows_match_the_plan_table() {
        use Scope::{Bucket, Object, Service};
        const OBJ_GET: &[&str] = &["s3:GetObject"];
        const OBJ_GET_V: &[&str] = &["s3:GetObjectVersion"];
        const PUT: &[&str] = &["s3:PutObject"];
        let plan: &[(&str, Scope, &[&str], &[&str])] = &[
            (
                "AbortMultipartUpload",
                Object,
                &["s3:AbortMultipartUpload"],
                &[],
            ),
            ("CompleteMultipartUpload", Object, PUT, &[]),
            ("CopyObject", Object, PUT, &[]),
            ("CreateBucket", Bucket, &["s3:CreateBucket"], &[]),
            ("CreateMultipartUpload", Object, PUT, &[]),
            ("DeleteBucket", Bucket, &["s3:DeleteBucket"], &[]),
            ("DeleteBucketCors", Bucket, &["s3:PutBucketCORS"], &[]),
            (
                "DeleteBucketEncryption",
                Bucket,
                &["s3:PutEncryptionConfiguration"],
                &[],
            ),
            (
                "DeleteBucketPolicy",
                Bucket,
                &["s3:DeleteBucketPolicy"],
                &[],
            ),
            ("DeleteBucketTagging", Bucket, &["s3:PutBucketTagging"], &[]),
            (
                "DeleteBucketWebsite",
                Bucket,
                &["s3:DeleteBucketWebsite"],
                &[],
            ),
            (
                "DeleteObject",
                Object,
                &["s3:DeleteObject"],
                &["s3:DeleteObjectVersion"],
            ),
            (
                "DeleteObjectTagging",
                Object,
                &["s3:DeleteObjectTagging"],
                &["s3:DeleteObjectVersionTagging"],
            ),
            ("DeleteObjects", Bucket, &[], &[]),
            (
                "DeletePublicAccessBlock",
                Bucket,
                &["s3:PutBucketPublicAccessBlock"],
                &[],
            ),
            (
                "GetBucketAccelerateConfiguration",
                Bucket,
                &["s3:GetAccelerateConfiguration"],
                &[],
            ),
            ("GetBucketAcl", Bucket, &["s3:GetBucketAcl"], &[]),
            ("GetBucketCors", Bucket, &["s3:GetBucketCORS"], &[]),
            (
                "GetBucketEncryption",
                Bucket,
                &["s3:GetEncryptionConfiguration"],
                &[],
            ),
            (
                "GetBucketLifecycleConfiguration",
                Bucket,
                &["s3:GetLifecycleConfiguration"],
                &[],
            ),
            ("GetBucketLocation", Bucket, &["s3:GetBucketLocation"], &[]),
            ("GetBucketLogging", Bucket, &["s3:GetBucketLogging"], &[]),
            (
                "GetBucketNotificationConfiguration",
                Bucket,
                &["s3:GetBucketNotification"],
                &[],
            ),
            (
                "GetBucketOwnershipControls",
                Bucket,
                &["s3:GetBucketOwnershipControls"],
                &[],
            ),
            ("GetBucketPolicy", Bucket, &["s3:GetBucketPolicy"], &[]),
            (
                "GetBucketPolicyStatus",
                Bucket,
                &["s3:GetBucketPolicyStatus"],
                &[],
            ),
            (
                "GetBucketReplication",
                Bucket,
                &["s3:GetReplicationConfiguration"],
                &[],
            ),
            (
                "GetBucketRequestPayment",
                Bucket,
                &["s3:GetBucketRequestPayment"],
                &[],
            ),
            ("GetBucketTagging", Bucket, &["s3:GetBucketTagging"], &[]),
            (
                "GetBucketVersioning",
                Bucket,
                &["s3:GetBucketVersioning"],
                &[],
            ),
            ("GetBucketWebsite", Bucket, &["s3:GetBucketWebsite"], &[]),
            ("GetObject", Object, OBJ_GET, OBJ_GET_V),
            (
                "GetObjectAcl",
                Object,
                &["s3:GetObjectAcl"],
                &["s3:GetObjectVersionAcl"],
            ),
            (
                "GetObjectAttributes",
                Object,
                &["s3:GetObject", "s3:GetObjectAttributes"],
                &["s3:GetObjectVersion", "s3:GetObjectVersionAttributes"],
            ),
            (
                "GetObjectLockConfiguration",
                Bucket,
                &["s3:GetBucketObjectLockConfiguration"],
                &[],
            ),
            (
                "GetObjectTagging",
                Object,
                &["s3:GetObjectTagging"],
                &["s3:GetObjectVersionTagging"],
            ),
            (
                "GetPublicAccessBlock",
                Bucket,
                &["s3:GetBucketPublicAccessBlock"],
                &[],
            ),
            ("HeadBucket", Bucket, &["s3:ListBucket"], &[]),
            ("HeadObject", Object, OBJ_GET, OBJ_GET_V),
            ("ListBuckets", Service, &["s3:ListAllMyBuckets"], &[]),
            (
                "ListMultipartUploads",
                Bucket,
                &["s3:ListBucketMultipartUploads"],
                &[],
            ),
            (
                "ListObjectVersions",
                Bucket,
                &["s3:ListBucketVersions"],
                &[],
            ),
            ("ListObjects", Bucket, &["s3:ListBucket"], &[]),
            ("ListObjectsV2", Bucket, &["s3:ListBucket"], &[]),
            ("ListParts", Object, &["s3:ListMultipartUploadParts"], &[]),
            ("PostObject", Object, PUT, &[]),
            ("PutBucketAcl", Bucket, &["s3:PutBucketAcl"], &[]),
            ("PutBucketCors", Bucket, &["s3:PutBucketCORS"], &[]),
            (
                "PutBucketEncryption",
                Bucket,
                &["s3:PutEncryptionConfiguration"],
                &[],
            ),
            ("PutBucketPolicy", Bucket, &["s3:PutBucketPolicy"], &[]),
            ("PutBucketTagging", Bucket, &["s3:PutBucketTagging"], &[]),
            (
                "PutBucketVersioning",
                Bucket,
                &["s3:PutBucketVersioning"],
                &[],
            ),
            ("PutBucketWebsite", Bucket, &["s3:PutBucketWebsite"], &[]),
            ("PutObject", Object, PUT, &[]),
            (
                "PutObjectAcl",
                Object,
                &["s3:PutObjectAcl"],
                &["s3:PutObjectAcl"],
            ),
            (
                "PutObjectTagging",
                Object,
                &["s3:PutObjectTagging"],
                &["s3:PutObjectVersionTagging"],
            ),
            (
                "PutPublicAccessBlock",
                Bucket,
                &["s3:PutBucketPublicAccessBlock"],
                &[],
            ),
            ("UploadPart", Object, PUT, &[]),
            ("UploadPartCopy", Object, PUT, &[]),
        ];
        let actual: Vec<(&str, Scope, &[&str], &[&str])> = ACTIONS
            .iter()
            .map(|r| (r.op, r.scope, r.plain, r.versioned))
            .collect();
        assert_eq!(actual, plan);

        for row in ACTIONS {
            let exempt = matches!(row.op, "ListBuckets" | "CreateBucket");
            assert_eq!(row.needs_bucket, !exempt, "{}", row.op);
            assert_eq!(row.deferred, row.op == "DeleteObjects", "{}", row.op);
            let tagged = matches!(
                row.op,
                "PutObject" | "CopyObject" | "CreateMultipartUpload" | "PostObject"
            );
            assert_eq!(
                row.tagging,
                tagged.then_some("s3:PutObjectTagging"),
                "{}",
                row.op
            );
        }
    }

    #[test]
    fn request_actions_pick_version_and_tagging() {
        let get = rule("GetObject").unwrap();
        assert_eq!(request_actions(get, false, false), ["s3:GetObject"]);
        assert_eq!(request_actions(get, true, false), ["s3:GetObjectVersion"]);
        let put = rule("PutObject").unwrap();
        assert_eq!(
            request_actions(put, false, true),
            ["s3:PutObject", "s3:PutObjectTagging"]
        );
        assert_eq!(request_actions(put, true, false), ["s3:PutObject"]);
        let bucket_tagging = rule("PutBucketTagging").unwrap();
        assert_eq!(
            request_actions(bucket_tagging, true, true),
            ["s3:PutBucketTagging"]
        );
        assert!(request_actions(rule("DeleteObjects").unwrap(), true, true).is_empty());
        let acl = rule("GetObjectAcl").unwrap();
        assert_eq!(request_actions(acl, false, false), ["s3:GetObjectAcl"]);
        assert_eq!(
            request_actions(acl, true, false),
            ["s3:GetObjectVersionAcl"]
        );
    }

    #[test]
    fn copy_needs_read_on_source_and_write_on_destination() {
        let copy = rule("CopyObject").unwrap();
        assert_eq!(
            request_actions(copy, false, true),
            ["s3:PutObject", "s3:PutObjectTagging"]
        );
        for op in ["CopyObject", "UploadPartCopy"] {
            let r = rule(op).unwrap();
            assert_eq!(request_actions(r, true, false), ["s3:PutObject"], "{op}");
        }
        assert_eq!(copy_source_action(false), "s3:GetObject");
        assert_eq!(copy_source_action(true), "s3:GetObjectVersion");
    }

    #[test]
    fn arns() {
        assert_eq!(bucket_arn("b"), "arn:aws:s3:::b");
        assert_eq!(object_arn("b", "a/b c%2F*"), "arn:aws:s3:::b/a/b c%2F*");
        assert_eq!(object_arn("b", ""), "arn:aws:s3:::b/");
    }

    #[test]
    fn context_from_request() {
        for yes in [
            "/b/k?versionId=abc",
            "/b/k?versionId=",
            "/b/k?%76ersionId=x",
        ] {
            assert!(has_version_id(&query(yes)), "{yes}");
        }
        for no in ["/b/k", "/b/k?versionid=x", "/b?versions"] {
            assert!(!has_version_id(&query(no)), "{no}");
        }

        assert_eq!(
            extras(
                "ListObjectsV2",
                "/b?list-type=2&prefix=a%2Fb&delimiter=%2F&max-keys=5"
            ),
            owned(&[
                (ConditionKey::S3Prefix, "a/b"),
                (ConditionKey::S3Delimiter, "/"),
                (ConditionKey::S3MaxKeys, "5"),
            ])
        );
        assert_eq!(
            extras("ListObjects", "/b?delimiter=%2F"),
            owned(&[(ConditionKey::S3Delimiter, "/")])
        );
        assert_eq!(
            extras("ListObjectVersions", "/b?versions&prefix="),
            owned(&[(ConditionKey::S3Prefix, "")])
        );
        assert_eq!(
            extras("ListObjectsV2", "/b?list-type=2&prefix=a+b"),
            owned(&[(ConditionKey::S3Prefix, "a b")])
        );
        assert!(extras("GetObject", "/b/k?prefix=a&delimiter=/&max-keys=5").is_empty());
        assert!(extras("ListMultipartUploads", "/b?uploads&prefix=a").is_empty());

        let glacier = storage_class(&[b"GLACIER"]);
        for op in [
            "PutObject",
            "CopyObject",
            "CreateMultipartUpload",
            "PostObject",
        ] {
            assert_eq!(
                condition_extras(op, &query("/b/k"), &glacier, Repeats::Refuse).unwrap(),
                owned(&[(ConditionKey::S3StorageClass, "GLACIER")]),
                "{op}"
            );
        }
        assert!(
            condition_extras("UploadPart", &query("/b/k"), &glacier, Repeats::Refuse)
                .unwrap()
                .is_empty()
        );
        assert!(
            condition_extras(
                "PutObject",
                &query("/b/k"),
                &storage_class(&[b""]),
                Repeats::Refuse
            )
            .unwrap()
            .is_empty()
        );

        assert_eq!(
            extras("GetObject", "/b/k?versionId=v1"),
            owned(&[(ConditionKey::S3VersionId, "v1")])
        );
        assert_eq!(
            extras("DeleteObject", "/b/k?versionId="),
            owned(&[(ConditionKey::S3VersionId, "")])
        );
        assert!(extras("PutObject", "/b/k?versionId=v1").is_empty());
        assert!(extras("GetObject", "/b/k").is_empty());
    }

    #[test]
    fn each_condition_key_appears_at_most_once() {
        let none = HeaderMap::new();
        for (op, u) in [
            ("ListObjectsV2", "/b?list-type=2&prefix=a&prefix=b"),
            ("ListObjects", "/b?delimiter=a&delimiter=b"),
            ("ListObjectVersions", "/b?versions&max-keys=1&max-keys=2"),
            ("GetObject", "/b/k?versionId=a&versionId=b"),
        ] {
            assert_eq!(extras_err(op, u, &none), S3ErrorCode::InvalidRequest, "{u}");
        }
        assert_eq!(
            extras_err("PutObject", "/b/k", &storage_class(&[b"A", b"B"])),
            S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            extras_err("PutObject", "/b/k", &storage_class(&[b"\xff"])),
            S3ErrorCode::InvalidArgument
        );
        assert!(extras("GetObject", "/b/k?prefix=a&prefix=b").is_empty());
    }

    #[test]
    fn repeated_query_parameters_may_take_their_first_value() {
        let none = HeaderMap::new();
        let first = |op: &str, u: &str| condition_extras(op, &query(u), &none, Repeats::First);
        assert_eq!(
            first("ListObjectsV2", "/b?list-type=2&prefix=a&prefix=b").unwrap(),
            owned(&[(ConditionKey::S3Prefix, "a")])
        );
        assert_eq!(
            first("GetObject", "/b/k?versionId=a&versionId=b").unwrap(),
            owned(&[(ConditionKey::S3VersionId, "a")])
        );
        assert_eq!(
            first("ListObjectsV2", "/b?max-keys=-1&max-keys=2")
                .unwrap_err()
                .code(),
            &S3ErrorCode::InvalidArgument
        );
        assert_eq!(
            condition_extras(
                "PutObject",
                &query("/b/k"),
                &storage_class(&[b"A", b"B"]),
                Repeats::First
            )
            .unwrap_err()
            .code(),
            &S3ErrorCode::InvalidRequest
        );
    }

    #[test]
    fn faults_are_reported_in_s3s_order() {
        let none = HeaderMap::new();
        let first = |u: &str| {
            condition_extras("ListObjectsV2", &query(u), &none, Repeats::Refuse)
                .unwrap_err()
                .message()
                .unwrap_or_default()
                .to_owned()
        };
        assert_eq!(
            first("/b?prefix=a&prefix=b&max-keys=1&max-keys=2&delimiter=x&delimiter=y"),
            "duplicate query: delimiter"
        );
        assert_eq!(
            first("/b?prefix=a&prefix=b&max-keys=1&max-keys=2"),
            "duplicate query: max-keys"
        );
        assert_eq!(
            first("/b?prefix=a&prefix=b&max-keys=abc"),
            "invalid query: max-keys: abc"
        );
        assert_eq!(
            first("/b?prefix=a&prefix=b&max-keys=-1"),
            "duplicate query: prefix"
        );
        assert_eq!(
            first("/b?prefix=a&max-keys=-1"),
            "Argument maxKeys must be an integer between 0 and 2147483647"
        );
    }

    #[test]
    fn versions_negative_max_keys_waits_for_the_bucket() {
        let u = "/b?versions&max-keys=-1";
        assert_eq!(
            extras("ListObjectVersions", u),
            owned(&[(ConditionKey::S3MaxKeys, "-1")])
        );
        assert_eq!(
            *check_versions_max_keys(&query(u), Repeats::Refuse)
                .unwrap_err()
                .code(),
            S3ErrorCode::InvalidArgument
        );
        assert_eq!(
            extras_err(
                "ListObjectVersions",
                "/b?versions&max-keys=abc",
                &HeaderMap::new()
            ),
            S3ErrorCode::InvalidArgument
        );
        check_versions_max_keys(&query("/b?versions&max-keys=5000"), Repeats::Refuse).unwrap();
        check_versions_max_keys(&query("/b?versions"), Repeats::Refuse).unwrap();
        let repeated = query("/b?versions&max-keys=1&max-keys=2");
        check_versions_max_keys(&repeated, Repeats::First).unwrap();
        assert_eq!(
            *check_versions_max_keys(&repeated, Repeats::Refuse)
                .unwrap_err()
                .code(),
            S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            *refuse_repeats("ListObjectVersions", &repeated)
                .unwrap_err()
                .code(),
            S3ErrorCode::InvalidRequest
        );
        refuse_repeats("ListObjectVersions", &query("/b?versions&max-keys=1")).unwrap();
    }

    #[test]
    fn max_keys_is_validated_before_it_reaches_the_evaluator() {
        let none = HeaderMap::new();
        for bad in [
            "99999999999999999999",
            "2147483648",
            "-1",
            "-9223372036854775809",
            "abc",
            "",
            "5.0",
            " 5",
        ] {
            let u = format!("/b?list-type=2&max-keys={}", bad.replace(' ', "%20"));
            assert_eq!(
                extras_err("ListObjectsV2", &u, &none),
                S3ErrorCode::InvalidArgument,
                "{bad:?}"
            );
        }
        assert_eq!(
            extras("ListObjects", "/b?max-keys=%2B007"),
            owned(&[(ConditionKey::S3MaxKeys, "7")])
        );
        assert_eq!(
            extras("ListObjectVersions", "/b?versions&max-keys=2147483647"),
            owned(&[(ConditionKey::S3MaxKeys, "2147483647")])
        );
        assert_eq!(
            extras("ListObjectsV2", "/b?list-type=2&max-keys=5000"),
            owned(&[(ConditionKey::S3MaxKeys, "5000")])
        );
        assert_eq!(
            extras("ListObjectsV2", "/b?list-type=2&max-keys=1000"),
            owned(&[(ConditionKey::S3MaxKeys, "1000")])
        );
        assert_eq!(
            extras("ListObjectsV2", "/b?list-type=2&max-keys=0"),
            owned(&[(ConditionKey::S3MaxKeys, "0")])
        );
    }

    #[test]
    fn tagging_header_presence() {
        let mut headers = HeaderMap::new();
        assert!(!has_tagging(&headers));
        headers.insert("x-amz-tagging", HeaderValue::from_static(""));
        assert!(!has_tagging(&headers));
        headers.insert("x-amz-tagging", HeaderValue::from_static("a=b"));
        assert!(has_tagging(&headers));
    }
}
