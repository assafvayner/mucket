use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    Creds, RawRequest, RawResponse, Target, case, put, random_bucket_name, versioned_bucket,
};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    User,
    Session,
    Anonymous,
}

#[derive(Clone, Copy, Debug)]
enum Op {
    PutBucketPolicy,
    DeleteBucketPolicy,
    GetBucketPolicyStatus,
    GetBucketAcl,
    PutPublicAccessBlock,
    DeletePublicAccessBlock,
    CreateBucket,
    DeleteBucket,
    PutObjectVersionTagging,
    DeleteObjectVersionTagging,
    GetObjectVersionTagging,
    PutObjectTagging,
    DeleteObjectTagging,
    GetObjectAttributes,
    GetObjectVersionAttributes,
    ListObjectsV2(&'static str),
    GetObject,
    DeleteObject,
    CreateMultipartUpload,
    DeleteObjects,
    CopyObject,
    /// CreateMultipartUpload, UploadPart and CompleteMultipartUpload in a row; the outcome of the
    /// first refused step, else of the completion.
    MultipartEndToEnd,
    ListParts,
    AbortMultipartUpload,
}

/// What the granted actions apply to.
#[derive(Clone, Copy, Debug)]
enum On {
    Bucket,
    Objects,
    /// The empty bucket a DeleteBucket row deletes.
    Empty,
    /// The bucket a CreateBucket row creates.
    New,
}

#[derive(Clone, Copy, Debug)]
enum Cond {
    None,
    Delimiter,
    MaxKeys,
    /// `aws:SecureTransport` equal to the connection's real value (`true`) or its opposite.
    Secure(bool),
}

struct Row {
    who: Who,
    op: Op,
    grant: &'static str,
    on: On,
    cond: Cond,
    /// A bucket-policy `Deny` of `s3:GetObject` for everyone but the user and the account.
    not_principal_deny: bool,
    /// The grant is an action bucket policies refuse: its PutBucketPolicy answers 400
    /// MalformedPolicy naming the action, and the row runs under the `harmless` policy alone.
    refused_grant: bool,
    expect: (u16, Option<&'static str>),
}

const DENIED: (u16, Option<&str>) = (403, Some("AccessDenied"));

#[rustfmt::skip]
fn rows() -> Vec<Row> {
    use Cond as C;
    use On::{Bucket as B, Empty as E, New as N, Objects as O};
    use Op::*;
    use Who::{Anonymous as A, Session as S, User as U};
    let row = |who, op, grant, on, expect| Row { who, op, grant, on, cond: C::None, not_principal_deny: false, refused_grant: false, expect };
    let cond = |who, op, grant, on, cond, expect| Row { who, op, grant, on, cond, not_principal_deny: false, refused_grant: false, expect };
    let not_principal = |who, expect| Row {
        who, op: GetObject, grant: r#""s3:GetObject""#, on: O, cond: C::None, not_principal_deny: true, refused_grant: false, expect,
    };
    let mut rows = Vec::new();
    for who in [U, S, A] {
        let refused_to_anonymous = |ok: (u16, Option<&'static str>)| {
            if who == A { (405, Some("MethodNotAllowed")) } else { ok }
        };
        let denied_to_anonymous = |ok: (u16, Option<&'static str>)| if who == A { DENIED } else { ok };
        rows.extend([
            row(who, PutBucketPolicy, r#""s3:PutBucketPolicy""#, B, refused_to_anonymous((204, None))),
            row(who, PutBucketPolicy, r#""s3:GetBucketPolicy""#, B, DENIED),
            row(who, DeleteBucketPolicy, r#""s3:DeleteBucketPolicy""#, B, refused_to_anonymous((204, None))),
            row(who, DeleteBucketPolicy, r#""s3:PutBucketPolicy""#, B, DENIED),
            row(who, GetBucketPolicyStatus, r#""s3:GetBucketPolicyStatus""#, B, (200, None)),
            row(who, GetBucketPolicyStatus, r#""s3:GetBucketPolicy""#, B, DENIED),
            row(who, PutPublicAccessBlock, r#""s3:PutBucketPublicAccessBlock""#, B, (200, None)),
            row(who, PutPublicAccessBlock, r#""s3:GetBucketPublicAccessBlock""#, B, DENIED),
            row(who, DeletePublicAccessBlock, r#""s3:PutBucketPublicAccessBlock""#, B, (204, None)),
            row(who, DeletePublicAccessBlock, r#""s3:GetBucketPublicAccessBlock""#, B, DENIED),
            row(who, PutObjectVersionTagging, r#""s3:PutObjectVersionTagging""#, O, (200, None)),
            row(who, PutObjectVersionTagging, r#""s3:PutObjectTagging""#, O, DENIED),
            row(who, DeleteObjectVersionTagging, r#""s3:DeleteObjectVersionTagging""#, O, (204, None)),
            row(who, DeleteObjectVersionTagging, r#""s3:DeleteObjectTagging""#, O, DENIED),
            row(who, GetObjectVersionTagging, r#""s3:GetObjectVersionTagging""#, O, (200, None)),
            row(who, GetObjectVersionTagging, r#""s3:GetObjectTagging""#, O, DENIED),
            row(who, DeleteObjectTagging, r#""s3:DeleteObjectTagging""#, O, (204, None)),
            row(who, DeleteObjectTagging, r#""s3:PutObjectTagging""#, O, DENIED),
            row(who, GetObjectAttributes, r#"["s3:GetObject","s3:GetObjectAttributes"]"#, O, denied_to_anonymous((200, None))),
            row(who, GetObjectAttributes, r#""s3:GetObjectAttributes""#, O, DENIED),
            row(who, GetObjectAttributes, r#""s3:GetObject""#, O, DENIED),
            row(who, GetObjectVersionAttributes, r#"["s3:GetObjectVersion","s3:GetObjectVersionAttributes"]"#, O, denied_to_anonymous((200, None))),
            row(who, GetObjectVersionAttributes, r#"["s3:GetObject","s3:GetObjectAttributes"]"#, O, DENIED),
            row(who, GetObjectVersionAttributes, r#""s3:GetObjectVersionAttributes""#, O, DENIED),
        ]);
    }
    rows.extend([
        row(U, CreateBucket, r#""s3:CreateBucket""#, N, (200, None)),
        row(U, CreateBucket, r#""s3:ListBucket""#, N, DENIED),
        row(S, CreateBucket, r#""s3:CreateBucket""#, N, (200, None)),
        row(S, CreateBucket, r#""s3:ListBucket""#, N, DENIED),
        Row { refused_grant: true, ..row(A, CreateBucket, r#""s3:CreateBucket""#, B, DENIED) },
        row(U, DeleteBucket, r#""s3:DeleteBucket""#, E, (204, None)),
        row(U, DeleteBucket, r#""s3:ListBucket""#, E, DENIED),
        row(S, DeleteBucket, r#""s3:DeleteBucket""#, E, (204, None)),
        row(S, DeleteBucket, r#""s3:ListBucket""#, E, DENIED),
        row(S, ListObjectsV2("list-type=2"), r#""s3:ListBucket""#, B, (200, None)),
        row(S, ListObjectsV2("list-type=2"), r#""s3:GetObject""#, O, DENIED),
        row(S, DeleteObject, r#""s3:DeleteObject""#, O, (204, None)),
        row(S, DeleteObject, r#""s3:GetObject""#, O, DENIED),
        row(S, CreateMultipartUpload, r#""s3:PutObject""#, O, (200, None)),
        row(S, CreateMultipartUpload, r#""s3:GetObject""#, O, DENIED),
        row(S, PutObjectTagging, r#""s3:PutObjectTagging""#, O, (200, None)),
        row(S, PutObjectTagging, r#""s3:GetObjectTagging""#, O, DENIED),
        row(S, DeleteObjects, r#""s3:DeleteObject""#, O, (200, None)),
        row(S, DeleteObjects, r#""s3:GetObject""#, O, (200, Some("AccessDenied"))),
        row(S, CopyObject, r#"["s3:GetObject","s3:PutObject"]"#, O, (200, None)),
        row(S, CopyObject, r#""s3:GetObject""#, O, DENIED),
        cond(U, ListObjectsV2("list-type=2&delimiter=%2F"), r#""s3:ListBucket""#, B, C::Delimiter, (200, None)),
        cond(U, ListObjectsV2("list-type=2"), r#""s3:ListBucket""#, B, C::Delimiter, DENIED),
        cond(S, ListObjectsV2("list-type=2&max-keys=5"), r#""s3:ListBucket""#, B, C::MaxKeys, (200, None)),
        cond(S, ListObjectsV2("list-type=2&max-keys=50"), r#""s3:ListBucket""#, B, C::MaxKeys, DENIED),
        cond(A, GetObject, r#""s3:GetObject""#, O, C::Secure(true), (200, None)),
        cond(A, GetObject, r#""s3:GetObject""#, O, C::Secure(false), DENIED),
        not_principal(U, DENIED),
        not_principal(S, DENIED),
        not_principal(A, DENIED),
        row(A, MultipartEndToEnd, r#""s3:PutObject""#, O, DENIED),
        row(A, MultipartEndToEnd, r#""s3:GetObject""#, O, DENIED),
        row(A, ListParts, r#""s3:ListMultipartUploadParts""#, O, (200, None)),
        row(A, ListParts, r#""s3:PutObject""#, O, DENIED),
        row(A, AbortMultipartUpload, r#""s3:AbortMultipartUpload""#, O, (204, None)),
        row(A, AbortMultipartUpload, r#""s3:PutObject""#, O, DENIED),
        row(A, GetBucketAcl, r#""s3:GetBucketAcl""#, B, (200, None)),
        row(A, GetBucketAcl, r#""s3:GetBucketPolicy""#, B, DENIED),
    ]);
    rows
}

/// The per-row fixture: a versioned bucket with a tagged `k` (version `version`) and an untagged
/// `plain`, a bucket policy, an empty bucket and the name of a bucket to create.
struct Ctx {
    bucket: String,
    empty: String,
    new: String,
    version: String,
    upload: String,
    secure: bool,
}

const PAB_OFF: &str = r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#;
const TAGGING: &str = r#"<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>b</Key><Value>2</Value></Tag></TagSet></Tagging>"#;

/// A statement that touches nothing: it keeps a bucket policy in place for the rows that read
/// or delete one.
fn harmless(bucket: &str) -> String {
    format!(
        r#"{{"Effect":"Deny","Principal":"*","Action":"s3:GetObjectTagging","Resource":"arn:aws:s3:::{bucket}/nothing"}}"#
    )
}

fn document(statements: &[String]) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
        statements.join(",")
    )
}

fn grant(row: &Row, ctx: &Ctx) -> String {
    let resource = match row.on {
        On::Bucket => format!("arn:aws:s3:::{}", ctx.bucket),
        On::Objects => format!("arn:aws:s3:::{}/*", ctx.bucket),
        On::Empty => format!("arn:aws:s3:::{}", ctx.empty),
        On::New => format!("arn:aws:s3:::{}", ctx.new),
    };
    let condition = match row.cond {
        Cond::None => String::new(),
        Cond::Delimiter => r#","Condition":{"StringEquals":{"s3:delimiter":"/"}}"#.to_owned(),
        Cond::MaxKeys => {
            r#","Condition":{"NumericLessThanEquals":{"s3:max-keys":"10"}}"#.to_owned()
        }
        Cond::Secure(matches) => format!(
            r#","Condition":{{"Bool":{{"aws:SecureTransport":"{}"}}}}"#,
            ctx.secure == matches
        ),
    };
    let principal = if row.who == Who::Anonymous {
        r#""Principal":"*","#
    } else {
        ""
    };
    format!(
        r#"{{"Effect":"Allow",{principal}"Action":{},"Resource":"{resource}"{condition}}}"#,
        row.grant
    )
}

fn with_md5(req: RawRequest, body: &str) -> RawRequest {
    let md5 = BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5);
    req.header("content-md5", &md5).body(body.to_owned())
}

fn element(body: &[u8], name: &str) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    doc.descendants()
        .find(|n| n.tag_name().name() == name)
        .and_then(|n| n.text())
        .map(str::to_owned)
}

fn create_bucket_body(t: &Target) -> String {
    if t.region == "us-east-1" {
        String::new()
    } else {
        format!(
            r#"<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>"#,
            t.region
        )
    }
}

/// One request of `op` as `creds` (`None`: unsigned).
fn request(t: &Target, creds: Option<&Creds>, ctx: &Ctx, op: Op) -> RawRequest {
    let raw = match creds {
        Some(creds) => t.raw_as(creds),
        None => t.raw(),
    };
    let (b, v) = (&ctx.bucket, &ctx.version);
    let req = |method: Method, path: String| raw.request(method, &path);
    let req = match op {
        Op::PutBucketPolicy => {
            req(Method::PUT, format!("/{b}?policy")).body(document(&[harmless(b)]))
        }
        Op::DeleteBucketPolicy => req(Method::DELETE, format!("/{b}?policy")),
        Op::GetBucketPolicyStatus => req(Method::GET, format!("/{b}?policyStatus")),
        Op::GetBucketAcl => req(Method::GET, format!("/{b}?acl")),
        Op::PutPublicAccessBlock => {
            with_md5(req(Method::PUT, format!("/{b}?publicAccessBlock")), PAB_OFF)
        }
        Op::DeletePublicAccessBlock => req(Method::DELETE, format!("/{b}?publicAccessBlock")),
        Op::CreateBucket => req(Method::PUT, format!("/{}", ctx.new)).body(create_bucket_body(t)),
        Op::DeleteBucket => req(Method::DELETE, format!("/{}", ctx.empty)),
        Op::PutObjectVersionTagging => with_md5(
            req(Method::PUT, format!("/{b}/k?tagging&versionId={v}")),
            TAGGING,
        ),
        Op::DeleteObjectVersionTagging => {
            req(Method::DELETE, format!("/{b}/k?tagging&versionId={v}"))
        }
        Op::GetObjectVersionTagging => req(Method::GET, format!("/{b}/k?tagging&versionId={v}")),
        Op::PutObjectTagging => with_md5(req(Method::PUT, format!("/{b}/plain?tagging")), TAGGING),
        Op::DeleteObjectTagging => req(Method::DELETE, format!("/{b}/k?tagging")),
        Op::GetObjectAttributes => {
            req(Method::GET, format!("/{b}/k?attributes")).header("x-amz-object-attributes", "ETag")
        }
        Op::GetObjectVersionAttributes => {
            req(Method::GET, format!("/{b}/k?attributes&versionId={v}"))
                .header("x-amz-object-attributes", "ETag")
        }
        Op::ListObjectsV2(query) => req(Method::GET, format!("/{b}?{query}")),
        Op::GetObject => req(Method::GET, format!("/{b}/plain")),
        Op::DeleteObject => req(Method::DELETE, format!("/{b}/plain")),
        Op::CreateMultipartUpload | Op::MultipartEndToEnd => {
            req(Method::POST, format!("/{b}/mp?uploads"))
        }
        Op::DeleteObjects => with_md5(
            req(Method::POST, format!("/{b}?delete")),
            "<Delete><Object><Key>plain</Key></Object></Delete>",
        ),
        Op::CopyObject => req(Method::PUT, format!("/{b}/copy"))
            .header("x-amz-copy-source", &format!("/{b}/plain")),
        Op::ListParts => req(Method::GET, format!("/{b}/pending?uploadId={}", ctx.upload)),
        Op::AbortMultipartUpload => req(
            Method::DELETE,
            format!("/{b}/pending?uploadId={}", ctx.upload),
        ),
    };
    if creds.is_none() { req.unsigned() } else { req }
}

/// `(status, code)` and the error's Message (only reported, never compared).
type Answer = ((u16, Option<String>), Option<String>);

fn outcome(op: Op, resp: &RawResponse) -> Answer {
    let (code, message) = match op {
        Op::DeleteObjects if resp.status == StatusCode::OK => {
            (element(&resp.body, "Code"), element(&resp.body, "Message"))
        }
        _ => (resp.error_code(), resp.error_field("Message")),
    };
    ((resp.status.as_u16(), code), message)
}

async fn attempt(t: &Target, creds: Option<&Creds>, ctx: &Ctx, op: Op) -> Answer {
    let first = request(t, creds, ctx, op).send().await;
    let Op::MultipartEndToEnd = op else {
        return outcome(op, &first);
    };
    let Some(upload) = element(&first.body, "UploadId").filter(|_| first.status.is_success())
    else {
        return outcome(op, &first);
    };
    let raw = match creds {
        Some(creds) => t.raw_as(creds),
        None => t.raw(),
    };
    let b = &ctx.bucket;
    let unsigned = |req: RawRequest| if creds.is_none() { req.unsigned() } else { req };
    let part = unsigned(
        raw.request(
            Method::PUT,
            &format!("/{b}/mp?partNumber=1&uploadId={upload}"),
        )
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .body(&b"hello"[..]),
    )
    .send()
    .await;
    let Some(etag) = part.header("etag").filter(|_| part.status.is_success()) else {
        return outcome(op, &part);
    };
    let complete = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let done = unsigned(with_md5(
        raw.request(Method::POST, &format!("/{b}/mp?uploadId={upload}")),
        &complete,
    ))
    .send()
    .await;
    outcome(op, &done)
}

/// What root sees of everything a row could change.
/// A bucket policy with each principal array of `Principal`/`NotPrincipal` sorted: AWS returns
/// those arrays in a different order from one GetBucketPolicy to the next.
fn principals_as_sets(document: &str) -> String {
    let Ok(mut doc) = serde_json::from_str::<serde_json::Value>(document) else {
        return document.to_owned();
    };
    let statements = match doc.get_mut("Statement") {
        Some(serde_json::Value::Array(statements)) => statements.iter_mut().collect(),
        Some(statement) => vec![statement],
        None => Vec::new(),
    };
    for statement in statements {
        for key in ["Principal", "NotPrincipal"] {
            let Some(serde_json::Value::Object(principal)) = statement.get_mut(key) else {
                continue;
            };
            for value in principal.values_mut() {
                if let serde_json::Value::Array(values) = value {
                    values.sort_by_key(ToString::to_string);
                }
            }
        }
    }
    doc.to_string()
}

async fn snapshot(t: &Target, ctx: &Ctx) -> Vec<(u16, String)> {
    let b = &ctx.bucket;
    let mut seen = Vec::new();
    for (method, path) in [
        (Method::GET, format!("/{b}?policy")),
        (Method::GET, format!("/{b}?publicAccessBlock")),
        (Method::GET, format!("/{b}?versions")),
        (Method::GET, format!("/{b}/k?tagging")),
        (
            Method::GET,
            format!("/{b}/k?tagging&versionId={}", ctx.version),
        ),
        (Method::GET, format!("/{b}/plain?tagging")),
        (Method::GET, format!("/{b}?uploads")),
        (Method::HEAD, format!("/{}", ctx.empty)),
        (Method::HEAD, format!("/{}", ctx.new)),
    ] {
        let is_policy = path.ends_with("?policy");
        let resp = t.raw().request(method, &path).send().await;
        let body = if resp.status.is_success() && is_policy {
            principals_as_sets(&String::from_utf8_lossy(&resp.body))
        } else if resp.status.is_success() {
            String::from_utf8_lossy(&resp.body).into_owned()
        } else {
            resp.error_code().unwrap_or_default()
        };
        seen.push((resp.status.as_u16(), body));
    }
    seen
}

async fn fixture(t: &Target, row: &Row) -> Ctx {
    let bucket = versioned_bucket(t).await;
    let empty = t.fresh_bucket().await;
    let version = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .tagging("a=1")
        .body(aws_sdk_s3::primitives::ByteStream::from_static(b"tagged"))
        .send()
        .await
        .expect("tagged PutObject")
        .version_id()
        .unwrap_or_default()
        .to_owned();
    put(t, &bucket, "plain", b"plain").await;
    let upload = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("pending")
        .send()
        .await
        .expect("CreateMultipartUpload")
        .upload_id()
        .unwrap_or_default()
        .to_owned();
    if row.who == Who::Anonymous {
        t.allow_public_policies(&bucket).await;
    }
    Ctx {
        bucket,
        empty,
        new: {
            let new = random_bucket_name();
            t.track_bucket(&new);
            new
        },
        version,
        upload,
        secure: t.endpoint.starts_with("https://"),
    }
}

// unverified: one allow row and one deny row per operation class and principal (IAM user,
// assumed-role session, anonymous through a bucket policy naming "*"). Assumed where AWS does not
// document it: anonymous GetBucketPolicyStatus, Put/DeletePublicAccessBlock and object-version
// tagging follow a "*" grant like any object or bucket action (only the three bucket-policy
// actions answer 405 to callers outside the account); GetObjectAttributes with a versionId needs
// s3:GetObjectVersion + s3:GetObjectVersionAttributes (the API page says "if the bucket is
// versioned"); aws:SecureTransport is false over plain HTTP; anonymous ListParts and
// AbortMultipartUpload need their own actions, not s3:PutObject; an anonymous stub read
// (GetBucketAcl) follows a "*" grant of its action;
// GetObjectAttributes with a versionId is refused to anonymous callers as without one (run 2 saw
// anonymous GetObjectAttributes and CreateMultipartUpload refused under a "*" grant).
// source: observed on AWS 2026-11-30 run 3 (400 MalformedPolicy: a bucket policy granting s3:CreateBucket, Detail s3:CreateBucket)
// source: observed on AWS 2026-12-02 run 6 (403 AccessDenied "…with an explicit deny in a resource-based policy": GetObject by an IAM user under a bucket-policy Deny whose NotPrincipal lists the user ARN and the account ARN (runs 3-6), or the user ARN alone (run 6))
#[tokio::test]
async fn authorization_matrix() {
    let t = case("authorization_matrix").await;
    let user = t.fresh_user().await;
    let role = t.fresh_role(&format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:user/{}"}},"Action":"sts:AssumeRole"}}"#,
        t.account_id, user.name
    ))
    .await;
    t.put_user_policy(
        &user.name,
        &format!(
            r#"{{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"{}"}}"#,
            t.role_arn(&role)
        ),
    )
    .await;
    let session = t
        .settle(|| t.assume_role(&user.creds, &role, "matrix", None))
        .await
        .expect("AssumeRole");
    t.await_key(&session).await;
    let user_arn = format!("arn:aws:iam::{}:user/{}", t.account_id, user.name);
    let account_arn = format!("arn:aws:iam::{}:root", t.account_id);

    let mut failures = Vec::new();
    for row in rows() {
        let ctx = fixture(&t, &row).await;
        let statement = grant(&row, &ctx);
        let mut bucket_statements = vec![harmless(&ctx.bucket)];
        match row.who {
            Who::User => t.put_user_policy(&user.name, &statement).await,
            Who::Session => t.put_role_policy(&role, &statement).await,
            Who::Anonymous => bucket_statements.push(statement),
        }
        if row.not_principal_deny {
            bucket_statements.push(format!(
                r#"{{"Effect":"Deny","NotPrincipal":{{"AWS":["{user_arn}","{account_arn}"]}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{}/*"}}"#,
                ctx.bucket
            ));
            if row.who != Who::Anonymous {
                bucket_statements.push(format!(
                    r#"{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{}/*"}}"#,
                    ctx.bucket
                ));
                t.allow_public_policies(&ctx.bucket).await;
            }
        }
        let mut put_policy = t
            .put_public_policy(&ctx.bucket, &document(&bucket_statements))
            .await;
        let mut refused_policy = None;
        if row.refused_grant {
            refused_policy = Some(put_policy);
            put_policy = t
                .put_public_policy(&ctx.bucket, &document(&[harmless(&ctx.bucket)]))
                .await;
        }
        let before = snapshot(&t, &ctx).await;
        let creds = match row.who {
            Who::User => Some(&user.creds),
            Who::Session => Some(&session),
            Who::Anonymous => None,
        };
        let expect = (row.expect.0, row.expect.1.map(str::to_owned));
        let got = t
            .settle(|| async {
                let got = attempt(&t, creds, &ctx, row.op).await;
                if got.0 == expect { Ok(got) } else { Err(got) }
            })
            .await;
        let after = snapshot(&t, &ctx).await;
        if t.is_aws && row.not_principal_deny && row.who == Who::Session {
            // Probe: does a Deny whose NotPrincipal lists the session, its role and the account
            // exempt the session (AWS's documentation says so; Mucket never exempts it)? Waits at
            // most 60 s (deadline-capped) for the exemption, then prints the last answer.
            let session_arn = format!("arn:aws:sts::{}:assumed-role/{role}/matrix", t.account_id);
            let listed = format!(
                r#"{{"Effect":"Deny","NotPrincipal":{{"AWS":["{session_arn}","{}","{account_arn}"]}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::{}/*"}}"#,
                t.role_arn(&role),
                ctx.bucket
            );
            let public = format!(
                r#"{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::{}/*"}}"#,
                ctx.bucket
            );
            let put = t
                .put_public_policy(
                    &ctx.bucket,
                    &document(&[harmless(&ctx.bucket), listed, public]),
                )
                .await;
            let probe = t
                .settle(|| async {
                    let got = attempt(&t, creds, &ctx, row.op).await;
                    if got.0 == (200, None) {
                        Ok(got)
                    } else {
                        Err(got)
                    }
                })
                .await;
            eprintln!(
                "AWS-PROBE: session GetObject under a Deny whose NotPrincipal lists the session, role and account ARNs (PutBucketPolicy {}): {probe:?}",
                put.status
            );
        }
        for name in [&ctx.bucket, &ctx.empty, &ctx.new] {
            let exists = t
                .raw()
                .request(Method::HEAD, &format!("/{name}"))
                .send()
                .await;
            if exists.status == StatusCode::OK {
                t.destroy_bucket(name).await;
            } else {
                t.forget_bucket(name);
            }
        }

        let what = format!(
            "{:?} {:?} grant {} {:?}",
            row.who, row.op, row.grant, row.cond
        );
        if put_policy.status != StatusCode::NO_CONTENT {
            failures.push(format!("{what}: bucket policy {:?}", put_policy.body));
        }
        if let Some(refused) = refused_policy {
            let answer = (
                refused.status.as_u16(),
                refused.error_code(),
                refused.error_field("Message"),
                refused.error_field("Detail"),
            );
            let action = row.grant.trim_matches('"').to_owned();
            let want = (
                400,
                Some("MalformedPolicy".to_owned()),
                Some("Policy has invalid action".to_owned()),
                Some(action),
            );
            if answer != want {
                failures.push(format!("{what}: refused bucket policy {answer:?}"));
            }
        }
        match got {
            Ok(_) => {}
            Err((got, message)) => {
                if t.is_aws {
                    eprintln!("AWS-PROBE: matrix {what}: {got:?} Message {message:?}");
                }
                failures.push(format!(
                    "{what}: expected {expect:?}, got {got:?} (Message {message:?})"
                ))
            }
        }
        let refused = expect.0 >= 400 || expect.1.is_some();
        if refused && before != after {
            let changed: Vec<_> = before.iter().zip(&after).filter(|(b, a)| b != a).collect();
            failures.push(format!(
                "{what}: a refused request changed state: {changed:?}"
            ));
        }
    }
    t.destroy_role(&role).await;
    t.destroy_user(&user.name).await;

    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
