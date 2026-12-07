use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::{Duration, SystemTime};

use aws_sdk_s3::types::{Permission, Type};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    RawClient, RawResponse, Target, case, put, put_version, random_bucket_name, versioned_bucket,
};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;
use serde_json::{Value, json};

const NOT_ALLOWED: &str = "The bucket does not allow ACLs";
const REJECTED_CANNED: [&str; 4] = [
    "public-read",
    "public-read-write",
    "authenticated-read",
    "aws-exec-read",
];
const GRANT_HEADERS: [&str; 4] = [
    "x-amz-grant-full-control",
    "x-amz-grant-read",
    "x-amz-grant-read-acp",
    "x-amz-grant-write-acp",
];
const PUBLIC_CANNED: [&str; 3] = ["public-read", "public-read-write", "authenticated-read"];
/// The canned ACLs PutBucketAcl refuses as AccessControlListNotSupported on an ACL-disabled bucket.
const OWNER_ONLY_CANNED: [&str; 4] = [
    "private",
    "aws-exec-read",
    "bucket-owner-read",
    "bucket-owner-full-control",
];
const BLOCKED_PUBLIC_ACLS: &str =
    "because public ACLs are prevented by the BlockPublicAcls setting in S3 Block Public Access.";
const MALFORMED_GRANT: &str = "id=\"0123456789abcdef\"";
/// A well-formed canonical id of no account (AWS's documentation example): on a single account
/// "another account's id" cannot be tested on AWS.
const UNKNOWN_GRANT: &str =
    "id=\"79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be\"";

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

fn grantee(xsi_type: &str, inner: &str) -> String {
    format!(
        r#"<Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="{xsi_type}">{inner}</Grantee>"#
    )
}

fn acl_xml(owner: &str, grants: &[(String, &str)]) -> String {
    let grants: String = grants
        .iter()
        .map(|(grantee, permission)| {
            format!("<Grant>{grantee}<Permission>{permission}</Permission></Grant>")
        })
        .collect();
    format!(
        r#"<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>{owner}</ID></Owner><AccessControlList>{grants}</AccessControlList></AccessControlPolicy>"#
    )
}

fn owner_only_xml(owner: &str) -> String {
    acl_xml(
        owner,
        &[(
            grantee("CanonicalUser", &format!("<ID>{owner}</ID>")),
            "FULL_CONTROL",
        )],
    )
}

/// An XML body granting AllUsers READ besides the owner's full control: a public ACL, which
/// BlockPublicAcls refuses.
fn public_xml(owner: &str) -> String {
    let me = grantee("CanonicalUser", &format!("<ID>{owner}</ID>"));
    let all_users = grantee(
        "Group",
        "<URI>http://acs.amazonaws.com/groups/global/AllUsers</URI>",
    );
    acl_xml(owner, &[(me, "FULL_CONTROL"), (all_users, "READ")])
}

/// An XML body that grants the owner READ only: not public, not the owner's full control.
fn owner_read_xml(owner: &str) -> String {
    let me = grantee("CanonicalUser", &format!("<ID>{owner}</ID>"));
    acl_xml(owner, &[(me, "READ")])
}

/// An XML body granting FULL_CONTROL to a well-formed canonical id of no account.
fn another_user_xml(owner: &str) -> String {
    let other = grantee(
        "CanonicalUser",
        "<ID>0000000000000000000000000000000000000000000000000000000000000000</ID>",
    );
    acl_xml(owner, &[(other, "FULL_CONTROL")])
}

async fn put_acl(
    raw: &RawClient,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&str>,
) -> RawResponse {
    let mut req = raw.request(Method::PUT, path);
    for (name, value) in headers {
        req = req.header(name, value);
    }
    let body = body.unwrap_or_default();
    req.header("content-md5", &content_md5(body))
        .body(body.to_owned())
        .send()
        .await
}

async fn owner_id(t: &Target) -> String {
    t.client
        .list_buckets()
        .send()
        .await
        .expect("ListBuckets")
        .owner()
        .and_then(|o| o.id())
        .expect("owner id")
        .to_owned()
}

/// `(owner id, [(grantee type, grantee id, permission)])` of GetBucketAcl or GetObjectAcl.
type Acl = (
    Option<String>,
    Vec<(Option<Type>, Option<String>, Option<Permission>)>,
);

fn shape(owner: Option<&aws_sdk_s3::types::Owner>, grants: &[aws_sdk_s3::types::Grant]) -> Acl {
    (
        owner.and_then(|o| o.id()).map(str::to_owned),
        grants
            .iter()
            .map(|g| {
                (
                    g.grantee().map(|g| g.r#type().clone()),
                    g.grantee().and_then(|g| g.id()).map(str::to_owned),
                    g.permission().cloned(),
                )
            })
            .collect(),
    )
}

fn owner_full_control(owner: &str) -> Acl {
    (
        Some(owner.to_owned()),
        vec![(
            Some(Type::CanonicalUser),
            Some(owner.to_owned()),
            Some(Permission::FullControl),
        )],
    )
}

async fn bucket_acl(t: &Target, bucket: &str) -> Acl {
    let got = t
        .client
        .get_bucket_acl()
        .bucket(bucket)
        .send()
        .await
        .expect("GetBucketAcl");
    shape(got.owner(), got.grants())
}

async fn object_acl(t: &Target, bucket: &str, key: &str) -> Acl {
    let got = t
        .client
        .get_object_acl()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .expect("GetObjectAcl");
    shape(got.owner(), got.grants())
}

async fn head(t: &Target, path: &str) -> StatusCode {
    t.raw().request(Method::HEAD, path).send().await.status
}

#[track_caller]
fn assert_not_supported(resp: &RawResponse, what: &str) {
    assert_eq!(
        resp.status,
        StatusCode::BAD_REQUEST,
        "{what}: {:?}",
        resp.body
    );
    assert_eq!(
        resp.error_code().as_deref(),
        Some("AccessControlListNotSupported"),
        "{what}"
    );
    assert_eq!(
        resp.error_field("Message").as_deref(),
        Some(NOT_ALLOWED),
        "{what}"
    );
}

/// AWS names an IAM caller, the action and the resource in the message; root gets the plain one.
#[track_caller]
fn assert_blocked(resp: &RawResponse, what: &str) {
    assert_eq!(
        resp.status,
        StatusCode::FORBIDDEN,
        "{what}: {:?}",
        resp.body
    );
    assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"), "{what}");
    let message = resp.error_field("Message").unwrap_or_default();
    assert!(
        message == "Access Denied" || message.ends_with(BLOCKED_PUBLIC_ACLS),
        "{what}: {message}"
    );
}

/// The ACL write of `public-read` once the bucket's Block Public Access configuration is deleted.
async fn public_read_unblocked(
    t: &Target,
    raw: &RawClient,
    bucket: &str,
    path: &str,
) -> RawResponse {
    t.allow_public_policies(bucket).await;
    t.settle(|| async {
        let resp = put_acl(raw, path, &[("x-amz-acl", "public-read")], None).await;
        if resp.status == StatusCode::FORBIDDEN {
            Err(resp)
        } else {
            Ok(resp)
        }
    })
    .await
    .unwrap_or_else(|resp| resp)
}

#[track_caller]
fn assert_code(resp: &RawResponse, code: &str, what: &str) {
    assert_eq!(
        resp.status,
        StatusCode::BAD_REQUEST,
        "{what}: {:?}",
        resp.body
    );
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

/// A grant naming an id of no account: 400 InvalidArgument; the message is printed, not asserted
/// (AWS's is unknown, Mucket's is "Invalid id").
fn assert_unknown_grantee(resp: &RawResponse, what: &str) {
    assert_code(resp, "InvalidArgument", what);
    eprintln!("{what}: InvalidArgument {:?}", resp.error_field("Message"));
}

/// Owner-only XML bodies the server must refuse for their form, not their grants.
fn malformed_xml(owner: &str) -> String {
    format!(
        r#"<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><AccessControlList><Grant>{}<Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>"#,
        grantee("CanonicalUser", &format!("<ID>{owner}</ID>"))
    )
}

#[track_caller]
fn assert_ok(resp: &RawResponse, what: &str) {
    assert!(
        resp.status.is_success(),
        "{what}: {} {:?}",
        resp.status,
        resp.body
    );
}

fn post_form(
    t: &Target,
    bucket: &str,
    key: &str,
    fields: &[(&str, &str)],
) -> conformance::PostFormBuilder {
    let mut conditions = vec![json!({ "bucket": bucket }), json!({ "key": key })];
    let mut form = t.post_form(bucket).field("key", key);
    for (name, value) in fields {
        conditions.push(json!(["eq", format!("${name}"), value]));
        form = form.field(name, value);
    }
    form.signed(
        Value::Array(conditions),
        SystemTime::now() + Duration::from_secs(600),
    )
    .file("f.txt", None, &b"hello"[..])
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/about-object-ownership.html
// unverified: x-amz-acl private is accepted like bucket-owner-full-control (owner-only; not named by the documentation)
#[tokio::test]
async fn object_writes_accept_owner_only_acls() {
    let t = case("object_writes_accept_owner_only_acls").await;
    let bucket = t.fresh_bucket().await;
    let owner = owner_id(&t).await;
    let raw = t.raw();
    let mut results = Vec::new();
    for acl in ["private", "bucket-owner-full-control"] {
        let key = format!("put-{acl}");
        let put = raw
            .request(Method::PUT, &format!("/{bucket}/{key}"))
            .header("x-amz-acl", acl)
            .body("x")
            .send()
            .await;
        results.push((format!("PutObject {acl}"), put));
        let copy = raw
            .request(Method::PUT, &format!("/{bucket}/copy-{acl}"))
            .header("x-amz-copy-source", &format!("/{bucket}/{key}"))
            .header("x-amz-acl", acl)
            .send()
            .await;
        results.push((format!("CopyObject {acl}"), copy));
        let create = raw
            .request(Method::POST, &format!("/{bucket}/mp-{acl}?uploads"))
            .header("x-amz-acl", acl)
            .send()
            .await;
        results.push((format!("CreateMultipartUpload {acl}"), create));
        let post = post_form(&t, &bucket, &format!("post-{acl}"), &[("acl", acl)])
            .send()
            .await;
        results.push((format!("POST acl={acl}"), post));
    }
    let acls = [
        object_acl(&t, &bucket, "put-private").await,
        object_acl(&t, &bucket, "copy-bucket-owner-full-control").await,
        object_acl(&t, &bucket, "post-private").await,
    ];
    t.destroy_bucket(&bucket).await;

    for (what, resp) in &results {
        assert_ok(resp, what);
    }
    for acl in acls {
        assert_eq!(acl, owner_full_control(&owner));
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-ownership-error-responses.html
// unverified: an unknown x-amz-acl value on PutObject is 400 InvalidArgument; CopyObject and CreateMultipartUpload accept bucket-owner-read as PutObject does; the comparison of grantee ids is exact (the owner's id in uppercase is 400 InvalidArgument); a grant field no policy condition covers is refused like any undocumented field
// source: observed on AWS 2026-11-30 run 2 (200: PutObject with x-amz-acl bucket-owner-read)
// source: observed on AWS 2026-11-30 run 3 (400 InvalidArgument: PutObject x-amz-grant-full-control with a malformed id)
// source: observed on AWS 2026-12-01 run 4 (400 InvalidArgument: PutObject x-amz-grant-full-control naming a well-formed id of no account)
// source: observed on AWS 2026-12-02 run 5 (204: POST with an x-amz-grant-read field naming a well-formed id of no account, covered by the policy; 400 InvalidArgument "Invalid id": every grant header on PutObject, CopyObject and CreateMultipartUpload)
// source: observed on AWS 2026-12-02 run 6 (204: POST with an x-amz-grant-read field naming a well-formed id of no account, then HEAD 200 and GetObjectAcl owner-only FULL_CONTROL)
#[tokio::test]
async fn object_writes_refuse_other_acls() {
    let t = case("object_writes_refuse_other_acls").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "src", b"x").await;
    let raw = t.raw();
    let not_supported = "AccessControlListNotSupported";
    let mut headers: Vec<(&str, &str, &str)> = REJECTED_CANNED
        .iter()
        .map(|a| ("x-amz-acl", *a, not_supported))
        .collect();
    headers.extend(
        GRANT_HEADERS
            .iter()
            .map(|h| (*h, UNKNOWN_GRANT, "InvalidArgument")),
    );
    let mut results = Vec::new();
    for (i, (name, value, code)) in headers.iter().enumerate() {
        let put = raw
            .request(Method::PUT, &format!("/{bucket}/put-{i}"))
            .header(name, value)
            .body("x")
            .send()
            .await;
        results.push((
            format!("PutObject {name}: {value}"),
            put,
            format!("/{bucket}/put-{i}"),
            *code,
        ));
        let copy = raw
            .request(Method::PUT, &format!("/{bucket}/copy-{i}"))
            .header("x-amz-copy-source", &format!("/{bucket}/src"))
            .header(name, value)
            .send()
            .await;
        results.push((
            format!("CopyObject {name}: {value}"),
            copy,
            format!("/{bucket}/copy-{i}"),
            *code,
        ));
        let create = raw
            .request(Method::POST, &format!("/{bucket}/mp-{i}?uploads"))
            .header(name, value)
            .send()
            .await;
        results.push((
            format!("CreateMultipartUpload {name}: {value}"),
            create,
            format!("/{bucket}/mp-{i}"),
            *code,
        ));
    }
    let public_post = ("acl", "public-read");
    results.push((
        format!("POST {public_post:?}"),
        post_form(&t, &bucket, "post-0", &[public_post])
            .send()
            .await,
        format!("/{bucket}/post-0"),
        not_supported,
    ));
    let mut stored = Vec::new();
    for (_, _, path, _) in &results {
        stored.push(head(&t, path).await);
    }
    let grant_field = ("x-amz-grant-read", UNKNOWN_GRANT);
    let grant_post = post_form(&t, &bucket, "post-1", &[grant_field])
        .send()
        .await;
    let grant_post_stored = head(&t, &format!("/{bucket}/post-1")).await;
    let grant_post_acl = t
        .client
        .get_object_acl()
        .bucket(&bucket)
        .key("post-1")
        .send()
        .await
        .map(|got| shape(got.owner(), got.grants()))
        .map_err(|e| format!("{e:?}"));
    let unknown = raw
        .request(Method::PUT, &format!("/{bucket}/unknown"))
        .header("x-amz-acl", "bogus")
        .body("x")
        .send()
        .await;
    let malformed = raw
        .request(Method::PUT, &format!("/{bucket}/malformed"))
        .header("x-amz-grant-full-control", MALFORMED_GRANT)
        .body("x")
        .send()
        .await;
    let malformed_stored = head(&t, &format!("/{bucket}/malformed")).await;
    let owner_read = ("x-amz-acl", "bucket-owner-read");
    let mut accepted = vec![
        (
            "PutObject",
            raw.request(Method::PUT, &format!("/{bucket}/owner-read"))
                .header(owner_read.0, owner_read.1)
                .body("x")
                .send()
                .await,
        ),
        (
            "CopyObject",
            raw.request(Method::PUT, &format!("/{bucket}/owner-read-copy"))
                .header("x-amz-copy-source", &format!("/{bucket}/src"))
                .header(owner_read.0, owner_read.1)
                .send()
                .await,
        ),
    ];
    let create = raw
        .request(Method::POST, &format!("/{bucket}/owner-read-mp?uploads"))
        .header(owner_read.0, owner_read.1)
        .send()
        .await;
    let upload_id = String::from_utf8_lossy(&create.body)
        .split("<UploadId>")
        .nth(1)
        .and_then(|rest| rest.split("</UploadId>").next())
        .map(str::to_owned);
    if let Some(id) = upload_id {
        t.client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key("owner-read-mp")
            .upload_id(id)
            .send()
            .await
            .expect("AbortMultipartUpload");
    }
    accepted.push(("CreateMultipartUpload", create));
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await
        .expect("ListMultipartUploads");
    let owner = owner_id(&t).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        grant_post.status,
        StatusCode::NO_CONTENT,
        "POST {grant_field:?}: {:?}",
        grant_post.body
    );
    assert_eq!(grant_post_stored, StatusCode::OK, "POST {grant_field:?}");
    assert_eq!(grant_post_acl, Ok(owner_full_control(&owner)));
    for ((what, resp, _, code), stored) in results.iter().zip(stored) {
        if *code == not_supported {
            assert_not_supported(resp, what);
        } else {
            assert_unknown_grantee(resp, what);
        }
        assert_eq!(stored, StatusCode::NOT_FOUND, "{what} stored an object");
    }
    assert!(uploads.uploads().is_empty(), "{uploads:?}");
    assert_code(
        &malformed,
        "InvalidArgument",
        "PutObject x-amz-grant-full-control with a malformed id",
    );
    assert_eq!(malformed_stored, StatusCode::NOT_FOUND);
    assert_code(&unknown, "InvalidArgument", "x-amz-acl: bogus");
    for (op, resp) in &accepted {
        assert_ok(resp, &format!("{op} x-amz-acl: bucket-owner-read"));
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-ownership-error-responses.html
// unverified: every other grant header naming a canonical user id (the owner's included) is refused like a public canned ACL; an unknown canned ACL is 400 InvalidArgument
// source: observed on AWS 2026-11-30 run 2 (400 InvalidArgument: x-amz-grant-full-control with a malformed id)
// source: observed on AWS 2026-11-30 run 3 (200: x-amz-grant-full-control naming only the owner)
#[tokio::test]
async fn create_bucket_refuses_acls() {
    let t = case("create_bucket_refuses_acls").await;
    let raw = t.raw();
    let owner = owner_id(&t).await;
    let owner_grant = format!("id=\"{owner}\"");
    let mut accepted = Vec::new();
    for (name, value) in [
        ("x-amz-acl", "private"),
        ("x-amz-grant-full-control", owner_grant.as_str()),
    ] {
        let bucket = random_bucket_name();
        t.track_bucket(&bucket);
        let resp = raw
            .request(Method::PUT, &format!("/{bucket}"))
            .header(name, value)
            .send()
            .await;
        let acl = if resp.status.is_success() {
            let acl = bucket_acl(&t, &bucket).await;
            t.destroy_bucket(&bucket).await;
            Some(acl)
        } else {
            t.forget_bucket(&bucket);
            None
        };
        accepted.push((format!("{name}: {value}"), resp, acl));
    }
    let ownership = "InvalidBucketAclWithObjectOwnership";
    let mut results = Vec::new();
    for (name, value, code) in [
        ("x-amz-acl", "public-read", ownership),
        ("x-amz-acl", "authenticated-read", ownership),
        ("x-amz-grant-read", owner_grant.as_str(), ownership),
        ("x-amz-grant-read-acp", owner_grant.as_str(), ownership),
        ("x-amz-grant-write", owner_grant.as_str(), ownership),
        ("x-amz-grant-write-acp", owner_grant.as_str(), ownership),
        (
            "x-amz-grant-full-control",
            MALFORMED_GRANT,
            "InvalidArgument",
        ),
        ("x-amz-acl", "bogus", "InvalidArgument"),
    ] {
        let name_ = random_bucket_name();
        t.track_bucket(&name_);
        let resp = raw
            .request(Method::PUT, &format!("/{name_}"))
            .header(name, value)
            .send()
            .await;
        let exists = head(&t, &format!("/{name_}")).await;
        if exists != StatusCode::NOT_FOUND {
            t.destroy_bucket(&name_).await;
        } else {
            t.forget_bucket(&name_);
        }
        results.push((format!("{name}: {value}"), resp, exists, code));
    }

    for (what, resp, acl) in accepted {
        assert_ok(&resp, &what);
        assert_eq!(acl, Some(owner_full_control(&owner)), "{what}");
    }
    for (what, resp, exists, code) in &results {
        assert_code(resp, code, what);
        assert_eq!(*exists, StatusCode::NOT_FOUND, "{what} created the bucket");
    }
    let ownership = results
        .iter()
        .find(|(what, ..)| what.starts_with("x-amz-acl: public-read"))
        .map(|(_, resp, ..)| resp.error_field("Message"));
    assert_eq!(
        ownership,
        Some(Some(
            "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting"
                .to_owned()
        ))
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-ownership-error-responses.html
// unverified: neither x-amz-acl private nor an owner-only AccessControlPolicy changes the ACL; a body with a canned ACL is 400 UnexpectedContent, a body without Owner 400 MalformedACLError, an unknown canned ACL 400 InvalidArgument, a request without Content-MD5 that has a form error (a body with a canned ACL, a body without Owner, an unknown canned ACL) or no ACL at all gets that error, and an unknown grantee (400 InvalidArgument) or a public ACL under BlockPublicAcls (403 AccessDenied) without Content-MD5 likewise; public-read-write and authenticated-read are blocked like public-read; without Block Public Access public-read gets 400 AccessControlListNotSupported; every grant header other than x-amz-grant-full-control naming an id of no account is 400 InvalidArgument too; the comparison of grantee ids is exact (the owner's id in uppercase is 400 InvalidArgument); a grant header with uri=…/AllUsers or …/AuthenticatedUsers, and a body granting AuthenticatedUsers, are blocked like the body granting AllUsers
// source: observed on AWS 2026-11-30 run 2 (400 AccessControlListNotSupported: x-amz-acl private)
// source: observed on AWS 2026-11-30 run 3 (403 AccessDenied: x-amz-acl public-read under BlockPublicAcls)
// source: observed on AWS 2026-12-01 run 4 (400 InvalidArgument: x-amz-grant-full-control naming a well-formed id of no account)
// source: observed on AWS 2026-12-02 run 5 (403 AccessDenied "…because public ACLs are prevented by the BlockPublicAcls setting in S3 Block Public Access.": an AccessControlPolicy granting AllUsers READ; 400 AccessControlListNotSupported: an AccessControlPolicy granting only the owner FULL_CONTROL)
// source: observed on AWS 2026-12-02 run 6 (400 InvalidArgument: PutBucketAcl and PutObjectAcl with an AccessControlPolicy granting FULL_CONTROL to a well-formed canonical id of no account)
// source: observed on AWS 2026-12-02 run 7 (400 MissingSecurityHeader: PutBucketAcl with no canned ACL, no grant header and no body)
// source: observed on AWS 2026-12-02 run 8 (400 AccessControlListNotSupported: x-amz-acl aws-exec-read; 400 MissingSecurityHeader "Your request was missing a required header": PutBucketAcl with no canned ACL, no grant header and no body)
// source: observed on AWS 2026-12-03 run 9 (400 AccessControlListNotSupported: x-amz-acl bucket-owner-read)
// source: observed on AWS 2026-12-03 (controller probe): 400 AccessControlListNotSupported "The bucket does not allow ACLs" for x-amz-acl bucket-owner-read, bucket-owner-full-control and private on a new bucket
// source: observed on AWS 2026-12-07 (run 10): 400 AccessControlListNotSupported: x-amz-acl private without Content-MD5
// source: observed on AWS 2026-12-03 (run 9) and 2026-12-07 (run 10) (400 MissingSecurityHeader: PutBucketAcl with no canned ACL, no grant header and no body; the body carries <MissingHeaderName>x-amz-acl</MissingHeaderName> after Message)
#[tokio::test]
async fn put_bucket_acl_refuses_every_acl() {
    let t = case("put_bucket_acl_refuses_every_acl").await;
    let bucket = t.fresh_bucket().await;
    let owner = owner_id(&t).await;
    let raw = t.raw();
    let path = format!("/{bucket}?acl");
    let mut canned = Vec::new();
    for acl in OWNER_ONLY_CANNED.into_iter().chain(PUBLIC_CANNED) {
        canned.push((acl, put_acl(&raw, &path, &[("x-amz-acl", acl)], None).await));
    }
    let mut refused = vec![(
        "owner-only AccessControlPolicy".to_owned(),
        put_acl(&raw, &path, &[], Some(&owner_only_xml(&owner))).await,
    )];
    let blocked = [(
        "owner and AllUsers READ".to_owned(),
        put_acl(&raw, &path, &[], Some(&public_xml(&owner))).await,
    )];
    let mut unknown_grantee = Vec::new();
    for header in GRANT_HEADERS.iter().chain(&["x-amz-grant-write"]) {
        unknown_grantee.push((
            (*header).to_owned(),
            put_acl(&raw, &path, &[(header, UNKNOWN_GRANT)], None).await,
        ));
    }
    unknown_grantee.push((
        "AccessControlPolicy granting another user".to_owned(),
        put_acl(&raw, &path, &[], Some(&another_user_xml(&owner))).await,
    ));
    refused.push((
        "owner READ only".to_owned(),
        put_acl(&raw, &path, &[], Some(&owner_read_xml(&owner))).await,
    ));
    let nothing = put_acl(&raw, &path, &[], None).await;
    let other = form_errors(&raw, &path, &owner).await;
    let after = bucket_acl(&t, &bucket).await;
    let unblocked = public_read_unblocked(&t, &raw, &bucket, &path).await;
    t.destroy_bucket(&bucket).await;

    let wrong: Vec<&str> = canned
        .iter()
        .filter(|(acl, resp)| {
            catch_unwind(AssertUnwindSafe(|| {
                if PUBLIC_CANNED.contains(acl) {
                    assert_blocked(resp, acl);
                } else {
                    assert_not_supported(resp, acl);
                }
            }))
            .is_err()
        })
        .map(|(acl, _)| *acl)
        .collect();
    assert!(wrong.is_empty(), "x-amz-acl answered otherwise: {wrong:?}");
    for (what, resp) in &refused {
        assert_not_supported(resp, what);
    }
    for (what, resp) in &unknown_grantee {
        assert_unknown_grantee(resp, what);
    }
    for (what, resp) in &blocked {
        assert_blocked(resp, what);
    }
    assert_not_supported(&unblocked, "public-read without Block Public Access");
    assert_code(&nothing, "MissingSecurityHeader", "nothing");
    assert_eq!(
        nothing.error_field("Message").as_deref(),
        Some("Your request was missing a required header"),
        "nothing"
    );
    assert_eq!(
        nothing.error_field("MissingHeaderName").as_deref(),
        Some("x-amz-acl"),
        "nothing"
    );
    assert_form_errors(&other);
    assert_eq!(after, owner_full_control(&owner));
}

/// The requests refused for their form, and a canned-ACL request without Content-MD5, refused
/// for ownership: `(expected code, what, response)`.
async fn form_errors(
    raw: &RawClient,
    path: &str,
    owner: &str,
) -> Vec<(&'static str, &'static str, RawResponse)> {
    let xml = owner_only_xml(owner);
    vec![
        (
            "UnexpectedContent",
            "canned ACL with a body",
            put_acl(raw, path, &[("x-amz-acl", "private")], Some(&xml)).await,
        ),
        (
            "MalformedACLError",
            "body without Owner",
            put_acl(raw, path, &[], Some(&malformed_xml(owner))).await,
        ),
        (
            "InvalidArgument",
            "unknown canned ACL",
            put_acl(raw, path, &[("x-amz-acl", "bogus")], None).await,
        ),
        (
            "AccessControlListNotSupported",
            "no Content-MD5",
            raw.request(Method::PUT, path)
                .header("x-amz-acl", "private")
                .send()
                .await,
        ),
    ]
}

#[track_caller]
fn assert_form_errors(results: &[(&str, &str, RawResponse)]) {
    for (code, what, resp) in results {
        assert_code(resp, code, what);
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-ownership-error-responses.html
// unverified: PutObjectAcl changes nothing; a Content-MD5 sent is checked against the body before anything else (Mucket answers a wrong one as PutBucketAcl does); x-amz-sdk-checksum-algorithm without its checksum header answers 400 InvalidRequest before the ownership refusal; a request without Content-MD5 that has a form error (a body with a canned ACL, a body without Owner, an unknown canned ACL) gets that error; public-read-write and authenticated-read are blocked like public-read; without Block Public Access public-read gets 400 AccessControlListNotSupported; every grant header other than x-amz-grant-full-control naming an id of no account is 400 InvalidArgument too; the comparison of grantee ids is exact (the owner's id in uppercase is 400 InvalidArgument); a grant header with uri=…/AllUsers or …/AuthenticatedUsers, and a body granting AuthenticatedUsers, are blocked like the body granting AllUsers
// source: observed on AWS 2026-11-30 run 2 (400 AccessControlListNotSupported: x-amz-acl private)
// source: observed on AWS 2026-11-30 run 3 (403 AccessDenied: x-amz-acl public-read under BlockPublicAcls)
// source: observed on AWS 2026-12-01 run 4 (400 InvalidArgument: x-amz-grant-full-control naming a well-formed id of no account)
// source: observed on AWS 2026-12-02 run 5 (403 AccessDenied "…because public ACLs are prevented by the BlockPublicAcls setting in S3 Block Public Access.": an AccessControlPolicy granting AllUsers READ; 400 AccessControlListNotSupported: private, bucket-owner-full-control, bucket-owner-read, an owner-only AccessControlPolicy, a versionId, aws-exec-read)
// source: observed on AWS 2026-12-02 run 6 (400 InvalidArgument: PutBucketAcl and PutObjectAcl with an AccessControlPolicy granting FULL_CONTROL to a well-formed canonical id of no account)
// source: observed on AWS 2026-12-02 run 7 (400 AccessControlListNotSupported: PutObjectAcl x-amz-acl private on a missing key)
// source: observed on AWS 2026-12-02 run 8 (400 AccessControlListNotSupported: x-amz-acl private without Content-MD5; 400 UnexpectedContent: x-amz-acl private with a body; 400 MalformedACLError: a body without Owner; 400 InvalidArgument: x-amz-acl bogus)
#[tokio::test]
async fn put_object_acl_refuses_every_acl() {
    let t = case("put_object_acl_refuses_every_acl").await;
    let bucket = versioned_bucket(&t).await;
    let owner = owner_id(&t).await;
    let first = put_version(&t, &bucket, "k", b"one").await;
    put_version(&t, &bucket, "k", b"two").await;
    let raw = t.raw();
    let path = format!("/{bucket}/k?acl");
    let mut refused = Vec::new();
    for acl in ["private", "bucket-owner-full-control", "bucket-owner-read"] {
        refused.push((
            format!("x-amz-acl: {acl}"),
            put_acl(&raw, &path, &[("x-amz-acl", acl)], None).await,
        ));
    }
    refused.push((
        "owner-only AccessControlPolicy".to_owned(),
        put_acl(&raw, &path, &[], Some(&owner_only_xml(&owner))).await,
    ));
    refused.push((
        "versionId".to_owned(),
        put_acl(
            &raw,
            &format!("/{bucket}/k?acl&versionId={first}"),
            &[("x-amz-acl", "bucket-owner-full-control")],
            None,
        )
        .await,
    ));
    let mut blocked = Vec::new();
    for acl in REJECTED_CANNED {
        let resp = put_acl(&raw, &path, &[("x-amz-acl", acl)], None).await;
        let rows = if PUBLIC_CANNED.contains(&acl) {
            &mut blocked
        } else {
            &mut refused
        };
        rows.push((format!("x-amz-acl: {acl}"), resp));
    }
    blocked.push((
        "owner and AllUsers READ".to_owned(),
        put_acl(&raw, &path, &[], Some(&public_xml(&owner))).await,
    ));
    let mut unknown_grantee = Vec::new();
    for header in GRANT_HEADERS.iter().chain(&["x-amz-grant-write"]) {
        unknown_grantee.push((
            (*header).to_owned(),
            put_acl(&raw, &path, &[(header, UNKNOWN_GRANT)], None).await,
        ));
    }
    unknown_grantee.push((
        "AccessControlPolicy granting another user".to_owned(),
        put_acl(&raw, &path, &[], Some(&another_user_xml(&owner))).await,
    ));
    refused.push((
        "owner READ only".to_owned(),
        put_acl(&raw, &path, &[], Some(&owner_read_xml(&owner))).await,
    ));
    let missing = put_acl(
        &raw,
        &format!("/{bucket}/missing?acl"),
        &[("x-amz-acl", "private")],
        None,
    )
    .await;
    let other = form_errors(&raw, &path, &owner).await;
    let after = object_acl(&t, &bucket, "k").await;
    let body = conformance::get_body(&t, &bucket, "k").await;
    let unblocked = public_read_unblocked(&t, &raw, &bucket, &path).await;
    t.destroy_bucket(&bucket).await;

    for (what, resp) in &refused {
        assert_not_supported(resp, what);
    }
    for (what, resp) in &unknown_grantee {
        assert_unknown_grantee(resp, what);
    }
    for (what, resp) in &blocked {
        assert_blocked(resp, what);
    }
    assert_not_supported(&unblocked, "public-read without Block Public Access");
    assert_not_supported(&missing, "missing key");
    assert_form_errors(&other);
    assert_eq!(after, owner_full_control(&owner));
    assert_eq!(body, b"two");
}

// source: https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html
// unverified: an authorized PutBucketAcl or PutObjectAcl of x-amz-acl private reaches the 400 AccessControlListNotSupported every ACL write gets; s3:PutObjectVersionAcl alone does not authorize a PutObjectAcl with a versionId; an explicit Deny on s3:PutObjectVersionAcl does not refuse a PutObjectAcl with a versionId that s3:PutObjectAcl allows
// source: observed on AWS 2026-11-30 run 3 (400 AccessControlListNotSupported: PutObjectAcl with a versionId and s3:PutObjectAcl only)
#[tokio::test]
async fn acl_writes_need_permission() {
    let t = case("acl_writes_need_permission").await;
    let bucket = versioned_bucket(&t).await;
    let version = put_version(&t, &bucket, "k", b"x").await;
    let user = t.fresh_user().await;
    let writer = t
        .user_with_policy(Some(&format!(
            r#"{{"Effect":"Allow","Action":"s3:PutBucketAcl","Resource":"arn:aws:s3:::{bucket}"}},{{"Effect":"Allow","Action":"s3:PutObjectAcl","Resource":"arn:aws:s3:::{bucket}/*"}}"#
        )))
        .await;
    let version_writer = t
        .user_with_policy(Some(&format!(
            r#"{{"Effect":"Allow","Action":"s3:PutObjectVersionAcl","Resource":"arn:aws:s3:::{bucket}/*"}}"#
        )))
        .await;
    let (raw, writer_raw) = (t.raw_as(&user.creds), t.raw_as(&writer.creds));
    let private = [("x-amz-acl", "private")];
    let bucket_path = format!("/{bucket}?acl");
    let object_path = format!("/{bucket}/k?acl");
    let version_path = format!("/{bucket}/k?acl&versionId={version}");
    let before = (
        put_acl(&raw, &bucket_path, &private, None).await,
        put_acl(&raw, &object_path, &private, None).await,
    );
    let unsigned = t
        .raw()
        .request(Method::PUT, &bucket_path)
        .header("x-amz-acl", "private")
        .unsigned()
        .send()
        .await;
    let not_supported =
        |r: &RawResponse| r.error_code().as_deref() == Some("AccessControlListNotSupported");
    let after = t
        .settle(|| async {
            let b = put_acl(&writer_raw, &bucket_path, &private, None).await;
            let o = put_acl(&writer_raw, &object_path, &private, None).await;
            if not_supported(&b) && not_supported(&o) {
                Ok((b, o))
            } else {
                Err((b, o))
            }
        })
        .await;
    let by_version = put_acl(&writer_raw, &version_path, &private, None).await;
    let version_only = put_acl(
        &t.raw_as(&version_writer.creds),
        &version_path,
        &private,
        None,
    )
    .await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&writer.name).await;
    t.destroy_user(&version_writer.name).await;

    assert_not_supported(&by_version, "versionId with s3:PutObjectAcl only");
    for (what, resp) in [
        ("PutBucketAcl without a policy", &before.0),
        ("PutObjectAcl without a policy", &before.1),
        ("unsigned PutBucketAcl", &unsigned),
        ("versionId with s3:PutObjectVersionAcl only", &version_only),
    ] {
        assert_eq!(
            resp.status,
            StatusCode::FORBIDDEN,
            "{what}: {:?}",
            resp.body
        );
        assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"), "{what}");
    }
    assert!(
        after.is_ok(),
        "with the policy, AccessControlListNotSupported: {:?}",
        after.err().map(|(b, o)| (b.status, o.status))
    );
}

// unverified: an unauthorized ACL write is denied (403 AccessDenied) whatever its body size; the 400 AccessControlListNotSupported only follows authorization
#[tokio::test]
async fn oversized_acl_write_from_an_unauthorized_caller_is_denied() {
    let t = case("oversized_acl_write_from_an_unauthorized_caller_is_denied").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let body = " ".repeat(4_097);
    let mut results = Vec::new();
    for path in [format!("/{bucket}?acl"), format!("/{bucket}/k?acl")] {
        for size in [4_096, 4_097] {
            let body = &body[..size];
            let resp = t
                .raw()
                .request(Method::PUT, &path)
                .header("content-md5", &content_md5(body))
                .body(body.to_owned())
                .unsigned()
                .send()
                .await;
            results.push((format!("unsigned PUT {path} of {size} bytes"), resp));
        }
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in &results {
        assert_eq!(
            resp.status,
            StatusCode::FORBIDDEN,
            "{what}: {:?}",
            resp.body
        );
        assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"), "{what}");
    }
}
