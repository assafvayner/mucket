use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_sdk_iam::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_iam::operation::RequestId;
use aws_sdk_iam::types::Role;
use conformance::{
    RawClient, RawResponse, Target, case, form_body, random_role_name, random_user_name,
};
use http::{Method, StatusCode};
use sha2::{Digest as _, Sha256};

const IAM_NS: &str = "https://iam.amazonaws.com/doc/2010-05-08/";
const VERSION: &str = "2010-05-08";

fn sdk_error<E: ProvideErrorMetadata>(
    e: &SdkError<E, aws_sdk_iam::config::http::HttpResponse>,
) -> (Option<String>, Option<u16>) {
    (
        e.as_service_error()
            .and_then(|e| e.code())
            .map(str::to_owned),
        e.raw_response().map(|r| r.status().as_u16()),
    )
}

fn call(raw: &RawClient, params: &[(&str, &str)]) -> conformance::RawRequest {
    raw.request(Method::POST, "/").form(params)
}

/// `params` plus `PermissionsBoundary` when the target sets one (`Target::iam_boundary`).
fn bounded<'a>(t: &'a Target, params: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut params = params.to_vec();
    if let Some(arn) = &t.iam_boundary {
        params.push(("PermissionsBoundary", arn));
    }
    params
}

async fn create_user_raw(t: &Target, raw: &RawClient, name: &str) -> RawResponse {
    call(
        raw,
        &bounded(
            t,
            &[
                ("Action", "CreateUser"),
                ("Version", VERSION),
                ("UserName", name),
            ],
        ),
    )
    .send()
    .await
}

fn child<'a, 'i>(node: roxmltree::Node<'a, 'i>, name: &str) -> roxmltree::Node<'a, 'i> {
    node.children()
        .find(|n| n.tag_name().name() == name)
        .unwrap_or_else(|| panic!("no {name} in {:?}", node.tag_name()))
}

fn query_code(resp: &RawResponse) -> Option<String> {
    resp.query_error().map(|(code, _)| code)
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[tokio::test]
async fn user_lifecycle() {
    let t = case("user_lifecycle").await;
    let name = random_user_name();
    t.track_user(&name);
    let created = t
        .iam
        .create_user()
        .user_name(&name)
        .set_permissions_boundary(t.iam_boundary.clone())
        .send()
        .await;
    let fetched = t.iam.get_user().user_name(&name).send().await;
    let mut listed = Vec::new();
    let mut marker: Option<String> = None;
    loop {
        let page = t
            .iam
            .list_users()
            .set_marker(marker.take())
            .send()
            .await
            .expect("ListUsers");
        listed.extend(page.users().iter().map(|u| u.user_name().to_owned()));
        if !page.is_truncated() {
            break;
        }
        marker = page.marker().map(str::to_owned);
        assert!(marker.is_some(), "truncated ListUsers without a Marker");
    }
    let again = t
        .iam
        .create_user()
        .user_name(&name)
        .set_permissions_boundary(t.iam_boundary.clone())
        .send()
        .await;
    let deleted = t.iam.delete_user().user_name(&name).send().await;
    let gone = t.iam.get_user().user_name(&name).send().await;
    let deleted_again = t.iam.delete_user().user_name(&name).send().await;
    t.destroy_user(&name).await;

    let created = created.expect("CreateUser");
    let user = created.user().expect("CreateUser returns the user");
    assert_eq!(user.user_name(), name);
    assert_eq!(user.path(), "/");
    assert_eq!(
        user.arn(),
        format!("arn:aws:iam::{}:user/{name}", t.account_id)
    );
    assert!(user.user_id().starts_with("AIDA"), "{}", user.user_id());
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    assert!(
        (now - user.create_date().secs()).abs() < 300,
        "{:?}",
        user.create_date()
    );
    let mut fetched = fetched
        .expect("GetUser")
        .user
        .expect("GetUser returns the user");
    if let Some(arn) = &t.iam_boundary {
        let attached = fetched.permissions_boundary.take();
        assert_eq!(
            attached.as_ref().and_then(|b| b.permissions_boundary_arn()),
            Some(arn.as_str()),
            "GetUser permissions boundary"
        );
    }
    let mut user = user.clone();
    if let Some(arn) = &t.iam_boundary {
        let attached = user.permissions_boundary.take();
        assert_eq!(
            attached.as_ref().and_then(|b| b.permissions_boundary_arn()),
            Some(arn.as_str()),
            "CreateUser permissions boundary"
        );
    }
    assert_eq!(fetched, user);
    assert_eq!(listed.iter().filter(|n| **n == name).count(), 1);
    assert_eq!(
        sdk_error(&again.expect_err("second CreateUser")),
        (Some("EntityAlreadyExists".to_owned()), Some(409))
    );
    deleted.expect("DeleteUser");
    assert_eq!(
        sdk_error(&gone.expect_err("GetUser after delete")),
        (Some("NoSuchEntity".to_owned()), Some(404))
    );
    assert_eq!(
        sdk_error(&deleted_again.expect_err("second DeleteUser")),
        (Some("NoSuchEntity".to_owned()), Some(404))
    );
}

#[tokio::test]
async fn iam_wire_format() {
    let t = case("iam_wire_format").await;
    let raw = t.raw_iam();
    let name = random_user_name();
    t.track_user(&name);
    let created = create_user_raw(&t, &raw, &name).await;
    let fetched = raw
        .request(
            Method::GET,
            &format!("/?Action=GetUser&Version={VERSION}&UserName={name}"),
        )
        .send()
        .await;
    let unknown = call(
        &raw,
        &[
            ("Action", "GetUser"),
            ("Version", VERSION),
            ("UserName", &random_user_name()),
        ],
    )
    .send()
    .await;
    t.destroy_user(&name).await;

    assert_eq!(created.status, StatusCode::OK, "{:?}", created.body);
    assert!(
        created
            .header("content-type")
            .is_some_and(|ct| ct.starts_with("text/xml")),
        "{:?}",
        created.header("content-type")
    );
    let text = std::str::from_utf8(&created.body).unwrap();
    let doc = roxmltree::Document::parse(text).unwrap();
    let root = doc.root_element();
    assert_eq!(root.tag_name().name(), "CreateUserResponse");
    assert_eq!(root.tag_name().namespace(), Some(IAM_NS));
    let user = child(child(root, "CreateUserResult"), "User");
    assert_eq!(child(user, "UserName").text(), Some(name.as_str()));
    let request_id = child(child(root, "ResponseMetadata"), "RequestId").text();
    assert!(request_id.is_some_and(|id| !id.is_empty()), "{text}");

    assert_eq!(fetched.status, StatusCode::OK, "{:?}", fetched.body);

    assert_eq!(unknown.status, StatusCode::NOT_FOUND, "{:?}", unknown.body);
    let text = std::str::from_utf8(&unknown.body).unwrap();
    let doc = roxmltree::Document::parse(text).unwrap();
    let root = doc.root_element();
    assert_eq!(root.tag_name().name(), "ErrorResponse");
    let error = child(root, "Error");
    assert_eq!(child(error, "Type").text(), Some("Sender"));
    assert_eq!(child(error, "Code").text(), Some("NoSuchEntity"));
    assert!(
        child(error, "Message")
            .text()
            .is_some_and(|m| !m.is_empty())
    );
    assert!(
        child(root, "RequestId")
            .text()
            .is_some_and(|id| !id.is_empty())
    );
}

#[tokio::test]
async fn iam_request_with_tampered_body_is_rejected() {
    let t = case("iam_request_with_tampered_body_is_rejected").await;
    let raw = t.raw_iam();
    let (signed_name, sent_name) = (random_user_name(), random_user_name());
    t.track_user(&signed_name);
    t.track_user(&sent_name);
    let form = |name: &str| {
        form_body(&bounded(
            &t,
            &[
                ("Action", "CreateUser"),
                ("Version", VERSION),
                ("UserName", name),
            ],
        ))
    };
    let signed_hash = sha256_hex(form(&signed_name).as_bytes());
    let sent_pairs = bounded(
        &t,
        &[
            ("Action", "CreateUser"),
            ("Version", VERSION),
            ("UserName", sent_name.as_str()),
        ],
    );
    let tampered = call(&raw, &sent_pairs)
        .payload_hash(&signed_hash)
        .expect_signature_mismatch()
        .send()
        .await;
    let claimed = call(&raw, &sent_pairs)
        .header("x-amz-content-sha256", &signed_hash)
        .payload_hash(&signed_hash)
        .expect_signature_mismatch()
        .send()
        .await;
    let wrong_secret = call(&raw, &sent_pairs)
        .sign_with(&t.access_key, "not-the-secret")
        .expect_signature_mismatch()
        .send()
        .await;
    let unknown_key = call(&raw, &sent_pairs)
        .sign_with("AKIAMUCKETUNKNOWNKEY1", &t.secret_key)
        .send()
        .await;
    let get_user = |name: &str| {
        let name = name.to_owned();
        let t = &t;
        async move {
            let first = t.iam.get_user().user_name(&name).send().await;
            match &first {
                Err(e)
                    if t.is_aws
                        && e.as_service_error().and_then(|s| s.code())
                            == Some("SignatureDoesNotMatch") =>
                {
                    eprintln!(
                        "AWS-FLAKE: GetUser {name}: SignatureDoesNotMatch {:?} (RequestId {:?}); retrying once",
                        e.message(),
                        e.as_service_error().and_then(RequestId::request_id),
                    );
                    t.iam.get_user().user_name(&name).send().await
                }
                _ => first,
            }
        }
    };
    let signed_user = get_user(&signed_name).await;
    let sent_user = get_user(&sent_name).await;
    t.destroy_user(&signed_name).await;
    t.destroy_user(&sent_name).await;

    for (resp, what) in [(&tampered, "tampered body"), (&claimed, "claimed hash")] {
        assert_eq!(
            resp.status,
            StatusCode::FORBIDDEN,
            "{what}: {:?}",
            resp.body
        );
        assert_eq!(
            query_code(resp).as_deref(),
            Some("SignatureDoesNotMatch"),
            "{what}"
        );
    }
    assert_eq!(wrong_secret.status, StatusCode::FORBIDDEN);
    assert_eq!(
        query_code(&wrong_secret).as_deref(),
        Some("SignatureDoesNotMatch")
    );
    assert_eq!(unknown_key.status, StatusCode::FORBIDDEN);
    assert_eq!(
        query_code(&unknown_key).as_deref(),
        Some("InvalidClientTokenId")
    );
    for user in [signed_user, sent_user] {
        assert_eq!(
            sdk_error(&user.expect_err("no user was created"))
                .0
                .as_deref(),
            Some("NoSuchEntity")
        );
    }
}

#[tokio::test]
async fn iam_validation() {
    let t = case("iam_validation").await;
    let raw = t.raw_iam();
    let mut results = Vec::new();
    for name in ["a".repeat(65), "a b".to_owned(), String::new()] {
        results.push((
            format!("UserName {name:?}"),
            create_user_raw(&t, &raw, &name).await,
        ));
    }
    for (field, value) in [
        ("PolicyName", "a".repeat(129)),
        ("PolicyName", "a b".to_owned()),
    ] {
        let resp = call(
            &raw,
            &[
                ("Action", "GetUserPolicy"),
                ("Version", VERSION),
                ("UserName", &random_user_name()),
                (field, &value),
            ],
        )
        .send()
        .await;
        results.push((format!("{field} {value:?}"), resp));
    }
    for id in ["AKIA", "AKIA-NOT-A-KEY-ID-123"] {
        let resp = call(
            &raw,
            &[
                ("Action", "DeleteAccessKey"),
                ("Version", VERSION),
                ("UserName", &random_user_name()),
                ("AccessKeyId", id),
            ],
        )
        .send()
        .await;
        results.push((format!("AccessKeyId {id:?}"), resp));
    }
    for max_items in ["0", "1001"] {
        let resp = call(
            &raw,
            &[
                ("Action", "ListUsers"),
                ("Version", VERSION),
                ("MaxItems", max_items),
            ],
        )
        .send()
        .await;
        results.push((format!("MaxItems {max_items}"), resp));
    }
    for (what, resp) in results {
        assert_eq!(
            resp.status,
            StatusCode::BAD_REQUEST,
            "{what}: {:?}",
            resp.body
        );
        assert_eq!(
            query_code(&resp).as_deref(),
            Some("ValidationError"),
            "{what}"
        );
    }
}

// source: observed on AWS 2026-11-30 run 3 (403 SignatureDoesNotMatch: raw ListUsers with the Marker of a truncated page)
#[tokio::test]
async fn list_users_pagination() {
    let t = case("list_users_pagination").await;
    let names = [
        t.create_user().await,
        t.create_user().await,
        t.create_user().await,
    ];
    let raw = t.raw_iam();
    let mut seen = Vec::new();
    let mut pages = Vec::new();
    let mut marker: Option<String> = None;
    loop {
        let mut params = vec![
            ("Action", "ListUsers"),
            ("Version", VERSION),
            ("MaxItems", "1"),
        ];
        if let Some(marker) = &marker {
            params.push(("Marker", marker));
        }
        let resp = call(&raw, &params).send().await;
        assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
        let text = std::str::from_utf8(&resp.body).unwrap().to_owned();
        let doc = roxmltree::Document::parse(&text).unwrap();
        let result = doc
            .descendants()
            .find(|n| n.tag_name().name() == "ListUsersResult")
            .expect("ListUsersResult");
        let members: Vec<String> = result
            .descendants()
            .filter(|n| n.tag_name().name() == "member")
            .filter_map(|m| {
                m.children()
                    .find(|n| n.tag_name().name() == "UserName")
                    .and_then(|n| n.text())
                    .map(str::to_owned)
            })
            .collect();
        let field = |name: &str| {
            result
                .children()
                .find(|n| n.tag_name().name() == name)
                .and_then(|n| n.text())
                .map(str::to_owned)
        };
        pages.push(members.len());
        seen.extend(members);
        if field("IsTruncated").as_deref() != Some("true") {
            break;
        }
        marker = field("Marker");
        assert!(marker.is_some(), "truncated page without a Marker: {text}");
    }
    for name in &names {
        t.destroy_user(name).await;
    }

    assert!(pages.iter().all(|&n| n <= 1), "{pages:?}");
    for name in &names {
        assert_eq!(seen.iter().filter(|n| *n == name).count(), 1, "{name}");
    }
}

// Mucket only: deviation iam-sts-subset.
#[tokio::test]
async fn iam_subset_current_behavior() {
    let t = case("iam_subset_current_behavior").await;
    if t.is_aws {
        return;
    }
    let raw = t.raw_iam();
    let name = random_user_name();
    t.track_user(&name);
    let group = call(
        &raw,
        &[
            ("Action", "CreateGroup"),
            ("Version", VERSION),
            ("GroupName", "g"),
        ],
    )
    .send()
    .await;
    let update_key = call(
        &raw,
        &[
            ("Action", "UpdateAccessKey"),
            ("Version", VERSION),
            ("UserName", &name),
            ("AccessKeyId", "AKIAIOSFODNN7EXAMPLE"),
            ("Status", "Inactive"),
        ],
    )
    .send()
    .await;
    let with_path = call(
        &raw,
        &[
            ("Action", "CreateUser"),
            ("Version", VERSION),
            ("UserName", &name),
            ("Path", "/dept/"),
        ],
    )
    .send()
    .await;
    let with_tags = call(
        &raw,
        &[
            ("Action", "CreateUser"),
            ("Version", VERSION),
            ("UserName", &name),
            ("Tags.member.1.Key", "k"),
            ("Tags.member.1.Value", "v"),
        ],
    )
    .send()
    .await;
    let get_self = call(&raw, &[("Action", "GetUser"), ("Version", VERSION)])
        .send()
        .await;
    let own_key = call(&raw, &[("Action", "CreateAccessKey"), ("Version", VERSION)])
        .send()
        .await;
    let unsigned = call(
        &raw,
        &[
            ("Action", "CreateUser"),
            ("Version", VERSION),
            ("UserName", &name),
        ],
    )
    .unsigned()
    .send()
    .await;
    let role = random_role_name();
    t.track_role(&role);
    let trust = trust_document(&trust_root(&t));
    let role_with = |extra: (&'static str, &'static str)| {
        call(
            &raw,
            &[
                ("Action", "CreateRole"),
                ("Version", VERSION),
                ("RoleName", &role),
                ("AssumeRolePolicyDocument", &trust),
                extra,
            ],
        )
        .send()
    };
    let role_with_path = role_with(("Path", "/dept/")).await;
    let role_with_tags = role_with(("Tags.member.1.Key", "k")).await;
    let role_with_boundary = role_with((
        "PermissionsBoundary",
        "arn:aws:iam::aws:policy/ReadOnlyAccess",
    ))
    .await;
    let roles_under_path = call(
        &raw,
        &[
            ("Action", "ListRoles"),
            ("Version", VERSION),
            ("PathPrefix", "/dept/"),
        ],
    )
    .send()
    .await;
    let made_role = t.iam.get_role().role_name(&role).send().await;
    let user = t.iam.get_user().user_name(&name).send().await;
    t.destroy_user(&name).await;
    t.destroy_role(&role).await;

    for (resp, what) in [
        (&group, "CreateGroup"),
        (&update_key, "UpdateAccessKey"),
        (&with_path, "Path"),
        (&with_tags, "Tags"),
        (&role_with_path, "CreateRole Path"),
        (&role_with_tags, "CreateRole Tags"),
        (&role_with_boundary, "CreateRole PermissionsBoundary"),
        (&roles_under_path, "ListRoles PathPrefix"),
    ] {
        assert_eq!(
            resp.status,
            StatusCode::NOT_IMPLEMENTED,
            "{what}: {:?}",
            resp.body
        );
        assert_eq!(
            query_code(resp).as_deref(),
            Some("NotImplemented"),
            "{what}"
        );
    }
    for (resp, what) in [(&get_self, "GetUser"), (&own_key, "CreateAccessKey")] {
        assert_eq!(
            resp.status,
            StatusCode::BAD_REQUEST,
            "{what} without UserName: {:?}",
            resp.body
        );
        assert_eq!(
            query_code(resp).as_deref(),
            Some("ValidationError"),
            "{what}"
        );
    }
    assert_eq!(
        (unsigned.status, unsigned.error_code().as_deref()),
        (StatusCode::NOT_IMPLEMENTED, Some("NotImplemented")),
        "an unsigned form POST to / is an unknown S3 operation: {:?}",
        unsigned.body
    );
    assert_eq!(unsigned.query_error(), None);
    assert_eq!(
        sdk_error(&user.expect_err("no user was created"))
            .0
            .as_deref(),
        Some("NoSuchEntity")
    );
    assert_eq!(
        sdk_error(&made_role.expect_err("no role was created"))
            .0
            .as_deref(),
        Some("NoSuchEntity")
    );
}

fn error_of<T, E: ProvideErrorMetadata>(
    r: Result<T, SdkError<E, aws_sdk_iam::config::http::HttpResponse>>,
    what: &str,
) -> (Option<String>, Option<u16>) {
    match r {
        Ok(_) => panic!("{what} succeeded"),
        Err(e) => sdk_error(&e),
    }
}

/// Code and status of a failed call; `None` when it succeeded.
fn failure_of<T, E: ProvideErrorMetadata>(
    r: &Result<T, SdkError<E, aws_sdk_iam::config::http::HttpResponse>>,
) -> Option<(Option<String>, Option<u16>)> {
    r.as_ref().err().map(sdk_error)
}

fn s3_object_policy(action: &str, resource: &str) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"{action}","Resource":"{resource}"}}]}}"#
    )
}

/// The `PolicyDocument` of GetUserPolicy, percent-decoded (RFC 3986) and parsed.
fn decoded_document(document: &str) -> serde_json::Value {
    let text = percent_encoding::percent_decode_str(document)
        .decode_utf8()
        .expect("percent-decoded document is UTF-8");
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{text}: {e}"))
}

fn statement_field<'a>(doc: &'a serde_json::Value, field: &str) -> &'a serde_json::Value {
    let statement = &doc["Statement"];
    let statement = statement.as_array().map_or(statement, |s| &s[0]);
    &statement[field]
}

/// A JSON string, or the only element of a JSON array.
fn single(value: &serde_json::Value) -> &str {
    value
        .as_str()
        .or_else(|| value.as_array().and_then(|a| a[0].as_str()))
        .unwrap_or_else(|| panic!("{value}"))
}

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateAccessKey.html
// source: observed on AWS 2026-11-30 run 2 (200: ListAccessKeysResult without a top-level UserName)
// unverified: the member fields and the rows after the top-level UserName
#[tokio::test]
async fn access_key_lifecycle() {
    let t = case("access_key_lifecycle").await;
    let name = t.create_user().await;
    let raw = t.raw_iam();
    let first = t.iam.create_access_key().user_name(&name).send().await;
    let listed_raw = call(
        &raw,
        &[
            ("Action", "ListAccessKeys"),
            ("Version", VERSION),
            ("UserName", &name),
        ],
    )
    .send()
    .await;
    let second = t.iam.create_access_key().user_name(&name).send().await;
    let third = t.iam.create_access_key().user_name(&name).send().await;
    let first_id = first
        .as_ref()
        .ok()
        .and_then(|k| k.access_key())
        .map(|k| k.access_key_id().to_owned())
        .unwrap_or_default();
    let deleted = t
        .iam
        .delete_access_key()
        .user_name(&name)
        .access_key_id(&first_id)
        .send()
        .await;
    let after = t.iam.list_access_keys().user_name(&name).send().await;
    let unknown_key = t
        .iam
        .delete_access_key()
        .user_name(&name)
        .access_key_id("AKIAIOSFODNN7EXAMPLE")
        .send()
        .await;
    let unknown_user = t
        .iam
        .create_access_key()
        .user_name(random_user_name())
        .send()
        .await;
    let unknown_user_list = t
        .iam
        .list_access_keys()
        .user_name(random_user_name())
        .send()
        .await;
    t.destroy_user(&name).await;

    let first = first.expect("CreateAccessKey");
    let key = first.access_key().expect("CreateAccessKey returns the key");
    assert_eq!(key.user_name(), name);
    assert!(key.access_key_id().starts_with("AKIA"), "{key:?}");
    assert_eq!(key.access_key_id().len(), 20, "{key:?}");
    assert_eq!(key.secret_access_key().len(), 40);
    assert_eq!(key.status().as_str(), "Active");
    assert!(key.create_date().is_some());

    assert_eq!(listed_raw.status, StatusCode::OK, "{:?}", listed_raw.body);
    let text = std::str::from_utf8(&listed_raw.body).unwrap();
    assert!(!text.contains(key.secret_access_key()), "{text}");
    assert!(!text.contains("SecretAccessKey"), "{text}");
    let doc = roxmltree::Document::parse(text).unwrap();
    let result = child(doc.root_element(), "ListAccessKeysResult");
    assert!(
        result.children().all(|n| n.tag_name().name() != "UserName"),
        "{text}"
    );
    let member = child(child(result, "AccessKeyMetadata"), "member");
    assert_eq!(
        child(member, "AccessKeyId").text(),
        Some(key.access_key_id())
    );
    assert_eq!(child(member, "Status").text(), Some("Active"));
    assert_eq!(child(result, "IsTruncated").text(), Some("false"));

    second.expect("second CreateAccessKey");
    assert_eq!(
        error_of(third, "third CreateAccessKey"),
        (Some("LimitExceeded".to_owned()), Some(409))
    );
    deleted.expect("DeleteAccessKey");
    let after = after.expect("ListAccessKeys after delete");
    let ids: Vec<&str> = after
        .access_key_metadata()
        .iter()
        .filter_map(|k| k.access_key_id())
        .collect();
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert!(!ids.contains(&key.access_key_id()), "{ids:?}");
    for (what, r) in [
        (
            "unknown key",
            error_of(unknown_key, "DeleteAccessKey of an unknown id"),
        ),
        (
            "unknown user",
            error_of(unknown_user, "CreateAccessKey for an unknown user"),
        ),
        (
            "unknown user list",
            error_of(unknown_user_list, "ListAccessKeys for an unknown user"),
        ),
    ] {
        assert_eq!(r, (Some("NoSuchEntity".to_owned()), Some(404)), "{what}");
    }
}

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_GetUserPolicy.html
#[tokio::test]
async fn user_policy_lifecycle() {
    let t = case("user_policy_lifecycle").await;
    let name = t.create_user().await;
    let put = |action: &'static str| {
        t.iam
            .put_user_policy()
            .user_name(&name)
            .policy_name("p1")
            .policy_document(s3_object_policy(action, "arn:aws:s3:::x/*"))
            .send()
    };
    let get = || {
        t.iam
            .get_user_policy()
            .user_name(&name)
            .policy_name("p1")
            .send()
    };
    let first = put("s3:GetObject").await;
    let fetched = get().await;
    let listed = t.iam.list_user_policies().user_name(&name).send().await;
    let replaced = put("s3:PutObject").await;
    let fetched_again = get().await;
    let listed_again = t.iam.list_user_policies().user_name(&name).send().await;
    let deleted = t
        .iam
        .delete_user_policy()
        .user_name(&name)
        .policy_name("p1")
        .send()
        .await;
    let gone = get().await;
    let deleted_again = t
        .iam
        .delete_user_policy()
        .user_name(&name)
        .policy_name("p1")
        .send()
        .await;
    // Skipped under the runbook's boundary-conditioned PutUserPolicy grant: a missing user has no
    // permissions boundary, so IAM answers 403 AccessDenied before it checks that the user exists.
    let unknown_user = if t.iam_boundary.is_some() {
        None
    } else {
        Some(
            t.iam
                .put_user_policy()
                .user_name(random_user_name())
                .policy_name("p1")
                .policy_document(s3_object_policy("s3:GetObject", "arn:aws:s3:::x/*"))
                .send()
                .await,
        )
    };
    t.destroy_user(&name).await;

    first.expect("PutUserPolicy");
    let fetched = fetched.expect("GetUserPolicy");
    assert_eq!(fetched.user_name(), name);
    assert_eq!(fetched.policy_name(), "p1");
    let doc = decoded_document(fetched.policy_document());
    assert_eq!(single(statement_field(&doc, "Action")), "s3:GetObject");
    assert_eq!(
        single(statement_field(&doc, "Resource")),
        "arn:aws:s3:::x/*"
    );
    assert_eq!(single(statement_field(&doc, "Effect")), "Allow");
    assert_eq!(listed.expect("ListUserPolicies").policy_names(), ["p1"]);
    replaced.expect("second PutUserPolicy");
    let doc = decoded_document(fetched_again.expect("GetUserPolicy").policy_document());
    assert_eq!(single(statement_field(&doc, "Action")), "s3:PutObject");
    assert_eq!(
        listed_again.expect("ListUserPolicies").policy_names(),
        ["p1"]
    );
    deleted.expect("DeleteUserPolicy");
    let mut rows = vec![
        (
            "get after delete",
            error_of(gone, "GetUserPolicy after delete"),
        ),
        (
            "delete again",
            error_of(deleted_again, "second DeleteUserPolicy"),
        ),
    ];
    if let Some(unknown_user) = unknown_user {
        rows.push((
            "unknown user",
            error_of(unknown_user, "PutUserPolicy for an unknown user"),
        ));
    }
    for (what, r) in rows {
        assert_eq!(r, (Some("NoSuchEntity".to_owned()), Some(404)), "{what}");
    }
}

// unverified: PolicyDocument of GetUserPolicy is RFC 3986 percent-encoded on the wire (research 34)
#[tokio::test]
async fn user_policy_document_is_url_encoded() {
    let t = case("user_policy_document_is_url_encoded").await;
    let name = t.create_user().await;
    let put = t
        .iam
        .put_user_policy()
        .user_name(&name)
        .policy_name("p")
        .policy_document(s3_object_policy("s3:GetObject", "arn:aws:s3:::x/a b*"))
        .send()
        .await;
    let resp = call(
        &t.raw_iam(),
        &[
            ("Action", "GetUserPolicy"),
            ("Version", VERSION),
            ("UserName", &name),
            ("PolicyName", "p"),
        ],
    )
    .send()
    .await;
    t.destroy_user(&name).await;

    put.expect("PutUserPolicy");
    assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
    let text = std::str::from_utf8(&resp.body).unwrap();
    let doc = roxmltree::Document::parse(text).unwrap();
    let result = child(doc.root_element(), "GetUserPolicyResult");
    let document = child(result, "PolicyDocument").text().unwrap_or_default();
    assert!(document.starts_with("%7B"), "{document}");
    assert!(!document.contains(['{', '"', ' ', ':']), "{document}");
    let decoded = decoded_document(document);
    assert_eq!(
        single(statement_field(&decoded, "Resource")),
        "arn:aws:s3:::x/a b*"
    );
}

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_PutUserPolicy.html
#[tokio::test]
async fn put_user_policy_rejects_malformed() {
    let t = case("put_user_policy_rejects_malformed").await;
    let name = t.create_user().await;
    let documents = [
        ("not json", "not json".to_owned()),
        (
            "Principal",
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]}"#.to_owned(),
        ),
        ("no Statement", r#"{"Version":"2012-10-17"}"#.to_owned()),
        (
            "Effect Permit",
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Permit","Action":"s3:GetObject","Resource":"*"}]}"#.to_owned(),
        ),
    ];
    let mut results = Vec::new();
    for (what, document) in documents {
        let r = t
            .iam
            .put_user_policy()
            .user_name(&name)
            .policy_name("p")
            .policy_document(document)
            .send()
            .await;
        results.push((what, r));
    }
    let listed = t.iam.list_user_policies().user_name(&name).send().await;
    t.destroy_user(&name).await;

    for (what, r) in results {
        assert_eq!(
            error_of(r, what),
            (Some("MalformedPolicyDocument".to_owned()), Some(400)),
            "{what}"
        );
    }
    assert!(listed.expect("ListUserPolicies").policy_names().is_empty());
}

// unverified: Mucket rejects these documents at write; AWS accepts them
#[tokio::test]
async fn put_user_policy_rejects_unsupported() {
    let t = case("put_user_policy_rejects_unsupported").await;
    if t.is_aws {
        return;
    }
    let name = t.create_user().await;
    let statement = |extra: &str, resource: &str| {
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"s3:GetObject","Resource":"{resource}"{extra}}}]}}"#
        )
    };
    let documents = [
        (
            "ForAllValues",
            statement(
                r#","Condition":{"ForAllValues:StringEquals":{"aws:TagKeys":["a"]}}"#,
                "*",
            ),
        ),
        (
            "aws:RequestedRegion",
            statement(
                r#","Condition":{"StringEquals":{"aws:RequestedRegion":"us-east-1"}}"#,
                "*",
            ),
        ),
        (
            "${aws:userid}",
            statement("", "arn:aws:s3:::x/${aws:userid}/*"),
        ),
    ];
    let mut results = Vec::new();
    for (what, document) in documents {
        let r = t
            .iam
            .put_user_policy()
            .user_name(&name)
            .policy_name("p")
            .policy_document(document)
            .send()
            .await;
        results.push((what, r));
    }
    t.destroy_user(&name).await;

    for (what, r) in results {
        assert_eq!(
            error_of(r, what),
            (Some("MalformedPolicyDocument".to_owned()), Some(400)),
            "{what}"
        );
    }
}

/// A compact policy of exactly `len` characters (at least its length with an empty `Sid`), its
/// statement an object, not an array.
fn exact_policy(len: usize) -> String {
    let with = |sid: &str| {
        format!(
            r#"{{"Version":"2012-10-17","Statement":{{"Sid":"{sid}","Effect":"Allow","Action":"s3:GetObject","Resource":"*"}}}}"#
        )
    };
    let base = with("").len();
    with(&"A".repeat(len.saturating_sub(base)))
}

/// A policy whose `Resource` lists `n` distinct ARNs of 23 characters.
fn sized_policy(n: usize) -> String {
    let resources: Vec<String> = (0..n)
        .map(|i| format!(r#""arn:aws:s3:::bkt/{i:05}/*""#))
        .collect();
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":"s3:GetObject","Resource":[{}]}}]}}"#,
        resources.join(",")
    )
}

// unverified: 2,048 characters for all of a user's inline policies together (research 33, mem); whitespace is not counted
#[tokio::test]
async fn user_policy_size_limit() {
    let t = case("user_policy_size_limit").await;
    let name = t.create_user().await;
    let put = |policy: &'static str, document: String| {
        t.iam
            .put_user_policy()
            .user_name(&name)
            .policy_name(policy)
            .policy_document(document)
            .send()
    };
    let small = exact_policy(0).len();
    let pretty = exact_policy(2048).replace(",\"", ",\n    \"");
    assert!(pretty.len() > 2048);
    let too_big = put("big", exact_policy(2049)).await;
    let full = put("a", pretty).await;
    let beyond = put("b", exact_policy(small)).await;
    let shrunk = put("a", exact_policy(2048 - small)).await;
    let fits = put("b", exact_policy(small)).await;
    let regrown = put("a", exact_policy(2048 - small + 1)).await;
    let listed = t.iam.list_user_policies().user_name(&name).send().await;
    t.destroy_user(&name).await;

    for (what, r) in [
        (
            "one policy of 2,049",
            error_of(too_big, "one policy of 2,049"),
        ),
        (
            "a second policy beyond 2,048 in all",
            error_of(beyond, "beyond"),
        ),
        (
            "a replacement beyond 2,048 in all",
            error_of(regrown, "regrown"),
        ),
    ] {
        assert_eq!(r, (Some("LimitExceeded".to_owned()), Some(409)), "{what}");
    }
    full.expect("2,048 characters without whitespace, more with it");
    shrunk.expect("replacing the first policy by a smaller one");
    fits.expect("the second policy once the first shrank");
    assert_eq!(listed.expect("ListUserPolicies").policy_names(), ["a", "b"]);
}

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_DeleteUser.html
#[tokio::test]
async fn delete_user_with_keys_or_policies_conflicts() {
    let t = case("delete_user_with_keys_or_policies_conflicts").await;
    let user = t.fresh_user().await;
    let with_key = t.iam.delete_user().user_name(&user.name).send().await;
    let removed_key = t
        .iam
        .delete_access_key()
        .user_name(&user.name)
        .access_key_id(&user.creds.access_key)
        .send()
        .await;
    let added_policy = t
        .iam
        .put_user_policy()
        .user_name(&user.name)
        .policy_name("p")
        .policy_document(s3_object_policy("s3:GetObject", "*"))
        .send()
        .await;
    let with_policy = t.iam.delete_user().user_name(&user.name).send().await;
    let removed_policy = t
        .iam
        .delete_user_policy()
        .user_name(&user.name)
        .policy_name("p")
        .send()
        .await;
    let deleted = t.iam.delete_user().user_name(&user.name).send().await;
    t.destroy_user(&user.name).await;

    assert_eq!(
        error_of(with_key, "DeleteUser with a key"),
        (Some("DeleteConflict".to_owned()), Some(409))
    );
    removed_key.expect("DeleteAccessKey");
    added_policy.expect("PutUserPolicy");
    assert_eq!(
        error_of(with_policy, "DeleteUser with a policy"),
        (Some("DeleteConflict".to_owned()), Some(409))
    );
    removed_policy.expect("DeleteUserPolicy");
    deleted.expect("DeleteUser");
}

// unverified: DeleteAccessKey naming another user's key id answers 404 NoSuchEntity and deletes nothing
#[tokio::test]
async fn delete_access_key_of_another_user() {
    let t = case("delete_access_key_of_another_user").await;
    let owner = t.fresh_user().await;
    let other = t.fresh_user().await;
    let raw = t.raw_as(&owner.creds);
    let list_buckets = || async {
        let resp = raw.request(Method::GET, "/").send().await;
        if resp.error_code().as_deref() == Some("AccessDenied") {
            Ok(resp)
        } else {
            Err(resp)
        }
    };
    let before = t.settle(list_buckets).await;
    let deleted = t
        .iam
        .delete_access_key()
        .user_name(&other.name)
        .access_key_id(&owner.creds.access_key)
        .send()
        .await;
    let after = raw.request(Method::GET, "/").send().await;
    let keys = t.iam.list_access_keys().user_name(&owner.name).send().await;
    t.destroy_user(&owner.name).await;
    t.destroy_user(&other.name).await;

    assert_eq!(
        failure_of(&deleted),
        Some((Some("NoSuchEntity".to_owned()), Some(404)))
    );
    for (what, resp) in [
        ("before", before.as_ref().unwrap_or_else(|r| r)),
        ("after", &after),
    ] {
        assert_eq!(
            resp.error_code().as_deref(),
            Some("AccessDenied"),
            "{what}: the key works and its user has no policy: {:?}",
            resp.body
        );
    }
    let keys = keys.expect("ListAccessKeys");
    let ids: Vec<&str> = keys
        .access_key_metadata()
        .iter()
        .filter_map(|k| k.access_key_id())
        .collect();
    assert_eq!(ids, [owner.creds.access_key.as_str()]);
}

// unverified: AccessDenied 403 for a user without IAM permissions
#[tokio::test]
async fn iam_is_root_only() {
    let t = case("iam_is_root_only").await;
    let user = t.fresh_user().await;
    let iam = t.iam_as(&user.creds);
    let other = random_user_name();
    t.track_user(&other);
    let list = t
        .settle(|| async {
            let failure = failure_of(&iam.list_users().send().await);
            match &failure {
                Some((Some(code), _)) if code == "AccessDenied" => Ok(failure),
                _ => Err(failure),
            }
        })
        .await;
    let list = match list {
        Ok(f) | Err(f) => f,
    };
    let create = failure_of(
        &iam.create_user()
            .user_name(&other)
            .set_permissions_boundary(t.iam_boundary.clone())
            .send()
            .await,
    );
    let own_key = failure_of(&iam.create_access_key().user_name(&user.name).send().await);
    let raw = t
        .raw_iam()
        .request(Method::POST, "/")
        .form(&[("Action", "ListUsers"), ("Version", VERSION)])
        .sign_with(&user.creds.access_key, &user.creds.secret_key)
        .send()
        .await;
    let created = t.iam.get_user().user_name(&other).send().await;
    let keys = t.iam.list_access_keys().user_name(&user.name).send().await;
    t.destroy_user(&user.name).await;
    t.destroy_user(&other).await;

    let expected = Some((Some("AccessDenied".to_owned()), Some(403)));
    assert_eq!(list, expected, "ListUsers");
    assert_eq!(create, expected, "CreateUser");
    assert_eq!(own_key, expected, "CreateAccessKey");
    assert_eq!(raw.status, StatusCode::FORBIDDEN, "{:?}", raw.body);
    let (code, message) = raw.query_error().expect("query error envelope");
    assert_eq!(code, "AccessDenied");
    assert!(message.contains(&user.name), "{message}");
    assert_eq!(
        error_of(created, "GetUser of the user a user tried to create")
            .0
            .as_deref(),
        Some("NoSuchEntity")
    );
    assert_eq!(keys.expect("ListAccessKeys").access_key_metadata().len(), 1);
}

fn trust_root(t: &Target) -> String {
    format!(
        r#"{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:root"}},"Action":"sts:AssumeRole"}}"#,
        t.account_id
    )
}

fn trust_document(statements: &str) -> String {
    format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#)
}

fn sdk_message<T, E: ProvideErrorMetadata>(
    r: &Result<T, SdkError<E, aws_sdk_iam::config::http::HttpResponse>>,
) -> String {
    r.as_ref()
        .err()
        .and_then(|e| e.as_service_error())
        .and_then(ProvideErrorMetadata::message)
        .unwrap_or_default()
        .to_owned()
}

/// Every role of the account, page by page.
async fn all_roles(iam: &aws_sdk_iam::Client) -> Result<Vec<Role>, String> {
    let mut roles = Vec::new();
    let mut marker: Option<String> = None;
    loop {
        let page = iam
            .list_roles()
            .set_marker(marker.take())
            .send()
            .await
            .map_err(|e| format!("{e:?}"))?;
        roles.extend_from_slice(page.roles());
        if !page.is_truncated() {
            return Ok(roles);
        }
        marker = Some(
            page.marker()
                .ok_or("truncated without a marker")?
                .to_owned(),
        );
    }
}

/// A role description that needs XML escaping.
const DESCRIPTION: &str = r#"a<b>&"c""#;

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateRole.html
// source: observed on AWS 2026-11-30 run 2 (200: CreateRole's Role has no MaxSessionDuration)
// source: observed on AWS 2026-11-30 run 3 (200: CreateRole's Role has no Description)
// unverified: the rows after CreateRole's Description (GetRole reads the Description back)
#[tokio::test]
async fn role_lifecycle() {
    let t = case("role_lifecycle").await;
    let name = random_role_name();
    t.track_role(&name);
    let document = trust_document(&trust_root(&t));
    let created = t
        .iam
        .create_role()
        .role_name(&name)
        .assume_role_policy_document(&document)
        .description(DESCRIPTION)
        .max_session_duration(7200)
        .set_permissions_boundary(t.iam_boundary.clone())
        .send()
        .await;
    let (iam, role) = (&t.iam, name.as_str());
    let fetched = t
        .settle(|| async move { iam.get_role().role_name(role).send().await })
        .await;
    let raw = t.raw_iam();
    let fetched_raw = call(
        &raw,
        &[
            ("Action", "GetRole"),
            ("Version", VERSION),
            ("RoleName", role),
        ],
    )
    .send()
    .await;
    let listed = t
        .settle(|| async move {
            let roles = all_roles(iam).await?;
            match roles.into_iter().find(|r| r.role_name() == role) {
                Some(found) => Ok(found),
                None => Err(format!("{role} not listed")),
            }
        })
        .await;
    let again = call(
        &raw,
        &bounded(
            &t,
            &[
                ("Action", "CreateRole"),
                ("Version", VERSION),
                ("RoleName", role),
                ("AssumeRolePolicyDocument", &document),
            ],
        ),
    )
    .send()
    .await;
    let deleted = t.iam.delete_role().role_name(role).send().await;
    let gone = t
        .settle(|| async move {
            match iam.get_role().role_name(role).send().await {
                Ok(still) => Err(still),
                Err(e) => Ok(sdk_error(&e)),
            }
        })
        .await;
    t.destroy_role(&name).await;

    let created = created.expect("CreateRole");
    let made = created.role().expect("CreateRole returns the role");
    assert_eq!(made.role_name(), name);
    assert_eq!(made.path(), "/");
    assert_eq!(made.arn(), t.role_arn(&name));
    assert!(made.role_id().starts_with("AROA"), "{made:?}");
    assert_eq!(made.max_session_duration(), None);
    assert_eq!(made.description(), None);
    let trust = decoded_document(made.assume_role_policy_document().expect("trust policy"));
    assert_eq!(single(statement_field(&trust, "Action")), "sts:AssumeRole");
    assert_eq!(
        single(&statement_field(&trust, "Principal")["AWS"]),
        format!("arn:aws:iam::{}:root", t.account_id)
    );

    let fetched = fetched.expect("GetRole");
    let got = fetched.role().expect("GetRole returns the role");
    assert_eq!(
        (
            got.role_name(),
            got.role_id(),
            got.arn(),
            got.path(),
            got.create_date(),
        ),
        (
            made.role_name(),
            made.role_id(),
            made.arn(),
            made.path(),
            made.create_date(),
        )
    );
    assert_eq!(got.description(), Some(DESCRIPTION));
    assert_eq!(got.max_session_duration(), Some(7200));
    assert_eq!(
        decoded_document(got.assume_role_policy_document().expect("trust policy")),
        trust
    );

    assert_eq!(fetched_raw.status, StatusCode::OK, "{:?}", fetched_raw.body);
    let text = std::str::from_utf8(&fetched_raw.body).unwrap();
    let doc = roxmltree::Document::parse(text).unwrap();
    let wire = child(child(doc.root_element(), "GetRoleResult"), "Role");
    let encoded = child(wire, "AssumeRolePolicyDocument")
        .text()
        .unwrap_or_default();
    assert!(encoded.starts_with("%7B"), "{encoded}");
    assert!(!encoded.contains(['{', '"', ' ', ':']), "{encoded}");
    assert_eq!(child(wire, "MaxSessionDuration").text(), Some("7200"));
    assert_eq!(child(wire, "Description").text(), Some(DESCRIPTION));
    assert!(text.contains("<Description>a&lt;b&gt;&amp;"), "{text}");
    assert!(!text.contains("a<b>"), "{text}");

    let listed = listed.expect("ListRoles lists the role");
    assert_eq!(listed.role_id(), made.role_id());
    assert_eq!(listed.max_session_duration(), Some(7200));

    assert_eq!(again.status, StatusCode::CONFLICT, "{:?}", again.body);
    assert_eq!(
        again.query_error(),
        Some((
            "EntityAlreadyExists".to_owned(),
            format!("Role with name {name} already exists.")
        ))
    );
    deleted.expect("DeleteRole");
    assert_eq!(
        gone.expect("GetRole after DeleteRole fails"),
        (Some("NoSuchEntity".to_owned()), Some(404))
    );
}

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_GetRolePolicy.html
#[tokio::test]
async fn role_policy_lifecycle() {
    let t = case("role_policy_lifecycle").await;
    let name = t.fresh_role(&trust_root(&t)).await;
    let (iam, role) = (&t.iam, name.as_str());
    let put = |action: &'static str| {
        iam.put_role_policy()
            .role_name(role)
            .policy_name("p1")
            .policy_document(s3_object_policy(action, "arn:aws:s3:::x/*"))
            .send()
    };
    let get = || async move {
        iam.get_role_policy()
            .role_name(role)
            .policy_name("p1")
            .send()
            .await
    };
    let action_of = |r: &aws_sdk_iam::operation::get_role_policy::GetRolePolicyOutput| {
        single(statement_field(
            &decoded_document(r.policy_document()),
            "Action",
        ))
        .to_owned()
    };
    let raw = t.raw_iam();
    let first = put("s3:GetObject").await;
    let fetched = t.settle(get).await;
    let listed = t
        .settle(|| async move {
            let listed = iam
                .list_role_policies()
                .role_name(role)
                .send()
                .await
                .map_err(|e| format!("{e:?}"))?;
            if listed.policy_names().is_empty() {
                Err("no policy listed yet".to_owned())
            } else {
                Ok(listed)
            }
        })
        .await;
    let conflict = call(
        &raw,
        &[
            ("Action", "DeleteRole"),
            ("Version", VERSION),
            ("RoleName", role),
        ],
    )
    .send()
    .await;
    let replaced = put("s3:PutObject").await;
    let fetched_again = t
        .settle(|| async move {
            let r = get().await.map_err(|e| format!("{e:?}"))?;
            if action_of(&r) == "s3:PutObject" {
                Ok(r)
            } else {
                Err("the old document".to_owned())
            }
        })
        .await;
    let deleted = iam
        .delete_role_policy()
        .role_name(role)
        .policy_name("p1")
        .send()
        .await;
    let raw = &raw;
    let gone = t
        .settle(|| async move {
            let resp = call(
                raw,
                &[
                    ("Action", "GetRolePolicy"),
                    ("Version", VERSION),
                    ("RoleName", role),
                    ("PolicyName", "p1"),
                ],
            )
            .send()
            .await;
            if resp.status == StatusCode::NOT_FOUND {
                Ok(resp)
            } else {
                Err(resp.status)
            }
        })
        .await;
    let deleted_again = iam
        .delete_role_policy()
        .role_name(role)
        .policy_name("p1")
        .send()
        .await;
    // Skipped under the runbook's boundary-conditioned PutRolePolicy grant: a missing role has no
    // permissions boundary, so IAM answers 403 AccessDenied before it checks that the role exists.
    let unknown_role = if t.iam_boundary.is_some() {
        None
    } else {
        Some(
            iam.put_role_policy()
                .role_name(random_role_name())
                .policy_name("p1")
                .policy_document(s3_object_policy("s3:GetObject", "arn:aws:s3:::x/*"))
                .send()
                .await,
        )
    };
    let unknown_role_list = iam
        .list_role_policies()
        .role_name(random_role_name())
        .send()
        .await;
    t.destroy_role(&name).await;

    first.expect("PutRolePolicy");
    let fetched = fetched.expect("GetRolePolicy");
    assert_eq!(fetched.role_name(), name);
    assert_eq!(fetched.policy_name(), "p1");
    let doc = decoded_document(fetched.policy_document());
    assert_eq!(single(statement_field(&doc, "Action")), "s3:GetObject");
    assert_eq!(
        single(statement_field(&doc, "Resource")),
        "arn:aws:s3:::x/*"
    );
    assert_eq!(listed.expect("ListRolePolicies").policy_names(), ["p1"]);
    assert_eq!(conflict.status, StatusCode::CONFLICT, "{:?}", conflict.body);
    assert_eq!(
        conflict.query_error(),
        Some((
            "DeleteConflict".to_owned(),
            "Cannot delete entity, must delete policies first.".to_owned()
        ))
    );
    replaced.expect("second PutRolePolicy");
    fetched_again.expect("GetRolePolicy returns the new document");
    deleted.expect("DeleteRolePolicy");
    let gone = gone.expect("GetRolePolicy after delete fails");
    assert_eq!(
        gone.query_error(),
        Some((
            "NoSuchEntity".to_owned(),
            "The role policy with name p1 cannot be found.".to_owned()
        ))
    );
    let mut rows = vec![
        (
            "delete again",
            error_of(deleted_again, "second DeleteRolePolicy"),
        ),
        (
            "unknown role list",
            error_of(unknown_role_list, "ListRolePolicies for an unknown role"),
        ),
    ];
    if let Some(unknown_role) = unknown_role {
        rows.push((
            "unknown role",
            error_of(unknown_role, "PutRolePolicy for an unknown role"),
        ));
    }
    for (what, r) in rows {
        assert_eq!(r, (Some("NoSuchEntity".to_owned()), Some(404)), "{what}");
    }
}

// unverified: a trust policy that is not JSON, lacks Principal, has Resource, names a non-STS action or a missing user answers 400 MalformedPolicyDocument and creates nothing; Mucket's message for a missing principal is "Invalid principal in policy" without the ARN suffix AWS appends; trust policies are capped by the plan's 10,240-byte per-document cap, not AWS's 2,048-character trust quota
#[tokio::test]
async fn create_role_rejects_bad_trust_policy() {
    let t = case("create_role_rejects_bad_trust_policy").await;
    let root = format!("arn:aws:iam::{}:root", t.account_id);
    let statement = |principal: &str, action: &str, extra: &str| {
        trust_document(&format!(
            r#"{{"Effect":"Allow"{principal},"Action":"{action}"{extra}}}"#
        ))
    };
    let with_root = format!(r#","Principal":{{"AWS":"{root}"}}"#);
    let missing_user = format!(
        r#","Principal":{{"AWS":"{}"}}"#,
        t.user_arn("mucket-u-doesnotexist")
    );
    let documents = [
        ("not json", "not json".to_owned()),
        ("no Principal", statement("", "sts:AssumeRole", "")),
        (
            "Resource",
            statement(&with_root, "sts:AssumeRole", r#","Resource":"*""#),
        ),
        ("s3 action", statement(&with_root, "s3:GetObject", "")),
        (
            "missing user",
            statement(&missing_user, "sts:AssumeRole", ""),
        ),
    ];
    let mut results = Vec::new();
    for (what, document) in documents {
        let name = random_role_name();
        t.track_role(&name);
        let r = t
            .iam
            .create_role()
            .role_name(&name)
            .assume_role_policy_document(document)
            .set_permissions_boundary(t.iam_boundary.clone())
            .send()
            .await;
        results.push((what, name, r));
    }
    let mut created = Vec::new();
    for (_, name, _) in &results {
        let (iam, role) = (&t.iam, name.as_str());
        let absent = t
            .settle(|| async move {
                match iam.get_role().role_name(role).send().await {
                    Ok(found) => Err(found),
                    Err(e) => Ok(sdk_error(&e)),
                }
            })
            .await;
        created.push(absent.is_err());
        t.destroy_role(name).await;
    }

    for (what, _, r) in results {
        if what == "missing user" {
            let message = sdk_message(&r);
            assert!(message.contains("Invalid principal in policy"), "{message}");
        }
        assert_eq!(
            error_of(r, what),
            (Some("MalformedPolicyDocument".to_owned()), Some(400)),
            "{what}"
        );
    }
    assert_eq!(created, [false; 5]);
}

// source: https://docs.aws.amazon.com/IAM/latest/APIReference/API_CreateRole.html
// source: observed on AWS 2026-11-30 run 2 (200: CreateRole's Role has no MaxSessionDuration)
// source: observed on AWS 2026-11-30 run 3 (200: CreateRole's Role has no Description)
// unverified: the durations GetRole reads back, and the rows after CreateRole's Description
#[tokio::test]
async fn create_role_limits() {
    let t = case("create_role_limits").await;
    let document = trust_document(&trust_root(&t));
    let create = |name: String, max: Option<i32>, description: Option<String>| {
        t.iam
            .create_role()
            .role_name(name)
            .assume_role_policy_document(&document)
            .set_max_session_duration(max)
            .set_description(description)
            .set_permissions_boundary(t.iam_boundary.clone())
            .send()
    };
    let mut names = Vec::new();
    let mut refused = Vec::new();
    for (what, max) in [("3599 s", 3599), ("43201 s", 43201)] {
        let name = random_role_name();
        t.track_role(&name);
        refused.push((what, create(name.clone(), Some(max), None).await));
        names.push(name);
    }
    let long = format!("{}{}", random_role_name(), "x".repeat(44));
    let longest = format!("{}{}", random_role_name(), "x".repeat(43));
    t.track_role(&longest);
    for (what, name) in [
        ("65 characters", long),
        ("*", format!("{}*", random_role_name())),
        ("?", format!("{}?", random_role_name())),
        ("/", format!("{}/x", random_role_name())),
        (":", format!("{}:x", random_role_name())),
    ] {
        refused.push((what, create(name, None, None).await));
    }
    let name = random_role_name();
    t.track_role(&name);
    refused.push((
        "1001-character description",
        create(name.clone(), None, Some("d".repeat(1001))).await,
    ));
    names.push(name);
    let defaulted_name = random_role_name();
    t.track_role(&defaulted_name);
    let defaulted = create(defaulted_name.clone(), None, Some("d".repeat(1000))).await;
    let longest_made = create(longest.clone(), Some(43200), None).await;
    let iam = &t.iam;
    let duration = |name: &str| {
        let name = name.to_owned();
        t.settle(move || {
            let name = name.clone();
            async move {
                iam.get_role()
                    .role_name(name)
                    .send()
                    .await
                    .map(|r| r.role().and_then(|r| r.max_session_duration()))
            }
        })
    };
    let defaulted_duration = duration(&defaulted_name).await;
    let longest_duration = duration(&longest).await;
    names.extend([defaulted_name, longest.clone()]);
    for name in &names {
        t.destroy_role(name).await;
    }

    for (what, r) in refused {
        assert_eq!(
            error_of(r, what),
            (Some("ValidationError".to_owned()), Some(400)),
            "{what}"
        );
    }
    let defaulted = defaulted.expect("CreateRole without MaxSessionDuration");
    let defaulted = defaulted.role().expect("role");
    assert_eq!(defaulted.max_session_duration(), None);
    assert_eq!(defaulted.description(), None);
    assert_eq!(defaulted_duration.expect("GetRole"), Some(3600));
    assert_eq!(longest.len(), 64);
    let longest_made = longest_made.expect("CreateRole with a 64-character name");
    assert_eq!(
        longest_made.role().expect("role").max_session_duration(),
        None
    );
    assert_eq!(longest_duration.expect("GetRole"), Some(43200));
}

// Mucket only: deviation policy-reduced-language.
#[tokio::test]
async fn create_role_rejects_unsupported_trust() {
    let t = case("create_role_rejects_unsupported_trust").await;
    if t.is_aws {
        return;
    }
    let root = format!(r#"{{"AWS":"arn:aws:iam::{}:root"}}"#, t.account_id);
    let statement = |principal: &str, action: &str, extra: &str| {
        trust_document(&format!(
            r#"{{"Effect":"Allow","Principal":{principal},"Action":"{action}"{extra}}}"#
        ))
    };
    let documents = [
        (
            "Service",
            statement(r#"{"Service":"ec2.amazonaws.com"}"#, "sts:AssumeRole", ""),
        ),
        (
            "Federated",
            statement(
                r#"{"Federated":"cognito-identity.amazonaws.com"}"#,
                "sts:AssumeRole",
                "",
            ),
        ),
        (
            "AssumeRoleWithWebIdentity",
            statement(&root, "sts:AssumeRoleWithWebIdentity", ""),
        ),
        (
            "sts:ExternalId",
            statement(
                &root,
                "sts:AssumeRole",
                r#","Condition":{"StringEquals":{"sts:ExternalId":"x"}}"#,
            ),
        ),
        (
            "another account",
            statement(
                r#"{"AWS":"arn:aws:iam::111122223333:root"}"#,
                "sts:AssumeRole",
                "",
            ),
        ),
    ];
    let mut results = Vec::new();
    for (what, document) in documents {
        let name = random_role_name();
        t.track_role(&name);
        let r = t
            .iam
            .create_role()
            .role_name(&name)
            .assume_role_policy_document(document)
            .set_permissions_boundary(t.iam_boundary.clone())
            .send()
            .await;
        t.destroy_role(&name).await;
        results.push((what, r));
    }

    for (what, r) in results {
        assert_eq!(
            error_of(r, what),
            (Some("MalformedPolicyDocument".to_owned()), Some(400)),
            "{what}"
        );
    }
}

// unverified: 10,240 characters for all of a role's inline policies together (research 33, mem); 409 LimitExceeded
#[tokio::test]
async fn role_policy_size_limit() {
    let t = case("role_policy_size_limit").await;
    let name = t.fresh_role(&trust_root(&t)).await;
    let put = |policy: &'static str, document: String| {
        t.iam
            .put_role_policy()
            .role_name(&name)
            .policy_name(policy)
            .policy_document(document)
            .send()
    };
    let too_big = put("big", sized_policy(400)).await;
    let first = put("first", sized_policy(230)).await;
    let second = put("second", sized_policy(230)).await;
    let shrunk = put("first", sized_policy(100)).await;
    let second_again = put("second", sized_policy(230)).await;
    let listed = t.iam.list_role_policies().role_name(&name).send().await;
    t.destroy_role(&name).await;

    assert_eq!(
        error_of(too_big, "a 10,500-character policy"),
        (Some("LimitExceeded".to_owned()), Some(409))
    );
    first.expect("a 6,000-character policy");
    assert_eq!(
        error_of(
            second,
            "a second 6,000-character policy beyond 10,240 in all"
        ),
        (Some("LimitExceeded".to_owned()), Some(409))
    );
    shrunk.expect("replacing the first policy by a smaller one");
    second_again.expect("the second policy once the first shrank");
    assert_eq!(
        listed.expect("ListRolePolicies").policy_names(),
        ["first", "second"]
    );
}

/// Role names and page sizes of a raw ListRoles walk with `MaxItems=1`. A page answered
/// `SignatureDoesNotMatch` is the error `SignatureDoesNotMatch at Marker …`, after that Marker is
/// sent once more through the SDK (`iam`) and its answer printed as an `AWS-PROBE:` line: refused
/// there too points at AWS's handling of the Marker, answered there at the harness's request.
async fn list_roles_one_by_one(
    raw: &RawClient,
    iam: &aws_sdk_iam::Client,
) -> Result<(Vec<String>, Vec<usize>), String> {
    let mut seen = Vec::new();
    let mut pages = Vec::new();
    let mut marker: Option<String> = None;
    loop {
        let mut params = vec![
            ("Action", "ListRoles"),
            ("Version", VERSION),
            ("MaxItems", "1"),
        ];
        if let Some(marker) = &marker {
            params.push(("Marker", marker));
        }
        let resp = call(raw, &params).send().await;
        let text = String::from_utf8_lossy(&resp.body).into_owned();
        if resp.status != StatusCode::OK {
            if query_code(&resp).as_deref() == Some("SignatureDoesNotMatch") {
                if let Some(marker) = &marker {
                    let replay = iam.list_roles().marker(marker).max_items(1).send().await;
                    let outcome = match &replay {
                        Ok(out) => format!("OK, {} role(s)", out.roles().len()),
                        Err(e) => format!("{:?} {:?}", e.code(), e.message()),
                    };
                    eprintln!("AWS-PROBE: ListRoles Marker {marker:?} through the SDK: {outcome}");
                }
                return Err(format!("SignatureDoesNotMatch at Marker {marker:?}"));
            }
            return Err(format!("{}: {text}", resp.status));
        }
        let doc = roxmltree::Document::parse(&text).map_err(|e| format!("{e}: {text}"))?;
        let result = child(doc.root_element(), "ListRolesResult");
        let members: Vec<String> = child(result, "Roles")
            .children()
            .filter(|n| n.tag_name().name() == "member")
            .filter_map(|m| child(m, "RoleName").text().map(str::to_owned))
            .collect();
        pages.push(members.len());
        seen.extend(members);
        if child(result, "IsTruncated").text() != Some("true") {
            return Ok((seen, pages));
        }
        marker = Some(
            child(result, "Marker")
                .text()
                .ok_or_else(|| format!("truncated page without a Marker: {text}"))?
                .to_owned(),
        );
    }
}

// unverified: ListRoles Marker protocol as ListUsers (MaxItems=1, Marker passed back, no role skipped or repeated); PathPrefix other than / answers 501 on Mucket (iam-sts-subset, pinned in iam_subset_current_behavior)
#[tokio::test]
async fn list_roles_pagination() {
    let t = case("list_roles_pagination").await;
    let trust = trust_root(&t);
    let names = [
        t.fresh_role(&trust).await,
        t.fresh_role(&trust).await,
        t.fresh_role(&trust).await,
    ];
    let raw = t.raw_iam();
    // A walk refused with SignatureDoesNotMatch is reported as an `AWS-FLAKE:` line when the
    // settle actually retries it.
    let mismatch: Mutex<Option<String>> = Mutex::new(None);
    let (raw, iam, wanted, is_aws, mismatch) = (&raw, &t.iam, &names, t.is_aws, &mismatch);
    let walked = t
        .settle(|| async move {
            if let Some(previous) = mismatch.lock().unwrap().take()
                && is_aws
            {
                eprintln!("AWS-FLAKE: ListRoles page: {previous}; retrying the walk");
            }
            let (seen, pages) = list_roles_one_by_one(raw, iam).await.inspect_err(|e| {
                if e.starts_with("SignatureDoesNotMatch") {
                    *mismatch.lock().unwrap() = Some(e.clone());
                }
            })?;
            if wanted.iter().all(|n| seen.contains(n)) {
                Ok((seen, pages))
            } else {
                Err(format!("not all of {wanted:?} listed yet"))
            }
        })
        .await;
    for name in &names {
        t.destroy_role(name).await;
    }

    let (seen, pages) = walked.expect("ListRoles walk");
    assert!(pages.iter().all(|&n| n <= 1), "{pages:?}");
    for name in &names {
        assert_eq!(seen.iter().filter(|n| *n == name).count(), 1, "{name}");
    }
    let mut sorted = seen.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), seen.len(), "a role repeated: {seen:?}");
}
