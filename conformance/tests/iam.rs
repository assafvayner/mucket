use std::time::{SystemTime, UNIX_EPOCH};

use aws_sdk_iam::error::{ProvideErrorMetadata, SdkError};
use conformance::{RawClient, RawResponse, case, random_user_name};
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

async fn create_user_raw(raw: &RawClient, name: &str) -> RawResponse {
    call(
        raw,
        &[
            ("Action", "CreateUser"),
            ("Version", VERSION),
            ("UserName", name),
        ],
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

fn form_bytes(pairs: &[(&str, &str)]) -> String {
    serde_urlencoded::to_string(pairs).unwrap()
}

#[tokio::test]
async fn user_lifecycle() {
    let t = case("user_lifecycle").await;
    let name = random_user_name();
    let created = t.iam.create_user().user_name(&name).send().await;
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
    let again = t.iam.create_user().user_name(&name).send().await;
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
    assert_eq!(fetched.expect("GetUser").user(), Some(user));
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
    let created = create_user_raw(&raw, &name).await;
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
    let form = |name: &str| {
        form_bytes(&[
            ("Action", "CreateUser"),
            ("Version", VERSION),
            ("UserName", name),
        ])
    };
    let signed_hash = sha256_hex(form(&signed_name).as_bytes());
    let sent_pairs = [
        ("Action", "CreateUser"),
        ("Version", VERSION),
        ("UserName", sent_name.as_str()),
    ];
    let tampered = call(&raw, &sent_pairs)
        .payload_hash(&signed_hash)
        .send()
        .await;
    let claimed = call(&raw, &sent_pairs)
        .header("x-amz-content-sha256", &signed_hash)
        .payload_hash(&signed_hash)
        .send()
        .await;
    let wrong_secret = call(&raw, &sent_pairs)
        .sign_with(&t.access_key, "not-the-secret")
        .send()
        .await;
    let unknown_key = call(&raw, &sent_pairs)
        .sign_with("AKIAMUCKETUNKNOWNKEY1", &t.secret_key)
        .send()
        .await;
    let signed_user = t.iam.get_user().user_name(&signed_name).send().await;
    let sent_user = t.iam.get_user().user_name(&sent_name).send().await;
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
            create_user_raw(&raw, &name).await,
        ));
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
    let user = t.iam.get_user().user_name(&name).send().await;
    t.destroy_user(&name).await;

    for (resp, what) in [
        (&group, "CreateGroup"),
        (&with_path, "Path"),
        (&with_tags, "Tags"),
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
    assert_eq!(
        get_self.status,
        StatusCode::BAD_REQUEST,
        "{:?}",
        get_self.body
    );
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
}
