use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use http::header::{AUTHORIZATION, CONTENT_TYPE};
use http::{Extensions, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use mucket_iam::credentials::{session_token, temp_access_key_id, user_id};
use mucket_iam::query::RequestId;
use mucket_iam::route::QueryRoute;
use mucket_iam::{
    ACCOUNT_PLACEHOLDER, Context, Decision, Identities, PeerInfo, Policy, PolicyKind, may_assume,
};
use mucket_store::{Entity, NewRole, NewSession, SessionOwner, Store, StoreOptions};
use s3s::auth::{Credentials, SecretKey};
use s3s::crypto::{Checksum as _, Sha256};
use s3s::route::S3Route as _;
use s3s::{Body, S3Request};

const ROOT_KEY: &str = "rootkey";
const ROOT_SECRET: &str = "rootsecret";

struct Answer {
    status: StatusCode,
    request_id: Option<String>,
    body: String,
}

impl Answer {
    fn code(&self) -> Option<&str> {
        let start = self.body.find("<Code>")? + "<Code>".len();
        let end = self.body[start..].find("</Code>")? + start;
        Some(&self.body[start..end])
    }
}

fn fixture() -> (tempfile::TempDir, QueryRoute, Store) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
    let identities = Arc::new(Identities::new(
        store.clone(),
        ROOT_KEY.to_owned(),
        ROOT_SECRET.to_owned(),
        "123456789012".to_owned(),
    ));
    (dir, QueryRoute::new(identities), store)
}

fn request(service: &str, key: &str, form: &str, token: Option<&str>) -> S3Request<Body> {
    let mut headers = HeaderMap::new();
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&format!(
            "AWS4-HMAC-SHA256 Credential={key}/20261127/us-east-1/{service}/aws4_request, SignedHeaders=host;x-amz-date, Signature=00"
        ))
        .unwrap(),
    );
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    let hash: String = Sha256::checksum(form.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&hash).unwrap(),
    );
    if let Some(token) = token {
        headers.insert(
            "x-amz-security-token",
            HeaderValue::from_str(token).unwrap(),
        );
    }
    let mut extensions = Extensions::new();
    extensions.insert(RequestId("REQ1".to_owned()));
    extensions.insert(PeerInfo {
        addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        secure: false,
    });
    S3Request {
        input: Body::from(form.to_owned()),
        method: Method::POST,
        uri: Uri::from_static("/"),
        headers,
        extensions,
        credentials: Some(Credentials {
            access_key: key.to_owned(),
            secret_key: SecretKey::from("verified-by-s3s"),
        }),
        region: None,
        service: Some(service.to_owned()),
        trailing_headers: None,
    }
}

async fn answer(route: &QueryRoute, req: S3Request<Body>) -> Answer {
    let mut resp = route.call(req).await.expect("the route always answers");
    assert_eq!(resp.headers[CONTENT_TYPE], "text/xml");
    let debug = format!("{resp:?}");
    assert!(!debug.contains("<?xml"), "the body is printable: {debug}");
    let body = resp.output.store_all_limited(1 << 20).await.unwrap();
    Answer {
        status: resp.status.expect("status set"),
        request_id: resp
            .headers
            .get("x-amzn-requestid")
            .map(|v| v.to_str().unwrap().to_owned()),
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

#[tokio::test]
async fn root_runs_user_actions() {
    let (_dir, route, store) = fixture();
    let created = answer(
        &route,
        request(
            "iam",
            ROOT_KEY,
            "Action=CreateUser&Version=2010-05-08&UserName=alice",
            None,
        ),
    )
    .await;
    assert_eq!(created.status, StatusCode::OK, "{}", created.body);
    assert_eq!(created.request_id.as_deref(), Some("REQ1"));
    assert!(
        created.body.contains(
            "<CreateUserResult><User><Path>/</Path><UserName>alice</UserName><UserId>AIDA"
        ),
        "{}",
        created.body
    );
    assert!(
        created
            .body
            .contains("<Arn>arn:aws:iam::123456789012:user/alice</Arn>"),
        "{}",
        created.body
    );
    assert!(created.body.contains("<RequestId>REQ1</RequestId>"));
    store.get_user("alice").await.unwrap();
}

#[tokio::test]
async fn iam_is_root_only() {
    let (_dir, route, store) = fixture();
    store.create_user("bob", &user_id().unwrap()).await.unwrap();
    store
        .create_access_key("bob", "AKIABOBKEY", "bobsecret")
        .await
        .unwrap();
    let denied = answer(
        &route,
        request(
            "iam",
            "AKIABOBKEY",
            "Action=CreateUser&UserName=mallory",
            None,
        ),
    )
    .await;
    assert_eq!(denied.status, StatusCode::FORBIDDEN, "{}", denied.body);
    assert_eq!(denied.code(), Some("AccessDenied"));
    assert!(
        denied.body.contains(
            "User: arn:aws:iam::123456789012:user/bob is not authorized to perform: iam:CreateUser"
        ),
        "{}",
        denied.body
    );

    let token = session_token().unwrap();
    let temp_key = temp_access_key_id().unwrap();
    store
        .create_session(NewSession {
            access_key_id: temp_key.clone(),
            secret_key: "tempsecret".to_owned(),
            token_sha256: token.sha256,
            expires: SystemTime::now() + Duration::from_secs(3600),
            owner: SessionOwner::User {
                name: "bob".to_owned(),
            },
            session_policy: None,
        })
        .await
        .unwrap();
    let refused = answer(
        &route,
        request(
            "iam",
            &temp_key,
            "Action=CreateUser&UserName=mallory",
            Some(&token.token),
        ),
    )
    .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.body);
    assert_eq!(refused.code(), Some("InvalidClientTokenId"));
    assert!(
        refused
            .body
            .contains("The security token included in the request is invalid."),
        "{}",
        refused.body
    );
    assert_eq!(
        store.get_user("mallory").await.unwrap_err().to_string(),
        "no such entity"
    );
}

#[tokio::test]
async fn authentication_errors_use_iam_codes() {
    let (_dir, route, _store) = fixture();
    let with_token = answer(
        &route,
        request("iam", ROOT_KEY, "Action=ListUsers", Some("token")),
    )
    .await;
    assert_eq!(with_token.status, StatusCode::FORBIDDEN);
    assert_eq!(with_token.code(), Some("InvalidClientTokenId"));
}

#[tokio::test]
async fn protocol_errors() {
    let (_dir, route, _store) = fixture();
    let cases = [
        (
            "iam",
            "Action=ListUsers&Version=2011-06-15",
            StatusCode::BAD_REQUEST,
            "InvalidAction",
        ),
        (
            "iam",
            "Version=2010-05-08",
            StatusCode::BAD_REQUEST,
            "MissingAction",
        ),
        (
            "iam",
            "Version=2011-06-15",
            StatusCode::BAD_REQUEST,
            "MissingAction",
        ),
        (
            "iam",
            "Action=CreateGroup&GroupName=g",
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
        ),
        (
            "sts",
            "Action=GetFederationToken&Version=2011-06-15",
            StatusCode::NOT_IMPLEMENTED,
            "NotImplemented",
        ),
    ];
    for (service, form, status, code) in cases {
        let got = answer(&route, request(service, ROOT_KEY, form, None)).await;
        assert_eq!((got.status, got.code()), (status, Some(code)), "{form}");
    }
    let sts = answer(&route, request("sts", ROOT_KEY, "Action=X", None)).await;
    assert!(
        sts.body
            .contains(r#"<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">"#),
        "{}",
        sts.body
    );

    let mut bare = request("iam", ROOT_KEY, "Action=ListUsers", None);
    bare.extensions = Extensions::new();
    let got = answer(&route, bare).await;
    assert_eq!(got.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(got.code(), Some("InternalError"));
}

#[tokio::test]
async fn unbound_bodies_and_other_methods_are_refused() {
    let (_dir, route, store) = fixture();
    store
        .create_user("carol", &user_id().unwrap())
        .await
        .unwrap();
    let form = "Action=CreateUser&Version=2010-05-08&UserName=mallory";
    for hash in [
        "UNSIGNED-PAYLOAD",
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    ] {
        let mut req = request("iam", ROOT_KEY, form, None);
        req.headers
            .insert("x-amz-content-sha256", HeaderValue::from_static(hash));
        let got = answer(&route, req).await;
        assert_eq!(got.status, StatusCode::BAD_REQUEST, "{hash}: {}", got.body);
        assert_eq!(got.code(), Some("ValidationError"), "{hash}");
    }

    let mut req = request("iam", ROOT_KEY, form, None);
    req.headers
        .insert(CONTENT_TYPE, HeaderValue::from_static("text/plain"));
    let got = answer(&route, req).await;
    assert_eq!(got.code(), Some("ValidationError"), "{}", got.body);

    let mut delete = request("iam", ROOT_KEY, "", None);
    delete.method = Method::DELETE;
    delete.uri = Uri::from_static("/?Action=DeleteUser&Version=2010-05-08&UserName=carol");
    let got = answer(&route, delete).await;
    assert_eq!(got.status, StatusCode::BAD_REQUEST, "{}", got.body);
    assert_eq!(got.code(), Some("ValidationError"));

    let mut get_with_body = request("iam", ROOT_KEY, "UserName=carol", None);
    get_with_body.method = Method::GET;
    get_with_body.uri = Uri::from_static("/?Action=DeleteUser&Version=2010-05-08");
    let got = answer(&route, get_with_body).await;
    assert_eq!(got.code(), Some("ValidationError"), "{}", got.body);

    store.get_user("carol").await.unwrap();
    store.get_user("mallory").await.unwrap_err();

    let mut get = request("iam", ROOT_KEY, "", None);
    get.method = Method::GET;
    get.uri = Uri::from_static("/?Action=GetUser&Version=2010-05-08&UserName=carol");
    let got = answer(&route, get).await;
    assert_eq!(got.status, StatusCode::OK, "{}", got.body);
}

#[tokio::test]
async fn deleted_role_takes_its_sessions() {
    let (_dir, route, store) = fixture();
    let trust = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole"}}"#;
    let create = serde_urlencoded::to_string([
        ("Action", "CreateRole"),
        ("Version", "2010-05-08"),
        ("RoleName", "reader"),
        ("AssumeRolePolicyDocument", trust),
    ])
    .unwrap();
    let created = answer(&route, request("iam", ROOT_KEY, &create, None)).await;
    assert_eq!(created.status, StatusCode::OK, "{}", created.body);

    let token = session_token().unwrap();
    let temp_key = temp_access_key_id().unwrap();
    store
        .create_session(NewSession {
            access_key_id: temp_key.clone(),
            secret_key: "tempsecret".to_owned(),
            token_sha256: token.sha256,
            expires: SystemTime::now() + Duration::from_secs(3600),
            owner: SessionOwner::Role {
                name: "reader".to_owned(),
                session_name: "s1".to_owned(),
            },
            session_policy: None,
        })
        .await
        .unwrap();
    let as_session = || request("iam", &temp_key, "Action=ListUsers", Some(&token.token));
    let before = answer(&route, as_session()).await;
    assert_eq!(before.code(), Some("AccessDenied"), "{}", before.body);
    assert!(
        before
            .body
            .contains("arn:aws:sts::123456789012:assumed-role/reader/s1"),
        "{}",
        before.body
    );

    let deleted = answer(
        &route,
        request(
            "iam",
            ROOT_KEY,
            "Action=DeleteRole&Version=2010-05-08&RoleName=reader",
            None,
        ),
    )
    .await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    let after = answer(&route, as_session()).await;
    assert_eq!(after.status, StatusCode::FORBIDDEN, "{}", after.body);
    assert_eq!(after.code(), Some("InvalidClientTokenId"));
    assert_eq!(store.credential(&temp_key).await.unwrap(), None);
}

fn create_role_form(name: &str, trust: &str) -> String {
    serde_urlencoded::to_string([
        ("Action", "CreateRole"),
        ("Version", "2010-05-08"),
        ("RoleName", name),
        ("AssumeRolePolicyDocument", trust),
    ])
    .unwrap()
}

// unverified: a trust policy naming * is accepted, and grants AssumeRole to a user of the
// account only together with an identity-policy allow (deviation policy-reduced-language)
#[tokio::test]
async fn wildcard_trust_principal_delegates() {
    let (_dir, route, store) = fixture();
    let identities = Identities::new(
        store.clone(),
        ROOT_KEY.to_owned(),
        ROOT_SECRET.to_owned(),
        "123456789012".to_owned(),
    );
    for (name, principal) in [("open", r#""*""#), ("open-aws", r#"{"AWS":"*"}"#)] {
        let trust = format!(
            r#"{{"Version":"2012-10-17","Statement":{{"Effect":"Allow","Principal":{principal},"Action":"sts:AssumeRole"}}}}"#
        );
        let created = answer(
            &route,
            request("iam", ROOT_KEY, &create_role_form(name, &trust), None),
        )
        .await;
        assert_eq!(created.status, StatusCode::OK, "{name}: {}", created.body);
    }
    store
        .create_user("dana", &user_id().unwrap())
        .await
        .unwrap();
    store
        .create_access_key("dana", "AKIADANAKEY", "danasecret")
        .await
        .unwrap();
    let context = Context {
        source_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
        secure_transport: false,
        extra: Vec::new(),
    };
    let decide = || async {
        let caller = identities
            .caller(
                Some(&Credentials {
                    access_key: "AKIADANAKEY".to_owned(),
                    secret_key: SecretKey::from("danasecret"),
                }),
                &HeaderMap::new(),
                &Uri::from_static("/"),
                SystemTime::now(),
            )
            .await
            .unwrap();
        let mut decisions = Vec::new();
        for name in ["open", "open-aws"] {
            let stored = store.get_role(name).await.unwrap().trust_policy;
            let trust = Policy::parse(&stored, PolicyKind::Trust, ACCOUNT_PLACEHOLDER).unwrap();
            let arn = format!("arn:aws:iam::123456789012:role/{name}");
            decisions.push(may_assume(&caller, &trust, &arn, &context, "123456789012"));
        }
        decisions
    };
    assert_eq!(decide().await, [Decision::ImplicitDeny; 2]);
    store
        .put_policy(
            Entity::User("dana"),
            "assume",
            r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:iam::{account}:role/open*"}}"#,
        )
        .await
        .unwrap();
    assert_eq!(decide().await, [Decision::Allow; 2]);
}

#[tokio::test]
async fn role_actions_are_root_only() {
    let (_dir, route, store) = fixture();
    store
        .create_user("erin", &user_id().unwrap())
        .await
        .unwrap();
    store
        .create_access_key("erin", "AKIAERINKEY", "erinsecret")
        .await
        .unwrap();
    let trust = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole"}}"#;
    let forms = [
        create_role_form("sneaky", trust),
        "Action=ListRoles&Version=2010-05-08".to_owned(),
        "Action=GetRole&Version=2010-05-08&RoleName=sneaky".to_owned(),
    ];
    for form in &forms {
        let denied = answer(&route, request("iam", "AKIAERINKEY", form, None)).await;
        assert_eq!(
            denied.status,
            StatusCode::FORBIDDEN,
            "{form}: {}",
            denied.body
        );
        assert_eq!(denied.code(), Some("AccessDenied"), "{form}");
        assert!(
            denied
                .body
                .contains("User: arn:aws:iam::123456789012:user/erin is not authorized"),
            "{}",
            denied.body
        );
    }
    assert!(store.get_role("sneaky").await.is_err());
}

#[tokio::test]
async fn unparseable_trust_policy_denies_like_a_missing_role() {
    let (_dir, route, store) = fixture();
    store.create_user("alice", "AIDAALICE").await.unwrap();
    store
        .create_access_key("alice", "AKIAALICE0000000", "alicesecret")
        .await
        .unwrap();
    store
        .create_role(NewRole {
            name: "broken".to_owned(),
            unique_id: "AROABROKEN".to_owned(),
            trust_policy: "not a policy".to_owned(),
            description: None,
            max_session_secs: 3600,
        })
        .await
        .unwrap();
    let assume = |role: &str| {
        serde_urlencoded::to_string([
            ("Action", "AssumeRole"),
            ("Version", "2011-06-15"),
            ("RoleArn", &format!("arn:aws:iam::123456789012:role/{role}")),
            ("RoleSessionName", "sess"),
        ])
        .unwrap()
    };
    let broken = answer(
        &route,
        request("sts", "AKIAALICE0000000", &assume("broken"), None),
    )
    .await;
    let missing = answer(
        &route,
        request("sts", "AKIAALICE0000000", &assume("missing"), None),
    )
    .await;

    for got in [&broken, &missing] {
        assert_eq!(got.status, StatusCode::FORBIDDEN, "{}", got.body);
        assert_eq!(got.code(), Some("AccessDenied"), "{}", got.body);
    }
    assert!(
        broken.body.contains(
            "User: arn:aws:iam::123456789012:user/alice is not authorized to perform: \
             sts:AssumeRole on resource: arn:aws:iam::123456789012:role/broken"
        ),
        "{}",
        broken.body
    );
}

#[tokio::test]
async fn presigned_style_authentication_is_refused() {
    let (_dir, route, store) = fixture();
    let form = "Action=CreateUser&Version=2010-05-08&UserName=mallory";
    for decoy in ["iam", "sts"] {
        for scope in ["s3", "iam", "sts"] {
            let mut req = request(decoy, ROOT_KEY, form, None);
            req.uri = format!(
                "/b/k?uploads&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={ROOT_KEY}%2F20261127%2Fus-east-1%2F{scope}%2Faws4_request&X-Amz-Date=20261127T000000Z&X-Amz-Expires=600&X-Amz-SignedHeaders=host&X-Amz-Signature=00"
            )
            .parse()
            .unwrap();
            let got = answer(&route, req).await;
            assert_eq!(
                (got.status, got.code()),
                (StatusCode::BAD_REQUEST, Some("ValidationError")),
                "{decoy}/{scope}: {}",
                got.body
            );
        }
    }
    for query in [
        "/?x-amz-signature=00",
        "/?X-AMZ-CREDENTIAL=a",
        "/?x-Amz-Algorithm=b",
    ] {
        let mut req = request("iam", ROOT_KEY, form, None);
        req.uri = Uri::try_from(query).unwrap();
        let got = answer(&route, req).await;
        assert_eq!(got.code(), Some("ValidationError"), "{query}: {}", got.body);
    }
    store.get_user("mallory").await.unwrap_err();
}

#[tokio::test]
async fn malformed_action_names_are_refused_unechoed() {
    let (_dir, route, _store) = fixture();
    for action in [
        "Foo%0A2026-01-01T00:00:00Z+INFO+forged",
        "List-Users",
        &"A".repeat(65),
    ] {
        let got = answer(
            &route,
            request("iam", ROOT_KEY, &format!("Action={action}"), None),
        )
        .await;
        assert_eq!(
            (got.status, got.code()),
            (StatusCode::BAD_REQUEST, Some("InvalidAction")),
            "{action}: {}",
            got.body
        );
        assert!(!got.body.contains("forged"), "{}", got.body);
        assert!(!got.body.contains("List-Users"), "{}", got.body);
    }
}

// unverified: user and role names are looked up ignoring case, as their uniqueness is decided;
// a policy principal must use the stored spelling, which is what requests are matched by.
#[tokio::test]
async fn names_are_looked_up_ignoring_case() {
    let (_dir, route, store) = fixture();
    store
        .create_user("alice", &user_id().unwrap())
        .await
        .unwrap();
    let got = answer(
        &route,
        request("iam", ROOT_KEY, "Action=GetUser&UserName=ALICE", None),
    )
    .await;
    assert_eq!(got.status, StatusCode::OK, "{}", got.body);
    assert!(
        got.body.contains("<UserName>alice</UserName>"),
        "{}",
        got.body
    );
    let document = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}}"#;
    for form in [
        "Action=CreateAccessKey&UserName=ALICE".to_owned(),
        "Action=ListAccessKeys&UserName=ALICE".to_owned(),
        serde_urlencoded::to_string([
            ("Action", "PutUserPolicy"),
            ("UserName", "Alice"),
            ("PolicyName", "p"),
            ("PolicyDocument", document),
        ])
        .unwrap(),
        "Action=GetUserPolicy&UserName=ALICE&PolicyName=p".to_owned(),
    ] {
        let got = answer(&route, request("iam", ROOT_KEY, &form, None)).await;
        assert_eq!(got.status, StatusCode::OK, "{form}: {}", got.body);
        assert!(
            !got.body.contains("ALICE") && !got.body.contains("Alice"),
            "{form}: {}",
            got.body
        );
    }

    let trust = |user: &str| {
        format!(
            r#"{{"Version":"2012-10-17","Statement":{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::123456789012:user/{user}"}},"Action":"sts:AssumeRole"}}}}"#
        )
    };
    let respelled = answer(
        &route,
        request(
            "iam",
            ROOT_KEY,
            &create_role_form("r1", &trust("Alice")),
            None,
        ),
    )
    .await;
    assert_eq!(
        (respelled.status, respelled.code()),
        (StatusCode::BAD_REQUEST, Some("MalformedPolicyDocument")),
        "{}",
        respelled.body
    );
    let exact = answer(
        &route,
        request(
            "iam",
            ROOT_KEY,
            &create_role_form("r2", &trust("alice")),
            None,
        ),
    )
    .await;
    assert_eq!(exact.status, StatusCode::OK, "{}", exact.body);
    let by_other_case = answer(
        &route,
        request("iam", ROOT_KEY, "Action=GetRole&RoleName=R2", None),
    )
    .await;
    assert!(
        by_other_case.body.contains("<RoleName>r2</RoleName>"),
        "{}",
        by_other_case.body
    );
}
