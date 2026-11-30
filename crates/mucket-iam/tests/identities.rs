use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use http::{HeaderMap, HeaderValue, StatusCode, Uri};
use mucket_iam::credentials::{
    access_key_id, secret_key, session_token, temp_access_key_id, user_id,
};
use mucket_iam::{Auth, Caller, Identities};
use mucket_store::{Entity, NewRole, NewSession, SessionOwner, Store, StoreOptions};
use s3s::auth::{Credentials, S3Auth as _, SecretKey};
use s3s::{S3Error, S3ErrorCode};

const ALLOW_GET: &str = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}}"#;
const ALLOW_PUT: &str = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}}"#;
const TRUST: &str = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::{account}:root"},"Action":"sts:AssumeRole"}}"#;

fn open(dir: &Path) -> Store {
    Store::open(dir, StoreOptions::default()).unwrap()
}

fn identities(store: Store) -> Identities {
    Identities::new(
        store,
        "rootkey".to_owned(),
        "rootsecret".to_owned(),
        "123456789012".to_owned(),
    )
}

fn creds(key: &str, secret: &str) -> Credentials {
    Credentials {
        access_key: key.to_owned(),
        secret_key: SecretKey::from(secret),
    }
}

fn hdr(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-security-token",
        HeaderValue::from_str(token).unwrap(),
    );
    headers
}

fn uri(q: &str) -> Uri {
    format!("/bucket/key{q}").parse().unwrap()
}

fn percent_encoded(token: &str) -> String {
    serde_urlencoded::to_string([("X-Amz-Security-Token", token)]).unwrap()
}

fn far_future() -> SystemTime {
    SystemTime::now() + Duration::from_secs(3600)
}

fn assert_code(err: &S3Error, code: S3ErrorCode, status: StatusCode) {
    assert_eq!(err.code(), &code, "{err:?}");
    assert_eq!(err.status_code(), Some(status), "{err:?}");
}

struct Key {
    id: String,
    secret: String,
}

async fn alice_with_key(store: &Store) -> Key {
    store
        .create_user("alice", &user_id().unwrap())
        .await
        .unwrap();
    let key = Key {
        id: access_key_id().unwrap(),
        secret: secret_key().unwrap(),
    };
    store
        .create_access_key("alice", &key.id, &key.secret)
        .await
        .unwrap();
    key
}

struct Session {
    key: Key,
    token: String,
}

async fn new_session(
    store: &Store,
    owner: SessionOwner,
    expires: SystemTime,
    session_policy: Option<&str>,
) -> Session {
    let token = session_token().unwrap();
    let key = Key {
        id: temp_access_key_id().unwrap(),
        secret: secret_key().unwrap(),
    };
    store
        .create_session(NewSession {
            access_key_id: key.id.clone(),
            secret_key: key.secret.clone(),
            token_sha256: token.sha256,
            expires,
            owner,
            session_policy: session_policy.map(str::to_owned),
        })
        .await
        .unwrap();
    Session {
        key,
        token: token.token,
    }
}

fn alice_owner() -> SessionOwner {
    SessionOwner::User {
        name: "alice".to_owned(),
    }
}

#[tokio::test]
async fn secrets_by_key_kind() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let alice = alice_with_key(&store).await;
    let session = new_session(&store, alice_owner(), far_future(), None).await;
    let auth = Auth(Arc::new(identities(store)));

    assert_eq!(
        auth.get_secret_key("rootkey").await.unwrap().expose(),
        "rootsecret"
    );
    assert_eq!(
        auth.get_secret_key(&alice.id).await.unwrap().expose(),
        alice.secret
    );
    assert_eq!(
        auth.get_secret_key(&session.key.id).await.unwrap().expose(),
        session.key.secret
    );
    let err = auth.get_secret_key("nope").await.unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn callers() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let alice = alice_with_key(&store).await;
    store
        .put_policy(Entity::User("alice"), "get", ALLOW_GET)
        .await
        .unwrap();
    store
        .put_policy(Entity::User("alice"), "put", ALLOW_PUT)
        .await
        .unwrap();
    let alice_id = store.get_user("alice").await.unwrap().unique_id;
    let user_session = new_session(&store, alice_owner(), far_future(), None).await;
    let role = store
        .create_role(NewRole {
            name: "reader".to_owned(),
            unique_id: "AROAREADER".to_owned(),
            trust_policy: TRUST.to_owned(),
            description: None,
            max_session_secs: 3600,
        })
        .await
        .unwrap();
    store
        .put_policy(Entity::Role("reader"), "get", ALLOW_GET)
        .await
        .unwrap();
    let role_session = new_session(
        &store,
        SessionOwner::Role {
            name: "reader".to_owned(),
            session_name: "s1".to_owned(),
        },
        far_future(),
        Some(ALLOW_GET),
    )
    .await;
    let ids = identities(store);
    let now = SystemTime::now();
    let none = HeaderMap::new();

    assert_eq!(
        ids.caller(None, &none, &uri(""), now).await.unwrap(),
        Caller::Anonymous
    );
    assert_eq!(
        ids.caller(Some(&creds("rootkey", "rootsecret")), &none, &uri(""), now)
            .await
            .unwrap(),
        Caller::Root
    );
    match ids
        .caller(Some(&creds(&alice.id, &alice.secret)), &none, &uri(""), now)
        .await
        .unwrap()
    {
        Caller::User {
            name,
            unique_id,
            policies,
            temporary,
        } => {
            assert_eq!(name, "alice");
            assert_eq!(unique_id, alice_id);
            assert_eq!(policies.len(), 2);
            assert!(!temporary);
        }
        other => panic!("{other:?}"),
    }
    match ids
        .caller(
            Some(&creds(&user_session.key.id, &user_session.key.secret)),
            &hdr(&user_session.token),
            &uri(""),
            now,
        )
        .await
        .unwrap()
    {
        Caller::User {
            name,
            policies,
            temporary,
            ..
        } => {
            assert_eq!(name, "alice");
            assert_eq!(policies.len(), 2);
            assert!(temporary);
        }
        other => panic!("{other:?}"),
    }
    match ids
        .caller(
            Some(&creds(&role_session.key.id, &role_session.key.secret)),
            &hdr(&role_session.token),
            &uri(""),
            now,
        )
        .await
        .unwrap()
    {
        Caller::Role {
            role: name,
            role_unique_id,
            session,
            policies,
            session_policy,
        } => {
            assert_eq!(name, "reader");
            assert_eq!(role_unique_id, role.unique_id);
            assert_eq!(session, "s1");
            assert_eq!(policies.len(), 1);
            assert!(session_policy.is_some());
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn temp_key_requires_matching_token() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let alice = alice_with_key(&store).await;
    let session = loop {
        let session = new_session(&store, alice_owner(), far_future(), None).await;
        if session.token.contains(['+', '/']) {
            break session;
        }
    };
    let other = new_session(&store, alice_owner(), far_future(), None).await;
    let ids = identities(store);
    let now = SystemTime::now();
    let c = creds(&session.key.id, &session.key.secret);
    let invalid = |err: S3Error| {
        assert_code(&err, S3ErrorCode::InvalidToken, StatusCode::BAD_REQUEST);
    };

    // unverified: AWS looks a temporary key presented without a token up as a long-term key.
    assert_code(
        &ids.caller(Some(&c), &HeaderMap::new(), &uri(""), now)
            .await
            .unwrap_err(),
        S3ErrorCode::InvalidAccessKeyId,
        StatusCode::FORBIDDEN,
    );
    invalid(
        ids.caller(Some(&c), &hdr(&other.token), &uri(""), now)
            .await
            .unwrap_err(),
    );
    assert_code(
        &ids.form_caller(&c, &hdr(&other.token), &uri(""), now)
            .await
            .unwrap_err(),
        S3ErrorCode::InvalidAccessKeyId,
        StatusCode::FORBIDDEN,
    );
    assert!(
        ids.form_caller(&c, &hdr(&session.token), &uri(""), now)
            .await
            .is_ok()
    );
    invalid(
        ids.form_caller(
            &creds(&alice.id, &alice.secret),
            &hdr(&session.token),
            &uri(""),
            now,
        )
        .await
        .unwrap_err(),
    );
    let query = uri(&format!("?{}", percent_encoded(&session.token)));
    assert!(query.query().unwrap().contains('%'), "{query}");
    assert!(
        ids.caller(Some(&c), &HeaderMap::new(), &query, now)
            .await
            .is_ok()
    );
    assert!(
        ids.caller(Some(&c), &hdr(&session.token), &query, now)
            .await
            .is_ok()
    );
    invalid(
        ids.caller(Some(&c), &hdr(&other.token), &query, now)
            .await
            .unwrap_err(),
    );
    invalid(
        ids.caller(
            Some(&creds("rootkey", "rootsecret")),
            &hdr(&session.token),
            &uri(""),
            now,
        )
        .await
        .unwrap_err(),
    );
    invalid(
        ids.caller(
            Some(&creds("rootkey", "rootsecret")),
            &HeaderMap::new(),
            &query,
            now,
        )
        .await
        .unwrap_err(),
    );
    invalid(
        ids.caller(
            Some(&creds(&alice.id, &alice.secret)),
            &hdr(&session.token),
            &uri(""),
            now,
        )
        .await
        .unwrap_err(),
    );
}

#[tokio::test]
async fn expired_session_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    alice_with_key(&store).await;
    let expires = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    let session = new_session(&store, alice_owner(), expires, None).await;
    let other = new_session(&store, alice_owner(), far_future(), None).await;
    let ids = identities(store);
    let c = creds(&session.key.id, &session.key.secret);
    let token = hdr(&session.token);
    let expired = |err: S3Error| {
        assert_code(&err, S3ErrorCode::ExpiredToken, StatusCode::BAD_REQUEST);
    };

    assert!(
        ids.caller(Some(&c), &token, &uri(""), expires - Duration::from_secs(1))
            .await
            .is_ok()
    );
    expired(
        ids.caller(Some(&c), &token, &uri(""), expires)
            .await
            .unwrap_err(),
    );
    expired(
        ids.caller(
            Some(&c),
            &token,
            &uri(""),
            expires + Duration::from_secs(3600),
        )
        .await
        .unwrap_err(),
    );
    let err = ids
        .caller(Some(&c), &hdr(&other.token), &uri(""), expires)
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidToken, StatusCode::BAD_REQUEST);
    let err = ids
        .caller(Some(&c), &HeaderMap::new(), &uri(""), expires)
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn purged_session_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    alice_with_key(&store).await;
    let expires = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    let session = new_session(&store, alice_owner(), expires, None).await;
    let ids = Arc::new(identities(store.clone()));
    let auth = Auth(ids.clone());
    let c = creds(&session.key.id, &session.key.secret);
    let token = hdr(&session.token);
    let after = expires + Duration::from_secs(1);

    let err = ids
        .caller(Some(&c), &token, &uri(""), after)
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::ExpiredToken, StatusCode::BAD_REQUEST);
    assert_eq!(store.purge_expired_sessions(after).await.unwrap(), 1);
    let err = auth.get_secret_key(&session.key.id).await.unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);
    let err = ids
        .caller(Some(&c), &token, &uri(""), after)
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn query_token_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    alice_with_key(&store).await;
    let session = loop {
        let session = new_session(&store, alice_owner(), far_future(), None).await;
        if session.token.contains('+') && session.token.contains('/') {
            break session;
        }
    };
    let ids = identities(store);
    let now = SystemTime::now();
    let c = creds(&session.key.id, &session.key.secret);

    let encoded = session.token.replace('+', "%2B").replace('/', "%2F");
    let by_hand = uri(&format!("?X-Amz-Security-Token={encoded}"));
    assert!(
        ids.caller(Some(&c), &HeaderMap::new(), &by_hand, now)
            .await
            .is_ok()
    );
    let literal = uri(&format!("?X-Amz-Security-Token={}", session.token));
    let err = ids
        .caller(Some(&c), &HeaderMap::new(), &literal, now)
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidToken, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn unparseable_session_policy_is_an_error_not_access() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    store
        .create_role(NewRole {
            name: "reader".to_owned(),
            unique_id: "AROAREADER".to_owned(),
            trust_policy: TRUST.to_owned(),
            description: None,
            max_session_secs: 3600,
        })
        .await
        .unwrap();
    let session = new_session(
        &store,
        SessionOwner::Role {
            name: "reader".to_owned(),
            session_name: "s1".to_owned(),
        },
        far_future(),
        Some("{broken"),
    )
    .await;
    let ids = identities(store);
    let err = ids
        .caller(
            Some(&creds(&session.key.id, &session.key.secret)),
            &hdr(&session.token),
            &uri(""),
            SystemTime::now(),
        )
        .await
        .unwrap_err();
    assert_code(
        &err,
        S3ErrorCode::InternalError,
        StatusCode::INTERNAL_SERVER_ERROR,
    );
}

#[tokio::test]
async fn deleted_key_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let alice = alice_with_key(&store).await;
    let session = new_session(&store, alice_owner(), far_future(), None).await;
    let ids = Arc::new(identities(store.clone()));
    let auth = Auth(ids.clone());
    let now = SystemTime::now();

    let alice_secret = auth.get_secret_key(&alice.id).await.unwrap();
    let session_secret = auth.get_secret_key(&session.key.id).await.unwrap();
    store.delete_access_key("alice", &alice.id).await.unwrap();
    let err = ids
        .caller(
            Some(&creds(&alice.id, alice_secret.expose())),
            &HeaderMap::new(),
            &uri(""),
            now,
        )
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);

    store.delete_user("alice").await.unwrap();
    let err = ids
        .caller(
            Some(&creds(&session.key.id, session_secret.expose())),
            &hdr(&session.token),
            &uri(""),
            now,
        )
        .await
        .unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);
    let err = auth.get_secret_key(&alice.id).await.unwrap_err();
    assert_code(&err, S3ErrorCode::InvalidAccessKeyId, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn unparseable_stored_policy_is_an_error_not_access() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let alice = alice_with_key(&store).await;
    store
        .put_policy(Entity::User("alice"), "p", "{broken")
        .await
        .unwrap();
    let ids = identities(store);
    let err = ids
        .caller(
            Some(&creds(&alice.id, &alice.secret)),
            &HeaderMap::new(),
            &uri(""),
            SystemTime::now(),
        )
        .await
        .unwrap_err();
    assert_code(
        &err,
        S3ErrorCode::InternalError,
        StatusCode::INTERNAL_SERVER_ERROR,
    );
}

#[tokio::test]
async fn root_key_wins_over_a_stored_key_of_the_same_id() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    store
        .create_user("alice", &user_id().unwrap())
        .await
        .unwrap();
    store
        .create_access_key("alice", "rootkey", "stored-secret")
        .await
        .unwrap();
    let ids = Arc::new(identities(store));
    let auth = Auth(ids.clone());
    assert_eq!(
        auth.get_secret_key("rootkey").await.unwrap().expose(),
        "rootsecret"
    );
    assert_eq!(
        ids.caller(
            Some(&creds("rootkey", "rootsecret")),
            &HeaderMap::new(),
            &uri(""),
            SystemTime::now(),
        )
        .await
        .unwrap(),
        Caller::Root
    );
}
