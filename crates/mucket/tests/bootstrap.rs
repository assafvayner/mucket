use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use mucket::bootstrap::{self, BootstrapError, Report, Settings};
use mucket_iam::{ACCOUNT_PLACEHOLDER, Policy, PolicyKind};
use mucket_s3::cors::CorsConfig;
use mucket_s3::website::WebsiteConfig;
use mucket_store::{
    Entity, NewRole, NewSession, SessionOwner, Store, StoreError, StoreOptions, Versioning,
};
use s3s::dto::{CORSConfiguration, CORSRule, ErrorDocument, IndexDocument, WebsiteConfiguration};
use tempfile::TempDir;

const EXAMPLE: &str = r#"[[user]]
name = "app"
access_keys = [{ access_key = "EXAMPLEAPPKEY0000001", secret_key = "change-me-app-secret" }]
[user.policies]
read-write = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}'''

[[role]]
name = "uploader"
trust_policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/app"},"Action":"sts:AssumeRole"}]}'''
description = "uploads only"
max_session_duration = 3600
[role.policies]
put = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::media/*"}]}'''

[[bucket]]
name = "media"
versioning = "enabled"
public_access_block = "off"
policy = '''{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}'''
[[bucket.cors]]
allowed_origins = ["https://app.example"]
allowed_methods = ["GET", "PUT"]
allowed_headers = ["*"]
expose_headers = ["ETag"]
max_age_seconds = 600
id = "app"
[bucket.website]
index_document = "index.html"
error_document = "404.html"
"#;

const ACCOUNT: &str = "000000000000";
const KEY: &str = "EXAMPLEAPPKEY0000001";
const OTHER_DOC: &str =
    r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}"#;

fn settings() -> Settings<'static> {
    Settings {
        account_id: ACCOUNT,
        root_access_key: "rootkey",
        default_public_access_block: true,
    }
}

fn open(dir: &TempDir) -> Store {
    Store::open(
        dir.path(),
        StoreOptions {
            fsync: false,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

fn file_path() -> &'static Path {
    Path::new("/etc/mucket/bootstrap.toml")
}

async fn boot(store: &Store, text: &str) -> Result<Report, BootstrapError> {
    let file = bootstrap::parse(file_path(), text)?;
    let seeds = bootstrap::seeds(file_path(), file, &settings())?;
    bootstrap::apply(store, file_path(), seeds).await
}

fn entries(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| (*s).to_owned()).collect()
}

fn canonical(text: &str, kind: PolicyKind<'_>) -> String {
    Policy::parse(text, kind, ACCOUNT)
        .unwrap()
        .to_json(ACCOUNT_PLACEHOLDER)
}

/// Everything the example declares, as the store holds it.
#[derive(Debug, PartialEq)]
struct State {
    users: Vec<(String, String, SystemTime)>,
    keys: Vec<String>,
    user_policies: Vec<(String, String)>,
    roles: Vec<(String, String, String, Option<String>, u32)>,
    role_policies: Vec<(String, String)>,
    buckets: Vec<(String, String, Versioning, Option<String>, bool)>,
    cors: Option<String>,
    website: Option<String>,
}

async fn state(store: &Store) -> State {
    let users = store.list_users(None, 100).await.unwrap().items;
    let mut keys = Vec::new();
    let mut user_policies = Vec::new();
    for u in &users {
        for k in store
            .list_access_keys(&u.name, None, 100)
            .await
            .unwrap()
            .items
        {
            keys.push(k.access_key_id);
        }
        for p in store
            .list_policies(Entity::User(&u.name), None, 100)
            .await
            .unwrap()
            .items
        {
            let doc = store.get_policy(Entity::User(&u.name), &p).await.unwrap();
            user_policies.push((p, doc));
        }
    }
    let roles = store.list_roles(None, 100).await.unwrap().items;
    let mut role_policies = Vec::new();
    for r in &roles {
        for p in store
            .list_policies(Entity::Role(&r.name), None, 100)
            .await
            .unwrap()
            .items
        {
            let doc = store.get_policy(Entity::Role(&r.name), &p).await.unwrap();
            role_policies.push((p, doc));
        }
    }
    let buckets = store.list_buckets().await.unwrap();
    let (cors, website) = match store.get_bucket("media").await {
        Ok(b) => (
            store.bucket_cors("media").await.unwrap(),
            store.bucket_website(&b).await.unwrap(),
        ),
        Err(_) => (None, None),
    };
    State {
        users: users
            .into_iter()
            .map(|u| (u.name, u.unique_id, u.created))
            .collect(),
        keys,
        user_policies,
        roles: roles
            .into_iter()
            .map(|r| {
                (
                    r.name,
                    r.unique_id,
                    r.trust_policy,
                    r.description,
                    r.max_session_secs,
                )
            })
            .collect(),
        role_policies,
        buckets: buckets
            .into_iter()
            .map(|b| {
                (
                    b.name,
                    b.uuid,
                    b.versioning,
                    b.policy.map(|p| p.to_string()),
                    b.public_access_block.is_some(),
                )
            })
            .collect(),
        cors,
        website,
    }
}

fn example_cors() -> String {
    CorsConfig::from_dto(&CORSConfiguration {
        cors_rules: vec![CORSRule {
            allowed_headers: Some(vec!["*".into()]),
            allowed_methods: vec!["GET".into(), "PUT".into()],
            allowed_origins: vec!["https://app.example".into()],
            expose_headers: Some(vec!["ETag".into()]),
            id: Some("app".into()),
            max_age_seconds: Some(600),
        }],
    })
    .unwrap()
    .to_json()
}

fn example_website() -> String {
    WebsiteConfig::from_dto(&WebsiteConfiguration {
        error_document: Some(ErrorDocument {
            key: "404.html".into(),
        }),
        index_document: Some(IndexDocument {
            suffix: "index.html".into(),
        }),
        redirect_all_requests_to: None,
        routing_rules: None,
    })
    .unwrap()
    .to_json()
}

#[tokio::test]
async fn apply_creates_everything() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let report = boot(&store, EXAMPLE).await.unwrap();
    assert_eq!(
        report.created,
        entries(&[r#"user "app""#, r#"role "uploader""#, r#"bucket "media""#])
    );
    assert!(report.existing.is_empty());

    let s = state(&store).await;
    assert_eq!(s.users.len(), 1);
    assert_eq!(s.users[0].0, "app");
    assert_eq!(s.keys, entries(&[KEY]));
    assert_eq!(
        store.secret_key(KEY).await.unwrap().as_deref(),
        Some("change-me-app-secret")
    );
    assert_eq!(
        s.user_policies,
        vec![(
            "read-write".to_owned(),
            canonical(
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}"#,
                PolicyKind::Identity
            )
        )]
    );
    let role = &s.roles[0];
    assert_eq!(role.0, "uploader");
    assert_eq!(
        role.2,
        canonical(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/app"},"Action":"sts:AssumeRole"}]}"#,
            PolicyKind::Trust
        )
    );
    assert_eq!(role.3.as_deref(), Some("uploads only"));
    assert_eq!(role.4, 3600);
    assert_eq!(s.role_policies.len(), 1);
    assert_eq!(s.role_policies[0].0, "put");
    let bucket = &s.buckets[0];
    assert_eq!(bucket.0, "media");
    assert_eq!(bucket.2, Versioning::Enabled);
    assert_eq!(
        bucket.3.as_deref(),
        Some(
            canonical(
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}"#,
                PolicyKind::Bucket { bucket: "media" }
            )
            .as_str()
        )
    );
    assert!(!bucket.4, "no public access block");
    assert_eq!(s.cors, Some(example_cors()));
    assert_eq!(s.website, Some(example_website()));
}

#[tokio::test]
async fn apply_twice_is_a_no_op() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    boot(&store, EXAMPLE).await.unwrap();
    let before = state(&store).await;
    let report = boot(&store, EXAMPLE).await.unwrap();
    assert!(report.created.is_empty());
    assert_eq!(
        report.existing,
        entries(&[r#"user "app""#, r#"role "uploader""#, r#"bucket "media""#])
    );
    assert_eq!(state(&store).await, before);
}

#[tokio::test]
async fn runtime_changes_are_never_overwritten() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    boot(&store, EXAMPLE).await.unwrap();
    store.delete_access_key("app", KEY).await.unwrap();
    store
        .put_policy(Entity::User("app"), "read-write", OTHER_DOC)
        .await
        .unwrap();
    store
        .create_access_key("app", "RUNTIMEKEY0000000001", "runtime-secret-0001")
        .await
        .unwrap();
    let bucket = store.get_bucket("media").await.unwrap();
    store.set_bucket_policy(&bucket, None).await.unwrap();
    store.set_bucket_versioning(&bucket, false).await.unwrap();
    store
        .set_bucket_cors(&bucket, Some("{\"rules\":[]}".into()))
        .await
        .unwrap();
    store
        .delete_policy(Entity::Role("uploader"), "put")
        .await
        .unwrap();
    let changed = state(&store).await;

    let report = boot(&store, EXAMPLE).await.unwrap();
    assert!(report.created.is_empty());
    let after = state(&store).await;
    assert_eq!(after, changed);
    assert_eq!(after.keys, entries(&["RUNTIMEKEY0000000001"]));
    assert_eq!(store.secret_key(KEY).await.unwrap(), None);
    assert_eq!(
        after.user_policies,
        vec![("read-write".to_owned(), OTHER_DOC.to_owned())]
    );
    assert!(after.role_policies.is_empty());
    assert_eq!(after.buckets[0].2, Versioning::Suspended);
    assert_eq!(after.buckets[0].3, None);
    assert_eq!(after.cors.as_deref(), Some("{\"rules\":[]}"));
}

#[tokio::test]
async fn deleted_entities_are_created_again() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    boot(&store, EXAMPLE).await.unwrap();
    store.delete_bucket("media").await.unwrap();
    let report = boot(&store, EXAMPLE).await.unwrap();
    assert_eq!(report.created, entries(&[r#"bucket "media""#]));
    assert_eq!(
        report.existing,
        entries(&[r#"user "app""#, r#"role "uploader""#])
    );
    let s = state(&store).await;
    assert_eq!(s.buckets[0].2, Versioning::Enabled);
    assert!(s.buckets[0].3.is_some());
    assert_eq!(s.cors, Some(example_cors()));
    assert_eq!(s.website, Some(example_website()));
}

const GHOST: &str = r#"[[user]]
name = "app"
[[bucket]]
name = "media"
policy = '''{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:user/ghost"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::media/*"}]}'''
"#;

#[tokio::test]
async fn missing_principal_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    match boot(&store, GHOST).await {
        Err(BootstrapError::Invalid { entry, message, .. }) => {
            assert_eq!(entry, r#"bucket "media" policy"#);
            assert!(message.contains("ghost"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    assert!(store.list_users(None, 100).await.unwrap().items.is_empty());
    assert!(store.list_buckets().await.unwrap().is_empty());

    store
        .create_user("Ghost", "AIDAGHOSTUPPER000001")
        .await
        .unwrap();
    assert!(matches!(
        boot(&store, GHOST).await,
        Err(BootstrapError::Invalid { .. })
    ));
    store.delete_user("Ghost").await.unwrap();
    store
        .create_user("ghost", "AIDAGHOST00000000001")
        .await
        .unwrap();
    boot(&store, GHOST).await.unwrap();
}

#[tokio::test]
async fn principals_match_declared_names_exactly() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let text = GHOST.replace("name = \"app\"", "name = \"Ghost\"");
    assert!(matches!(
        boot(&store, &text).await,
        Err(BootstrapError::Invalid { .. })
    ));
    let text = GHOST.replace("name = \"app\"", "name = \"ghost\"");
    boot(&store, &text).await.unwrap();
}

#[tokio::test]
async fn a_declared_principal_counts_before_it_is_stored() {
    let dir = TempDir::new().unwrap();
    boot(&open(&dir), EXAMPLE).await.unwrap();
    let text = r#"[[role]]
name = "reader"
trust_policy = '''{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:role/writer"},"Action":"sts:AssumeRole"}]}'''
[[role]]
name = "writer"
trust_policy = '''{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:role/reader"},"Action":"sts:AssumeRole"}]}'''
"#;
    let dir2 = TempDir::new().unwrap();
    boot(&open(&dir2), text).await.unwrap();
}

#[tokio::test]
async fn a_taken_access_key_fails_naming_the_user() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    store
        .create_user("bob", "AIDABOB0000000000001")
        .await
        .unwrap();
    store
        .create_access_key("bob", "TAKENKEY000000000001", "bob-secret-00001")
        .await
        .unwrap();
    let text = r#"[[user]]
name = "alice"
[[user]]
name = "carol"
access_keys = [{ access_key = "TAKENKEY000000000001", secret_key = "carol-secret-0001" }]
"#;
    match boot(&store, text).await {
        Err(BootstrapError::Store { entry, source, .. }) => {
            assert_eq!(entry, r#"user "carol""#);
            assert!(
                matches!(source, StoreError::EntityAlreadyExists),
                "{source:?}"
            );
        }
        other => panic!("{other:?}"),
    }
    store.get_user("alice").await.unwrap();
    assert!(matches!(
        store.get_user("carol").await,
        Err(StoreError::NoSuchEntity)
    ));
}

fn temp_file(dir: &TempDir, name: &str, contents: &[u8]) -> PathBuf {
    let path = dir.path().join(name);
    std::fs::write(&path, contents).unwrap();
    path
}

#[tokio::test]
async fn oversized_and_missing_files() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let missing = dir.path().join("missing.toml");
    let err = bootstrap::run(&store, &missing, &settings())
        .await
        .unwrap_err();
    assert!(matches!(err, BootstrapError::Read { .. }), "{err:?}");
    assert!(err.is_invalid_file());

    let mut big = vec![b'#'; 1_048_577];
    big[1_048_576] = b'\n';
    let path = temp_file(&dir, "big.toml", &big);
    let err = bootstrap::run(&store, &path, &settings())
        .await
        .unwrap_err();
    assert!(matches!(err, BootstrapError::TooLarge { .. }), "{err:?}");
    assert!(err.is_invalid_file());

    let path = temp_file(&dir, "max.toml", &vec![b'#'; 1_048_576]);
    assert_eq!(
        bootstrap::run(&store, &path, &settings()).await.unwrap(),
        Report::default()
    );
}

#[tokio::test]
async fn run_reads_parses_and_applies() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let path = temp_file(&dir, "bootstrap.toml", EXAMPLE.as_bytes());
    let report = bootstrap::run(&store, &path, &settings()).await.unwrap();
    assert_eq!(report.created.len(), 3);
    let err = bootstrap::run(
        &store,
        &temp_file(&dir, "bad.toml", b"[[user]]\nname='a b'"),
        &settings(),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("bad.toml"), "{err}");
    assert!(err.is_invalid_file());
}

#[tokio::test]
async fn an_existing_entity_must_match_the_declared_name_exactly() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    store
        .create_user("ghost", "AIDAGHOST00000000001")
        .await
        .unwrap();
    store
        .create_role(NewRole {
            name: "keeper".into(),
            unique_id: "AROAKEEPER0000000001".into(),
            trust_policy: canonical(
                r#"{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::000000000000:root"},"Action":"sts:AssumeRole"}]}"#,
                PolicyKind::Trust,
            ),
            description: None,
            max_session_secs: 3600,
        })
        .await
        .unwrap();
    for (text, entry, stored) in [
        ("[[user]]\nname = \"Ghost\"", r#"user "Ghost""#, "ghost"),
        (
            "[[role]]\nname = \"Keeper\"\ntrust_policy = '''{\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"AWS\":\"arn:aws:iam::000000000000:root\"},\"Action\":\"sts:AssumeRole\"}]}'''",
            r#"role "Keeper""#,
            "keeper",
        ),
    ] {
        match boot(&store, &format!("{text}\n[[bucket]]\nname = \"later\"")).await {
            Err(BootstrapError::Invalid {
                entry: e, message, ..
            }) => {
                assert_eq!(e, entry);
                assert_eq!(message, format!("exists as \"{stored}\""));
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(store.list_buckets().await.unwrap().is_empty());
    let report = boot(&store, "[[user]]\nname = \"ghost\"").await.unwrap();
    assert_eq!(report.existing, entries(&[r#"user "ghost""#]));
}

#[tokio::test]
async fn a_session_shaped_key_id_is_seeded_and_collisions_are_caught() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let text = r#"[[user]]
name = "temp"
access_keys = [{ access_key = "ASIAEXAMPLE000000001", secret_key = "temp-secret-00001" }]
"#;
    boot(&store, text).await.unwrap();
    assert_eq!(
        store
            .secret_key("ASIAEXAMPLE000000001")
            .await
            .unwrap()
            .as_deref(),
        Some("temp-secret-00001")
    );

    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    store
        .create_user("bob", "AIDABOB0000000000001")
        .await
        .unwrap();
    store
        .create_session(NewSession {
            access_key_id: "ASIAEXAMPLE000000001".into(),
            secret_key: "session-secret-0001".into(),
            token_sha256: [7; 32],
            expires: SystemTime::now() + Duration::from_secs(3600),
            owner: SessionOwner::User { name: "bob".into() },
            session_policy: None,
        })
        .await
        .unwrap();
    match boot(&store, text).await {
        Err(BootstrapError::Store { entry, source, .. }) => {
            assert_eq!(entry, r#"user "temp""#);
            assert!(
                matches!(source, StoreError::EntityAlreadyExists),
                "{source:?}"
            );
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        store.get_user("temp").await,
        Err(StoreError::NoSuchEntity)
    ));
}

#[tokio::test]
async fn a_file_that_is_not_utf8_is_a_read_error() {
    let dir = TempDir::new().unwrap();
    let store = open(&dir);
    let path = temp_file(&dir, "latin1.toml", b"[[user]]\nname = \"caf\xe9\"\n");
    let err = bootstrap::run(&store, &path, &settings())
        .await
        .unwrap_err();
    assert!(matches!(err, BootstrapError::Read { .. }), "{err:?}");
    assert!(err.is_invalid_file());
    assert!(err.to_string().contains("latin1.toml"), "{err}");
}
