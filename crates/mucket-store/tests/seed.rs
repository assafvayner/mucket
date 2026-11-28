use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mucket_store::{
    Entity, IamRole, IamUser, MAX_ROLE_POLICY_CHARS, MAX_USER_POLICY_CHARS, NewRole, NewSession,
    ObjectMeta, PublicAccessBlock, SeedBucket, SeedKey, SeedPolicy, SeedRole, SeedUser, Seeded,
    SessionOwner, Store, StoreError, StoreOptions, VersionSelector, Versioning,
};

fn open(dir: &Path) -> Store {
    Store::open(
        dir,
        StoreOptions {
            fsync: false,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

fn key(id: &str) -> SeedKey {
    SeedKey {
        access_key_id: id.to_owned(),
        secret_key: format!("secret-of-{id}"),
    }
}

fn policy(name: &str, document: &str) -> SeedPolicy {
    SeedPolicy {
        name: name.to_owned(),
        document: document.to_owned(),
        counted_chars: document.chars().count(),
    }
}

fn user(name: &str, keys: &[&str], policies: &[(&str, &str)]) -> SeedUser {
    SeedUser {
        name: name.to_owned(),
        unique_id: format!("AIDA{}", name.to_uppercase()),
        keys: keys.iter().map(|k| key(k)).collect(),
        policies: policies.iter().map(|(n, d)| policy(n, d)).collect(),
    }
}

fn new_role(name: &str, trust: &str) -> NewRole {
    NewRole {
        name: name.to_owned(),
        unique_id: format!("AROA{}", name.to_uppercase()),
        trust_policy: trust.to_owned(),
        description: Some(format!("role {name}")),
        max_session_secs: 7200,
    }
}

fn role(name: &str, trust: &str, policies: &[(&str, &str)]) -> SeedRole {
    SeedRole {
        role: new_role(name, trust),
        policies: policies.iter().map(|(n, d)| policy(n, d)).collect(),
    }
}

fn bucket(name: &str) -> SeedBucket {
    SeedBucket {
        name: name.to_owned(),
        versioning: None,
        public_access_block: None,
        policy: None,
        cors: None,
        website: None,
    }
}

fn configured_bucket(name: &str) -> SeedBucket {
    SeedBucket {
        versioning: Some(true),
        public_access_block: Some(PublicAccessBlock::ALL),
        policy: Some(format!(r#"{{"policy":"{name}"}}"#)),
        cors: Some(r#"{"rules":["cors"]}"#.to_owned()),
        website: Some(r#"{"index":"index.html"}"#.to_owned()),
        ..bucket(name)
    }
}

fn session(id: &str, user: &str) -> NewSession {
    NewSession {
        access_key_id: id.to_owned(),
        secret_key: "session-secret".to_owned(),
        token_sha256: [7; 32],
        expires: UNIX_EPOCH + Duration::from_secs(4_000_000_000),
        owner: SessionOwner::User {
            name: user.to_owned(),
        },
        session_policy: None,
    }
}

fn names(items: impl IntoIterator<Item = String>) -> Vec<String> {
    items.into_iter().collect()
}

#[derive(Debug, PartialEq)]
struct UserState {
    user: IamUser,
    keys: Vec<(String, SystemTime, Option<String>)>,
    policies: Vec<(String, String)>,
}

#[derive(Debug, PartialEq)]
struct RoleState {
    role: IamRole,
    policies: Vec<(String, String)>,
}

#[derive(Debug, PartialEq)]
struct BucketState {
    id: i64,
    uuid: String,
    name: String,
    created: SystemTime,
    versioning: Versioning,
    policy: Option<String>,
    public_access_block: Option<PublicAccessBlock>,
    cors: Option<String>,
    website: Option<String>,
    encryption: Option<String>,
}

#[derive(Debug, PartialEq)]
struct State {
    users: Vec<UserState>,
    roles: Vec<RoleState>,
    buckets: Vec<BucketState>,
}

async fn state(s: &Store) -> State {
    let mut users = Vec::new();
    for user in s.list_users(None, 1000).await.unwrap().items {
        let mut keys = Vec::new();
        for k in s
            .list_access_keys(&user.name, None, 1000)
            .await
            .unwrap()
            .items
        {
            let secret = s.secret_key(&k.access_key_id).await.unwrap();
            keys.push((k.access_key_id, k.created, secret));
        }
        let owner = Entity::User(&user.name);
        let mut policies = Vec::new();
        for p in s.list_policies(owner, None, 1000).await.unwrap().items {
            let doc = s.get_policy(owner, &p).await.unwrap();
            policies.push((p, doc));
        }
        users.push(UserState {
            user,
            keys,
            policies,
        });
    }
    let mut roles = Vec::new();
    for role in s.list_roles(None, 1000).await.unwrap().items {
        let owner = Entity::Role(&role.name);
        let mut policies = Vec::new();
        for p in s.list_policies(owner, None, 1000).await.unwrap().items {
            let doc = s.get_policy(owner, &p).await.unwrap();
            policies.push((p, doc));
        }
        roles.push(RoleState { role, policies });
    }
    let mut buckets = Vec::new();
    for b in s.list_buckets().await.unwrap() {
        buckets.push(BucketState {
            cors: s.bucket_cors(&b.name).await.unwrap(),
            website: s.bucket_website(&b).await.unwrap(),
            encryption: s.bucket_encryption(&b).await.unwrap(),
            id: b.id,
            uuid: b.uuid,
            name: b.name,
            created: b.created,
            versioning: b.versioning,
            policy: b.policy.as_deref().map(str::to_owned),
            public_access_block: b.public_access_block,
        });
    }
    State {
        users,
        roles,
        buckets,
    }
}

#[tokio::test]
async fn seed_user_creates_everything_in_one_step() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let alice = user(
        "alice",
        &["K1", "K2"],
        &[("a", r#"{"a":1}"#), ("b", r#"{"b":2}"#)],
    );
    assert_eq!(s.seed_user(alice).await.unwrap(), Seeded::Created);

    let got = s.get_user("alice").await.unwrap();
    assert_eq!(got.name, "alice");
    assert_eq!(got.unique_id, "AIDAALICE");
    let keys = s.list_access_keys("alice", None, 100).await.unwrap().items;
    assert_eq!(
        names(keys.iter().map(|k| k.access_key_id.clone())),
        ["K1", "K2"]
    );
    assert!(keys.iter().all(|k| k.created == got.created));
    assert_eq!(
        s.get_policy(Entity::User("alice"), "a").await.unwrap(),
        r#"{"a":1}"#
    );
    assert_eq!(
        s.get_policy(Entity::User("alice"), "b").await.unwrap(),
        r#"{"b":2}"#
    );
    assert_eq!(
        s.secret_key("K1").await.unwrap().as_deref(),
        Some("secret-of-K1")
    );
    let owner = s.credential("K2").await.unwrap().unwrap().owner;
    assert!(
        matches!(owner, mucket_store::CredentialOwner::User { ref user, ref policies }
            if user.name == "alice" && policies.len() == 2),
        "{owner:?}"
    );
}

#[tokio::test]
async fn seed_user_leaves_an_existing_user_untouched() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let bob = s.create_user("bob", "AIDABOB").await.unwrap();
    s.create_access_key("bob", "K1", "sk1").await.unwrap();
    s.put_policy(Entity::User("bob"), "p", "A").await.unwrap();
    let before = state(&s).await;

    for name in ["bob", "BOB"] {
        let seed = SeedUser {
            unique_id: "AIDAOTHER".to_owned(),
            ..user(name, &["K2"], &[("p", "B"), ("q", "Q")])
        };
        assert_eq!(s.seed_user(seed).await.unwrap(), Seeded::Exists, "{name}");
    }

    let keys = s.list_access_keys("bob", None, 100).await.unwrap().items;
    assert_eq!(names(keys.into_iter().map(|k| k.access_key_id)), ["K1"]);
    assert_eq!(s.get_policy(Entity::User("bob"), "p").await.unwrap(), "A");
    let r = s.get_policy(Entity::User("bob"), "q").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    assert_eq!(s.get_user("bob").await.unwrap(), bob);
    assert_eq!(s.secret_key("K2").await.unwrap(), None);
    assert_eq!(state(&s).await, before);
}

#[tokio::test]
async fn seed_user_with_a_deleted_key_does_not_recreate_it() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let seed = user("dora", &["K1", "K2"], &[("p", "P")]);
    assert_eq!(s.seed_user(seed.clone()).await.unwrap(), Seeded::Created);
    s.delete_access_key("dora", "K2").await.unwrap();
    s.put_policy(Entity::User("dora"), "p", "CHANGED")
        .await
        .unwrap();
    let before = state(&s).await;
    assert_eq!(s.seed_user(seed).await.unwrap(), Seeded::Exists);
    assert_eq!(state(&s).await, before);
    assert_eq!(s.secret_key("K2").await.unwrap(), None);
}

#[tokio::test]
async fn seed_user_with_a_taken_key_writes_nothing() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("bob", "AIDABOB").await.unwrap();
    s.create_access_key("bob", "K1", "sk1").await.unwrap();
    s.create_session(session("ASIASESSION", "bob"))
        .await
        .unwrap();
    let before = state(&s).await;

    for taken in ["K1", "ASIASESSION"] {
        let r = s
            .seed_user(user("carol", &["K9", taken], &[("p", "P")]))
            .await;
        assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
        let r = s.get_user("carol").await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
        assert_eq!(s.secret_key("K9").await.unwrap(), None);
        assert_eq!(state(&s).await, before);
    }
    assert_eq!(s.secret_key("K1").await.unwrap().as_deref(), Some("sk1"));
    assert_eq!(
        s.secret_key("ASIASESSION").await.unwrap().as_deref(),
        Some("session-secret")
    );

    let r = s.seed_user(user("carol", &["K9", "K9"], &[])).await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
    let r = s
        .seed_user(SeedUser {
            unique_id: "AIDABOB".to_owned(),
            ..user("carol", &["K9"], &[])
        })
        .await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
    assert_eq!(state(&s).await, before);
}

#[tokio::test]
async fn seed_limits_are_the_iam_limits() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let r = s.seed_user(user("ann", &["K1", "K2", "K3"], &[])).await;
    assert!(matches!(r, Err(StoreError::LimitExceeded)), "{r:?}");

    let half = MAX_USER_POLICY_CHARS / 2;
    let over = SeedUser {
        policies: vec![
            SeedPolicy {
                counted_chars: half,
                ..policy("a", "A")
            },
            SeedPolicy {
                counted_chars: MAX_USER_POLICY_CHARS - half + 1,
                ..policy("b", "B")
            },
        ],
        ..user("ann", &["K1"], &[])
    };
    let r = s.seed_user(over.clone()).await;
    assert!(matches!(r, Err(StoreError::LimitExceeded)), "{r:?}");
    assert!(matches!(
        s.get_user("ann").await,
        Err(StoreError::NoSuchEntity)
    ));
    assert_eq!(s.secret_key("K1").await.unwrap(), None);

    let mut fits = over;
    fits.policies[1].counted_chars -= 1;
    assert_eq!(s.seed_user(fits).await.unwrap(), Seeded::Created);

    let over = SeedRole {
        policies: vec![
            SeedPolicy {
                counted_chars: MAX_ROLE_POLICY_CHARS,
                ..policy("a", "A")
            },
            SeedPolicy {
                counted_chars: 1,
                ..policy("b", "B")
            },
        ],
        ..role("r", "T", &[])
    };
    let r = s.seed_role(over.clone()).await;
    assert!(matches!(r, Err(StoreError::LimitExceeded)), "{r:?}");
    assert!(matches!(
        s.get_role("r").await,
        Err(StoreError::NoSuchEntity)
    ));
    let mut fits = over;
    fits.policies.pop();
    assert_eq!(s.seed_role(fits).await.unwrap(), Seeded::Created);
}

#[tokio::test]
async fn seed_role_creates_or_leaves() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let seed = role("r", "TRUST", &[("a", "A"), ("b", "B")]);
    assert_eq!(s.seed_role(seed).await.unwrap(), Seeded::Created);
    let got = s.get_role("r").await.unwrap();
    assert_eq!(got.name, "r");
    assert_eq!(got.unique_id, "AROAR");
    assert_eq!(got.trust_policy, "TRUST");
    assert_eq!(got.description.as_deref(), Some("role r"));
    assert_eq!(got.max_session_secs, 7200);
    assert_eq!(s.get_policy(Entity::Role("r"), "a").await.unwrap(), "A");
    assert_eq!(s.get_policy(Entity::Role("r"), "b").await.unwrap(), "B");
    let before = state(&s).await;

    for name in ["r", "R"] {
        let again = SeedRole {
            role: NewRole {
                unique_id: "AROAOTHER".to_owned(),
                ..new_role(name, "OTHER TRUST")
            },
            policies: vec![policy("a", "CHANGED"), policy("c", "C")],
        };
        assert_eq!(s.seed_role(again).await.unwrap(), Seeded::Exists, "{name}");
    }
    assert_eq!(state(&s).await, before);
    assert_eq!(s.get_role("r").await.unwrap(), got);

    let r = s
        .seed_role(SeedRole {
            role: NewRole {
                unique_id: "AROAR".to_owned(),
                ..new_role("other", "T")
            },
            policies: vec![policy("a", "A")],
        })
        .await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
    assert_eq!(state(&s).await, before);
}

#[tokio::test]
async fn seed_bucket_sets_its_configuration_atomically() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let seed = configured_bucket("b");
    assert_eq!(s.seed_bucket(seed.clone()).await.unwrap(), Seeded::Created);

    let b = s.get_bucket("b").await.unwrap();
    assert_eq!(b.versioning, Versioning::Enabled);
    assert_eq!(b.policy.as_deref(), seed.policy.as_deref());
    assert_eq!(b.public_access_block, Some(PublicAccessBlock::ALL));
    assert_eq!(s.bucket_cors("b").await.unwrap(), seed.cors);
    assert_eq!(s.bucket_website(&b).await.unwrap(), seed.website);
    assert_eq!(s.bucket_encryption(&b).await.unwrap(), None);

    let dir = d.path().join("blobs").join(&b.uuid);
    let mut prefixes: Vec<String> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    prefixes.sort();
    let expected: Vec<String> = (0..=255u8).map(|i| format!("{i:02x}")).collect();
    assert_eq!(prefixes, expected);

    let mut w = s.begin_blob().await.unwrap();
    w.write(b"hello").await.unwrap();
    let v = s
        .put_object(&b, "k", w.finish().await.unwrap(), ObjectMeta::default())
        .await
        .unwrap();
    assert_eq!(
        s.head_object(&b, "k", &VersionSelector::Latest)
            .await
            .unwrap()
            .size,
        5
    );
    assert_ne!(v.version_id, mucket_store::NULL_VERSION_ID);

    for (name, versioning, state) in [
        ("plain", None, Versioning::Unversioned),
        ("suspended", Some(false), Versioning::Suspended),
    ] {
        let seed = SeedBucket {
            versioning,
            ..bucket(name)
        };
        assert_eq!(s.seed_bucket(seed).await.unwrap(), Seeded::Created);
        let b = s.get_bucket(name).await.unwrap();
        assert_eq!(b.versioning, state, "{name}");
        assert_eq!(b.policy, None);
        assert_eq!(b.public_access_block, None);
        assert_eq!(s.bucket_cors(name).await.unwrap(), None);
        assert_eq!(s.bucket_website(&b).await.unwrap(), None);
    }
}

#[tokio::test]
async fn seed_bucket_leaves_an_existing_bucket_untouched() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let c = s.create_bucket("c").await.unwrap();
    s.set_bucket_policy(&c, Some("P1".to_owned()))
        .await
        .unwrap();
    let before = state(&s).await;

    let seed = SeedBucket {
        policy: Some("P2".to_owned()),
        versioning: Some(true),
        cors: Some("CORS".to_owned()),
        ..configured_bucket("c")
    };
    assert_eq!(s.seed_bucket(seed).await.unwrap(), Seeded::Exists);

    let got = s.get_bucket("c").await.unwrap();
    assert_eq!(got.policy.as_deref(), Some("P1"));
    assert_eq!(got.versioning, Versioning::Unversioned);
    assert_eq!(got.public_access_block, None);
    assert_eq!(s.bucket_cors("c").await.unwrap(), None);
    assert_eq!(got.uuid, c.uuid);
    assert_eq!(state(&s).await, before);
    let dirs = fs::read_dir(d.path().join("blobs")).unwrap().count();
    assert_eq!(dirs, 1, "a seed over an existing bucket made a blob dir");
}

#[tokio::test]
async fn a_failed_bucket_seed_leaves_nothing() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let blobs = d.path().join("blobs");
    let mode = fs::metadata(&blobs).unwrap().permissions().mode();
    fs::set_permissions(&blobs, fs::Permissions::from_mode(0o500)).unwrap();
    if fs::create_dir(blobs.join("probe")).is_ok() {
        fs::set_permissions(&blobs, fs::Permissions::from_mode(mode)).unwrap();
        eprintln!("skipping: running as root");
        return;
    }
    let r = s.seed_bucket(configured_bucket("b")).await;
    fs::set_permissions(&blobs, fs::Permissions::from_mode(mode)).unwrap();
    assert!(matches!(r, Err(StoreError::Io(_))), "{r:?}");
    assert!(matches!(
        s.get_bucket("b").await,
        Err(StoreError::NoSuchBucket)
    ));
    assert_eq!(fs::read_dir(&blobs).unwrap().count(), 0);

    assert_eq!(
        s.seed_bucket(configured_bucket("b")).await.unwrap(),
        Seeded::Created
    );
    assert_eq!(
        s.get_bucket("b").await.unwrap().versioning,
        Versioning::Enabled
    );
}

async fn seed_all(s: &Store) -> [Seeded; 3] {
    [
        s.seed_user(user("alice", &["K1"], &[("p", "P")]))
            .await
            .unwrap(),
        s.seed_role(role("r", "T", &[("p", "P")])).await.unwrap(),
        s.seed_bucket(configured_bucket("b")).await.unwrap(),
    ]
}

#[tokio::test]
async fn seeding_twice_changes_nothing() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    assert_eq!(seed_all(&s).await, [Seeded::Created; 3]);
    let once = state(&s).await;
    assert_eq!(seed_all(&s).await, [Seeded::Exists; 3]);
    assert_eq!(state(&s).await, once);
}

#[tokio::test]
async fn seeds_survive_reopen() {
    let d = tempfile::tempdir().unwrap();
    let before = {
        let s = Store::open(d.path(), StoreOptions::default()).unwrap();
        assert_eq!(seed_all(&s).await, [Seeded::Created; 3]);
        state(&s).await
    };
    let s = Store::open(d.path(), StoreOptions::default()).unwrap();
    assert_eq!(state(&s).await, before);
    assert_eq!(seed_all(&s).await, [Seeded::Exists; 3]);
    assert_eq!(state(&s).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_seeds_of_one_name_create_once() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let tasks: Vec<_> = (0..8)
        .map(|i| {
            let s = s.clone();
            tokio::spawn(async move {
                let u = s
                    .seed_user(user(if i % 2 == 0 { "eve" } else { "EVE" }, &["K1"], &[]))
                    .await
                    .unwrap();
                let b = s.seed_bucket(bucket("shared")).await.unwrap();
                (u, b)
            })
        })
        .collect();
    let mut results = Vec::new();
    for t in tasks {
        results.push(t.await.unwrap());
    }
    let created = |pick: fn(&(Seeded, Seeded)) -> Seeded| {
        results
            .iter()
            .filter(|r| pick(r) == Seeded::Created)
            .count()
    };
    assert_eq!(created(|r| r.0), 1);
    assert_eq!(created(|r| r.1), 1);
    assert_eq!(s.list_users(None, 100).await.unwrap().items.len(), 1);
    assert_eq!(s.list_buckets().await.unwrap().len(), 1);
    assert_eq!(fs::read_dir(d.path().join("blobs")).unwrap().count(), 1);
}

#[test]
fn seed_debug_hides_secret_keys() {
    let u = user("alice", &["K1"], &[]);
    let shown = format!("{u:?} {:?}", u.keys[0]);
    assert!(!shown.contains("secret-of-K1"), "{shown}");
    assert!(
        shown.contains("K1") && shown.contains("<redacted>"),
        "{shown}"
    );
}
