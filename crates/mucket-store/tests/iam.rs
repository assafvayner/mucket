use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mucket_store::{
    AccessKeyInfo, Credential, CredentialOwner, Entity, IamRole, IamUser, NewRole, NewSession,
    Page, SessionInfo, SessionOwner, Store, StoreError, StoreOptions,
};

fn open_with(dir: &Path, fsync: bool) -> Store {
    Store::open(
        dir,
        StoreOptions {
            fsync,
            ..StoreOptions::default()
        },
    )
    .unwrap()
}

fn open(dir: &Path) -> Store {
    open_with(dir, false)
}

fn t(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

fn new_role(name: &str, description: Option<&str>) -> NewRole {
    NewRole {
        name: name.to_owned(),
        unique_id: format!("AROA{}", name.to_uppercase()),
        trust_policy: format!(r#"{{"trust":"{name}"}}"#),
        description: description.map(str::to_owned),
        max_session_secs: 7200,
    }
}

fn session(id: &str, owner: SessionOwner, expires: SystemTime) -> NewSession {
    NewSession {
        access_key_id: id.to_owned(),
        secret_key: format!("secret-of-{id}"),
        token_sha256: [id.len() as u8; 32],
        expires,
        owner,
        session_policy: None,
    }
}

fn user_owner(name: &str) -> SessionOwner {
    SessionOwner::User {
        name: name.to_owned(),
    }
}

fn role_owner(name: &str, session_name: &str) -> SessionOwner {
    SessionOwner::Role {
        name: name.to_owned(),
        session_name: session_name.to_owned(),
    }
}

fn names<T>(page: &Page<T>, name: impl Fn(&T) -> &str) -> Vec<String> {
    page.items.iter().map(|i| name(i).to_owned()).collect()
}

#[tokio::test]
async fn user_lifecycle() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let before = SystemTime::now();
    let alice = s.create_user("alice", "AIDAALICE").await.unwrap();
    assert_eq!(alice.name, "alice");
    assert_eq!(alice.unique_id, "AIDAALICE");
    let age = alice
        .created
        .duration_since(before - Duration::from_secs(5))
        .unwrap();
    assert!(age < Duration::from_secs(10), "{age:?}");
    assert_eq!(s.get_user("alice").await.unwrap(), alice);
    for dup in ["alice", "ALICE"] {
        let r = s.create_user(dup, "AIDAOTHER").await;
        assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{dup}");
    }
    // unverified: names are unique and looked up ignoring case, keeping the stored spelling.
    assert_eq!(s.get_user("ALICE").await.unwrap(), alice);
    s.create_access_key("Alice", "AKIAALICE", "secret")
        .await
        .unwrap();
    s.put_policy(Entity::User("aLICE"), "p", "{}")
        .await
        .unwrap();
    s.delete_policy(Entity::User("alice"), "p").await.unwrap();
    s.delete_access_key("ALICE", "AKIAALICE").await.unwrap();
    s.delete_user("Alice").await.unwrap();
    let r = s.get_user("alice").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    let r = s.delete_user("alice").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
}

#[tokio::test]
async fn delete_user_conflicts() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("alice", "AIDAALICE").await.unwrap();
    s.create_access_key("alice", "AKIA1", "sk1").await.unwrap();
    s.put_policy(Entity::User("alice"), "p", "{}")
        .await
        .unwrap();
    let r = s.delete_user("alice").await;
    assert!(
        matches!(r, Err(StoreError::DeleteConflict("access keys"))),
        "{r:?}"
    );
    s.delete_access_key("alice", "AKIA1").await.unwrap();
    let r = s.delete_user("alice").await;
    assert!(
        matches!(r, Err(StoreError::DeleteConflict("policies"))),
        "{r:?}"
    );
    s.delete_policy(Entity::User("alice"), "p").await.unwrap();
    s.delete_user("alice").await.unwrap();
}

#[tokio::test]
async fn access_keys() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("alice", "AIDAALICE").await.unwrap();
    s.create_user("bob", "AIDABOB").await.unwrap();
    let k2 = s.create_access_key("alice", "AKIA2", "sk2").await.unwrap();
    let k1 = s.create_access_key("alice", "AKIA1", "sk1").await.unwrap();
    assert_eq!(k1.access_key_id, "AKIA1");
    assert_eq!(k1.user_name, "alice");
    let r = s.create_access_key("alice", "AKIA3", "sk3").await;
    assert!(matches!(r, Err(StoreError::LimitExceeded)), "{r:?}");
    let listed = s.list_access_keys("alice", None, 100).await.unwrap();
    assert_eq!(listed.items, [k1.clone(), k2.clone()]);
    assert_eq!(listed.next, None);
    assert_eq!(s.secret_key("AKIA1").await.unwrap().as_deref(), Some("sk1"));
    assert_eq!(s.secret_key("AKIA2").await.unwrap().as_deref(), Some("sk2"));
    let r = s.delete_access_key("bob", "AKIA1").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    s.delete_access_key("alice", "AKIA1").await.unwrap();
    assert_eq!(s.secret_key("AKIA1").await.unwrap(), None);
    let r = s.delete_access_key("alice", "AKIA1").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    let r = s.create_access_key("carol", "AKIA4", "sk4").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    let r = s.list_access_keys("carol", None, 100).await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    let r = s.create_access_key("bob", "AKIA2", "other").await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
}

#[tokio::test]
async fn inline_policies_for_users_and_roles() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("same", "AIDASAME").await.unwrap();
    s.create_role(new_role("same", None)).await.unwrap();
    for (owner, tag) in [(Entity::User("same"), "u"), (Entity::Role("same"), "r")] {
        s.put_policy(owner, "p2", &format!("{tag}-two"))
            .await
            .unwrap();
        s.put_policy(owner, "p1", "old").await.unwrap();
        s.put_policy(owner, "p1", &format!("{tag}-one"))
            .await
            .unwrap();
        assert_eq!(
            s.get_policy(owner, "p1").await.unwrap(),
            format!("{tag}-one")
        );
        let listed = s.list_policies(owner, None, 100).await.unwrap();
        assert_eq!(listed.items, ["p1", "p2"]);
        assert_eq!(listed.next, None);
    }
    for (owner, tag) in [(Entity::User("same"), "u"), (Entity::Role("same"), "r")] {
        assert_eq!(
            s.get_policy(owner, "p2").await.unwrap(),
            format!("{tag}-two")
        );
        s.delete_policy(owner, "p1").await.unwrap();
        let r = s.get_policy(owner, "p1").await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
        let r = s.delete_policy(owner, "p1").await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
        assert_eq!(
            s.list_policies(owner, None, 100).await.unwrap().items,
            ["p2"]
        );
    }
    for owner in [Entity::User("missing"), Entity::Role("missing")] {
        let r = s.put_policy(owner, "p", "{}").await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{owner:?}");
        let r = s.get_policy(owner, "p").await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{owner:?}");
        let r = s.list_policies(owner, None, 100).await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{owner:?}");
    }
}

#[tokio::test]
async fn inline_policy_total_is_capped() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("alice", "AIDAALICE").await.unwrap();
    s.create_role(new_role("r", None)).await.unwrap();
    for owner in [Entity::User("alice"), Entity::Role("r")] {
        s.put_policy_within(owner, "a", "a-long-stored-document", 6, 10)
            .await
            .unwrap();
        s.put_policy_within(owner, "b", "b", 4, 10).await.unwrap();
        let r = s.put_policy_within(owner, "c", "c", 1, 10).await;
        assert!(matches!(r, Err(StoreError::LimitExceeded)), "{r:?}");
        s.put_policy_within(owner, "a", "a2", 5, 10).await.unwrap();
        s.put_policy_within(owner, "c", "c", 1, 10).await.unwrap();
        let r = s.put_policy_within(owner, "a", "a3", 6, 10).await;
        assert!(matches!(r, Err(StoreError::LimitExceeded)), "{r:?}");
        assert_eq!(s.get_policy(owner, "a").await.unwrap(), "a2");
        assert_eq!(
            s.list_policies(owner, None, 10).await.unwrap().items,
            ["a", "b", "c"]
        );
    }
    let r = s
        .put_policy_within(Entity::User("bob"), "a", "1", 1, 10)
        .await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
}

#[tokio::test]
async fn role_lifecycle() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let before = SystemTime::now();
    let r1 = s
        .create_role(new_role("r1", Some("first role")))
        .await
        .unwrap();
    assert_eq!(r1.name, "r1");
    assert_eq!(r1.unique_id, "AROAR1");
    assert_eq!(r1.trust_policy, r#"{"trust":"r1"}"#);
    assert_eq!(r1.description.as_deref(), Some("first role"));
    assert_eq!(r1.max_session_secs, 7200);
    assert!(r1.created >= before - Duration::from_secs(5));
    let r2 = s.create_role(new_role("r2", None)).await.unwrap();
    assert_eq!(r2.description, None);
    assert_eq!(s.get_role("r1").await.unwrap(), r1);
    assert_eq!(s.get_role("r2").await.unwrap(), r2);
    assert_eq!(s.get_role("R1").await.unwrap(), r1);
    let r = s.create_role(new_role("R1", None)).await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
    s.put_policy(Entity::Role("r1"), "p", "{}").await.unwrap();
    let r = s.delete_role("r1").await;
    assert!(
        matches!(r, Err(StoreError::DeleteConflict("policies"))),
        "{r:?}"
    );
    s.delete_policy(Entity::Role("r1"), "p").await.unwrap();
    s.delete_role("r1").await.unwrap();
    let r = s.get_role("r1").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    let r = s.delete_role("r1").await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
}

#[tokio::test]
async fn pagination() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    for i in [3, 1, 5, 2, 4] {
        s.create_user(&format!("u{i}"), &format!("AIDA{i}"))
            .await
            .unwrap();
        s.create_role(new_role(&format!("u{i}"), None))
            .await
            .unwrap();
    }
    for i in [3, 1, 5, 2, 4] {
        s.put_policy(Entity::User("u1"), &format!("u{i}"), "{}")
            .await
            .unwrap();
    }
    let pages = [
        (None, vec!["u1", "u2"], Some("u2")),
        (Some("u2"), vec!["u3", "u4"], Some("u4")),
        (Some("u4"), vec!["u5"], None),
    ];
    for (after, want, next) in &pages {
        let users = s.list_users(*after, 2).await.unwrap();
        assert_eq!(names(&users, |u| &u.name), *want, "users after {after:?}");
        assert_eq!(users.next.as_deref(), *next, "users after {after:?}");
        let roles = s.list_roles(*after, 2).await.unwrap();
        assert_eq!(names(&roles, |r| &r.name), *want, "roles after {after:?}");
        assert_eq!(roles.next.as_deref(), *next, "roles after {after:?}");
        let policies = s
            .list_policies(Entity::User("u1"), *after, 2)
            .await
            .unwrap();
        assert_eq!(policies.items, *want, "policies after {after:?}");
        assert_eq!(policies.next.as_deref(), *next, "policies after {after:?}");
    }
    s.create_user("U0", "AIDAU0").await.unwrap();
    let all = s.list_users(None, 100).await.unwrap();
    assert_eq!(
        names(&all, |u| &u.name),
        ["U0", "u1", "u2", "u3", "u4", "u5"]
    );

    s.create_access_key("u1", "AKIAB", "b").await.unwrap();
    s.create_access_key("u1", "AKIAA", "a").await.unwrap();
    let first = s.list_access_keys("u1", None, 1).await.unwrap();
    assert_eq!(names(&first, |k| &k.access_key_id), ["AKIAA"]);
    assert_eq!(first.next.as_deref(), Some("AKIAA"));
    let second = s.list_access_keys("u1", Some("AKIAA"), 1).await.unwrap();
    assert_eq!(names(&second, |k| &k.access_key_id), ["AKIAB"]);
    assert_eq!(second.next, None);
}

#[tokio::test]
async fn credential_lookup() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    let alice = s.create_user("alice", "AIDAALICE").await.unwrap();
    s.put_policy(Entity::User("alice"), "b", "doc2")
        .await
        .unwrap();
    s.put_policy(Entity::User("alice"), "a", "doc1")
        .await
        .unwrap();
    s.create_access_key("alice", "AKIA1", "sk1").await.unwrap();
    let role = s.create_role(new_role("r", Some("d"))).await.unwrap();
    s.put_policy(Entity::Role("r"), "rp", "role-doc")
        .await
        .unwrap();

    let user_policies = vec!["doc1".to_owned(), "doc2".to_owned()];
    assert_eq!(
        s.credential("AKIA1").await.unwrap(),
        Some(Credential {
            session: None,
            owner: CredentialOwner::User {
                user: alice.clone(),
                policies: user_policies.clone(),
            },
        })
    );

    let user_session = session("ASIAUSER", user_owner("alice"), t(4_000_000_000_000));
    s.create_session(user_session.clone()).await.unwrap();
    assert_eq!(
        s.credential("ASIAUSER").await.unwrap(),
        Some(Credential {
            session: Some(SessionInfo {
                token_sha256: user_session.token_sha256,
                expires: user_session.expires,
            }),
            owner: CredentialOwner::User {
                user: alice.clone(),
                policies: user_policies,
            },
        })
    );

    let mut role_session = session("ASIAROLE01", role_owner("r", "s1"), t(1_000));
    role_session.session_policy = Some("session-doc".to_owned());
    s.create_session(role_session.clone()).await.unwrap();
    assert_eq!(
        s.credential("ASIAROLE01").await.unwrap(),
        Some(Credential {
            session: Some(SessionInfo {
                token_sha256: role_session.token_sha256,
                expires: t(1_000),
            }),
            owner: CredentialOwner::Role {
                role,
                session_name: "s1".to_owned(),
                policies: vec!["role-doc".to_owned()],
                session_policy: Some("session-doc".to_owned()),
            },
        })
    );

    assert_eq!(s.credential("AKIAUNKNOWN").await.unwrap(), None);
    assert_eq!(s.secret_key("AKIAUNKNOWN").await.unwrap(), None);
    assert_eq!(s.secret_key("AKIA1").await.unwrap().as_deref(), Some("sk1"));
    assert_eq!(
        s.secret_key("ASIAUSER").await.unwrap(),
        Some(user_session.secret_key)
    );
    assert_eq!(
        s.secret_key("ASIAROLE01").await.unwrap(),
        Some(role_session.secret_key)
    );
}

#[tokio::test]
async fn sessions_die_with_their_owner() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    assert!(s.foreign_keys_enabled().await.unwrap());
    s.create_role(new_role("r", None)).await.unwrap();
    s.create_user("alice", "AIDAALICE").await.unwrap();
    s.create_session(session("ASIAROLE", role_owner("r", "s"), t(1)))
        .await
        .unwrap();
    s.create_session(session("ASIAUSER1", user_owner("alice"), t(1)))
        .await
        .unwrap();
    assert!(s.credential("ASIAROLE").await.unwrap().is_some());
    s.delete_role("r").await.unwrap();
    assert_eq!(s.credential("ASIAROLE").await.unwrap(), None);
    assert_eq!(s.secret_key("ASIAROLE").await.unwrap(), None);
    assert!(s.credential("ASIAUSER1").await.unwrap().is_some());
    s.delete_user("alice").await.unwrap();
    assert_eq!(s.credential("ASIAUSER1").await.unwrap(), None);
    assert_eq!(s.secret_key("ASIAUSER1").await.unwrap(), None);

    let r = s
        .create_session(session("ASIAX", role_owner("r", "s"), t(1)))
        .await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
    let r = s
        .create_session(session("ASIAY", user_owner("alice"), t(1)))
        .await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
}

#[tokio::test]
async fn bound_sessions_check_the_owner_unique_id() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("alice", "AIDAOLD").await.unwrap();
    s.create_role(new_role("r", None)).await.unwrap();
    s.delete_user("alice").await.unwrap();
    s.create_user("alice", "AIDANEW").await.unwrap();
    s.delete_role("r").await.unwrap();
    let mut recreated = new_role("r", None);
    recreated.unique_id = "AROANEW".to_owned();
    s.create_role(recreated).await.unwrap();

    for (id, owner, unique_id) in [
        ("ASIAU1", user_owner("alice"), "AIDAOLD"),
        ("ASIAR1", role_owner("r", "s"), "AROAR"),
    ] {
        let r = s
            .create_session_bound(session(id, owner, t(1)), unique_id)
            .await;
        assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{id}: {r:?}");
        assert_eq!(s.credential(id).await.unwrap(), None, "{id}");
    }
    for (id, owner, unique_id) in [
        ("ASIAU2", user_owner("alice"), "AIDANEW"),
        ("ASIAR2", role_owner("r", "s"), "AROANEW"),
    ] {
        s.create_session_bound(session(id, owner, t(1)), unique_id)
            .await
            .unwrap();
        assert!(s.credential(id).await.unwrap().is_some(), "{id}");
    }
    let r = s
        .create_session_bound(session("ASIAU3", user_owner("bob"), t(1)), "AIDABOB")
        .await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
}

#[tokio::test]
async fn key_ids_share_one_namespace() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("alice", "AIDAALICE").await.unwrap();
    s.create_access_key("alice", "KEYA", "ska").await.unwrap();
    s.create_session(session("KEYS", user_owner("alice"), t(1)))
        .await
        .unwrap();

    let r = s
        .create_session(session("KEYA", user_owner("alice"), t(1)))
        .await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
    let r = s.create_access_key("alice", "KEYS", "other").await;
    assert!(matches!(r, Err(StoreError::EntityAlreadyExists)), "{r:?}");
    assert_eq!(s.secret_key("KEYA").await.unwrap().as_deref(), Some("ska"));
    assert_eq!(
        s.secret_key("KEYS").await.unwrap().as_deref(),
        Some("secret-of-KEYS")
    );
    let keys = s.list_access_keys("alice", None, 100).await.unwrap();
    assert_eq!(names(&keys, |k| &k.access_key_id), ["KEYA"]);
}

#[tokio::test]
async fn name_listings_use_a_binary_index() {
    let d = tempfile::tempdir().unwrap();
    drop(open(d.path()));
    let conn = rusqlite::Connection::open(d.path().join("meta.sqlite")).unwrap();
    for table in ["users", "roles"] {
        let mut stmt = conn
            .prepare(&format!(
                "EXPLAIN QUERY PLAN SELECT * FROM {table} \
                 WHERE name > 'a' COLLATE BINARY ORDER BY name COLLATE BINARY LIMIT 3"
            ))
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map([], |r| r.get(3))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.contains(&format!("{table}_name_binary"))),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|step| step.contains("TEMP B-TREE")),
            "{plan:?}"
        );
    }
}

#[tokio::test]
async fn purge_removes_only_old_sessions() {
    let d = tempfile::tempdir().unwrap();
    let s = open(d.path());
    s.create_user("alice", "AIDAALICE").await.unwrap();
    for (id, ms) in [("ASIA1", 1_000), ("ASIA2", 2_000), ("ASIA3", 3_000)] {
        s.create_session(session(id, user_owner("alice"), t(ms)))
            .await
            .unwrap();
    }
    assert_eq!(s.purge_expired_sessions(t(2_000)).await.unwrap(), 1);
    assert_eq!(s.credential("ASIA1").await.unwrap(), None);
    for id in ["ASIA2", "ASIA3"] {
        assert!(s.credential(id).await.unwrap().is_some(), "{id}");
    }
    assert_eq!(s.purge_expired_sessions(t(2_000)).await.unwrap(), 0);

    s.set_session_expiry("ASIA3", t(5)).await.unwrap();
    let c = s.credential("ASIA3").await.unwrap().unwrap();
    assert_eq!(c.session.unwrap().expires, t(5));
    let r = s.set_session_expiry("ASIA1", t(5)).await;
    assert!(matches!(r, Err(StoreError::NoSuchEntity)), "{r:?}");
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    users: Vec<IamUser>,
    user: IamUser,
    keys: Vec<AccessKeyInfo>,
    user_policies: Vec<String>,
    user_policy: String,
    roles: Vec<IamRole>,
    role: IamRole,
    role_policies: Vec<String>,
    role_policy: String,
    credentials: Vec<Option<Credential>>,
    secrets: Vec<Option<String>>,
}

const IDS: [&str; 4] = ["AKIA1", "AKIA2", "ASIAUSER", "ASIAROLE"];

async fn snapshot(s: &Store) -> Snapshot {
    let mut credentials = Vec::new();
    let mut secrets = Vec::new();
    for id in IDS {
        credentials.push(s.credential(id).await.unwrap());
        secrets.push(s.secret_key(id).await.unwrap());
    }
    Snapshot {
        users: s.list_users(None, 100).await.unwrap().items,
        user: s.get_user("alice").await.unwrap(),
        keys: s.list_access_keys("alice", None, 100).await.unwrap().items,
        user_policies: s
            .list_policies(Entity::User("alice"), None, 100)
            .await
            .unwrap()
            .items,
        user_policy: s.get_policy(Entity::User("alice"), "up").await.unwrap(),
        roles: s.list_roles(None, 100).await.unwrap().items,
        role: s.get_role("r").await.unwrap(),
        role_policies: s
            .list_policies(Entity::Role("r"), None, 100)
            .await
            .unwrap()
            .items,
        role_policy: s.get_policy(Entity::Role("r"), "rp").await.unwrap(),
        credentials,
        secrets,
    }
}

#[tokio::test]
async fn reopen_preserves_identities() {
    let d = tempfile::tempdir().unwrap();
    let s = open_with(d.path(), true);
    s.create_user("alice", "AIDAALICE").await.unwrap();
    s.create_user("bob", "AIDABOB").await.unwrap();
    s.create_access_key("alice", "AKIA1", "sk1").await.unwrap();
    s.create_access_key("alice", "AKIA2", "sk2").await.unwrap();
    s.put_policy(Entity::User("alice"), "up", "user-doc")
        .await
        .unwrap();
    s.create_role(new_role("r", Some("described")))
        .await
        .unwrap();
    s.put_policy(Entity::Role("r"), "rp", "role-doc")
        .await
        .unwrap();
    s.create_session(session("ASIAUSER", user_owner("alice"), t(1_000)))
        .await
        .unwrap();
    let mut role_session = session("ASIAROLE", role_owner("r", "sess"), t(4_000_000_000_000));
    role_session.session_policy = Some("session-doc".to_owned());
    s.create_session(role_session).await.unwrap();
    let before = snapshot(&s).await;
    assert!(before.credentials.iter().all(Option::is_some));
    drop(s);

    let s = open_with(d.path(), true);
    let after = snapshot(&s).await;
    assert_eq!(after, before);
    let expired = after.credentials[2].as_ref().unwrap();
    assert_eq!(expired.session.as_ref().unwrap().expires, t(1_000));
}

#[test]
fn debug_never_shows_secrets() {
    let token = [0xa7; 32];
    let new = NewSession {
        access_key_id: "ASIAID".to_owned(),
        secret_key: "TOPSECRETVALUE".to_owned(),
        token_sha256: token,
        expires: t(1),
        owner: role_owner("r", "s"),
        session_policy: Some("SESSIONPOLICYBODY".to_owned()),
    };
    let info = SessionInfo {
        token_sha256: token,
        expires: t(1),
    };
    let user = IamUser {
        name: "alice".to_owned(),
        unique_id: "AIDA".to_owned(),
        created: t(1),
    };
    let credential = Credential {
        session: Some(info.clone()),
        owner: CredentialOwner::User {
            user: user.clone(),
            policies: vec!["USERPOLICYBODY".to_owned(), "SECONDBODY".to_owned()],
        },
    };
    let role = IamRole {
        name: "r".to_owned(),
        unique_id: "AROA".to_owned(),
        trust_policy: "TRUSTPOLICYBODY".to_owned(),
        description: Some("described".to_owned()),
        max_session_secs: 3600,
        created: t(1),
    };
    let role_credential = Credential {
        session: Some(info.clone()),
        owner: CredentialOwner::Role {
            role: role.clone(),
            session_name: "s".to_owned(),
            policies: vec!["ROLEPOLICYBODY".to_owned()],
            session_policy: Some("SESSIONPOLICYBODY".to_owned()),
        },
    };
    let new_role = NewRole {
        name: "r".to_owned(),
        unique_id: "AROA".to_owned(),
        trust_policy: "TRUSTPOLICYBODY".to_owned(),
        description: None,
        max_session_secs: 3600,
    };
    let key = AccessKeyInfo {
        access_key_id: "AKIA".to_owned(),
        user_name: "alice".to_owned(),
        created: t(1),
    };
    let rendered = [
        format!("{new:?}"),
        format!("{info:?}"),
        format!("{credential:?}"),
        format!("{:?}", credential.owner),
        format!("{user:?}"),
        format!("{key:?}"),
        format!("{:?}", new.owner),
        format!("{role:?}"),
        format!("{role_credential:?}"),
        format!("{new_role:?}"),
    ];
    let hex: String = token.iter().map(|b| format!("{b:02x}")).collect();
    for text in &rendered {
        for secret in [
            "TOPSECRETVALUE",
            "167",
            "a7a7",
            "A7A7",
            &hex,
            "POLICYBODY",
            "SECONDBODY",
        ] {
            assert!(!text.contains(secret), "{secret} in {text}");
        }
    }
    assert!(rendered[0].contains("<redacted>"), "{}", rendered[0]);
    assert!(rendered[1].contains("<redacted>"), "{}", rendered[1]);
    assert!(rendered[0].contains("ASIAID"), "{}", rendered[0]);
    assert!(
        rendered[2].contains("2 documents, 24 bytes"),
        "{}",
        rendered[2]
    );
    assert!(rendered[7].contains("15 bytes"), "{}", rendered[7]);
    assert!(
        rendered[8].contains("1 documents, 14 bytes"),
        "{}",
        rendered[8]
    );
    assert!(rendered[8].contains("17 bytes"), "{}", rendered[8]);
    assert!(rendered[8].contains("described"), "{}", rendered[8]);
}
