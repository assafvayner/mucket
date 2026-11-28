use std::net::IpAddr;
use std::sync::Arc;
use std::time::SystemTime;

use http::{Extensions, HeaderMap, HeaderValue, Uri};
use mucket_iam::{
    Access as PolicyAccess, Caller, ConditionKey, Context, Decision, Effect, Identities, PeerInfo,
    Policy, PrincipalRef, Principals, ROOT_EXEMPT_ACTIONS, Selector, authorize, is_public,
    wildcard_match_ignore_ascii_case,
};
use mucket_store::{Bucket, Store};
use s3s::access::{S3Access, S3AccessContext};
use s3s::auth::Credentials;
use s3s::path::S3Path;
use s3s::{S3Error, S3ErrorCode, S3Request, S3Result, s3_error};

use crate::actions::{
    ActionRule, Scope, bucket_arn, condition_extras, has_tagging, has_version_id, object_arn,
    request_actions, rule,
};
use crate::error::to_s3_error;
use crate::list_ops::check_version_id_marker;
use crate::op_table::{Support, support};
use crate::policy_ops::stored_bucket_policy;
use crate::unsupported::check_unsigned_streaming;
use crate::versions::selector;

const EXPECTED_BUCKET_OWNER: &str = "x-amz-expected-bucket-owner";
/// 1,000 entries of a 1,024-byte key plus their XML; DeleteObjects' real maximum is undocumented.
const DELETE_OBJECTS_CAP: u64 = 2 * 1024 * 1024;
const DEFERRED_ACTIONS: [&str; 2] = ["s3:DeleteObject", "s3:DeleteObjectVersion"];

pub struct Access {
    identities: Arc<Identities>,
    store: Store,
}

/// The request's authorization facts, left in the extensions for the decisions a handler makes
/// once it has parsed its input.
#[derive(Clone, Debug)]
pub(crate) struct Authz {
    caller: Arc<Caller>,
    source_ip: IpAddr,
    secure_transport: bool,
    account_id: Arc<str>,
}

impl Access {
    pub fn new(identities: Arc<Identities>, store: Store) -> Self {
        Self { identities, store }
    }

    pub(crate) async fn decide(
        &self,
        op: &str,
        path: &S3Path,
        credentials: Option<&Credentials>,
        uri: &Uri,
        headers: &HeaderMap,
        extensions: &mut Extensions,
    ) -> S3Result<()> {
        let Some(support) = support(op) else {
            tracing::error!(op, "operation missing from the operation table");
            return Err(s3_error!(InternalError));
        };
        let caller = self
            .identities
            .caller(credentials, headers, uri, SystemTime::now())
            .await?;
        if support == Support::NotImplemented {
            return Err(match caller {
                Caller::Anonymous => s3_error!(AccessDenied),
                _ => s3_error!(NotImplemented),
            });
        }
        let Some(rule) = rule(op) else {
            tracing::error!(op, "operation has no policy action");
            return Err(s3_error!(InternalError));
        };
        let bucket_name = path.get_bucket_name();
        let resource = match (rule.scope, bucket_name, path.get_object_key()) {
            (Scope::Service, _, _) => "*".to_owned(),
            (Scope::Bucket, Some(bucket), _) => bucket_arn(bucket),
            (Scope::Object, Some(bucket), Some(key)) => object_arn(bucket, key),
            _ => {
                tracing::error!(op, ?path, "request path does not fit the operation");
                return Err(s3_error!(InternalError));
            }
        };
        let extra = condition_extras(op, uri, headers)?;
        self.validate_query(rule, uri)?;
        let bucket = match (rule.needs_bucket, bucket_name) {
            (false, _) => None,
            (true, Some(name)) => Some(self.store.get_bucket(name).await.map_err(to_s3_error)?),
            (true, None) => {
                tracing::error!(op, ?path, "bucket operation without a bucket");
                return Err(s3_error!(InternalError));
            }
        };
        if bucket.is_some() {
            check_expected_owner(
                headers.get(EXPECTED_BUCKET_OWNER),
                self.identities.account_id(),
            )?;
        }
        check_body_cap(op, headers)?;

        let Some(peer) = extensions.get::<PeerInfo>().copied() else {
            tracing::error!(op, "request without peer information");
            return Err(s3_error!(InternalError));
        };
        let authz = Authz {
            caller: Arc::new(caller),
            source_ip: peer.addr,
            secure_transport: peer.secure,
            account_id: Arc::from(self.identities.account_id()),
        };
        let actions = request_actions(rule, has_version_id(uri), has_tagging(headers));
        let (policy, restrict_public) = match &bucket {
            None => (None, false),
            Some(bucket) => match stored_bucket_policy(bucket) {
                Ok(policy) => {
                    let restrict = restricts_public(bucket, policy.as_ref());
                    (policy, restrict)
                }
                Err(_) if *authz.caller == Caller::Root && root_exempt(rule, &actions) => {
                    (None, false)
                }
                Err(_) => return Err(s3_error!(AccessDenied)),
            },
        };
        if rule.deferred {
            if *authz.caller == Caller::Anonymous
                && (restrict_public || !policy.as_ref().is_some_and(may_allow_anyone_to_delete))
            {
                return Err(s3_error!(AccessDenied));
            }
        } else {
            let context = authz.context(extra);
            for action in actions {
                let access = PolicyAccess {
                    action,
                    resource: &resource,
                    context: &context,
                    account_id: &authz.account_id,
                };
                if authorize(&authz.caller, policy.as_ref(), restrict_public, &access)
                    != Decision::Allow
                {
                    return Err(s3_error!(AccessDenied));
                }
            }
        }
        require_declared_length(op, headers)?;
        if *authz.caller == Caller::Anonymous {
            check_unsigned_streaming(headers)?;
        }
        extensions.insert(authz);
        Ok(())
    }

    /// The query checks the operation makes before it looks up the bucket, made here because the
    /// bucket lookup has moved ahead of the handler.
    fn validate_query(&self, rule: &ActionRule, uri: &Uri) -> S3Result<()> {
        let pairs: Vec<(String, String)> = uri
            .query()
            .and_then(|q| serde_urlencoded::from_str(q).ok())
            .unwrap_or_default();
        let first = |name: &str| {
            pairs
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.as_str())
        };
        if !rule.versioned.is_empty()
            && let Some(version_id) = first("versionId")
        {
            selector(&self.store, Some(version_id))?;
        }
        if rule.op == "ListObjectVersions" {
            check_version_id_marker(&self.store, first("key-marker"), first("version-id-marker"))?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl S3Access for Access {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        let op = cx.s3_op().name().to_owned();
        let path = match cx.s3_path() {
            S3Path::Root => S3Path::root(),
            S3Path::Bucket { bucket } => S3Path::bucket(bucket),
            S3Path::Object { bucket, key } => S3Path::object(bucket, key),
        };
        let credentials = cx.credentials().cloned();
        let uri = cx.uri().clone();
        let headers = cx.headers().clone();
        self.decide(
            &op,
            &path,
            credentials.as_ref(),
            &uri,
            &headers,
            cx.extensions_mut(),
        )
        .await
    }
}

impl Authz {
    fn context(&self, extra: Vec<(ConditionKey, String)>) -> Context {
        Context {
            source_ip: self.source_ip,
            secure_transport: self.secure_transport,
            extra,
        }
    }

    /// The decision on `action` against `bucket` (or its object `key`) under the bucket's current
    /// policy; a stored policy that does not parse decides nothing.
    pub(crate) fn decide(
        &self,
        bucket: &Bucket,
        action: &str,
        key: Option<&str>,
        extra: &[(ConditionKey, String)],
    ) -> Decision {
        let Ok(policy) = stored_bucket_policy(bucket) else {
            return Decision::ImplicitDeny;
        };
        let resource = match key {
            Some(key) => object_arn(&bucket.name, key),
            None => bucket_arn(&bucket.name),
        };
        let context = self.context(extra.to_vec());
        let access = PolicyAccess {
            action,
            resource: &resource,
            context: &context,
            account_id: &self.account_id,
        };
        authorize(
            &self.caller,
            policy.as_ref(),
            restricts_public(bucket, policy.as_ref()),
            &access,
        )
    }

    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "consumed by the copy handlers (plan 4, task 15)")
    )]
    pub(crate) fn require(
        &self,
        bucket: &Bucket,
        action: &str,
        key: Option<&str>,
        extra: &[(ConditionKey, String)],
    ) -> S3Result<()> {
        match self.decide(bucket, action, key, extra) {
            Decision::Allow => Ok(()),
            Decision::ExplicitDeny | Decision::ImplicitDeny => Err(s3_error!(AccessDenied)),
        }
    }

    /// A missing key is reported only to a caller allowed to list the bucket.
    pub(crate) fn hide_missing_key(&self, bucket: &Bucket, err: S3Error) -> S3Error {
        if *err.code() == S3ErrorCode::NoSuchKey
            && self.decide(bucket, "s3:ListBucket", None, &[]) != Decision::Allow
        {
            return s3_error!(AccessDenied);
        }
        err
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "no production reader yet; used by the access tests"
        )
    )]
    pub(crate) fn caller(&self) -> &Caller {
        &self.caller
    }
}

pub(crate) fn authz<T>(req: &S3Request<T>) -> S3Result<&Authz> {
    req.extensions.get::<Authz>().ok_or_else(|| {
        tracing::error!("request reached a handler without an authorization decision");
        s3_error!(InternalError)
    })
}

/// The bucket owner a request names must be this account; S3 answers a mismatch as a denial.
pub(crate) fn check_expected_owner(header: Option<&HeaderValue>, account_id: &str) -> S3Result<()> {
    match header {
        Some(value) if value.as_bytes() != account_id.as_bytes() => Err(s3_error!(AccessDenied)),
        _ => Ok(()),
    }
}

/// The largest body an operation accepts, enforced on the declared length before it is read.
pub(crate) fn body_cap(op: &str) -> Option<u64> {
    match op {
        "PutBucketPolicy" => Some(20_480),
        "PutPublicAccessBlock" | "PutBucketVersioning" | "CreateBucket" => Some(4_096),
        "PutObjectTagging" => Some(16_384),
        "PutBucketTagging" => Some(65_536),
        "DeleteObjects" => Some(DELETE_OBJECTS_CAP),
        _ => None,
    }
}

/// `Content-Length` is the length s3s reads: for an aws-chunked body it has already been replaced
/// by the decoded length, and `x-amz-decoded-content-length` means nothing for any other body. An
/// HTTP/1.1 request with neither `Content-Length` nor `Transfer-Encoding` has an empty body.
fn declared_length(headers: &HeaderMap) -> Option<u64> {
    match headers.get(http::header::CONTENT_LENGTH) {
        Some(value) => value.to_str().ok()?.trim().parse().ok(),
        None if headers.contains_key(http::header::TRANSFER_ENCODING) => None,
        None => Some(0),
    }
}

fn check_body_cap(op: &str, headers: &HeaderMap) -> S3Result<()> {
    match (body_cap(op), declared_length(headers)) {
        (Some(cap), Some(len)) if len > cap => Err(s3_error!(
            MaxMessageLengthExceeded,
            "Your request was too big."
        )),
        _ => Ok(()),
    }
}

/// A capped body of unknown length could only be measured by reading it.
fn require_declared_length(op: &str, headers: &HeaderMap) -> S3Result<()> {
    if body_cap(op).is_some() && declared_length(headers).is_none() {
        return Err(s3_error!(MissingContentLength));
    }
    Ok(())
}

fn restricts_public(bucket: &Bucket, policy: Option<&Policy>) -> bool {
    bucket
        .public_access_block
        .is_some_and(|pab| pab.restrict_public_buckets)
        && policy.is_some_and(is_public)
}

fn root_exempt(rule: &ActionRule, actions: &[&str]) -> bool {
    !rule.deferred
        && actions.iter().all(|action| {
            ROOT_EXEMPT_ACTIONS
                .iter()
                .any(|exempt| exempt.eq_ignore_ascii_case(action))
        })
}

/// Whether some `Allow` statement naming `*` could grant a DeleteObjects entry; conditions and
/// resources are left to the per-entry decision.
fn may_allow_anyone_to_delete(policy: &Policy) -> bool {
    policy.statements.iter().any(|statement| {
        statement.effect == Effect::Allow
            && matches!(&statement.principals, Some(Principals::Is(list)) if list.contains(&PrincipalRef::Anyone))
            && DEFERRED_ACTIONS.iter().any(|action| match &statement.actions {
                Selector::Is(patterns) => patterns
                    .iter()
                    .any(|p| wildcard_match_ignore_ascii_case(p, action)),
                Selector::IsNot(patterns) => !patterns
                    .iter()
                    .any(|p| wildcard_match_ignore_ascii_case(p, action)),
            })
    })
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::time::Duration;

    use http::Method;
    use mucket_iam::credentials::{
        access_key_id, secret_key, session_token, temp_access_key_id, user_id,
    };
    use mucket_iam::{ACCOUNT_PLACEHOLDER, PolicyKind};
    use mucket_store::{Entity, NewSession, PublicAccessBlock, SessionOwner, StoreOptions};
    use s3s::auth::SecretKey;
    use tempfile::TempDir;

    use super::*;

    const ACCOUNT: &str = "123456789012";

    struct Fixture {
        _dir: TempDir,
        store: Store,
        access: Access,
        alice: Credentials,
    }

    fn creds(key: &str, secret: &str) -> Credentials {
        Credentials {
            access_key: key.to_owned(),
            secret_key: SecretKey::from(secret),
        }
    }

    fn root() -> Credentials {
        creds("rootkey", "rootsecret")
    }

    async fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        store.create_bucket("b").await.unwrap();
        store
            .create_user("alice", &user_id().unwrap())
            .await
            .unwrap();
        let (id, secret) = (access_key_id().unwrap(), secret_key().unwrap());
        store
            .create_access_key("alice", &id, &secret)
            .await
            .unwrap();
        let identities = Arc::new(Identities::new(
            store.clone(),
            "rootkey".to_owned(),
            "rootsecret".to_owned(),
            ACCOUNT.to_owned(),
        ));
        Fixture {
            _dir: dir,
            access: Access::new(identities, store.clone()),
            store,
            alice: creds(&id, &secret),
        }
    }

    fn peer(addr: [u8; 4], secure: bool) -> Extensions {
        let mut ext = Extensions::new();
        ext.insert(PeerInfo {
            addr: IpAddr::from(Ipv4Addr::from(addr)),
            secure,
        });
        ext
    }

    fn path(bucket: &str, key: Option<&str>) -> S3Path {
        match key {
            Some(key) => S3Path::object(bucket, key),
            None => S3Path::bucket(bucket),
        }
    }

    impl Fixture {
        async fn set_policy(&self, json: &str) {
            let policy = Policy::parse(json, PolicyKind::Bucket { bucket: "b" }, ACCOUNT).unwrap();
            let bucket = self.store.get_bucket("b").await.unwrap();
            self.store
                .set_bucket_policy(&bucket, Some(policy.to_json(ACCOUNT_PLACEHOLDER)))
                .await
                .unwrap();
        }

        async fn alice_policy(&self, json: &str) {
            self.store
                .put_policy(Entity::User("alice"), "p", json)
                .await
                .unwrap();
        }

        async fn run(
            &self,
            op: &str,
            path: &S3Path,
            credentials: Option<&Credentials>,
            uri: &str,
            headers: &HeaderMap,
            ext: &mut Extensions,
        ) -> S3Result<()> {
            let uri: Uri = uri.parse().unwrap();
            self.access
                .decide(op, path, credentials, &uri, headers, ext)
                .await
        }

        async fn at(
            &self,
            op: &str,
            path: &S3Path,
            credentials: Option<&Credentials>,
            uri: &str,
        ) -> S3Result<()> {
            self.run(
                op,
                path,
                credentials,
                uri,
                &empty_body(),
                &mut peer([10, 0, 0, 9], false),
            )
            .await
        }

        async fn object(
            &self,
            op: &str,
            key: &str,
            credentials: Option<&Credentials>,
        ) -> S3Result<()> {
            self.at(op, &path("b", Some(key)), credentials, &format!("/b/{key}"))
                .await
        }
    }

    fn empty_body() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        headers
    }

    fn code(result: S3Result<()>) -> Option<S3ErrorCode> {
        result.err().map(|e| e.code().clone())
    }

    fn denied(result: S3Result<()>) -> bool {
        code(result) == Some(S3ErrorCode::AccessDenied)
    }

    fn allow(principal: &str, action: &str, resource: &str, condition: &str) -> String {
        statement("Allow", principal, action, resource, condition)
    }

    fn statement(
        effect: &str,
        principal: &str,
        action: &str,
        resource: &str,
        condition: &str,
    ) -> String {
        let condition = if condition.is_empty() {
            String::new()
        } else {
            format!(r#","Condition":{condition}"#)
        };
        format!(
            r#"{{"Effect":"{effect}","Principal":{principal},"Action":{action},"Resource":{resource}{condition}}}"#
        )
    }

    fn policy(statements: &[String]) -> String {
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
            statements.join(",")
        )
    }

    fn identity(action: &str, resource: &str, condition: &str) -> String {
        let condition = if condition.is_empty() {
            String::new()
        } else {
            format!(r#","Condition":{condition}"#)
        };
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":{action},"Resource":{resource}{condition}}}]}}"#
        )
    }

    #[tokio::test]
    async fn order_of_answers() {
        let f = fixture().await;
        let r = root();
        assert_eq!(
            code(f.at("NoSuchOp", &path("b", None), None, "/b").await),
            Some(S3ErrorCode::InternalError)
        );
        let lifecycle = path("b", None);
        assert!(denied(
            f.at(
                "GetBucketLifecycleConfiguration",
                &lifecycle,
                None,
                "/b?lifecycle"
            )
            .await
        ));
        assert_eq!(
            code(
                f.at(
                    "GetBucketLifecycleConfiguration",
                    &lifecycle,
                    Some(&r),
                    "/b?lifecycle"
                )
                .await
            ),
            Some(S3ErrorCode::NotImplemented)
        );
        let missing = path("nope", Some("k"));
        for credentials in [Some(&r), None] {
            assert_eq!(
                code(f.at("GetObject", &missing, credentials, "/nope/k").await),
                Some(S3ErrorCode::NoSuchBucket)
            );
        }
        for credentials in [Some(&r), None] {
            assert_eq!(
                code(
                    f.at("GetObject", &missing, credentials, "/nope/k?versionId=abc")
                        .await
                ),
                Some(S3ErrorCode::InvalidArgument)
            );
        }
        assert!(denied(
            f.at("ListBuckets", &S3Path::root(), None, "/").await
        ));
        let new = path("fresh", None);
        assert!(denied(f.at("CreateBucket", &new, None, "/fresh").await));
        f.at("CreateBucket", &new, Some(&r), "/fresh")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn root_passes_and_leaves_authz() {
        let f = fixture().await;
        let mut ext = peer([10, 0, 0, 9], false);
        f.run(
            "GetObject",
            &path("b", Some("k")),
            Some(&root()),
            "/b/k",
            &HeaderMap::new(),
            &mut ext,
        )
        .await
        .unwrap();
        assert_eq!(ext.get::<Authz>().unwrap().caller(), &Caller::Root);
    }

    #[tokio::test]
    async fn expected_owner_in_decide() {
        let f = fixture().await;
        let r = root();
        let owner = |value: &'static str| {
            let mut headers = empty_body();
            headers.insert(EXPECTED_BUCKET_OWNER, HeaderValue::from_static(value));
            headers
        };
        let run = |op: &'static str, path: S3Path, uri: &'static str, value: &'static str| {
            let f = &f;
            let r = &r;
            async move {
                f.run(
                    op,
                    &path,
                    Some(r),
                    uri,
                    &owner(value),
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        run("GetObject", path("b", Some("k")), "/b/k", ACCOUNT)
            .await
            .unwrap();
        for value in ["999999999999", "abc"] {
            assert!(
                denied(run("GetObject", path("b", Some("k")), "/b/k", value).await),
                "{value}"
            );
        }
        assert_eq!(
            code(
                run(
                    "GetObject",
                    path("nope", Some("k")),
                    "/nope/k",
                    "999999999999"
                )
                .await
            ),
            Some(S3ErrorCode::NoSuchBucket)
        );
        run(
            "CreateBucket",
            path("fresh", None),
            "/fresh",
            "999999999999",
        )
        .await
        .unwrap();
        run("ListBuckets", S3Path::root(), "/", "999999999999")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn anonymous_is_denied_without_policy() {
        let f = fixture().await;
        for op in ["GetObject", "PutObject"] {
            assert!(denied(f.object(op, "k", None).await), "{op}");
        }
        for (op, uri) in [("ListObjectsV2", "/b?list-type=2"), ("HeadBucket", "/b")] {
            let result = f.at(op, &path("b", None), None, uri).await;
            let err = result.unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::AccessDenied, "{op}");
            assert_eq!(err.status_code(), Some(http::StatusCode::FORBIDDEN), "{op}");
        }
    }

    #[tokio::test]
    async fn anonymous_follows_bucket_policy() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/pub/*""#,
            "",
        )]))
        .await;
        f.object("GetObject", "pub/x", None).await.unwrap();
        assert!(denied(f.object("GetObject", "priv/x", None).await));
        assert!(denied(f.object("PutObject", "pub/x", None).await));
        assert!(denied(
            f.at(
                "GetObject",
                &path("b", Some("pub/x")),
                None,
                "/b/pub/x?versionId=null"
            )
            .await
        ));
        f.object("HeadObject", "pub/x", None).await.unwrap();
    }

    #[tokio::test]
    async fn user_follows_identity_and_bucket_policy() {
        let f = fixture().await;
        let alice = Some(&f.alice);
        f.alice_policy(&identity(
            r#""s3:ListBucket""#,
            r#""arn:aws:s3:::b""#,
            r#"{"StringLike":{"s3:prefix":"home/alice/*"}}"#,
        ))
        .await;
        let bucket = path("b", None);
        f.at(
            "ListObjectsV2",
            &bucket,
            alice,
            "/b?list-type=2&prefix=home/alice/",
        )
        .await
        .unwrap();
        assert!(denied(
            f.at(
                "ListObjectsV2",
                &bucket,
                alice,
                "/b?list-type=2&prefix=home/bob/"
            )
            .await
        ));
        assert!(denied(
            f.at("ListObjectsV2", &bucket, alice, "/b?list-type=2")
                .await
        ));

        let mut tagged = HeaderMap::new();
        tagged.insert("x-amz-tagging", HeaderValue::from_static("a=1"));
        let put = |headers: HeaderMap| {
            let f = &f;
            async move {
                f.run(
                    "PutObject",
                    &path("b", Some("k")),
                    Some(&f.alice),
                    "/b/k",
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        f.alice_policy(&identity(r#""s3:PutObject""#, r#""*""#, ""))
            .await;
        put(HeaderMap::new()).await.unwrap();
        assert!(denied(put(tagged.clone()).await));
        f.alice_policy(&identity(
            r#"["s3:PutObject","s3:PutObjectTagging"]"#,
            r#""*""#,
            "",
        ))
        .await;
        put(tagged.clone()).await.unwrap();
        f.alice_policy(&identity(r#""s3:PutObjectTagging""#, r#""*""#, ""))
            .await;
        assert!(denied(put(tagged).await));
    }

    #[tokio::test]
    async fn bucket_policy_deny_binds_root() {
        let f = fixture().await;
        f.set_policy(&policy(&[statement(
            "Deny",
            r#""*""#,
            r#""s3:*""#,
            r#"["arn:aws:s3:::b","arn:aws:s3:::b/*"]"#,
            "",
        )]))
        .await;
        let r = root();
        assert!(denied(f.object("GetObject", "k", Some(&r)).await));
        let bucket = path("b", None);
        for op in ["GetBucketPolicy", "PutBucketPolicy", "DeleteBucketPolicy"] {
            f.at(op, &bucket, Some(&r), "/b?policy").await.unwrap();
        }
    }

    #[tokio::test]
    async fn source_ip_and_secure_transport_reach_conditions() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            r#"{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
        )]))
        .await;
        let get = |ext: Extensions, credentials: Option<Credentials>| {
            let f = &f;
            async move {
                let mut ext = ext;
                f.run(
                    "GetObject",
                    &path("b", Some("k")),
                    credentials.as_ref(),
                    "/b/k",
                    &HeaderMap::new(),
                    &mut ext,
                )
                .await
            }
        };
        get(peer([10, 0, 0, 9], false), None).await.unwrap();
        assert!(denied(get(peer([192, 0, 2, 1], false), None).await));

        f.set_policy(&policy(&[statement(
            "Deny",
            r#""*""#,
            r#""s3:*""#,
            r#""arn:aws:s3:::b/*""#,
            r#"{"Bool":{"aws:SecureTransport":"false"}}"#,
        )]))
        .await;
        assert!(denied(get(peer([10, 0, 0, 9], false), Some(root())).await));
        get(peer([10, 0, 0, 9], true), Some(root())).await.unwrap();
    }

    #[tokio::test]
    async fn unparseable_stored_policy_denies() {
        let f = fixture().await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        f.store
            .set_bucket_policy(&bucket, Some("{broken".to_owned()))
            .await
            .unwrap();
        f.alice_policy(&identity(r#""s3:*""#, r#""*""#, "")).await;
        let r = root();
        assert!(denied(f.object("GetObject", "k", None).await));
        assert!(denied(f.object("GetObject", "k", Some(&f.alice)).await));
        assert!(denied(f.object("GetObject", "k", Some(&r)).await));
        assert!(denied(
            f.at("DeleteObjects", &path("b", None), Some(&r), "/b?delete")
                .await
        ));
        f.at(
            "DeleteBucketPolicy",
            &path("b", None),
            Some(&r),
            "/b?policy",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn unsigned_streaming_body_is_501() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:PutObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        let put = |name: &'static str, value: &'static str, credentials: Option<Credentials>| {
            let f = &f;
            async move {
                let mut headers = empty_body();
                headers.insert(name, HeaderValue::from_static(value));
                f.run(
                    "PutObject",
                    &path("b", Some("k")),
                    credentials.as_ref(),
                    "/b/k",
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        for (name, value) in [
            ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
            ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
            ("content-encoding", "aws-chunked"),
            ("content-encoding", "gzip, AWS-Chunked"),
        ] {
            assert_eq!(
                code(put(name, value, None).await),
                Some(S3ErrorCode::NotImplemented),
                "{value}"
            );
            put(name, value, Some(root())).await.unwrap();
        }
        put("x-amz-content-sha256", "UNSIGNED-PAYLOAD", None)
            .await
            .unwrap();
        put("content-encoding", "gzip", None).await.unwrap();
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        assert!(denied(put("content-encoding", "aws-chunked", None).await));
    }

    #[tokio::test]
    async fn missing_peer_info_is_internal_error() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        let result = f
            .run(
                "GetObject",
                &path("b", Some("k")),
                Some(&root()),
                "/b/k",
                &HeaderMap::new(),
                &mut Extensions::new(),
            )
            .await;
        assert_eq!(code(result), Some(S3ErrorCode::InternalError));
    }

    #[tokio::test]
    async fn restrict_public_buckets_in_decide() {
        let f = fixture().await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        f.store
            .set_public_access_block(
                &bucket,
                Some(PublicAccessBlock {
                    block_public_acls: false,
                    ignore_public_acls: false,
                    block_public_policy: false,
                    restrict_public_buckets: true,
                }),
            )
            .await
            .unwrap();
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        assert!(denied(f.object("GetObject", "k", None).await));
        f.object("GetObject", "k", Some(&f.alice)).await.unwrap();

        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            r#"{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
        )]))
        .await;
        f.object("GetObject", "k", None).await.unwrap();
    }

    #[tokio::test]
    async fn missing_authz_is_internal_error() {
        let req = S3Request {
            input: (),
            method: Method::GET,
            uri: Uri::from_static("/b/k"),
            headers: HeaderMap::new(),
            extensions: Extensions::new(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };
        assert_eq!(authz(&req).unwrap_err().code(), &S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn deferred_ops_skip_the_decision() {
        let f = fixture().await;
        let bucket = path("b", None);
        let delete = |credentials: Option<Credentials>| {
            let (f, bucket) = (&f, &bucket);
            async move {
                let mut ext = peer([10, 0, 0, 9], false);
                f.run(
                    "DeleteObjects",
                    bucket,
                    credentials.as_ref(),
                    "/b?delete",
                    &empty_body(),
                    &mut ext,
                )
                .await
                .map(|()| ext.get::<Authz>().unwrap().caller().clone())
            }
        };
        assert_eq!(delete(Some(root())).await.unwrap(), Caller::Root);
        assert!(matches!(
            delete(Some(f.alice.clone())).await.unwrap(),
            Caller::User { .. }
        ));
        assert_eq!(
            delete(None).await.unwrap_err().code(),
            &S3ErrorCode::AccessDenied
        );
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        assert_eq!(
            delete(None).await.unwrap_err().code(),
            &S3ErrorCode::AccessDenied
        );
        for action in [r#""s3:DeleteObject""#, r#""s3:Delete*""#, r#""*""#] {
            f.set_policy(&policy(&[allow(
                r#""*""#,
                action,
                r#""arn:aws:s3:::b/drop/*""#,
                "",
            )]))
            .await;
            assert_eq!(delete(None).await.unwrap(), Caller::Anonymous, "{action}");
        }
        f.set_policy(&policy(&[
            allow(
                r#""*""#,
                r#""s3:DeleteObject""#,
                r#""arn:aws:s3:::b/*""#,
                "",
            ),
            statement(
                "Allow",
                &format!(r#"{{"AWS":"arn:aws:iam::{ACCOUNT}:user/alice"}}"#),
                r#""s3:DeleteObjectVersion""#,
                r#""arn:aws:s3:::b/*""#,
                "",
            ),
        ]))
        .await;
        delete(None).await.unwrap();
        let bucket_row = f.store.get_bucket("b").await.unwrap();
        f.store
            .set_public_access_block(
                &bucket_row,
                Some(PublicAccessBlock {
                    block_public_acls: false,
                    ignore_public_acls: false,
                    block_public_policy: false,
                    restrict_public_buckets: true,
                }),
            )
            .await
            .unwrap();
        assert_eq!(
            delete(None).await.unwrap_err().code(),
            &S3ErrorCode::AccessDenied
        );
    }

    #[tokio::test]
    async fn body_caps() {
        const DECODED: &str = "x-amz-decoded-content-length";
        assert_eq!(body_cap("PutBucketPolicy"), Some(20_480));
        assert_eq!(body_cap("PutBucketTagging"), Some(65_536));
        assert_eq!(body_cap("PutPublicAccessBlock"), Some(4_096));
        assert_eq!(body_cap("PutObjectTagging"), Some(16_384));
        assert_eq!(body_cap("DeleteObjects"), Some(2 * 1024 * 1024));
        assert_eq!(body_cap("PutObject"), None);
        assert_eq!(body_cap("CompleteMultipartUpload"), None);

        let f = fixture().await;
        let put_policy = |lengths: &'static [(&'static str, &'static str)],
                          credentials: Option<Credentials>| {
            let f = &f;
            async move {
                let mut headers = HeaderMap::new();
                for (name, value) in lengths {
                    headers.insert(*name, HeaderValue::from_static(value));
                }
                f.run(
                    "PutBucketPolicy",
                    &path("b", None),
                    credentials.as_ref(),
                    "/b?policy",
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        let too_big = Some(S3ErrorCode::MaxMessageLengthExceeded);
        assert_eq!(
            code(put_policy(&[("content-length", "20481")], Some(root())).await),
            too_big
        );
        put_policy(&[("content-length", "20480")], Some(root()))
            .await
            .unwrap();
        assert_eq!(
            code(
                put_policy(
                    &[("content-length", "30000"), (DECODED, "20480")],
                    Some(root())
                )
                .await
            ),
            too_big
        );
        assert_eq!(
            code(
                put_policy(
                    &[("content-length", "30000"), (DECODED, "999999999x")],
                    Some(root())
                )
                .await
            ),
            too_big
        );
        put_policy(
            &[("content-length", "100"), (DECODED, "20481")],
            Some(root()),
        )
        .await
        .unwrap();
        let missing = Some(S3ErrorCode::MissingContentLength);
        for lengths in [
            &[("transfer-encoding", "chunked")][..],
            &[("content-length", "x")],
            &[("transfer-encoding", "chunked"), (DECODED, "5")],
        ] {
            assert_eq!(code(put_policy(lengths, Some(root())).await), missing);
        }
        assert_eq!(
            code(put_policy(&[("content-length", "20481")], None).await),
            too_big
        );
        put_policy(&[], Some(root())).await.unwrap();
        assert!(denied(
            put_policy(&[("transfer-encoding", "chunked")], None).await
        ));
    }

    /// A presigned URL signed with temporary credentials dies with the session, whatever its
    /// `X-Amz-Expires` says: the token in the query reaches the session check.
    #[tokio::test]
    async fn presigned_request_with_an_expired_session() {
        let f = fixture().await;
        let (key, secret, token) = (
            temp_access_key_id().unwrap(),
            secret_key().unwrap(),
            session_token().unwrap(),
        );
        f.store
            .create_session(NewSession {
                access_key_id: key.clone(),
                secret_key: secret.clone(),
                token_sha256: token.sha256,
                expires: SystemTime::now() + Duration::from_secs(3600),
                owner: SessionOwner::User {
                    name: "alice".to_owned(),
                },
                session_policy: None,
            })
            .await
            .unwrap();
        f.alice_policy(&identity(r#""s3:GetObject""#, r#""*""#, ""))
            .await;
        let query = serde_urlencoded::to_string([
            ("X-Amz-Expires", "604800"),
            ("X-Amz-Security-Token", token.token.as_str()),
        ])
        .unwrap();
        let uri = format!("/b/k?{query}");
        let temp = creds(&key, &secret);
        f.at("GetObject", &path("b", Some("k")), Some(&temp), &uri)
            .await
            .unwrap();
        f.store
            .set_session_expiry(&key, SystemTime::now() - Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            code(
                f.at("GetObject", &path("b", Some("k")), Some(&temp), &uri)
                    .await
            ),
            Some(S3ErrorCode::ExpiredToken)
        );
    }

    #[tokio::test]
    async fn hide_missing_key_needs_list_bucket() {
        let f = fixture().await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        let authz = |caller: Caller| Authz {
            caller: Arc::new(caller),
            source_ip: IpAddr::from(Ipv4Addr::LOCALHOST),
            secure_transport: false,
            account_id: Arc::from(ACCOUNT),
        };
        let hidden = |a: &Authz, bucket: &Bucket| {
            a.hide_missing_key(bucket, s3_error!(NoSuchKey))
                .code()
                .clone()
        };
        assert_eq!(
            hidden(&authz(Caller::Root), &bucket),
            S3ErrorCode::NoSuchKey
        );
        assert_eq!(
            hidden(&authz(Caller::Anonymous), &bucket),
            S3ErrorCode::AccessDenied
        );
        assert_eq!(
            authz(Caller::Anonymous)
                .hide_missing_key(&bucket, s3_error!(NoSuchBucket))
                .code(),
            &S3ErrorCode::NoSuchBucket
        );
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:ListBucket""#,
            r#""arn:aws:s3:::b""#,
            "",
        )]))
        .await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        assert_eq!(
            hidden(&authz(Caller::Anonymous), &bucket),
            S3ErrorCode::NoSuchKey
        );
        assert!(
            authz(Caller::Anonymous)
                .require(&bucket, "s3:ListBucket", None, &[])
                .is_ok()
        );
        assert!(
            authz(Caller::Anonymous)
                .require(&bucket, "s3:GetObject", Some("k"), &[])
                .is_err()
        );
    }
}
