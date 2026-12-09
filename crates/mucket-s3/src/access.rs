use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use http::header::GetAll;
use http::{Extensions, HeaderMap, HeaderValue, Uri};
use mucket_iam::{
    Access as PolicyAccess, Caller, ConditionKey, Context, Decision, Identities,
    MAX_BUCKET_POLICY_BYTES, Outcome, PeerInfo, Policy, PolicyType, ROOT_EXEMPT_ACTIONS,
    authorize_outcome, is_public,
};
use mucket_store::{Bucket, Store};
use s3s::access::{S3Access, S3AccessContext};
use s3s::auth::Credentials;
use s3s::path::S3Path;
use s3s::{S3Error, S3ErrorCode, S3Request, S3Result, s3_error};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::acl::acl_not_supported;
use crate::actions::{
    ActionRule, Query, Repeats, Scope, bucket_arn, check_versions_max_keys, condition_extras,
    has_tagging, has_version_id, object_arn, refuse_repeats, request_actions, rule,
};
use crate::checksum::{missing_integrity_header, names_integrity_check};
use crate::error::to_s3_error;
use crate::http_error::with_elements;
use crate::list_ops::check_version_id_marker;
use crate::op_table::{Support, support};
use crate::policy_ops::stored_bucket_policy;
use crate::unsupported::check_unsigned_streaming;
use crate::versions::selector;

const EXPECTED_BUCKET_OWNER: &str = "x-amz-expected-bucket-owner";
/// The ListBuckets resource: matched by `*` and `arn:aws:s3:::*`, never by a bucket's ARN.
const ALL_BUCKETS: &str = "arn:aws:s3:::*";
/// AWS's own DeleteObjects limit (observed: `MaxMessageLengthBytes` 2048000).
const DELETE_OBJECTS_CAP: u64 = 2_048_000;
/// An anonymous DeleteObjects body is read before any entry is decided; its cap is AWS's own, as
/// for every other caller.
pub const ANONYMOUS_DELETE_OBJECTS_CAP: u64 = DELETE_OBJECTS_CAP;
/// How long an anonymous DeleteObjects may take to deliver its whole body.
pub const ANONYMOUS_BODY_TIMEOUT: Duration = Duration::from_secs(10);
/// The bytes of anonymous DeleteObjects bodies all requests together may hold before their entries
/// are decided: the per-request cap alone lets every connection buffer about 2 MB without credentials.
pub const ANONYMOUS_BODY_BUDGET: usize = 16 * 1024 * 1024;

/// The per-request body state the server attaches to every request body: a whole-body deadline
/// `Access::decide` arms for a body it lets be read before the request's entries are decided
/// (anonymous DeleteObjects), and whether the body timed out.
#[derive(Clone, Debug)]
pub struct BodyDeadline(Arc<BodyState>);

#[derive(Debug)]
struct BodyState {
    timeout: Duration,
    at: OnceLock<tokio::time::Instant>,
    timed_out: AtomicBool,
}

impl BodyDeadline {
    pub fn new(timeout: Duration) -> Self {
        Self(Arc::new(BodyState {
            timeout,
            at: OnceLock::new(),
            timed_out: AtomicBool::new(false),
        }))
    }

    fn arm(&self) {
        let _ = self.0.at.set(tokio::time::Instant::now() + self.0.timeout);
    }

    #[doc(hidden)]
    pub fn arm_for_tests(&self) {
        self.arm();
    }

    /// When the body must have arrived, once armed.
    pub fn deadline(&self) -> Option<tokio::time::Instant> {
        self.0.at.get().copied()
    }

    /// Whether the body gave up waiting for its client.
    pub fn timed_out(&self) -> bool {
        self.0.timed_out.load(Ordering::Acquire)
    }

    pub fn set_timed_out(&self) {
        self.0.timed_out.store(true, Ordering::Release);
    }
}

/// Part of `ANONYMOUS_BODY_BUDGET`, held in the request's extensions until the request is dropped.
#[derive(Clone, Debug)]
struct BudgetHold {
    _permit: Arc<OwnedSemaphorePermit>,
}

pub struct Access {
    identities: Arc<Identities>,
    store: Store,
    anonymous_budget: Arc<Semaphore>,
}

/// The request's authorization facts, left in the extensions for the decisions a handler makes
/// once it has parsed its input.
#[derive(Clone, Debug)]
pub(crate) struct Authz {
    caller: Arc<Caller>,
    source_ip: IpAddr,
    secure_transport: bool,
    account_id: Arc<str>,
    /// The request bucket's policy as parsed for the request's own decision.
    parsed: Option<ParsedPolicy>,
    /// A ListParts its caller (an IAM user, `initiator_may_list`) is not allowed: still made for
    /// the upload's initiator.
    unless_initiator: Option<Refusal>,
}

/// A refusal decided by authorization and answered later, unless the handler finds an exemption.
#[derive(Clone, Debug)]
struct Refusal {
    action: &'static str,
    resource: String,
    outcome: Outcome,
}

/// A parsed bucket policy and the stored text it came from; reused only for that bucket while
/// its stored text is the same.
#[derive(Clone, Debug)]
struct ParsedPolicy {
    bucket_id: i64,
    text: Arc<str>,
    policy: Arc<Policy>,
}

impl Access {
    /// `anonymous_budget` holds `ANONYMOUS_BODY_BUDGET` permits, one per byte.
    pub fn new(
        identities: Arc<Identities>,
        store: Store,
        anonymous_budget: Arc<Semaphore>,
    ) -> Self {
        Self {
            identities,
            store,
            anonymous_budget,
        }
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
        if headers
            .get_all(http::header::AUTHORIZATION)
            .iter()
            .nth(1)
            .is_some()
        {
            return Err(s3_error!(
                InvalidArgument,
                "Only one auth mechanism allowed; only one Authorization header should be specified"
            ));
        }
        let caller = self
            .identities
            .caller(credentials, headers, uri, SystemTime::now())
            .await?;
        if credentials.is_some() && !scopes_name_only_s3(headers, uri) {
            return Err(s3_error!(AccessDenied));
        }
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
            (Scope::Service, _, _) => ALL_BUCKETS.to_owned(),
            (Scope::Bucket, Some(bucket), _) => bucket_arn(bucket),
            (Scope::Object, Some(bucket), Some(key)) => object_arn(bucket, key),
            _ => {
                tracing::error!(op, ?path, "request path does not fit the operation");
                return Err(s3_error!(InternalError));
            }
        };
        let anonymous = caller == Caller::Anonymous;
        let repeats = if anonymous {
            Repeats::First
        } else {
            Repeats::Refuse
        };
        let query = Query::parse(uri);
        let extra = condition_extras(op, &query, headers, repeats)?;
        // Signed callers get query and expected-owner errors before authorization, as S3 orders
        // them, but after the bucket lookup (a versionId on a missing bucket is 404, observed);
        // anonymous callers get them only after, so no answer is an oracle on a bucket's owner or
        // contents. CreateBucket and ListBuckets have no bucket owner to compare: theirs is
        // checked once they are authorized and a mismatch answers NoSuchBucket.
        let bucket = match (rule.needs_bucket, bucket_name) {
            (false, _) => None,
            (true, Some(name)) => Some(self.store.get_bucket(name).await.map_err(to_s3_error)?),
            (true, None) => {
                tracing::error!(op, ?path, "bucket operation without a bucket");
                return Err(s3_error!(InternalError));
            }
        };
        if !anonymous {
            self.validate_query(rule, &query)?;
        }
        if op == "ListObjectVersions" {
            check_versions_max_keys(&query, repeats)?;
            if !anonymous {
                self.check_versions_marker(&query)?;
            }
        }
        let owners = ExpectedOwners {
            values: headers.get_all(EXPECTED_BUCKET_OWNER),
            folded: extensions.get::<FoldedExpectedOwner>().is_some(),
        };
        if bucket.is_some() && !anonymous {
            check_expected_owner(&owners, self.identities.account_id())?;
        }
        // An anonymous caller has no account, so a well-formed expected owner never matches: AWS
        // answers an anonymous CreateBucket naming any id, the account's own included, with
        // NoSuchBucket and BucketName (observed), so the answer tells nothing about the owner.
        if anonymous
            && op == "CreateBucket"
            && check_expected_owner(&owners, "")
                .is_err_and(|e| *e.code() == S3ErrorCode::AccessDenied)
        {
            return Err(with_elements(
                s3_error!(NoSuchBucket, "The specified bucket does not exist"),
                &[("BucketName", bucket_name.unwrap_or_default())],
            ));
        }
        check_body_cap(op, headers)?;

        let Some(peer) = extensions.get::<PeerInfo>().copied() else {
            tracing::error!(op, "request without peer information");
            return Err(s3_error!(InternalError));
        };
        let mut authz = Authz {
            caller: Arc::new(caller),
            source_ip: peer.addr,
            secure_transport: peer.secure,
            account_id: Arc::from(self.identities.account_id()),
            parsed: None,
            unless_initiator: None,
        };
        let tagging = has_tagging(headers) && (rule.op != "CopyObject" || replaces_tags(headers));
        let actions = request_actions(rule, has_version_id(&query), tagging);
        let (policy, restrict_public) = match &bucket {
            None => (None, false),
            Some(bucket) => match stored_bucket_policy(bucket) {
                Ok(policy) => {
                    let restrict = restricts_public(bucket, policy.as_ref());
                    let policy = policy.map(Arc::new);
                    if let (Some(text), Some(policy)) = (&bucket.policy, &policy) {
                        authz.parsed = Some(ParsedPolicy {
                            bucket_id: bucket.id,
                            text: text.clone(),
                            policy: policy.clone(),
                        });
                    }
                    (policy, restrict)
                }
                Err(_) if *authz.caller == Caller::Root && root_exempt(rule, &actions) => {
                    (None, false)
                }
                Err(_) => return Err(s3_error!(AccessDenied)),
            },
        };
        if !rule.deferred {
            let context = authz.context(extra);
            for &action in &actions {
                let access = PolicyAccess {
                    action,
                    resource: &resource,
                    context: &context,
                    account_id: &authz.account_id,
                };
                let outcome =
                    authorize_outcome(&authz.caller, policy.as_deref(), restrict_public, &access);
                if op == "ListParts" && initiator_may_list(&authz.caller, outcome) {
                    authz.unless_initiator = Some(Refusal {
                        action,
                        resource: resource.clone(),
                        outcome,
                    });
                } else if outcome != Outcome::Allow {
                    return Err(authz.denial(action, &resource, outcome));
                }
            }
        }
        if bucket.is_some() && anonymous {
            check_expected_owner(&owners, self.identities.account_id())?;
        } else if matches!(op, "CreateBucket" | "ListBuckets") {
            check_expected_owner(&owners, self.identities.account_id()).map_err(|e| {
                if *e.code() == S3ErrorCode::AccessDenied {
                    s3_error!(NoSuchBucket, "The specified bucket does not exist")
                } else {
                    e
                }
            })?;
        }
        if matches!(op, "PutBucketAcl" | "PutObjectAcl") && exceeds_body_cap(op, headers) {
            return Err(acl_not_supported());
        }
        if anonymous {
            refuse_repeats(op, &query)?;
            self.validate_query(rule, &query)?;
            if op == "ListObjectVersions" {
                self.check_versions_marker(&query)?;
            }
            refuse_anonymous(op)?;
        }
        if anonymous && root_exempt(rule, &actions) {
            return Err(s3_error!(
                MethodNotAllowed,
                "The specified method is not allowed against this resource."
            ));
        }
        require_declared_length(op, headers)?;
        // Before s3s reads the body. S3 takes an aws-chunked body only on uploads (observed:
        // PutObjectTagging and DeleteObjects with STREAMING-UNSIGNED-PAYLOAD-TRAILER).
        if !matches!(op, "PutObject" | "UploadPart") && names_streaming_payload(headers) {
            return Err(s3_error!(
                InvalidRequest,
                "The value of x-amz-content-sha256 header is invalid."
            ));
        }
        // A request without a body gets this answer too (observed: a multipart/form-data POST to
        // ?delete).
        if op == "DeleteObjects" && !names_integrity_check(headers) {
            return Err(missing_integrity_header());
        }
        if anonymous && rule.deferred {
            let length = declared_length(headers).unwrap_or(0);
            if length > ANONYMOUS_DELETE_OBJECTS_CAP {
                return Err(too_big(ANONYMOUS_DELETE_OBJECTS_CAP));
            }
            let permit = u32::try_from(length)
                .ok()
                .and_then(|n| self.anonymous_budget.clone().try_acquire_many_owned(n).ok())
                .ok_or_else(|| s3_error!(SlowDown, "Please reduce your request rate."))?;
            extensions.insert(BudgetHold {
                _permit: Arc::new(permit),
            });
            if let Some(deadline) = extensions.get::<BodyDeadline>() {
                deadline.arm();
            }
        }
        if anonymous {
            check_unsigned_streaming(headers)?;
            if matches!(op, "PutObject" | "UploadPart")
                && headers.get(http::header::CONTENT_LENGTH).is_none()
                && headers.contains_key(http::header::TRANSFER_ENCODING)
            {
                return Err(with_elements(
                    s3_error!(
                        NotImplemented,
                        "A header you provided implies functionality that is not implemented"
                    ),
                    &[("Header", "Transfer-Encoding")],
                ));
            }
            if matches!(op, "PutObject" | "UploadPart") && declared_length(headers).is_none() {
                return Err(s3_error!(MissingContentLength));
            }
        }
        if let Some(bucket) = bucket {
            extensions.insert(bucket);
        }
        extensions.insert(authz);
        Ok(())
    }

    /// The query checks the operation makes before it looks up the bucket, made here because the
    /// bucket lookup has moved ahead of the handler.
    fn validate_query(&self, rule: &ActionRule, query: &Query) -> S3Result<()> {
        if !rule.versioned.is_empty()
            && let Some(version_id) = query.first("versionId")
        {
            selector(&self.store, Some(version_id))?;
        }
        Ok(())
    }

    /// ListObjectVersions' `version-id-marker` check, which S3 makes once the bucket is found.
    fn check_versions_marker(&self, query: &Query) -> S3Result<()> {
        check_version_id_marker(
            &self.store,
            query.first("key-marker"),
            query.first("version-id-marker"),
        )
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
        self.decider(bucket)(action, key, extra)
    }

    /// `decide` for many requests against one bucket, parsing its policy at most once.
    pub(crate) fn decider<'a>(
        &'a self,
        bucket: &'a Bucket,
    ) -> impl Fn(&str, Option<&str>, &[(ConditionKey, String)]) -> Decision + 'a {
        let explain = self.explainer(bucket);
        move |action, key, extra| {
            explain(action, key, extra).map_or(Decision::ImplicitDeny, Outcome::decision)
        }
    }

    /// `decider` naming the kind of policy behind each denial; `None` when the stored policy does
    /// not parse, which decides nothing and denies without naming a policy.
    pub(crate) fn explainer<'a>(
        &'a self,
        bucket: &'a Bucket,
    ) -> impl Fn(&str, Option<&str>, &[(ConditionKey, String)]) -> Option<Outcome> + 'a {
        let policy = match &self.parsed {
            Some(parsed)
                if parsed.bucket_id == bucket.id
                    && bucket.policy.as_deref() == Some(&*parsed.text) =>
            {
                Some(Some(parsed.policy.clone()))
            }
            _ => stored_bucket_policy(bucket)
                .ok()
                .map(|policy| policy.map(Arc::new)),
        };
        let restrict_public = policy
            .as_ref()
            .is_some_and(|policy| restricts_public(bucket, policy.as_deref()));
        move |action, key, extra| {
            let policy = policy.as_ref()?;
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
            Some(authorize_outcome(
                &self.caller,
                policy.as_deref(),
                restrict_public,
                &access,
            ))
        }
    }

    pub(crate) fn require(
        &self,
        bucket: &Bucket,
        action: &str,
        key: Option<&str>,
        extra: &[(ConditionKey, String)],
    ) -> S3Result<()> {
        match self.explainer(bucket)(action, key, extra) {
            Some(Outcome::Allow) => Ok(()),
            None => Err(s3_error!(AccessDenied)),
            Some(outcome) => {
                let resource = match key {
                    Some(key) => object_arn(&bucket.name, key),
                    None => bucket_arn(&bucket.name),
                };
                Err(self.denial(action, &resource, outcome))
            }
        }
    }

    /// The `AccessDenied` error of a request refused `action` on `resource`.
    pub(crate) fn denial(&self, action: &str, resource: &str, outcome: Outcome) -> S3Error {
        match self.denial_message(action, resource, outcome) {
            Some(message) => S3Error::with_message(S3ErrorCode::AccessDenied, message),
            None => s3_error!(AccessDenied),
        }
    }

    /// AWS's message for an IAM user or role session refused `action` on `resource`: it names the
    /// caller's own ARN, the requested action and resource, and the kind of policy that decided,
    /// never a policy's content. Anonymous and root callers get the plain "Access Denied".
    pub(crate) fn denial_message(
        &self,
        action: &str,
        resource: &str,
        outcome: Outcome,
    ) -> Option<String> {
        if !matches!(*self.caller, Caller::User { .. } | Caller::Role { .. }) {
            return None;
        }
        let arn = self.caller.arn(&self.account_id)?;
        let reason = match outcome {
            Outcome::Allow => return None,
            Outcome::ExplicitDeny(kind) => format!("with an explicit deny in {}", named(kind)),
            Outcome::ImplicitDeny(kind) => {
                format!("because no {} allows the {action} action", unnamed(kind))
            }
        };
        Some(format!(
            "User: {arn} is not authorized to perform: {action} on resource: \"{resource}\" {reason}"
        ))
    }

    /// The `AccessDenied` of an ACL write that BlockPublicAcls refuses; like `denial_message`, only
    /// an IAM user or role session is told why.
    pub(crate) fn blocked_public_acls(&self, action: &str, resource: &str) -> S3Error {
        let arn = match *self.caller {
            Caller::User { .. } | Caller::Role { .. } => self.caller.arn(&self.account_id),
            _ => None,
        };
        match arn {
            Some(arn) => S3Error::with_message(
                S3ErrorCode::AccessDenied,
                format!(
                    "User: {arn} is not authorized to perform: {action} on resource: \"{resource}\" because public ACLs are prevented by the BlockPublicAcls setting in S3 Block Public Access."
                ),
            ),
            None => s3_error!(AccessDenied),
        }
    }

    /// The denial of a request authorization allows only for an upload's initiator (ListParts
    /// without s3:ListMultipartUploadParts), which the handler answers unless the caller is it.
    pub(crate) fn unless_initiator(&self) -> Option<S3Error> {
        self.unless_initiator
            .as_ref()
            .map(|r| self.denial(r.action, &r.resource, r.outcome))
    }

    /// A missing key or version is reported only to a caller allowed to list the bucket.
    pub(crate) fn hide_missing_key(&self, bucket: &Bucket, err: S3Error) -> S3Error {
        if matches!(
            err.code(),
            S3ErrorCode::NoSuchKey | S3ErrorCode::NoSuchVersion
        ) && !reveals_missing_keys(|action, key, extra| self.decide(bucket, action, key, extra))
        {
            return s3_error!(AccessDenied);
        }
        err
    }

    pub(crate) fn caller(&self) -> &Caller {
        &self.caller
    }

    /// The anonymous caller of the website endpoint, decided through the same policy evaluation.
    pub(crate) fn anonymous(peer: PeerInfo, account_id: Arc<str>) -> Authz {
        Self {
            caller: Arc::new(Caller::Anonymous),
            source_ip: peer.addr,
            secure_transport: peer.secure,
            account_id,
            parsed: None,
            unless_initiator: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn root_for_tests() -> Self {
        Self {
            caller: Arc::new(Caller::Root),
            source_ip: IpAddr::from(std::net::Ipv4Addr::LOCALHOST),
            secure_transport: false,
            account_id: Arc::from("123456789012"),
            parsed: None,
            unless_initiator: None,
        }
    }
}

fn unnamed(kind: PolicyType) -> &'static str {
    match kind {
        PolicyType::Identity => "identity-based policy",
        PolicyType::Resource => "resource-based policy",
        PolicyType::Session => "session policy",
    }
}

fn named(kind: PolicyType) -> &'static str {
    match kind {
        PolicyType::Identity => "an identity-based policy",
        PolicyType::Resource => "a resource-based policy",
        PolicyType::Session => "a session policy",
    }
}

/// Whether a caller may learn that a key is missing: only one allowed to list the bucket.
pub(crate) fn reveals_missing_keys(
    decide: impl FnOnce(&str, Option<&str>, &[(ConditionKey, String)]) -> Decision,
) -> bool {
    decide("s3:ListBucket", None, &[]) == Decision::Allow
}

pub(crate) fn authorized_bucket(extensions: &Extensions) -> S3Result<&Bucket> {
    extensions.get::<Bucket>().ok_or_else(|| {
        tracing::error!("bucket handler reached without an authorized bucket");
        s3_error!(InternalError)
    })
}

pub(crate) async fn request_bucket(store: &Store, extensions: &Extensions) -> S3Result<Bucket> {
    store
        .refresh_bucket(authorized_bucket(extensions)?)
        .await
        .map_err(to_s3_error)
}

pub(crate) fn authz<T>(req: &S3Request<T>) -> S3Result<&Authz> {
    req.extensions.get::<Authz>().ok_or_else(|| {
        tracing::error!("request reached a handler without an authorization decision");
        s3_error!(InternalError)
    })
}

/// Set by the server on a request whose repeated `x-amz-expected-bucket-owner` it folded into one
/// comma-separated value (s3s refuses a repeated header it parses); a single header that holds a
/// comma itself is not folded and stays one, malformed, value.
#[derive(Clone, Copy, Debug)]
pub struct FoldedExpectedOwner;

pub(crate) struct ExpectedOwners<'a> {
    values: GetAll<'a, HeaderValue>,
    folded: bool,
}

/// The first value of an expected-owner header must be this account, as S3 reads a repeated one;
/// S3 answers a value that is not an account id as invalid and a mismatch as a denial.
pub(crate) fn check_expected_owner(owners: &ExpectedOwners<'_>, account_id: &str) -> S3Result<()> {
    let Some(value) = owners.values.iter().next() else {
        return Ok(());
    };
    let value = value.to_str().unwrap_or_default();
    let value = match value.split_once(',') {
        Some((first, _)) if owners.folded => first,
        _ => value,
    };
    if !(value.len() == 12 && value.bytes().all(|b| b.is_ascii_digit())) {
        return Err(s3_error!(
            InvalidBucketOwnerAWSAccountID,
            "The value of the expected bucket owner parameter must be an AWS Account ID... [{value}]"
        ));
    }
    check_owner(value, account_id)
}

pub(crate) fn check_owner(value: &str, account_id: &str) -> S3Result<()> {
    if value != account_id {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

/// Whether every SigV4 credential scope the request carries, in the `Authorization` header and in
/// `X-Amz-Credential`, names service `s3`. s3s verifies the query signature whenever one is
/// present and the header otherwise, so a scope in the carrier it ignored must not decide either;
/// an unreadable scope counts as foreign.
fn scopes_name_only_s3(headers: &HeaderMap, uri: &Uri) -> bool {
    let header_scopes_ok = headers
        .get_all(http::header::AUTHORIZATION)
        .iter()
        .all(|value| match value.to_str() {
            Ok(value) if value.starts_with("AWS4-") => value
                .split_once("Credential=")
                .and_then(|(_, rest)| rest.split([',', ' ']).next())
                .is_some_and(scope_is_s3),
            Ok(_) => true,
            Err(_) => false,
        });
    let query_scopes_ok = match uri.query() {
        None => true,
        Some(query) => match serde_urlencoded::from_str::<Vec<(String, String)>>(query) {
            Ok(pairs) => pairs
                .iter()
                .filter(|(name, _)| name.eq_ignore_ascii_case("X-Amz-Credential"))
                .all(|(_, value)| scope_is_s3(value)),
            Err(_) => !query.to_ascii_lowercase().contains("x-amz-credential"),
        },
    };
    header_scopes_ok && query_scopes_ok
}

/// `<key>/<date>/<region>/s3/aws4_request`.
fn scope_is_s3(credential: &str) -> bool {
    let parts: Vec<&str> = credential.split('/').collect();
    matches!(parts.as_slice(), [_, _, _, "s3", "aws4_request"])
}

fn names_streaming_payload(headers: &HeaderMap) -> bool {
    headers
        .get_all("x-amz-content-sha256")
        .iter()
        .any(|v| v.as_bytes().starts_with(b"STREAMING-"))
}

/// CopyObject applies `x-amz-tagging` only under `x-amz-tagging-directive: REPLACE`.
fn replaces_tags(headers: &HeaderMap) -> bool {
    headers
        .get("x-amz-tagging-directive")
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"REPLACE"))
}

/// A bucket policy is parsed before its size is checked, so a body somewhat over the policy limit is
/// still read; one over twice the limit is refused unread.
const BUCKET_POLICY_READ_CAP: u64 = 2 * MAX_BUCKET_POLICY_BYTES as u64;

/// The largest body an operation accepts, enforced on the declared length before it is read.
/// PutBucketVersioning's, PutBucketTagging's and DeleteObjects' are AWS's own (observed:
/// `MaxMessageLengthBytes` 1024, 163840 and 2048000).
pub(crate) fn body_cap(op: &str) -> Option<u64> {
    match op {
        "PutBucketPolicy" => Some(BUCKET_POLICY_READ_CAP),
        "PutBucketVersioning" => Some(1_024),
        "PutPublicAccessBlock" | "PutBucketAcl" | "PutObjectAcl" | "CreateBucket" => Some(4_096),
        "PutObjectTagging" => Some(16_384),
        "PutBucketCors" | "PutBucketEncryption" => Some(65_536),
        "PutBucketTagging" => Some(163_840),
        "PutBucketWebsite" => Some(131_072),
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

fn exceeds_body_cap(op: &str, headers: &HeaderMap) -> bool {
    matches!((body_cap(op), declared_length(headers)), (Some(cap), Some(len)) if len > cap)
}

/// AWS's refusal of a body over `cap` bytes, which names the cap in `MaxMessageLengthBytes`
/// (observed for PutBucketVersioning).
pub(crate) fn too_big(cap: u64) -> S3Error {
    with_elements(
        s3_error!(MaxMessageLengthExceeded, "Your request was too big."),
        &[("MaxMessageLengthBytes", &cap.to_string())],
    )
}

/// Refused before authorization, except an ACL write: once authorized it gets the refusal every
/// ACL write gets (`decide`), without its body being read.
fn check_body_cap(op: &str, headers: &HeaderMap) -> S3Result<()> {
    if let Some(cap) = body_cap(op)
        && exceeds_body_cap(op, headers)
        && !matches!(op, "PutBucketAcl" | "PutObjectAcl")
    {
        return Err(too_big(cap));
    }
    Ok(())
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

/// Whether a ListParts refusal is left to the handler's initiator check. Only the case AWS run 3
/// showed: an IAM user's long-term key implicitly denied by its identity policies (no session
/// policy; Mucket has no permission boundaries). unverified: role sessions, GetSessionToken
/// credentials and callers denied by a session policy keep the 403 until AWS shows otherwise.
fn initiator_may_list(caller: &Caller, outcome: Outcome) -> bool {
    matches!(
        caller,
        Caller::User {
            temporary: false,
            ..
        }
    ) && outcome == Outcome::ImplicitDeny(PolicyType::Identity)
}

/// Operations S3 refuses to every anonymous caller, whatever the bucket policy grants.
fn refuse_anonymous(op: &str) -> S3Result<()> {
    match op {
        "CreateMultipartUpload" => Err(s3_error!(
            AccessDenied,
            "Anonymous users cannot initiate multipart uploads.  Please authenticate."
        )),
        "GetObjectAttributes" => Err(s3_error!(AccessDenied, "Request has no authentication!")),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;
    use std::time::Duration;

    use http::header::{AUTHORIZATION, CONTENT_LENGTH, TRANSFER_ENCODING};
    use http::{Method, StatusCode};
    use mucket_iam::credentials::{
        access_key_id, role_id, secret_key, session_token, temp_access_key_id, user_id,
    };
    use mucket_iam::{ACCOUNT_PLACEHOLDER, PolicyKind};
    use mucket_store::{
        Entity, NewRole, NewSession, PublicAccessBlock, SessionOwner, StoreOptions,
    };
    use s3s::auth::SecretKey;
    use tempfile::{TempDir, tempdir};

    use super::*;
    use crate::http_error::ERROR_ELEMENT;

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
        let dir = tempdir().unwrap();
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
            access: Access::new(
                identities,
                store.clone(),
                Arc::new(Semaphore::new(ANONYMOUS_BODY_BUDGET)),
            ),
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

    fn with_md5(mut headers: HeaderMap) -> HeaderMap {
        headers.insert(
            "content-md5",
            HeaderValue::from_static("1B2M2Y8AsgTpgAmY7PhCfg=="),
        );
        headers
    }

    fn empty_body() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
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
        let inventory = path("b", None);
        assert!(denied(
            f.at(
                "ListBucketInventoryConfigurations",
                &inventory,
                None,
                "/b?inventory"
            )
            .await
        ));
        assert_eq!(
            code(
                f.at(
                    "ListBucketInventoryConfigurations",
                    &inventory,
                    Some(&r),
                    "/b?inventory"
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
        assert_eq!(
            code(
                f.at("GetObject", &missing, Some(&r), "/nope/k?versionId=abc")
                    .await
            ),
            Some(S3ErrorCode::NoSuchBucket)
        );
        assert_eq!(
            code(
                f.at(
                    "GetObject",
                    &path("b", Some("k")),
                    Some(&r),
                    "/b/k?versionId=abc"
                )
                .await
            ),
            Some(S3ErrorCode::InvalidArgument)
        );
        assert_eq!(
            code(
                f.at("GetObject", &missing, None, "/nope/k?versionId=abc")
                    .await
            ),
            Some(S3ErrorCode::NoSuchBucket)
        );
        assert!(denied(
            f.at(
                "GetObject",
                &path("b", Some("k")),
                None,
                "/b/k?versionId=abc"
            )
            .await
        ));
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
    async fn delete_bucket_does_not_delete_replacement_generation() {
        let f = fixture().await;
        let s3 = crate::MucketS3::new(
            f.store.clone(),
            crate::S3Settings {
                region: "us-east-1".to_owned(),
                account_id: ACCOUNT.to_owned(),
                default_public_access_block: false,
            },
        );
        let mut extensions = peer([127, 0, 0, 1], false);
        f.run(
            "DeleteBucket",
            &path("b", None),
            Some(&root()),
            "/b",
            &HeaderMap::new(),
            &mut extensions,
        )
        .await
        .unwrap();
        f.store.delete_bucket("b").await.unwrap();
        let replacement = f.store.create_bucket("b").await.unwrap();
        let req = S3Request {
            input: s3s::dto::DeleteBucketInput::builder()
                .bucket("b".to_owned())
                .build()
                .unwrap(),
            method: Method::DELETE,
            uri: Uri::from_static("/b"),
            headers: HeaderMap::new(),
            extensions,
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };
        let result = crate::bucket_ops::delete_bucket(&s3, req).await;
        assert_eq!(result.unwrap_err().code(), &S3ErrorCode::NoSuchBucket);
        assert_eq!(
            f.store.get_bucket("b").await.unwrap().uuid,
            replacement.uuid
        );
    }

    #[tokio::test]
    async fn put_public_policy_checks_current_block_even_with_an_earlier_snapshot() {
        let f = fixture().await;
        let s3 = crate::MucketS3::new(
            f.store.clone(),
            crate::S3Settings {
                region: "us-east-1".to_owned(),
                account_id: ACCOUNT.to_owned(),
                default_public_access_block: false,
            },
        );
        let mut extensions = peer([127, 0, 0, 1], false);
        f.run(
            "PutBucketPolicy",
            &path("b", None),
            Some(&root()),
            "/b?policy",
            &HeaderMap::new(),
            &mut extensions,
        )
        .await
        .unwrap();
        let bucket = f.store.get_bucket("b").await.unwrap();
        f.store
            .set_public_access_block(&bucket, Some(PublicAccessBlock::ALL))
            .await
            .unwrap();
        let req = S3Request {
            input: s3s::dto::PutBucketPolicyInput::builder()
                .bucket("b".to_owned())
                .policy(r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#.to_owned())
                .build()
                .unwrap(),
            method: Method::PUT,
            uri: Uri::from_static("/b?policy"),
            headers: HeaderMap::new(),
            extensions,
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };
        let result = crate::policy_ops::put_bucket_policy(&s3, req).await;
        assert_eq!(result.unwrap_err().code(), &S3ErrorCode::AccessDenied);
        assert!(f.store.get_bucket("b").await.unwrap().policy.is_none());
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
        assert!(denied(
            run("GetObject", path("b", Some("k")), "/b/k", "999999999999").await
        ));
        for value in ["abc", "12345678901", "1234567890123", "12345678901x"] {
            let err = run("GetObject", path("b", Some("k")), "/b/k", value)
                .await
                .unwrap_err();
            assert_eq!(
                err.code(),
                &S3ErrorCode::InvalidBucketOwnerAWSAccountID,
                "{value}"
            );
            assert_eq!(
                err.message(),
                Some(
                    format!(
                        "The value of the expected bucket owner parameter must be an AWS Account ID... [{value}]"
                    )
                    .as_str()
                )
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
        assert_eq!(
            code(
                run(
                    "CreateBucket",
                    path("fresh", None),
                    "/fresh",
                    "999999999999",
                )
                .await
            ),
            Some(S3ErrorCode::NoSuchBucket)
        );
        run("CreateBucket", path("fresh", None), "/fresh", ACCOUNT)
            .await
            .unwrap();
        assert_eq!(
            code(run("ListBuckets", S3Path::root(), "/", "999999999999").await),
            Some(S3ErrorCode::NoSuchBucket)
        );
        run("ListBuckets", S3Path::root(), "/", ACCOUNT)
            .await
            .unwrap();
        for value in ["999999999999", "abc"] {
            assert!(denied(
                f.run(
                    "ListBuckets",
                    &S3Path::root(),
                    None,
                    "/",
                    &owner(value),
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            ));
        }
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
            assert_eq!(err.status_code(), Some(StatusCode::FORBIDDEN), "{op}");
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

    /// s3s reads a repeated `Authorization` header as no header at all.
    #[tokio::test]
    async fn repeated_authorization_header_is_refused() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        let mut headers = empty_body();
        for _ in 0..2 {
            headers.append(
                AUTHORIZATION,
                HeaderValue::from_static("AWS4-HMAC-SHA256 Credential=x"),
            );
        }
        let err = f
            .run(
                "GetObject",
                &path("b", Some("k")),
                None,
                "/b/k",
                &headers,
                &mut peer([10, 0, 0, 9], false),
            )
            .await
            .unwrap_err();
        assert_eq!(*err.code(), S3ErrorCode::InvalidArgument);
        assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        f.object("GetObject", "k", None).await.unwrap();
    }

    /// PutBucketPolicy, GetBucketPolicy and DeleteBucketPolicy: a caller outside the bucket
    /// owner's account that holds the permission gets 405 MethodNotAllowed.
    #[tokio::test]
    async fn anonymous_cannot_manage_the_bucket_policy() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:*""#,
            r#"["arn:aws:s3:::b","arn:aws:s3:::b/*"]"#,
            "",
        )]))
        .await;
        for (op, method) in [
            ("GetBucketPolicy", Method::GET),
            ("PutBucketPolicy", Method::PUT),
            ("DeleteBucketPolicy", Method::DELETE),
        ] {
            let err = f
                .at(op, &path("b", None), None, "/b?policy")
                .await
                .unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::MethodNotAllowed, "{op} {method}");
            assert_eq!(
                err.status_code(),
                Some(StatusCode::METHOD_NOT_ALLOWED),
                "{op}"
            );
        }
        f.at(
            "GetBucketPolicyStatus",
            &path("b", None),
            None,
            "/b?policyStatus",
        )
        .await
        .unwrap();
        f.at(
            "GetBucketPolicy",
            &path("b", None),
            Some(&root()),
            "/b?policy",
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
        assert!(denied(
            f.at("GetBucketPolicy", &path("b", None), None, "/b?policy")
                .await
        ));
    }

    #[tokio::test]
    async fn list_parts_without_its_action_is_left_to_the_initiator_check() {
        let f = fixture().await;
        let uri = "/b/k?uploadId=u";
        let object = path("b", Some("k"));
        let mut ext = peer([10, 0, 0, 9], false);
        f.run(
            "ListParts",
            &object,
            Some(&f.alice),
            uri,
            &empty_body(),
            &mut ext,
        )
        .await
        .unwrap();
        let pending = ext.get::<Authz>().unwrap().unless_initiator().unwrap();
        assert_eq!(pending.code(), &S3ErrorCode::AccessDenied);
        assert!(
            pending
                .message()
                .is_some_and(|m| m.contains("s3:ListMultipartUploadParts")),
            "{pending:?}"
        );
        assert!(denied(f.at("ListParts", &object, None, uri).await));
        f.store
            .create_role(NewRole {
                name: "r".to_owned(),
                unique_id: role_id().unwrap(),
                trust_policy: r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::{account}:root"},"Action":"sts:AssumeRole"}}"#.to_owned(),
                description: None,
                max_session_secs: 3600,
            })
            .await
            .unwrap();
        for role in [false, true] {
            let (temp, token) = f.session(role, None).await;
            let mut headers = empty_body();
            headers.insert(
                "x-amz-security-token",
                HeaderValue::from_str(&token).unwrap(),
            );
            let result = f
                .run(
                    "ListParts",
                    &object,
                    Some(&temp),
                    uri,
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await;
            assert!(denied(result), "role session: {role}");
        }
        f.set_policy(&policy(&[statement(
            "Deny",
            &format!(r#"{{"AWS":"arn:aws:iam::{ACCOUNT}:user/alice"}}"#),
            r#""s3:ListMultipartUploadParts""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        assert!(denied(
            f.at("ListParts", &object, Some(&f.alice), uri).await
        ));
        let bucket = f.store.get_bucket("b").await.unwrap();
        f.store.set_bucket_policy(&bucket, None).await.unwrap();
        f.alice_policy(&identity(r#""s3:ListMultipartUploadParts""#, r#""*""#, ""))
            .await;
        let mut ext = peer([10, 0, 0, 9], false);
        f.run(
            "ListParts",
            &object,
            Some(&f.alice),
            uri,
            &empty_body(),
            &mut ext,
        )
        .await
        .unwrap();
        assert!(ext.get::<Authz>().unwrap().unless_initiator().is_none());
    }

    #[tokio::test]
    async fn anonymous_repeated_query_parameters_are_refused_after_authorization() {
        let f = fixture().await;
        let bucket = path("b", None);
        let repeated = "/b?list-type=2&prefix=a&prefix=b";
        let versions = "/b?versions&max-keys=1&max-keys=2";
        assert_eq!(
            code(f.at("ListObjectsV2", &bucket, None, repeated).await),
            Some(S3ErrorCode::AccessDenied)
        );
        assert_eq!(
            code(f.at("ListObjectVersions", &bucket, None, versions).await),
            Some(S3ErrorCode::AccessDenied)
        );
        assert_eq!(
            code(
                f.at("ListObjectsV2", &bucket, None, "/b?list-type=2&max-keys=-1")
                    .await
            ),
            Some(S3ErrorCode::InvalidArgument)
        );
        assert_eq!(
            code(
                f.at("ListObjectsV2", &bucket, Some(&root()), repeated)
                    .await
            ),
            Some(S3ErrorCode::InvalidRequest)
        );
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#"["s3:ListBucket","s3:ListBucketVersions"]"#,
            r#""arn:aws:s3:::b""#,
            "",
        )]))
        .await;
        assert_eq!(
            code(f.at("ListObjectsV2", &bucket, None, repeated).await),
            Some(S3ErrorCode::InvalidRequest)
        );
        assert_eq!(
            code(f.at("ListObjectVersions", &bucket, None, versions).await),
            Some(S3ErrorCode::InvalidRequest)
        );
    }

    #[tokio::test]
    async fn anonymous_uploads_need_a_declared_length() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:PutObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        let chunked = || {
            let mut headers = HeaderMap::new();
            headers.insert(TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
            headers
        };
        for (op, uri) in [
            ("PutObject", "/b/k"),
            ("UploadPart", "/b/k?partNumber=1&uploadId=u"),
        ] {
            let err = f
                .run(
                    op,
                    &path("b", Some("k")),
                    None,
                    uri,
                    &chunked(),
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
                .unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::NotImplemented, "{op}");
            assert_eq!(
                err.headers().map(|h| &h[ERROR_ELEMENT]),
                Some(&HeaderValue::from_static("Header=Transfer-Encoding")),
                "{op}"
            );
            f.run(
                op,
                &path("b", Some("k")),
                None,
                uri,
                &empty_body(),
                &mut peer([10, 0, 0, 9], false),
            )
            .await
            .unwrap();
        }
        f.run(
            "PutObject",
            &path("b", Some("k")),
            Some(&root()),
            "/b/k",
            &chunked(),
            &mut peer([10, 0, 0, 9], false),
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
        assert!(denied(
            f.run(
                "PutObject",
                &path("b", Some("k")),
                None,
                "/b/k",
                &chunked(),
                &mut peer([10, 0, 0, 9], false)
            )
            .await
        ));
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
    async fn streaming_payload_is_invalid_outside_uploads() {
        let f = fixture().await;
        let mut headers = with_md5(empty_body());
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_static("STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
        );
        let run = |op: &'static str, path: S3Path, uri: &'static str| {
            let (f, headers) = (&f, &headers);
            async move {
                f.run(
                    op,
                    &path,
                    Some(&root()),
                    uri,
                    headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        for (op, path, uri) in [
            ("DeleteObjects", path("b", None), "/b?delete"),
            ("PutObjectTagging", path("b", Some("k")), "/b/k?tagging"),
            ("PutBucketTagging", path("b", None), "/b?tagging"),
        ] {
            assert_eq!(
                code(run(op, path, uri).await),
                Some(S3ErrorCode::InvalidRequest),
                "{op}"
            );
        }
        run("PutObject", path("b", Some("k")), "/b/k")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn unsigned_signed_chunk_body_is_invalid() {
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
        for value in [
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
            "STREAMING-AWS4-ECDSA-P256-SHA256-PAYLOAD",
        ] {
            assert_eq!(
                code(put("x-amz-content-sha256", value, None).await),
                Some(S3ErrorCode::InvalidRequest),
                "{value}"
            );
            put("x-amz-content-sha256", value, Some(root()))
                .await
                .unwrap();
        }
        for (name, value) in [
            ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ("content-encoding", "aws-chunked"),
            ("content-encoding", "gzip, AWS-Chunked"),
            ("content-encoding", "gzip"),
        ] {
            put(name, value, None).await.unwrap();
        }
        for second in ["STREAMING-UNSIGNED-PAYLOAD-TRAILER", "UNSIGNED-PAYLOAD"] {
            let mut headers = empty_body();
            headers.append(
                "x-amz-content-sha256",
                HeaderValue::from_static("STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
            );
            headers.append("x-amz-content-sha256", HeaderValue::from_static(second));
            let result = f
                .run(
                    "PutObject",
                    &path("b", Some("k")),
                    None,
                    "/b/k",
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await;
            assert_eq!(code(result), Some(S3ErrorCode::NotImplemented), "{second}");
        }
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
    async fn anonymous_authz_is_anonymous() {
        let f = fixture().await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        let authz = Authz::anonymous(
            PeerInfo {
                addr: IpAddr::from(Ipv4Addr::new(10, 0, 0, 9)),
                secure: true,
            },
            Arc::from(ACCOUNT),
        );
        assert_eq!(authz.caller(), &Caller::Anonymous);
        assert_eq!(
            authz.decide(&bucket, "s3:GetObject", Some("k"), &[]),
            Decision::ImplicitDeny
        );
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            r#"{"Bool":{"aws:SecureTransport":"true"},"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
        )]))
        .await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        assert_eq!(
            authz.decide(&bucket, "s3:GetObject", Some("k"), &[]),
            Decision::Allow
        );
        assert_eq!(
            authz.decide(&bucket, "s3:PutObject", Some("k"), &[]),
            Decision::ImplicitDeny
        );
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
    async fn some_operations_refuse_every_anonymous_caller() {
        let f = fixture().await;
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#"["s3:PutObject","s3:GetObject","s3:GetObjectAttributes"]"#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        let object = path("b", Some("k"));
        for (op, uri, message) in [
            (
                "CreateMultipartUpload",
                "/b/k?uploads",
                "Anonymous users cannot initiate multipart uploads.  Please authenticate.",
            ),
            (
                "GetObjectAttributes",
                "/b/k?attributes",
                "Request has no authentication!",
            ),
        ] {
            let err = f.at(op, &object, None, uri).await.unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{op}");
            assert_eq!(err.message(), Some(message), "{op}");
            f.at(op, &object, Some(&root()), uri).await.unwrap();
        }
        f.at("GetObject", &object, None, "/b/k").await.unwrap();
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
                    &with_md5(empty_body()),
                    &mut ext,
                )
                .await
                .map(|()| ext.get::<Authz>().unwrap().caller().clone())
            }
        };
        assert_eq!(delete(Some(root())).await.unwrap(), Caller::Root);
        let mut ext = peer([10, 0, 0, 9], false);
        let missing = f
            .run(
                "DeleteObjects",
                &bucket,
                Some(&root()),
                "/b?delete",
                &empty_body(),
                &mut ext,
            )
            .await;
        assert_eq!(code(missing), Some(S3ErrorCode::InvalidRequest));
        assert!(matches!(
            delete(Some(f.alice.clone())).await.unwrap(),
            Caller::User { .. }
        ));
        assert_eq!(delete(None).await.unwrap(), Caller::Anonymous);
        f.set_policy(&policy(&[allow(
            r#""*""#,
            r#""s3:GetObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        assert_eq!(delete(None).await.unwrap(), Caller::Anonymous);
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
        assert_eq!(delete(None).await.unwrap(), Caller::Anonymous);
    }

    #[tokio::test]
    async fn body_caps() {
        const DECODED: &str = "x-amz-decoded-content-length";
        assert_eq!(body_cap("PutBucketPolicy"), Some(40_960));
        assert_eq!(body_cap("PutBucketTagging"), Some(163_840));
        assert_eq!(body_cap("PutBucketCors"), Some(65_536));
        assert_eq!(body_cap("PutBucketWebsite"), Some(131_072));
        assert_eq!(body_cap("PutPublicAccessBlock"), Some(4_096));
        assert_eq!(body_cap("PutBucketEncryption"), Some(65_536));
        assert_eq!(body_cap("PutBucketAcl"), Some(4_096));
        assert_eq!(body_cap("PutObjectAcl"), Some(4_096));
        assert_eq!(body_cap("PutObjectTagging"), Some(16_384));
        assert_eq!(body_cap("PutBucketVersioning"), Some(1_024));
        assert_eq!(body_cap("DeleteObjects"), Some(2_048_000));
        assert_eq!(body_cap("PutObject"), None);
        assert_eq!(body_cap("CompleteMultipartUpload"), None);
        let mut long = HeaderMap::new();
        long.insert(CONTENT_LENGTH, HeaderValue::from_static("4097"));
        for op in ["PutBucketAcl", "PutObjectAcl"] {
            assert!(check_body_cap(op, &long).is_ok(), "{op}");
        }
        let length = |n: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(CONTENT_LENGTH, HeaderValue::from_static(n));
            headers
        };
        for n in ["4097", "1025"] {
            assert_eq!(
                code(check_body_cap("PutBucketVersioning", &length(n))),
                Some(S3ErrorCode::MaxMessageLengthExceeded),
                "{n}"
            );
        }
        assert!(check_body_cap("PutBucketVersioning", &length("1024")).is_ok());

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
            code(put_policy(&[("content-length", "40961")], Some(root())).await),
            too_big
        );
        put_policy(&[("content-length", "40960")], Some(root()))
            .await
            .unwrap();
        assert_eq!(
            code(
                put_policy(
                    &[("content-length", "50000"), (DECODED, "40960")],
                    Some(root())
                )
                .await
            ),
            too_big
        );
        assert_eq!(
            code(
                put_policy(
                    &[("content-length", "50000"), (DECODED, "999999999x")],
                    Some(root())
                )
                .await
            ),
            too_big
        );
        put_policy(
            &[("content-length", "100"), (DECODED, "40961")],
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
            code(put_policy(&[("content-length", "40961")], None).await),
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
            parsed: None,
            unless_initiator: None,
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
                .hide_missing_key(&bucket, s3_error!(NoSuchVersion))
                .code(),
            &S3ErrorCode::AccessDenied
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

    fn with(headers: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = empty_body();
        for (name, value) in headers {
            map.append(*name, HeaderValue::from_static(value));
        }
        map
    }

    impl Fixture {
        async fn headed(
            &self,
            op: &str,
            path: &S3Path,
            credentials: Option<&Credentials>,
            uri: &str,
            headers: &[(&'static str, &'static str)],
        ) -> S3Result<()> {
            self.run(
                op,
                path,
                credentials,
                uri,
                &with(headers),
                &mut peer([10, 0, 0, 9], false),
            )
            .await
        }

        /// A session of `alice` (or of role `r` when `role` is set) with a token, returned as
        /// (credentials, token).
        async fn session(&self, role: bool, session_policy: Option<&str>) -> (Credentials, String) {
            let (key, secret, token) = (
                temp_access_key_id().unwrap(),
                secret_key().unwrap(),
                session_token().unwrap(),
            );
            let owner = if role {
                SessionOwner::Role {
                    name: "r".to_owned(),
                    session_name: "ss".to_owned(),
                }
            } else {
                SessionOwner::User {
                    name: "alice".to_owned(),
                }
            };
            self.store
                .create_session(NewSession {
                    access_key_id: key.clone(),
                    secret_key: secret.clone(),
                    token_sha256: token.sha256,
                    expires: SystemTime::now() + Duration::from_secs(3600),
                    owner,
                    session_policy: session_policy.map(str::to_owned),
                })
                .await
                .unwrap();
            (creds(&key, &secret), token.token)
        }
    }

    #[tokio::test]
    async fn list_buckets_and_create_bucket_for_a_user() {
        let f = fixture().await;
        let alice = Some(&f.alice);
        let root_path = S3Path::root();
        assert!(denied(f.at("ListBuckets", &root_path, alice, "/").await));
        for resource in [r#""*""#, r#""arn:aws:s3:::*""#] {
            f.alice_policy(&identity(r#""s3:ListAllMyBuckets""#, resource, ""))
                .await;
            f.at("ListBuckets", &root_path, alice, "/")
                .await
                .unwrap_or_else(|e| panic!("{resource}: {e:?}"));
        }
        f.alice_policy(&identity(
            r#""s3:ListAllMyBuckets""#,
            r#""arn:aws:s3:::b""#,
            "",
        ))
        .await;
        assert!(denied(f.at("ListBuckets", &root_path, alice, "/").await));

        let fresh = path("fresh", None);
        assert!(denied(f.at("CreateBucket", &fresh, alice, "/fresh").await));
        f.alice_policy(&identity(
            r#""s3:CreateBucket""#,
            r#""arn:aws:s3:::fresh""#,
            "",
        ))
        .await;
        f.at("CreateBucket", &fresh, alice, "/fresh").await.unwrap();
        assert!(denied(
            f.at("CreateBucket", &path("other", None), alice, "/other")
                .await
        ));
    }

    #[tokio::test]
    async fn credential_scope_must_name_s3() {
        let f = fixture().await;
        let r = root();
        let object = path("b", Some("k"));
        for service in ["iam", "sts", "ec2"] {
            let uri = format!(
                "/b/k?X-Amz-Credential=rootkey%2F20260101%2Fus-east-1%2F{service}%2Faws4_request"
            );
            assert!(
                denied(f.at("GetObject", &object, Some(&r), &uri).await),
                "{service}"
            );
        }
        f.at(
            "GetObject",
            &object,
            Some(&r),
            "/b/k?X-Amz-Credential=rootkey%2F20260101%2Fus-east-1%2Fs3%2Faws4_request",
        )
        .await
        .unwrap();
        let header = |service: &'static str| -> [(&'static str, &'static str); 1] {
            [(
                "authorization",
                match service {
                    "iam" => {
                        "AWS4-HMAC-SHA256 Credential=rootkey/20260101/us-east-1/iam/aws4_request, SignedHeaders=host, Signature=00"
                    }
                    _ => {
                        "AWS4-HMAC-SHA256 Credential=rootkey/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00"
                    }
                },
            )]
        };
        assert!(denied(
            f.headed("GetObject", &object, Some(&r), "/b/k", &header("iam"))
                .await
        ));
        f.headed("GetObject", &object, Some(&r), "/b/k", &header("s3"))
            .await
            .unwrap();
        let both = |query_service: &str, header_service: &'static str| {
            let (f, object, r) = (&f, &object, &r);
            let uri = format!(
                "/b/k?X-Amz-Credential=rootkey%2F20260101%2Fus-east-1%2F{query_service}%2Faws4_request&X-Amz-Signature=00"
            );
            async move {
                f.headed("GetObject", object, Some(r), &uri, &header(header_service))
                    .await
            }
        };
        assert!(denied(both("iam", "s3").await), "query iam, header s3");
        assert!(denied(both("sts", "s3").await), "query sts, header s3");
        assert!(denied(both("s3", "iam").await), "query s3, header iam");
        both("s3", "s3").await.unwrap();
        for credential in [
            "rootkey",
            "rootkey%2Fs3",
            "rootkey%2F20260101%2Fus-east-1%2Fs3",
            "rootkey%2F20260101%2Fus-east-1%2Fs3%2Fwrong",
            "rootkey%2Fx%2F20260101%2Fus-east-1%2Fs3%2Faws4_request",
            "",
        ] {
            let uri = format!("/b/k?X-Amz-Credential={credential}");
            assert!(
                denied(f.at("GetObject", &object, Some(&r), &uri).await),
                "{credential}"
            );
        }
        for authorization in [
            "AWS4-HMAC-SHA256 SignedHeaders=host, Signature=00",
            "AWS4-HMAC-SHA256 Credential=rootkey/20260101/us-east-1, Signature=00",
            "AWS4-HMAC-SHA256 Credential=, Signature=00",
        ] {
            assert!(
                denied(
                    f.headed(
                        "GetObject",
                        &object,
                        Some(&r),
                        "/b/k",
                        &[("authorization", authorization)]
                    )
                    .await
                ),
                "{authorization}"
            );
        }
        f.headed(
            "GetObject",
            &object,
            Some(&r),
            "/b/k",
            &[("authorization", "AWS rootkey:signature")],
        )
        .await
        .unwrap();
        let unsigned = "/b/k?X-Amz-Credential=x%2F20260101%2Fus-east-1%2Fiam%2Faws4_request";
        assert!(denied(f.at("GetObject", &object, None, unsigned).await));
    }

    #[tokio::test]
    async fn copy_needs_tag_permission_only_when_replacing_tags() {
        let f = fixture().await;
        let alice = Some(&f.alice);
        f.alice_policy(&identity(r#""s3:PutObject""#, r#""*""#, ""))
            .await;
        let dst = path("b", Some("dst"));
        let copy = |headers: &'static [(&'static str, &'static str)]| {
            let (f, dst) = (&f, &dst);
            async move { f.headed("CopyObject", dst, alice, "/b/dst", headers).await }
        };
        copy(&[("x-amz-copy-source", "b/src")]).await.unwrap();
        copy(&[("x-amz-copy-source", "b/src"), ("x-amz-tagging", "a=1")])
            .await
            .unwrap();
        copy(&[
            ("x-amz-copy-source", "b/src"),
            ("x-amz-tagging", "a=1"),
            ("x-amz-tagging-directive", "COPY"),
        ])
        .await
        .unwrap();
        assert!(denied(
            copy(&[
                ("x-amz-copy-source", "b/src"),
                ("x-amz-tagging", "a=1"),
                ("x-amz-tagging-directive", "REPLACE"),
            ])
            .await
        ));
        f.alice_policy(&identity(
            r#"["s3:PutObject","s3:PutObjectTagging"]"#,
            r#""*""#,
            "",
        ))
        .await;
        copy(&[
            ("x-amz-copy-source", "b/src"),
            ("x-amz-tagging", "a=1"),
            ("x-amz-tagging-directive", "REPLACE"),
        ])
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn header_token_sessions_through_decide() {
        let f = fixture().await;
        f.alice_policy(&identity(r#""s3:GetObject""#, r#""*""#, ""))
            .await;
        let (temp, token) = f.session(false, None).await;
        let object = path("b", Some("k"));
        let get = |token: String| {
            let (f, object, temp) = (&f, &object, &temp);
            async move {
                let mut headers = empty_body();
                headers.insert(
                    "x-amz-security-token",
                    HeaderValue::from_str(&token).unwrap(),
                );
                f.run(
                    "GetObject",
                    object,
                    Some(temp),
                    "/b/k",
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        get(token.clone()).await.unwrap();
        assert_eq!(
            code(get(format!("{token}x")).await),
            Some(S3ErrorCode::InvalidAccessKeyId)
        );
        assert_eq!(
            code(f.at("GetObject", &object, Some(&temp), "/b/k").await),
            Some(S3ErrorCode::InvalidAccessKeyId)
        );
        f.store
            .set_session_expiry(&temp.access_key, SystemTime::now() - Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(code(get(token).await), Some(S3ErrorCode::ExpiredToken));
    }

    #[tokio::test]
    async fn role_session_policy_narrows_through_decide() {
        let f = fixture().await;
        f.store
            .create_role(NewRole {
                name: "r".to_owned(),
                unique_id: role_id().unwrap(),
                trust_policy: r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::{account}:root"},"Action":"sts:AssumeRole"}}"#.to_owned(),
                description: None,
                max_session_secs: 3600,
            })
            .await
            .unwrap();
        f.store
            .put_policy(Entity::Role("r"), "p", &identity(r#""s3:*""#, r#""*""#, ""))
            .await
            .unwrap();
        let session_policy = identity(r#""s3:GetObject""#, r#""*""#, "");
        let (temp, token) = f.session(true, Some(&session_policy)).await;
        let call = |op: &'static str| {
            let (f, temp, token) = (&f, &temp, &token);
            async move {
                let mut headers = empty_body();
                headers.insert(
                    "x-amz-security-token",
                    HeaderValue::from_str(token).unwrap(),
                );
                f.run(
                    op,
                    &path("b", Some("k")),
                    Some(temp),
                    "/b/k",
                    &headers,
                    &mut peer([10, 0, 0, 9], false),
                )
                .await
            }
        };
        call("GetObject").await.unwrap();
        assert!(denied(call("PutObject").await));
        f.set_policy(&policy(&[allow(
            &format!(r#"{{"AWS":"arn:aws:sts::{ACCOUNT}:assumed-role/r/ss"}}"#),
            r#""s3:PutObject""#,
            r#""arn:aws:s3:::b/*""#,
            "",
        )]))
        .await;
        call("PutObject").await.unwrap();
    }

    // unverified: the GetObjectAttributes page words the versioned pair as "if the bucket is
    // versioned"; Mucket asks for s3:GetObjectVersion + s3:GetObjectVersionAttributes when the
    // request carries a versionId, as for every other versioned read.
    #[tokio::test]
    async fn get_object_attributes_needs_both_actions() {
        let f = fixture().await;
        f.alice_policy(&identity(r#""s3:GetObject""#, r#""*""#, ""))
            .await;
        assert!(denied(
            f.object("GetObjectAttributes", "k", Some(&f.alice)).await
        ));
        f.alice_policy(&identity(r#""s3:GetObjectAttributes""#, r#""*""#, ""))
            .await;
        assert!(denied(
            f.object("GetObjectAttributes", "k", Some(&f.alice)).await
        ));
        f.alice_policy(&identity(
            r#"["s3:GetObject","s3:GetObjectAttributes"]"#,
            r#""*""#,
            "",
        ))
        .await;
        f.object("GetObjectAttributes", "k", Some(&f.alice))
            .await
            .unwrap();
    }

    #[test]
    fn denial_messages_name_iam_callers_only() {
        let as_caller = |caller: Caller| Authz {
            caller: Arc::new(caller),
            ..Authz::root_for_tests()
        };
        let user = as_caller(Caller::User {
            name: "alice".to_owned(),
            unique_id: "AIDAALICE".to_owned(),
            policies: vec![],
            temporary: false,
        });
        let session = as_caller(Caller::Role {
            role: "r".to_owned(),
            role_unique_id: "AROAR".to_owned(),
            session: "s".to_owned(),
            policies: vec![],
            session_policy: None,
        });
        let object = "arn:aws:s3:::b/k";
        let cases = [
            (
                &user,
                Outcome::ImplicitDeny(PolicyType::Identity),
                "User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:GetObject on resource: \"arn:aws:s3:::b/k\" because no identity-based policy allows the s3:GetObject action",
            ),
            (
                &user,
                Outcome::ExplicitDeny(PolicyType::Resource),
                "User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:GetObject on resource: \"arn:aws:s3:::b/k\" with an explicit deny in a resource-based policy",
            ),
            (
                &session,
                Outcome::ImplicitDeny(PolicyType::Session),
                "User: arn:aws:sts::123456789012:assumed-role/r/s is not authorized to perform: s3:GetObject on resource: \"arn:aws:s3:::b/k\" because no session policy allows the s3:GetObject action",
            ),
            (
                &session,
                Outcome::ExplicitDeny(PolicyType::Identity),
                "User: arn:aws:sts::123456789012:assumed-role/r/s is not authorized to perform: s3:GetObject on resource: \"arn:aws:s3:::b/k\" with an explicit deny in an identity-based policy",
            ),
        ];
        for (authz, outcome, expected) in cases {
            let err = authz.denial("s3:GetObject", object, outcome);
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            assert_eq!(err.message(), Some(expected));
        }
        for authz in [as_caller(Caller::Anonymous), Authz::root_for_tests()] {
            let outcome = Outcome::ExplicitDeny(PolicyType::Resource);
            assert_eq!(authz.denial_message("s3:GetObject", object, outcome), None);
            assert_eq!(
                authz.denial("s3:GetObject", object, outcome).message(),
                s3_error!(AccessDenied).message()
            );
        }
        let blocked = user.blocked_public_acls("s3:PutObjectAcl", object);
        assert_eq!(blocked.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(
            blocked.message(),
            Some(
                "User: arn:aws:iam::123456789012:user/alice is not authorized to perform: s3:PutObjectAcl on resource: \"arn:aws:s3:::b/k\" because public ACLs are prevented by the BlockPublicAcls setting in S3 Block Public Access."
            )
        );
        for authz in [as_caller(Caller::Anonymous), Authz::root_for_tests()] {
            assert_eq!(
                authz
                    .blocked_public_acls("s3:PutBucketAcl", "arn:aws:s3:::b")
                    .message(),
                s3_error!(AccessDenied).message()
            );
        }
    }

    #[tokio::test]
    async fn authz_reuses_the_parsed_policy_only_for_the_same_text() {
        let f = fixture().await;
        let alice = Some(&f.alice);
        let grant = |principal: &str| {
            policy(&[allow(
                &format!(r#"{{"AWS":"arn:aws:iam::{ACCOUNT}:user/{principal}"}}"#),
                r#""s3:GetObject""#,
                r#""arn:aws:s3:::b/*""#,
                "",
            )])
        };
        f.set_policy(&grant("alice")).await;
        let mut ext = peer([10, 0, 0, 9], false);
        f.run(
            "GetObject",
            &path("b", Some("k")),
            alice,
            "/b/k",
            &empty_body(),
            &mut ext,
        )
        .await
        .unwrap();
        let authz = ext.get::<Authz>().unwrap().clone();
        assert!(authz.parsed.is_some());
        let before = f.store.get_bucket("b").await.unwrap();
        assert_eq!(
            authz.decide(&before, "s3:GetObject", Some("k"), &[]),
            Decision::Allow
        );

        f.store
            .create_user("bob", &user_id().unwrap())
            .await
            .unwrap();
        f.set_policy(&grant("bob")).await;
        let after = f.store.get_bucket("b").await.unwrap();
        assert_eq!(
            authz.decide(&after, "s3:GetObject", Some("k"), &[]),
            Decision::ImplicitDeny
        );
        f.store.create_bucket("c").await.unwrap();
        let other = f.store.get_bucket("c").await.unwrap();
        assert_eq!(
            authz.decide(&other, "s3:GetObject", Some("k"), &[]),
            Decision::ImplicitDeny
        );
    }

    #[tokio::test]
    async fn authz_decide_on_a_corrupt_policy() {
        let f = fixture().await;
        let bucket = f.store.get_bucket("b").await.unwrap();
        f.store
            .set_bucket_policy(&bucket, Some("{broken".to_owned()))
            .await
            .unwrap();
        let bucket = f.store.get_bucket("b").await.unwrap();
        for caller in [Caller::Root, Caller::Anonymous] {
            let authz = Authz {
                caller: Arc::new(caller.clone()),
                source_ip: IpAddr::from(Ipv4Addr::LOCALHOST),
                secure_transport: false,
                account_id: Arc::from(ACCOUNT),
                parsed: None,
                unless_initiator: None,
            };
            for (action, key) in [
                ("s3:GetObject", Some("k")),
                ("s3:ListBucket", None),
                ("s3:DeleteBucketPolicy", None),
            ] {
                assert_eq!(
                    authz.decide(&bucket, action, key, &[]),
                    Decision::ImplicitDeny,
                    "{caller:?} {action}"
                );
            }
        }
        let user = Authz {
            caller: Arc::new(Caller::User {
                name: "alice".to_owned(),
                unique_id: "AIDAALICE".to_owned(),
                policies: vec![],
                temporary: false,
            }),
            ..Authz::root_for_tests()
        };
        let err = user
            .require(&bucket, "s3:GetObject", Some("k"), &[])
            .unwrap_err();
        assert_eq!(err.message(), s3_error!(AccessDenied).message());
    }

    #[tokio::test]
    async fn refusals_by_header_or_size_come_after_the_decision() {
        let f = fixture().await;
        let r = root();
        let alice = f.alice.clone();
        let mut long = HeaderMap::new();
        long.insert(CONTENT_LENGTH, HeaderValue::from_static("4097"));
        let acl_write =
            |op: &'static str, key: Option<&'static str>, uri: &'static str, credentials| {
                let (f, long) = (&f, &long);
                async move {
                    f.run(
                        op,
                        &path("b", key),
                        credentials,
                        uri,
                        long,
                        &mut peer([10, 0, 0, 9], false),
                    )
                    .await
                }
            };
        for (op, key, uri) in [
            ("PutBucketAcl", None, "/b?acl"),
            ("PutObjectAcl", Some("k"), "/b/k?acl"),
        ] {
            for credentials in [None, Some(&alice)] {
                assert!(
                    denied(acl_write(op, key, uri, credentials).await),
                    "{op} {credentials:?}"
                );
            }
            assert_eq!(
                code(acl_write(op, key, uri, Some(&r)).await),
                Some(S3ErrorCode::AccessControlListNotSupported),
                "{op}"
            );
        }
        let fresh = path("fresh", None);
        for value in [ACCOUNT, "999999999999", "abc", ""] {
            let owner: &[(&str, &str)] = &[(EXPECTED_BUCKET_OWNER, value)];
            let create = f
                .headed("CreateBucket", &fresh, None, "/fresh", owner)
                .await;
            if value.len() == 12 {
                assert_eq!(
                    code(create),
                    Some(S3ErrorCode::NoSuchBucket),
                    "anonymous CreateBucket {value:?}"
                );
            } else {
                assert!(denied(create), "anonymous CreateBucket {value:?}");
            }
            assert!(
                denied(
                    f.headed("GetObject", &path("b", Some("k")), None, "/b/k", owner)
                        .await
                ),
                "anonymous GetObject {value:?}"
            );
        }
        assert_eq!(
            code(
                f.headed(
                    "CreateBucket",
                    &fresh,
                    Some(&r),
                    "/fresh",
                    &[(EXPECTED_BUCKET_OWNER, "")]
                )
                .await
            ),
            Some(S3ErrorCode::InvalidBucketOwnerAWSAccountID)
        );
    }

    #[tokio::test]
    async fn anonymous_delete_objects_body_is_capped_and_timed() {
        let f = fixture().await;
        let bucket = path("b", None);
        let delete = |length: &'static str| {
            let (f, bucket) = (&f, &bucket);
            async move {
                let mut headers = with_md5(HeaderMap::new());
                headers.insert(CONTENT_LENGTH, HeaderValue::from_static(length));
                let mut ext = peer([10, 0, 0, 9], false);
                ext.insert(BodyDeadline::new(Duration::from_secs(10)));
                let result = f
                    .run(
                        "DeleteObjects",
                        bucket,
                        None,
                        "/b?delete",
                        &headers,
                        &mut ext,
                    )
                    .await;
                (result, ext.get::<BodyDeadline>().unwrap().deadline())
            }
        };
        let (result, deadline) = delete("2048000").await;
        result.unwrap();
        assert!(deadline.is_some());
        let (result, deadline) = delete("2048001").await;
        assert_eq!(code(result), Some(S3ErrorCode::MaxMessageLengthExceeded));
        assert!(deadline.is_none());
        let mut ext = peer([10, 0, 0, 9], false);
        ext.insert(BodyDeadline::new(Duration::from_secs(10)));
        let mut headers = with_md5(HeaderMap::new());
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("2048000"));
        f.run(
            "DeleteObjects",
            &bucket,
            Some(&root()),
            "/b?delete",
            &headers,
            &mut ext,
        )
        .await
        .unwrap();
        assert!(ext.get::<BodyDeadline>().unwrap().deadline().is_none());
    }

    #[tokio::test]
    async fn anonymous_delete_objects_bodies_share_one_budget() {
        let f = fixture().await;
        f.access
            .anonymous_budget
            .forget_permits(ANONYMOUS_BODY_BUDGET - 3 * 1024 * 1024);
        let bucket = path("b", None);
        let delete = |credentials: Option<Credentials>| {
            let (f, bucket) = (&f, &bucket);
            async move {
                let mut headers = with_md5(HeaderMap::new());
                headers.insert(CONTENT_LENGTH, HeaderValue::from_static("2048000"));
                let mut ext = peer([10, 0, 0, 9], false);
                ext.insert(BodyDeadline::new(Duration::from_secs(10)));
                let result = f
                    .run(
                        "DeleteObjects",
                        bucket,
                        credentials.as_ref(),
                        "/b?delete",
                        &headers,
                        &mut ext,
                    )
                    .await;
                let deadline = ext.get::<BodyDeadline>().unwrap().deadline();
                (result, deadline, ext)
            }
        };
        let (result, deadline, held) = delete(None).await;
        result.unwrap();
        assert!(deadline.is_some());
        let (result, deadline, _) = delete(None).await;
        assert_eq!(code(result), Some(S3ErrorCode::SlowDown));
        assert!(deadline.is_none());
        let (result, _, _) = delete(Some(root())).await;
        result.unwrap();
        drop(held);
        let (result, _, _) = delete(None).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn expected_owner_first_value_decides() {
        let f = fixture().await;
        let r = Some(root());
        let object = path("b", Some("k"));
        let get = |values: &'static [(&'static str, &'static str)]| {
            let (f, r, object) = (&f, &r, &object);
            async move {
                f.headed("GetObject", object, r.as_ref(), "/b/k", values)
                    .await
            }
        };
        get(&[(EXPECTED_BUCKET_OWNER, ACCOUNT)]).await.unwrap();
        for values in [
            &[
                (EXPECTED_BUCKET_OWNER, ACCOUNT),
                (EXPECTED_BUCKET_OWNER, ACCOUNT),
            ][..],
            &[
                (EXPECTED_BUCKET_OWNER, ACCOUNT),
                (EXPECTED_BUCKET_OWNER, "999999999999"),
            ],
        ] {
            get(values).await.unwrap();
        }
        assert!(denied(
            get(&[
                (EXPECTED_BUCKET_OWNER, "999999999999"),
                (EXPECTED_BUCKET_OWNER, ACCOUNT),
            ])
            .await
        ));
        assert_eq!(
            code(get(&[(EXPECTED_BUCKET_OWNER, "123456789012,999999999999")]).await),
            Some(S3ErrorCode::InvalidBucketOwnerAWSAccountID)
        );
        let folded = |value: &'static str| {
            let f = &f;
            let object = &object;
            let r = &r;
            async move {
                let mut ext = peer([10, 0, 0, 9], false);
                ext.insert(FoldedExpectedOwner);
                f.run(
                    "GetObject",
                    object,
                    r.as_ref(),
                    "/b/k",
                    &with(&[(EXPECTED_BUCKET_OWNER, value)]),
                    &mut ext,
                )
                .await
            }
        };
        folded("123456789012,999999999999").await.unwrap();
        assert!(denied(folded("999999999999,123456789012").await));
        assert_eq!(
            code(get(&[(EXPECTED_BUCKET_OWNER, "")]).await),
            Some(S3ErrorCode::InvalidBucketOwnerAWSAccountID)
        );
        assert!(check_owner(ACCOUNT, ACCOUNT).is_ok());
        assert!(check_owner(" 123456789012", ACCOUNT).is_err());
    }
}
