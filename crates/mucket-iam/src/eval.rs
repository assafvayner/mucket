use std::{borrow::Cow, net::IpAddr};

use ipnet::IpNet;

use crate::{
    pattern::{wildcard_match, wildcard_match_ignore_ascii_case},
    policy::{
        Condition, ConditionKey, Effect, Operator, Policy, PrincipalRef, Principals, Selector,
        Statement, USERNAME_VARIABLE, Version, render_arn, unmapped_net,
    },
};

pub const ROOT_EXEMPT_ACTIONS: [&str; 3] = [
    "s3:GetBucketPolicy",
    "s3:PutBucketPolicy",
    "s3:DeleteBucketPolicy",
];

const ASSUME_ROLE: &str = "sts:AssumeRole";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Caller {
    Anonymous,
    Root,
    User {
        name: String,
        unique_id: String,
        policies: Vec<Policy>,
        temporary: bool,
    },
    Role {
        role: String,
        role_unique_id: String,
        session: String,
        policies: Vec<Policy>,
        session_policy: Option<Policy>,
    },
}

impl Caller {
    pub fn arn(&self, account_id: &str) -> Option<String> {
        match self {
            Caller::Anonymous => None,
            Caller::Root => Some(format!("arn:aws:iam::{account_id}:root")),
            Caller::User { name, .. } => Some(format!("arn:aws:iam::{account_id}:user/{name}")),
            Caller::Role { role, session, .. } => Some(format!(
                "arn:aws:sts::{account_id}:assumed-role/{role}/{session}"
            )),
        }
    }

    pub fn principal_arn(&self, account_id: &str) -> Option<String> {
        match self {
            Caller::Role { role, .. } => Some(format!("arn:aws:iam::{account_id}:role/{role}")),
            other => other.arn(account_id),
        }
    }

    pub fn username(&self) -> Option<&str> {
        match self {
            Caller::User { name, .. } => Some(name),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Context {
    pub source_ip: IpAddr,
    pub secure_transport: bool,
    pub extra: Vec<(ConditionKey, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Allow,
    ExplicitDeny,
    ImplicitDeny,
}

/// The kind of policy a denial is attributed to, as AWS names it in an `AccessDenied` message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyType {
    Identity,
    Resource,
    Session,
}

/// A `Decision` together with the kind of policy that denied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Allow,
    ExplicitDeny(PolicyType),
    ImplicitDeny(PolicyType),
}

impl Outcome {
    pub fn decision(self) -> Decision {
        match self {
            Outcome::Allow => Decision::Allow,
            Outcome::ExplicitDeny(_) => Decision::ExplicitDeny,
            Outcome::ImplicitDeny(_) => Decision::ImplicitDeny,
        }
    }
}

pub struct Access<'a> {
    pub action: &'a str,
    pub resource: &'a str,
    pub context: &'a Context,
    pub account_id: &'a str,
}

/// A policy or request context the evaluator cannot interpret. An `Allow` statement that hits it
/// does not apply; a `Deny` statement that hits it applies.
struct Invalid;

/// How a resource or trust policy names the caller, weakest first. `Account` delegates to the
/// identity side and grants nothing by itself; `Role` grants, narrowed by a session policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Grant {
    Account,
    Role,
    Direct,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Resource,
    Trust,
    Identity,
}

#[derive(Default)]
struct Verdict {
    deny: bool,
    allow: Option<Grant>,
}

impl Verdict {
    fn merge(self, other: Verdict) -> Verdict {
        Verdict {
            deny: self.deny || other.deny,
            allow: self.allow.max(other.allow),
        }
    }
}

struct Request<'a> {
    caller: &'a Caller,
    action: &'a str,
    resource: &'a str,
    context: &'a Context,
    account_id: &'a str,
}

fn principal_grant(principal: &PrincipalRef, caller: &Caller) -> Option<Grant> {
    match (principal, caller) {
        (PrincipalRef::Anyone, _) => Some(Grant::Direct),
        (PrincipalRef::Account, Caller::Root | Caller::User { .. } | Caller::Role { .. }) => {
            Some(Grant::Account)
        }
        (PrincipalRef::User(n), Caller::User { name, .. }) if n == name => Some(Grant::Direct),
        (PrincipalRef::Role(r), Caller::Role { role, .. }) if r == role => Some(Grant::Role),
        (
            PrincipalRef::Session {
                role: r,
                session: s,
            },
            Caller::Role { role, session, .. },
        ) if r == role && s == session => Some(Grant::Direct),
        _ => None,
    }
}

/// `NotPrincipal` exempts only root (by the account ARN) and, through `*`, everyone: AWS S3 denied
/// an IAM user listed by its ARN, with or without the account ARN, and a role session listed by
/// its session ARN with its role and account ARNs (observed), so no user and no role session is
/// ever exempted.
fn exempted(principal: &PrincipalRef, caller: &Caller) -> bool {
    matches!(
        (principal, caller),
        (PrincipalRef::Anyone, _) | (PrincipalRef::Account, Caller::Root)
    )
}

fn statement_principal(
    statement: &Statement,
    kind: Kind,
    caller: &Caller,
) -> Result<Option<Grant>, Invalid> {
    match (kind, &statement.principals) {
        (Kind::Identity, None) => Ok(Some(Grant::Direct)),
        (Kind::Identity, Some(_)) | (_, None) => Err(Invalid),
        (_, Some(Principals::Is(list) | Principals::IsNot(list))) if list.is_empty() => {
            Err(Invalid)
        }
        (_, Some(Principals::Is(list))) => Ok(list
            .iter()
            .filter_map(|p| match (kind, p) {
                (Kind::Trust, PrincipalRef::Anyone) => {
                    principal_grant(&PrincipalRef::Account, caller)
                }
                _ => principal_grant(p, caller),
            })
            .max()),
        (_, Some(Principals::IsNot(_))) if statement.effect == Effect::Allow => Err(Invalid),
        (_, Some(Principals::IsNot(list))) => Ok(list
            .iter()
            .all(|p| !exempted(p, caller))
            .then_some(Grant::Direct)),
    }
}

fn action_matches(actions: &Selector, action: &str) -> Result<bool, Invalid> {
    let (patterns, positive) = match actions {
        Selector::Is(p) => (p, true),
        Selector::IsNot(p) => (p, false),
    };
    if patterns.is_empty() {
        return Err(Invalid);
    }
    let any = patterns
        .iter()
        .any(|p| wildcard_match_ignore_ascii_case(p, action));
    Ok(any == positive)
}

/// `Ok(None)` when the text needs `${aws:username}` and the caller has none.
fn substitute<'t>(
    text: &'t str,
    version: Option<Version>,
    caller: &Caller,
) -> Result<Option<Cow<'t, str>>, Invalid> {
    if version != Some(Version::V2012) || !text.contains("${") {
        return Ok(Some(Cow::Borrowed(text)));
    }
    let replaced = if text.contains(USERNAME_VARIABLE) {
        let Some(name) = caller.username() else {
            return Ok(None);
        };
        text.replace(USERNAME_VARIABLE, name)
    } else {
        text.to_string()
    };
    if replaced.contains("${") {
        return Err(Invalid);
    }
    Ok(Some(Cow::Owned(replaced)))
}

fn resource_matches(
    statement: &Statement,
    kind: Kind,
    version: Option<Version>,
    request: &Request<'_>,
) -> Result<bool, Invalid> {
    let (patterns, positive) = match &statement.resources {
        None if kind == Kind::Trust => return Ok(true),
        None => return Err(Invalid),
        Some(Selector::Is(p)) => (p, true),
        Some(Selector::IsNot(p)) => (p, false),
    };
    if patterns.is_empty() {
        return Err(Invalid);
    }
    let mut any = false;
    for pattern in patterns {
        let Some(pattern) = substitute(pattern, version, request.caller)? else {
            if positive {
                continue;
            }
            return Ok(false);
        };
        any |= wildcard_match(&render_arn(&pattern, request.account_id), request.resource);
    }
    Ok(any == positive)
}

fn context_value(key: ConditionKey, request: &Request<'_>) -> Result<Option<String>, Invalid> {
    let derived = match key {
        ConditionKey::SourceIp => Some(Some(request.context.source_ip.to_canonical().to_string())),
        ConditionKey::SecureTransport => Some(Some(request.context.secure_transport.to_string())),
        ConditionKey::Username => Some(request.caller.username().map(str::to_string)),
        ConditionKey::PrincipalArn => Some(request.caller.principal_arn(request.account_id)),
        ConditionKey::S3Prefix
        | ConditionKey::S3Delimiter
        | ConditionKey::S3MaxKeys
        | ConditionKey::S3StorageClass
        | ConditionKey::S3VersionId => None,
    };
    let supplied: Vec<&String> = request
        .context
        .extra
        .iter()
        .filter(|(k, _)| *k == key)
        .map(|(_, v)| v)
        .collect();
    match (derived, supplied.as_slice()) {
        (Some(value), []) => Ok(value),
        (None, []) => Ok(None),
        (None, [value]) => Ok(Some((*value).clone())),
        _ => Err(Invalid),
    }
}

fn parse_all<T>(values: &[String], parse: impl Fn(&str) -> Option<T>) -> Result<Vec<T>, Invalid> {
    values.iter().map(|v| parse(v).ok_or(Invalid)).collect()
}

fn parse_bool(text: &str) -> Option<bool> {
    match text {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    }
}

fn parse_net(text: &str) -> Option<IpNet> {
    let text = unmapped_net(text)?;
    text.parse::<IpNet>()
        .ok()
        .or_else(|| text.parse::<IpAddr>().ok().map(IpNet::from))
}

/// Missing key: positive operators false, negated operators true, `…IfExists` true; `Null` tests
/// presence. A request value of the wrong type (a non-numeric `s3:max-keys`) makes the condition
/// false whatever the operator.
fn condition_holds(
    condition: &Condition,
    version: Option<Version>,
    request: &Request<'_>,
) -> Result<bool, Invalid> {
    let Condition {
        op,
        if_exists,
        key,
        values,
    } = condition;
    let op = *op;
    if values.is_empty() || !op.supports(*key) || (*if_exists && op == Operator::Null) {
        return Err(Invalid);
    }
    let actual = context_value(*key, request)?;
    let negated = matches!(
        op,
        Operator::StringNotEquals
            | Operator::StringNotLike
            | Operator::NotIpAddress
            | Operator::NumericNotEquals
    );
    let absent = *if_exists || negated;
    let matched = match op {
        Operator::Null => {
            let wanted = parse_all(values, parse_bool)?;
            return Ok(wanted.contains(&actual.is_none()));
        }
        Operator::StringEquals
        | Operator::StringNotEquals
        | Operator::StringLike
        | Operator::StringNotLike => {
            let mut patterns = Vec::with_capacity(values.len());
            for value in values {
                let Some(value) = substitute(value, version, request.caller)? else {
                    if negated {
                        return Ok(false);
                    }
                    continue;
                };
                patterns.push(if *key == ConditionKey::PrincipalArn {
                    render_arn(&value, request.account_id)
                } else {
                    value.into_owned()
                });
            }
            let Some(actual) = actual else {
                return Ok(absent);
            };
            let like = matches!(op, Operator::StringLike | Operator::StringNotLike);
            patterns.iter().any(|p| {
                if like {
                    wildcard_match(p, &actual)
                } else {
                    *p == actual
                }
            })
        }
        Operator::Bool => {
            let wanted = parse_all(values, parse_bool)?;
            let Some(actual) = actual else {
                return Ok(absent);
            };
            let Some(actual) = parse_bool(&actual) else {
                return Ok(false);
            };
            wanted.contains(&actual)
        }
        Operator::IpAddress | Operator::NotIpAddress => {
            let nets = parse_all(values, parse_net)?;
            let Some(actual) = actual else {
                return Ok(absent);
            };
            let Ok(actual) = actual.parse::<IpAddr>() else {
                return Ok(false);
            };
            nets.iter().any(|net| net.contains(&actual))
        }
        Operator::NumericEquals
        | Operator::NumericNotEquals
        | Operator::NumericLessThan
        | Operator::NumericLessThanEquals
        | Operator::NumericGreaterThan
        | Operator::NumericGreaterThanEquals => {
            let bounds = parse_all(values, |v| v.parse::<i64>().ok())?;
            let Some(actual) = actual else {
                return Ok(absent);
            };
            let Ok(actual) = actual.parse::<i64>() else {
                return Ok(false);
            };
            bounds.iter().any(|&bound| match op {
                Operator::NumericLessThan => actual < bound,
                Operator::NumericLessThanEquals => actual <= bound,
                Operator::NumericGreaterThan => actual > bound,
                Operator::NumericGreaterThanEquals => actual >= bound,
                _ => actual == bound,
            })
        }
    };
    Ok(matched != negated)
}

fn conditions_hold(
    conditions: &[Condition],
    version: Option<Version>,
    request: &Request<'_>,
) -> Result<bool, Invalid> {
    let mut all = true;
    for condition in conditions {
        all &= condition_holds(condition, version, request)?;
    }
    Ok(all)
}

fn statement_hit(
    statement: &Statement,
    kind: Kind,
    version: Option<Version>,
    request: &Request<'_>,
) -> Result<Option<Grant>, Invalid> {
    let Some(grant) = statement_principal(statement, kind, request.caller)? else {
        return Ok(None);
    };
    if !action_matches(&statement.actions, request.action)?
        || !resource_matches(statement, kind, version, request)?
        || !conditions_hold(&statement.conditions, version, request)?
    {
        return Ok(None);
    }
    Ok(Some(grant))
}

fn evaluate(policy: &Policy, kind: Kind, request: &Request<'_>) -> Verdict {
    let mut verdict = Verdict::default();
    for statement in &policy.statements {
        let hit = statement_hit(statement, kind, policy.version, request);
        match (statement.effect, hit) {
            (Effect::Deny, Ok(Some(_)) | Err(Invalid)) => verdict.deny = true,
            (Effect::Allow, Ok(Some(grant))) => verdict.allow = verdict.allow.max(Some(grant)),
            _ => {}
        }
    }
    verdict
}

fn evaluate_all(policies: &[Policy], kind: Kind, request: &Request<'_>) -> Verdict {
    policies
        .iter()
        .map(|p| evaluate(p, kind, request))
        .fold(Verdict::default(), Verdict::merge)
}

/// The identity side of a principal: its own policies, narrowed by a session policy when there is
/// one.
struct IdentitySide {
    identity_deny: bool,
    session_deny: bool,
    identity_allows: bool,
    session_permits: bool,
}

impl IdentitySide {
    fn new(policies: &[Policy], session_policy: Option<&Policy>, request: &Request<'_>) -> Self {
        let identity = evaluate_all(policies, Kind::Identity, request);
        let session = session_policy.map(|p| evaluate(p, Kind::Identity, request));
        IdentitySide {
            identity_deny: identity.deny,
            session_deny: session.as_ref().is_some_and(|s| s.deny),
            identity_allows: identity.allow.is_some(),
            session_permits: session.as_ref().is_none_or(|s| s.allow.is_some()),
        }
    }

    fn explicit_deny(&self) -> Option<PolicyType> {
        if self.identity_deny {
            Some(PolicyType::Identity)
        } else if self.session_deny {
            Some(PolicyType::Session)
        } else {
            None
        }
    }
}

pub fn authorize(
    caller: &Caller,
    resource_policy: Option<&Policy>,
    restrict_public: bool,
    access: &Access<'_>,
) -> Decision {
    authorize_outcome(caller, resource_policy, restrict_public, access).decision()
}

/// `authorize`, also naming the kind of policy that denied: an explicit deny in the resource
/// policy first, then in the identity policies, then in the session policy; an implicit deny is
/// the session policy's when it alone withheld a grant, else the identity policies' (the resource
/// policy's for an anonymous caller).
pub fn authorize_outcome(
    caller: &Caller,
    resource_policy: Option<&Policy>,
    restrict_public: bool,
    access: &Access<'_>,
) -> Outcome {
    let request = Request {
        caller,
        action: access.action,
        resource: access.resource,
        context: access.context,
        account_id: access.account_id,
    };
    let bucket = resource_policy
        .map(|p| evaluate(p, Kind::Resource, &request))
        .unwrap_or_default();
    if bucket.deny {
        let exempt = *caller == Caller::Root
            && ROOT_EXEMPT_ACTIONS
                .iter()
                .any(|a| a.eq_ignore_ascii_case(access.action));
        if !exempt {
            return Outcome::ExplicitDeny(PolicyType::Resource);
        }
    }
    match caller {
        Caller::Anonymous => {
            if bucket.allow.is_some() && !restrict_public {
                Outcome::Allow
            } else {
                Outcome::ImplicitDeny(PolicyType::Resource)
            }
        }
        Caller::Root => Outcome::Allow,
        Caller::User { policies, .. } => {
            let side = IdentitySide::new(policies, None, &request);
            if let Some(kind) = side.explicit_deny() {
                Outcome::ExplicitDeny(kind)
            } else if bucket.allow == Some(Grant::Direct) || side.identity_allows {
                Outcome::Allow
            } else {
                Outcome::ImplicitDeny(PolicyType::Identity)
            }
        }
        Caller::Role {
            policies,
            session_policy,
            ..
        } => {
            let side = IdentitySide::new(policies, session_policy.as_ref(), &request);
            let granted = bucket.allow == Some(Grant::Role) || side.identity_allows;
            if let Some(kind) = side.explicit_deny() {
                Outcome::ExplicitDeny(kind)
            } else if bucket.allow == Some(Grant::Direct) || (granted && side.session_permits) {
                Outcome::Allow
            } else if granted {
                Outcome::ImplicitDeny(PolicyType::Session)
            } else {
                Outcome::ImplicitDeny(PolicyType::Identity)
            }
        }
    }
}

pub fn may_assume(
    caller: &Caller,
    trust: &Policy,
    role_arn: &str,
    context: &Context,
    account_id: &str,
) -> Decision {
    let (policies, session_policy) = match caller {
        Caller::Anonymous | Caller::Root => return Decision::ImplicitDeny,
        Caller::User { policies, .. } => (policies, None),
        Caller::Role {
            policies,
            session_policy,
            ..
        } => (policies, session_policy.as_ref()),
    };
    let request = Request {
        caller,
        action: ASSUME_ROLE,
        resource: role_arn,
        context,
        account_id,
    };
    let trusted = evaluate(trust, Kind::Trust, &request);
    let side = IdentitySide::new(policies, session_policy, &request);
    if trusted.deny || side.explicit_deny().is_some() {
        return Decision::ExplicitDeny;
    }
    let allowed = trusted.allow == Some(Grant::Direct)
        || (trusted.allow.is_some() && side.identity_allows && side.session_permits);
    if allowed {
        Decision::Allow
    } else {
        Decision::ImplicitDeny
    }
}

#[cfg(test)]
mod tests {
    use std::slice;

    use super::{Decision::*, *};
    use crate::policy::{
        ACCOUNT_PLACEHOLDER, Condition, Operator, PolicyKind, PrincipalRef, Principals, Selector,
    };

    const ACCT: &str = "123456789012";
    const OTHER: &str = "210987654321";
    const OBJ: &str = "arn:aws:s3:::b/k";
    const BKT: &str = "arn:aws:s3:::b";
    const V2012: Option<&str> = Some("2012-10-17");

    /// Caller, request context, whether the condition holds.
    type Case<'a> = (&'a Caller, Context, bool);
    /// (effect, principal shorthand) of the single bucket-policy statement, and the policy.
    type BucketCase<'a> = (Option<(&'a str, &'a str)>, Option<Policy>);

    fn principal_json(short: &str) -> String {
        if short == "*" {
            return "\"*\"".to_string();
        }
        let arns: Vec<String> = short
            .split(',')
            .map(|p| match p {
                "account" => ACCT.to_string(),
                "root" => format!("arn:aws:iam::{ACCT}:root"),
                _ => match p.split_once('/') {
                    Some(("user", n)) => format!("arn:aws:iam::{ACCT}:user/{n}"),
                    Some(("role", n)) => format!("arn:aws:iam::{ACCT}:role/{n}"),
                    Some(("session", rs)) => format!("arn:aws:sts::{ACCT}:assumed-role/{rs}"),
                    _ => panic!("unknown principal shorthand {p}"),
                },
            })
            .map(|arn| format!("\"{arn}\""))
            .collect();
        format!(r#"{{"AWS":[{}]}}"#, arns.join(","))
    }

    fn quoted(v: &str) -> String {
        if v.starts_with('[') {
            v.to_string()
        } else {
            format!("\"{v}\"")
        }
    }

    /// `principal` / `action` / `resource` starting with `not ` become `NotPrincipal` / `NotAction` /
    /// `NotResource`; an empty `resource` or `condition` is left out.
    fn st(
        effect: &str,
        principal: Option<&str>,
        action: &str,
        resource: &str,
        condition: &str,
    ) -> String {
        let mut out = format!(r#"{{"Effect":"{effect}""#);
        if let Some(p) = principal {
            match p.strip_prefix("not ") {
                Some(p) => out.push_str(&format!(r#","NotPrincipal":{}"#, principal_json(p))),
                None => out.push_str(&format!(r#","Principal":{}"#, principal_json(p))),
            }
        }
        match action.strip_prefix("not ") {
            Some(a) => out.push_str(&format!(r#","NotAction":{}"#, quoted(a))),
            None => out.push_str(&format!(r#","Action":{}"#, quoted(action))),
        }
        match resource.strip_prefix("not ") {
            Some(r) => out.push_str(&format!(r#","NotResource":{}"#, quoted(r))),
            None if resource.is_empty() => {}
            None => out.push_str(&format!(r#","Resource":{}"#, quoted(resource))),
        }
        if !condition.is_empty() {
            out.push_str(&format!(r#","Condition":{condition}"#));
        }
        out.push('}');
        out
    }

    fn allow(principal: &str, action: &str, resource: &str) -> String {
        st("Allow", Some(principal), action, resource, "")
    }

    fn deny(principal: &str, action: &str, resource: &str) -> String {
        st("Deny", Some(principal), action, resource, "")
    }

    fn iallow(action: &str, resource: &str) -> String {
        st("Allow", None, action, resource, "")
    }

    fn ideny(action: &str, resource: &str) -> String {
        st("Deny", None, action, resource, "")
    }

    fn doc(version: Option<&str>, statements: &[String]) -> String {
        let v = version
            .map(|v| format!(r#""Version":"{v}","#))
            .unwrap_or_default();
        format!(r#"{{{v}"Statement":[{}]}}"#, statements.join(","))
    }

    fn parse(version: Option<&str>, statements: &[String], kind: PolicyKind<'_>) -> Policy {
        let text = doc(version, statements);
        Policy::parse(&text, kind, ACCT).unwrap_or_else(|e| panic!("{e}: {text}"))
    }

    fn bp(statements: &[String]) -> Policy {
        parse(V2012, statements, PolicyKind::Bucket { bucket: "b" })
    }

    fn idp(statements: &[String]) -> Policy {
        parse(V2012, statements, PolicyKind::Identity)
    }

    fn sp(statements: &[String]) -> Policy {
        parse(V2012, statements, PolicyKind::Session)
    }

    fn tp(statements: &[String]) -> Policy {
        parse(V2012, statements, PolicyKind::Trust)
    }

    fn user(name: &str, policies: &[Policy]) -> Caller {
        Caller::User {
            name: name.to_string(),
            unique_id: format!("AIDA{}", name.to_uppercase()),
            policies: policies.to_vec(),
            temporary: false,
        }
    }

    fn role(
        role: &str,
        session: &str,
        policies: &[Policy],
        session_policy: Option<Policy>,
    ) -> Caller {
        Caller::Role {
            role: role.to_string(),
            role_unique_id: format!("AROA{}", role.to_uppercase()),
            session: session.to_string(),
            policies: policies.to_vec(),
            session_policy,
        }
    }

    fn cx(ip: &str, secure: bool, extra: &[(ConditionKey, &str)]) -> Context {
        Context {
            source_ip: ip.parse().expect("ip"),
            secure_transport: secure,
            extra: extra.iter().map(|(k, v)| (*k, v.to_string())).collect(),
        }
    }

    fn ctx() -> Context {
        cx("10.1.2.3", false, &[])
    }

    fn ask_in(
        caller: &Caller,
        policy: Option<&Policy>,
        restrict_public: bool,
        action: &str,
        resource: &str,
        context: &Context,
        account_id: &str,
    ) -> Decision {
        authorize(
            caller,
            policy,
            restrict_public,
            &Access {
                action,
                resource,
                context,
                account_id,
            },
        )
    }

    fn ask(caller: &Caller, policy: Option<&Policy>, action: &str, resource: &str) -> Decision {
        ask_in(caller, policy, false, action, resource, &ctx(), ACCT)
    }

    #[test]
    fn caller_identifiers() {
        assert_eq!(Caller::Anonymous.arn(ACCT), None);
        assert_eq!(Caller::Anonymous.principal_arn(ACCT), None);
        assert_eq!(
            Caller::Root.arn(ACCT).as_deref(),
            Some("arn:aws:iam::123456789012:root")
        );
        assert_eq!(
            Caller::Root.principal_arn(ACCT).as_deref(),
            Some("arn:aws:iam::123456789012:root")
        );
        let alice = user("alice", &[]);
        assert_eq!(
            alice.arn(ACCT).as_deref(),
            Some("arn:aws:iam::123456789012:user/alice")
        );
        assert_eq!(alice.principal_arn(ACCT), alice.arn(ACCT));
        assert_eq!(alice.username(), Some("alice"));
        let session = role("r", "s1", &[], None);
        assert_eq!(
            session.arn(OTHER).as_deref(),
            Some("arn:aws:sts::210987654321:assumed-role/r/s1")
        );
        assert_eq!(
            session.principal_arn(OTHER).as_deref(),
            Some("arn:aws:iam::210987654321:role/r")
        );
        for caller in [Caller::Anonymous, Caller::Root, session] {
            assert_eq!(caller.username(), None);
        }
    }

    #[test]
    fn outcome_names_the_deciding_policy_type() {
        let why = |caller: &Caller, policy: Option<&Policy>| {
            authorize_outcome(
                caller,
                policy,
                false,
                &Access {
                    action: "s3:GetObject",
                    resource: OBJ,
                    context: &ctx(),
                    account_id: ACCT,
                },
            )
        };
        let grant = idp(&[iallow("s3:*", "*")]);
        let refuse = idp(&[ideny("s3:GetObject", "*")]);
        let bucket_deny = bp(&[deny("user/alice,role/r", "s3:GetObject", OBJ)]);
        let narrow = sp(&[iallow("s3:PutObject", "*")]);
        let session_deny = sp(&[iallow("s3:*", "*"), ideny("s3:GetObject", "*")]);
        for (what, caller, policy, expected) in [
            (
                "user, no policy",
                user("alice", &[]),
                None,
                Outcome::ImplicitDeny(PolicyType::Identity),
            ),
            (
                "user, allowed",
                user("alice", slice::from_ref(&grant)),
                None,
                Outcome::Allow,
            ),
            (
                "user, identity deny",
                user("alice", &[grant.clone(), refuse.clone()]),
                None,
                Outcome::ExplicitDeny(PolicyType::Identity),
            ),
            (
                "user, bucket deny",
                user("alice", &[grant.clone(), refuse.clone()]),
                Some(&bucket_deny),
                Outcome::ExplicitDeny(PolicyType::Resource),
            ),
            (
                "role, no policy",
                role("r", "s", &[], None),
                None,
                Outcome::ImplicitDeny(PolicyType::Identity),
            ),
            (
                "role, session policy narrows",
                role("r", "s", slice::from_ref(&grant), Some(narrow)),
                None,
                Outcome::ImplicitDeny(PolicyType::Session),
            ),
            (
                "role, session deny",
                role("r", "s", slice::from_ref(&grant), Some(session_deny)),
                None,
                Outcome::ExplicitDeny(PolicyType::Session),
            ),
            (
                "role, bucket deny",
                role("r", "s", slice::from_ref(&grant), None),
                Some(&bucket_deny),
                Outcome::ExplicitDeny(PolicyType::Resource),
            ),
            (
                "anonymous",
                Caller::Anonymous,
                None,
                Outcome::ImplicitDeny(PolicyType::Resource),
            ),
        ] {
            let outcome = why(&caller, policy);
            assert_eq!(outcome, expected, "{what}");
            assert_eq!(outcome.decision(), why_decision(&caller, policy), "{what}");
        }
    }

    fn why_decision(caller: &Caller, policy: Option<&Policy>) -> Decision {
        ask(caller, policy, "s3:GetObject", OBJ)
    }

    #[test]
    fn no_policy_no_access() {
        let empty_session = sp(&[iallow("s3:*", "*")]);
        for caller in [
            Caller::Anonymous,
            user("alice", &[]),
            role("r", "s1", &[], None),
            role("r", "s1", &[], Some(empty_session)),
        ] {
            assert_eq!(
                ask(&caller, None, "s3:GetObject", OBJ),
                ImplicitDeny,
                "{caller:?}"
            );
        }
        assert_eq!(ask(&Caller::Root, None, "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&Caller::Root, None, "s3:ListAllMyBuckets", "*"), Allow);
    }

    #[test]
    fn identity_policy_allows_user() {
        let alice = user(
            "alice",
            &[
                idp(&[iallow("s3:getobject", "arn:aws:s3:::b/*")]),
                idp(&[iallow("s3:PutObject", "arn:aws:s3:::b/k")]),
            ],
        );
        assert_eq!(ask(&alice, None, "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&alice, None, "s3:PutObject", OBJ), Allow);
        assert_eq!(ask(&alice, None, "s3:DeleteObject", OBJ), ImplicitDeny);
        assert_eq!(
            ask(&alice, None, "s3:GetObject", "arn:aws:s3:::c/k"),
            ImplicitDeny
        );
        assert_eq!(
            ask(&alice, None, "s3:PutObject", "arn:aws:s3:::b/K"),
            ImplicitDeny
        );
        assert_eq!(ask(&alice, None, "s3:GetObject", "arn:aws:s3:::b/K"), Allow);
        let temporary = Caller::User {
            name: "alice".into(),
            unique_id: "AIDAALICE".into(),
            policies: vec![idp(&[iallow("s3:GetObject", "*")])],
            temporary: true,
        };
        assert_eq!(ask(&temporary, None, "s3:GetObject", OBJ), Allow);
    }

    #[test]
    fn bucket_policy_alone_allows_user() {
        let (alice, bob) = (user("alice", &[]), user("bob", &[]));
        let p = bp(&[allow("user/alice", "s3:GetObject", "arn:aws:s3:::b/*")]);
        assert_eq!(ask(&alice, Some(&p), "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&bob, Some(&p), "s3:GetObject", OBJ), ImplicitDeny);
        assert_eq!(ask(&alice, Some(&p), "s3:PutObject", OBJ), ImplicitDeny);
        let p = bp(&[allow("*", "s3:GetObject", "arn:aws:s3:::b/*")]);
        assert_eq!(ask(&alice, Some(&p), "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&bob, Some(&p), "s3:GetObject", OBJ), Allow);
    }

    // unverified (controller ruling): naming the account "delegates authority to the account";
    // the identity side must allow, and the session policy too for a session.
    #[test]
    fn account_principal_only_delegates() {
        let get = idp(&[iallow("s3:GetObject", "arn:aws:s3:::b/*")]);
        for principal in ["account", "root"] {
            let p = bp(&[allow(principal, "s3:GetObject", "arn:aws:s3:::b/*")]);
            let ask_get = |caller: &Caller| ask(caller, Some(&p), "s3:GetObject", OBJ);
            assert_eq!(ask_get(&user("bob", &[])), ImplicitDeny, "{principal}");
            assert_eq!(
                ask_get(&user("bob", slice::from_ref(&get))),
                Allow,
                "{principal}"
            );
            assert_eq!(
                ask_get(&role("r", "s1", &[], None)),
                ImplicitDeny,
                "{principal}"
            );
            let s = role("r", "s1", slice::from_ref(&get), None);
            assert_eq!(ask_get(&s), Allow, "{principal}");
            let narrowed = role(
                "r",
                "s1",
                slice::from_ref(&get),
                Some(sp(&[iallow("s3:PutObject", "*")])),
            );
            assert_eq!(ask_get(&narrowed), ImplicitDeny, "{principal}");
            assert_eq!(ask_get(&Caller::Anonymous), ImplicitDeny, "{principal}");
            assert_eq!(ask_get(&Caller::Root), Allow, "{principal}");
        }
    }

    #[test]
    fn explicit_deny_beats_every_allow() {
        let admin = |name: &str| user(name, &[idp(&[iallow("s3:*", "*")])]);
        let p = bp(&[
            allow("*", "s3:*", "arn:aws:s3:::b/*"),
            deny("user/alice", "s3:DeleteObject", "arn:aws:s3:::b/*"),
        ]);
        assert_eq!(
            ask(&admin("alice"), Some(&p), "s3:DeleteObject", OBJ),
            ExplicitDeny
        );
        assert_eq!(ask(&admin("alice"), Some(&p), "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&admin("bob"), Some(&p), "s3:DeleteObject", OBJ), Allow);

        let open = bp(&[allow("*", "s3:*", "arn:aws:s3:::b/*")]);
        let denied = user(
            "alice",
            &[
                idp(&[iallow("s3:*", "*")]),
                idp(&[ideny("s3:GetObject", "*")]),
            ],
        );
        assert_eq!(ask(&denied, Some(&open), "s3:GetObject", OBJ), ExplicitDeny);
        assert_eq!(ask(&denied, Some(&open), "s3:PutObject", OBJ), Allow);

        let session_deny = role(
            "r",
            "s1",
            &[idp(&[iallow("s3:*", "*")])],
            Some(sp(&[iallow("s3:*", "*"), ideny("s3:GetObject", "*")])),
        );
        assert_eq!(
            ask(&session_deny, Some(&open), "s3:GetObject", OBJ),
            ExplicitDeny
        );
        let role_deny = role("r", "s1", &[idp(&[ideny("s3:GetObject", "*")])], None);
        let direct = bp(&[allow("session/r/s1", "s3:*", "arn:aws:s3:::b/*")]);
        assert_eq!(
            ask(&role_deny, Some(&direct), "s3:GetObject", OBJ),
            ExplicitDeny
        );

        let not_alice = bp(&[
            allow("*", "s3:*", "arn:aws:s3:::b/*"),
            deny("not user/alice", "s3:*", "arn:aws:s3:::b/*"),
        ]);
        assert_eq!(
            ask(&user("bob", &[]), Some(&not_alice), "s3:GetObject", OBJ),
            ExplicitDeny
        );
        assert_eq!(
            ask(&user("alice", &[]), Some(&not_alice), "s3:GetObject", OBJ),
            ExplicitDeny
        );
        assert_eq!(
            ask(&Caller::Anonymous, Some(&not_alice), "s3:GetObject", OBJ),
            ExplicitDeny
        );
        assert_eq!(
            ask(&Caller::Root, Some(&not_alice), "s3:GetObject", OBJ),
            ExplicitDeny
        );
    }

    #[test]
    fn root_ignores_deny_only_for_bucket_policy_actions() {
        let both = r#"["arn:aws:s3:::b","arn:aws:s3:::b/*"]"#;
        let p = bp(&[deny("*", "s3:*", both)]);
        assert_eq!(
            ask(&Caller::Root, Some(&p), "s3:GetObject", OBJ),
            ExplicitDeny
        );
        assert_eq!(
            ask(&Caller::Root, Some(&p), "s3:ListBucket", BKT),
            ExplicitDeny
        );
        let admin = user("alice", &[idp(&[iallow("s3:*", "*")])]);
        for action in ROOT_EXEMPT_ACTIONS {
            assert_eq!(ask(&Caller::Root, Some(&p), action, BKT), Allow, "{action}");
            assert_eq!(ask(&admin, Some(&p), action, BKT), ExplicitDeny, "{action}");
        }
        for principal in ["account", "root"] {
            let p = bp(&[deny(principal, "s3:*", both)]);
            assert_eq!(
                ask(&Caller::Root, Some(&p), "s3:GetObject", OBJ),
                ExplicitDeny
            );
        }
        let p = bp(&[deny("user/alice", "s3:*", both)]);
        assert_eq!(ask(&Caller::Root, Some(&p), "s3:GetObject", OBJ), Allow);
    }

    #[test]
    fn anonymous_only_through_star_principal() {
        let p = bp(&[allow("*", "s3:GetObject", "arn:aws:s3:::b/pub/*")]);
        let anon = Caller::Anonymous;
        assert_eq!(
            ask(&anon, Some(&p), "s3:GetObject", "arn:aws:s3:::b/pub/x"),
            Allow
        );
        assert_eq!(
            ask(&anon, Some(&p), "s3:GetObject", "arn:aws:s3:::b/priv/x"),
            ImplicitDeny
        );
        for principal in ["account", "root", "user/alice", "role/r", "session/r/s1"] {
            let q = bp(&[allow(principal, "s3:GetObject", "arn:aws:s3:::b/pub/*")]);
            assert_eq!(
                ask(&anon, Some(&q), "s3:GetObject", "arn:aws:s3:::b/pub/x"),
                ImplicitDeny,
                "{principal}"
            );
        }
        let (c, res) = (ctx(), "arn:aws:s3:::b/pub/x");
        assert_eq!(
            ask_in(&anon, Some(&p), true, "s3:GetObject", res, &c, ACCT),
            ImplicitDeny
        );
        assert_eq!(
            ask_in(
                &user("alice", &[]),
                Some(&p),
                true,
                "s3:GetObject",
                res,
                &c,
                ACCT
            ),
            Allow
        );
        let denied = bp(&[
            allow("*", "s3:GetObject", "arn:aws:s3:::b/*"),
            deny("*", "s3:GetObject", "arn:aws:s3:::b/pub/*"),
        ]);
        assert_eq!(ask(&anon, Some(&denied), "s3:GetObject", res), ExplicitDeny);
    }

    #[test]
    fn session_policy_narrows_identity_and_role_grants() {
        let admin = idp(&[iallow("s3:*", "*")]);
        let get_only = sp(&[iallow("s3:GetObject", "arn:aws:s3:::b/*")]);
        let s = role("r", "s1", slice::from_ref(&admin), Some(get_only.clone()));
        assert_eq!(ask(&s, None, "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&s, None, "s3:PutObject", OBJ), ImplicitDeny);
        assert_eq!(
            ask(&role("r", "s1", &[admin], None), None, "s3:PutObject", OBJ),
            Allow
        );
        let narrow_role = role(
            "r",
            "s1",
            &[idp(&[iallow("s3:GetObject", "*")])],
            Some(sp(&[iallow("s3:PutObject", "*")])),
        );
        assert_eq!(ask(&narrow_role, None, "s3:PutObject", OBJ), ImplicitDeny);

        let put = sp(&[iallow("s3:PutObject", "*")]);
        let p = bp(&[allow("role/r", "s3:PutObject", "arn:aws:s3:::b/*")]);
        {
            let principal = "role/r";
            let lacking = role("r", "s1", &[], Some(get_only.clone()));
            assert_eq!(
                ask(&lacking, Some(&p), "s3:PutObject", OBJ),
                ImplicitDeny,
                "{principal}"
            );
            let bare = role("r", "s1", &[], None);
            assert_eq!(
                ask(&bare, Some(&p), "s3:PutObject", OBJ),
                Allow,
                "{principal}"
            );
            let granting = role("r", "s1", &[], Some(put.clone()));
            assert_eq!(
                ask(&granting, Some(&p), "s3:PutObject", OBJ),
                Allow,
                "{principal}"
            );
        }
        let p = bp(&[allow("role/q", "s3:PutObject", "arn:aws:s3:::b/*")]);
        assert_eq!(
            ask(&role("r", "s1", &[], None), Some(&p), "s3:PutObject", OBJ),
            ImplicitDeny
        );
    }

    #[test]
    fn direct_grants_bypass_session_policy() {
        let get_only = sp(&[iallow("s3:GetObject", "*")]);
        let s = role("r", "s1", &[], Some(get_only));
        for principal in ["session/r/s1", "*", "role/r,session/r/s1"] {
            let p = bp(&[allow(principal, "s3:PutObject", "arn:aws:s3:::b/*")]);
            assert_eq!(ask(&s, Some(&p), "s3:PutObject", OBJ), Allow, "{principal}");
        }
        for principal in ["session/r/s2", "session/q/s1"] {
            let p = bp(&[allow(principal, "s3:PutObject", "arn:aws:s3:::b/*")]);
            assert_eq!(
                ask(&s, Some(&p), "s3:PutObject", OBJ),
                ImplicitDeny,
                "{principal}"
            );
        }
    }

    #[test]
    fn not_action_and_not_resource() {
        let alice = user("alice", &[idp(&[iallow("not s3:delete*", "*")])]);
        assert_eq!(ask(&alice, None, "s3:GetObject", OBJ), Allow);
        assert_eq!(ask(&alice, None, "s3:DeleteObject", OBJ), ImplicitDeny);
        let alice = user(
            "alice",
            &[idp(&[iallow("s3:*", "not arn:aws:s3:::b/secret/*")])],
        );
        assert_eq!(ask(&alice, None, "s3:GetObject", OBJ), Allow);
        assert_eq!(
            ask(&alice, None, "s3:GetObject", "arn:aws:s3:::b/secret/k"),
            ImplicitDeny
        );
        let p = bp(&[
            allow("*", "s3:*", "arn:aws:s3:::b/*"),
            deny("*", "s3:*", "not arn:aws:s3:::b/public/*"),
            deny("*", "not s3:Get*", "arn:aws:s3:::b/public/*"),
        ]);
        let bob = user("bob", &[]);
        assert_eq!(
            ask(&bob, Some(&p), "s3:GetObject", "arn:aws:s3:::b/public/x"),
            Allow
        );
        assert_eq!(
            ask(&bob, Some(&p), "s3:PutObject", "arn:aws:s3:::b/public/x"),
            ExplicitDeny
        );
        assert_eq!(ask(&bob, Some(&p), "s3:GetObject", OBJ), ExplicitDeny);
    }

    #[test]
    fn wildcard_matching() {
        let alice =
            |resource: &str, action: &str| user("alice", &[idp(&[iallow(action, resource)])]);
        let special = "arn:aws:s3:::b/a.b+c(d)[e]^$|{x}";
        let rows: &[(&str, &str, &str, Decision)] = &[
            (special, "s3:GetObject", special, Allow),
            (
                special,
                "s3:GetObject",
                "arn:aws:s3:::b/aXb+c(d)[e]^$|{x}",
                ImplicitDeny,
            ),
            (
                special,
                "s3:GetObject",
                "arn:aws:s3:::b/a.b+c(d)[e]^$|{x}y",
                ImplicitDeny,
            ),
            (
                "arn:aws:s3:::b/x*y",
                "s3:GetObject",
                "arn:aws:s3:::b/x*y",
                Allow,
            ),
            (
                "arn:aws:s3:::b/x*y",
                "s3:GetObject",
                "arn:aws:s3:::b/xzzy",
                Allow,
            ),
            (
                "arn:aws:s3:::b/x*y",
                "s3:GetObject",
                "arn:aws:s3:::b/xy",
                Allow,
            ),
            (
                "arn:aws:s3:::b/x*y",
                "s3:GetObject",
                "arn:aws:s3:::b/x*z",
                ImplicitDeny,
            ),
            (
                "arn:aws:s3:::b/a?c",
                "s3:GetObject",
                "arn:aws:s3:::b/abc",
                Allow,
            ),
            (
                "arn:aws:s3:::b/a?c",
                "s3:GetObject",
                "arn:aws:s3:::b/a?c",
                Allow,
            ),
            (
                "arn:aws:s3:::b/a?c",
                "s3:GetObject",
                "arn:aws:s3:::b/ac",
                ImplicitDeny,
            ),
            (
                "arn:aws:s3:::b/a?c",
                "s3:GetObject",
                "arn:aws:s3:::b/abbc",
                ImplicitDeny,
            ),
            (
                "arn:aws:s3:::b/é?",
                "s3:GetObject",
                "arn:aws:s3:::b/éa",
                Allow,
            ),
            (
                "arn:aws:s3:::b/Doc*",
                "s3:GetObject",
                "arn:aws:s3:::b/doc1",
                ImplicitDeny,
            ),
            ("arn:aws:s3:::b/*", "S3:GET*", "arn:aws:s3:::b/doc1", Allow),
            (
                "arn:aws:s3:::b/*",
                "s3:Get?bject",
                "arn:aws:s3:::b/doc1",
                Allow,
            ),
            (
                "arn:aws:s3:::b/*",
                "s3:GetObject*",
                "arn:aws:s3:::b/doc1",
                Allow,
            ),
            (
                "arn:aws:s3:::b/*",
                "s3:GetObjectT*",
                "arn:aws:s3:::b/doc1",
                ImplicitDeny,
            ),
            (
                "arn:aws:s3:::b",
                "s3:GetObject",
                "arn:aws:s3:::b/k",
                ImplicitDeny,
            ),
            (
                "arn:aws:s3:::b*",
                "s3:GetObject",
                "arn:aws:s3:::bc/k",
                Allow,
            ),
        ];
        for (pattern, action, resource, want) in rows {
            assert_eq!(
                ask(&alice(pattern, action), None, "s3:GetObject", resource),
                *want,
                "{action} {pattern} vs {resource}"
            );
        }
    }

    #[test]
    fn username_variable() {
        let home = "arn:aws:s3:::b/home/${aws:username}/*";
        let p = idp(&[iallow("s3:*", home)]);
        let alice = user("alice", slice::from_ref(&p));
        assert_eq!(
            ask(&alice, None, "s3:GetObject", "arn:aws:s3:::b/home/alice/x"),
            Allow
        );
        assert_eq!(
            ask(&alice, None, "s3:GetObject", "arn:aws:s3:::b/home/bob/x"),
            ImplicitDeny
        );
        let session = role("alice", "alice", &[p], None);
        for resource in [
            "arn:aws:s3:::b/home/alice/x",
            "arn:aws:s3:::b/home/${aws:username}/x",
            "arn:aws:s3:::b/home//x",
        ] {
            assert_eq!(ask(&session, None, "s3:GetObject", resource), ImplicitDeny);
        }
        for version in [Some("2008-10-17"), None] {
            let literal = parse(version, &[iallow("s3:*", home)], PolicyKind::Identity);
            let alice = user("alice", &[literal]);
            assert_eq!(
                ask(&alice, None, "s3:GetObject", "arn:aws:s3:::b/home/alice/x"),
                ImplicitDeny
            );
            assert_eq!(
                ask(
                    &alice,
                    None,
                    "s3:GetObject",
                    "arn:aws:s3:::b/home/${aws:username}/x"
                ),
                Allow
            );
        }

        let listing = idp(&[st(
            "Allow",
            None,
            "s3:ListBucket",
            BKT,
            r#"{"StringLike":{"s3:prefix":"home/${aws:username}/*"}}"#,
        )]);
        let alice = user("alice", slice::from_ref(&listing));
        let list = |caller: &Caller, prefix: &str| {
            let c = cx("10.1.2.3", false, &[(ConditionKey::S3Prefix, prefix)]);
            ask_in(caller, None, false, "s3:ListBucket", BKT, &c, ACCT)
        };
        assert_eq!(list(&alice, "home/alice/"), Allow);
        assert_eq!(list(&alice, "home/bob/"), ImplicitDeny);
        let literal = parse(
            Some("2008-10-17"),
            &[st(
                "Allow",
                None,
                "s3:ListBucket",
                BKT,
                r#"{"StringLike":{"s3:prefix":"home/${aws:username}/*"}}"#,
            )],
            PolicyKind::Identity,
        );
        let alice2008 = user("alice", &[literal]);
        assert_eq!(list(&alice2008, "home/alice/"), ImplicitDeny);
        assert_eq!(list(&alice2008, "home/${aws:username}/"), Allow);
        let negated = idp(&[st(
            "Allow",
            None,
            "s3:ListBucket",
            BKT,
            r#"{"StringNotEquals":{"s3:prefix":"${aws:username}"}}"#,
        )]);
        assert_eq!(list(&role("r", "s1", &[negated], None), "x"), ImplicitDeny);

        let fenced = bp(&[
            allow("*", "s3:*", "arn:aws:s3:::b/*"),
            deny("*", "s3:*", "not arn:aws:s3:::b/home/${aws:username}/*"),
        ]);
        let bob = user("bob", &[]);
        assert_eq!(
            ask(
                &bob,
                Some(&fenced),
                "s3:GetObject",
                "arn:aws:s3:::b/home/bob/x"
            ),
            Allow
        );
        assert_eq!(
            ask(
                &bob,
                Some(&fenced),
                "s3:GetObject",
                "arn:aws:s3:::b/home/alice/x"
            ),
            ExplicitDeny
        );
        let s = role("r", "s1", &[], None);
        assert_eq!(
            ask(
                &s,
                Some(&fenced),
                "s3:GetObject",
                "arn:aws:s3:::b/home/alice/x"
            ),
            Allow
        );
        assert_eq!(
            ask(&Caller::Anonymous, Some(&fenced), "s3:GetObject", OBJ),
            Allow
        );

        let shared = bp(&[allow("*", "s3:GetObject", home)]);
        let res = "arn:aws:s3:::b/home/alice/x";
        assert_eq!(
            ask(&user("alice", &[]), Some(&shared), "s3:GetObject", res),
            Allow
        );
        assert_eq!(
            ask(&user("bob", &[]), Some(&shared), "s3:GetObject", res),
            ImplicitDeny
        );
        assert_eq!(
            ask(&Caller::Anonymous, Some(&shared), "s3:GetObject", res),
            ImplicitDeny
        );
    }

    #[test]
    fn condition_operators() {
        use ConditionKey::*;
        let anon = Caller::Anonymous;
        let alice = user("alice", &[]);
        let bob = user("bob", &[]);
        let session = role("r", "s1", &[], None);
        let other_session = role("q", "s1", &[], None);
        let at = |ip: &str| cx(ip, false, &[]);
        let secure = cx("10.1.2.3", true, &[]);
        let with = |key: ConditionKey, value: &str| cx("10.1.2.3", false, &[(key, value)]);
        let none = ctx();
        let three = cx("10.1.2.3", true, &[(S3Prefix, "a/"), (S3Delimiter, "/")]);
        let no_delimiter = cx("10.1.2.3", true, &[(S3Prefix, "a/")]);
        let insecure = cx("10.1.2.3", false, &[(S3Prefix, "a/"), (S3Delimiter, "/")]);
        let wrong_prefix = cx("10.1.2.3", true, &[(S3Prefix, "b/"), (S3Delimiter, "/")]);

        let rows: Vec<(&str, Vec<Case<'_>>)> = vec![
            (
                r#"{"StringEquals":{"s3:prefix":"a/"}}"#,
                vec![
                    (&anon, with(S3Prefix, "a/"), true),
                    (&anon, with(S3Prefix, "b/"), false),
                    (&anon, with(S3Prefix, "A/"), false),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"StringEquals":{"s3:prefix":["a/","b/"]}}"#,
                vec![(&anon, with(S3Prefix, "b/"), true)],
            ),
            (
                r#"{"StringEquals":{"s3:prefix":"a*"}}"#,
                vec![
                    (&anon, with(S3Prefix, "ab"), false),
                    (&anon, with(S3Prefix, "a*"), true),
                ],
            ),
            (
                r#"{"StringNotEquals":{"s3:prefix":"a/"}}"#,
                vec![
                    (&anon, with(S3Prefix, "b/"), true),
                    (&anon, with(S3Prefix, "a/"), false),
                    (&anon, none.clone(), true),
                ],
            ),
            (
                r#"{"StringNotEquals":{"s3:prefix":["a/","b/"]}}"#,
                vec![
                    (&anon, with(S3Prefix, "b/"), false),
                    (&anon, with(S3Prefix, "c/"), true),
                ],
            ),
            (
                r#"{"StringLike":{"s3:prefix":["a/*","b/?"]}}"#,
                vec![
                    (&anon, with(S3Prefix, "a/x/y"), true),
                    (&anon, with(S3Prefix, "b/1"), true),
                    (&anon, with(S3Prefix, "b/12"), false),
                    (&anon, with(S3Prefix, "c"), false),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"StringNotLike":{"s3:prefix":"a/*"}}"#,
                vec![
                    (&anon, with(S3Prefix, "b"), true),
                    (&anon, with(S3Prefix, "a/1"), false),
                    (&anon, none.clone(), true),
                ],
            ),
            (
                r#"{"StringEqualsIfExists":{"s3:prefix":"a/"}}"#,
                vec![
                    (&anon, none.clone(), true),
                    (&anon, with(S3Prefix, "a/"), true),
                    (&anon, with(S3Prefix, "b/"), false),
                ],
            ),
            (
                r#"{"StringNotEqualsIfExists":{"s3:prefix":"a/"}}"#,
                vec![
                    (&anon, none.clone(), true),
                    (&anon, with(S3Prefix, "a/"), false),
                ],
            ),
            (
                r#"{"StringLikeIfExists":{"s3:prefix":"a/*"}}"#,
                vec![(&anon, with(S3Prefix, "b/"), false)],
            ),
            (
                r#"{"Null":{"s3:prefix":"true"}}"#,
                vec![
                    (&anon, none.clone(), true),
                    (&anon, with(S3Prefix, ""), false),
                ],
            ),
            (
                r#"{"Null":{"s3:prefix":"false"}}"#,
                vec![
                    (&anon, with(S3Prefix, "a/"), true),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"Null":{"s3:prefix":["true","false"]}}"#,
                vec![(&anon, none.clone(), true)],
            ),
            (
                r#"{"Null":{"aws:username":"true"}}"#,
                vec![(&anon, none.clone(), true), (&alice, none.clone(), false)],
            ),
            (
                r#"{"Null":{"aws:PrincipalArn":"false"}}"#,
                vec![(&anon, none.clone(), false), (&session, none.clone(), true)],
            ),
            (
                r#"{"Null":{"aws:SourceIp":"true"}}"#,
                vec![(&anon, none.clone(), false)],
            ),
            (
                r#"{"Bool":{"aws:SecureTransport":"true"}}"#,
                vec![(&anon, secure.clone(), true), (&anon, none.clone(), false)],
            ),
            (
                r#"{"Bool":{"aws:SecureTransport":"false"}}"#,
                vec![(&anon, secure.clone(), false), (&anon, none.clone(), true)],
            ),
            (
                r#"{"Bool":{"aws:SecureTransport":true}}"#,
                vec![(&anon, secure.clone(), true)],
            ),
            (
                r#"{"BoolIfExists":{"aws:SecureTransport":"true"}}"#,
                vec![(&anon, none.clone(), false)],
            ),
            (
                r#"{"IpAddress":{"aws:SourceIp":["10.0.0.0/8","192.168.1.7"]}}"#,
                vec![
                    (&anon, at("10.1.2.3"), true),
                    (&anon, at("192.168.1.7"), true),
                    (&anon, at("192.168.1.8"), false),
                    (&anon, at("11.0.0.1"), false),
                    (&anon, at("2001:db8::1"), false),
                    (&anon, at("::ffff:10.1.2.3"), true),
                ],
            ),
            (
                r#"{"IpAddress":{"aws:SourceIp":"10.9.9.9/8"}}"#,
                vec![(&anon, at("10.1.2.3"), true)],
            ),
            (
                r#"{"IpAddress":{"aws:SourceIp":"2001:db8::/32"}}"#,
                vec![
                    (&anon, at("2001:db8::1"), true),
                    (&anon, at("2001:db9::1"), false),
                    (&anon, at("10.1.2.3"), false),
                ],
            ),
            (
                r#"{"IpAddress":{"aws:SourceIp":"2001:db8::1"}}"#,
                vec![
                    (&anon, at("2001:db8::1"), true),
                    (&anon, at("2001:db8::2"), false),
                ],
            ),
            (
                r#"{"NotIpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
                vec![
                    (&anon, at("11.0.0.1"), true),
                    (&anon, at("10.1.2.3"), false),
                    (&anon, at("::ffff:10.1.2.3"), false),
                ],
            ),
            (
                r#"{"NotIpAddress":{"aws:SourceIp":["10.0.0.0/8","2001:db8::/32"]}}"#,
                vec![
                    (&anon, at("2001:db8::5"), false),
                    (&anon, at("2001:db9::1"), true),
                ],
            ),
            (
                r#"{"StringEquals":{"aws:SourceIp":"10.1.2.3"}}"#,
                vec![(&anon, at("::ffff:10.1.2.3"), true)],
            ),
            (
                r#"{"NumericLessThanEquals":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, with(S3MaxKeys, "10"), true),
                    (&anon, with(S3MaxKeys, "9"), true),
                    (&anon, with(S3MaxKeys, "11"), false),
                    (&anon, with(S3MaxKeys, "abc"), false),
                    (&anon, with(S3MaxKeys, ""), false),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"NumericLessThanEquals":{"s3:max-keys":10}}"#,
                vec![(&anon, with(S3MaxKeys, "10"), true)],
            ),
            (
                r#"{"NumericLessThan":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, with(S3MaxKeys, "9"), true),
                    (&anon, with(S3MaxKeys, "10"), false),
                    (&anon, with(S3MaxKeys, "11"), false),
                ],
            ),
            (
                r#"{"NumericGreaterThan":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, with(S3MaxKeys, "9"), false),
                    (&anon, with(S3MaxKeys, "10"), false),
                    (&anon, with(S3MaxKeys, "11"), true),
                ],
            ),
            (
                r#"{"NumericGreaterThan":{"s3:max-keys":"-1"}}"#,
                vec![(&anon, with(S3MaxKeys, "0"), true)],
            ),
            (
                r#"{"NumericGreaterThanEquals":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, with(S3MaxKeys, "9"), false),
                    (&anon, with(S3MaxKeys, "10"), true),
                    (&anon, with(S3MaxKeys, "11"), true),
                ],
            ),
            (
                r#"{"NumericEquals":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, with(S3MaxKeys, "9"), false),
                    (&anon, with(S3MaxKeys, "10"), true),
                    (&anon, with(S3MaxKeys, "11"), false),
                ],
            ),
            (
                r#"{"NumericEquals":{"s3:max-keys":["9","11"]}}"#,
                vec![(&anon, with(S3MaxKeys, "11"), true)],
            ),
            (
                r#"{"NumericNotEquals":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, with(S3MaxKeys, "9"), true),
                    (&anon, with(S3MaxKeys, "10"), false),
                    (&anon, with(S3MaxKeys, "11"), true),
                    (&anon, with(S3MaxKeys, "abc"), false),
                    (&anon, none.clone(), true),
                ],
            ),
            (
                r#"{"NumericNotEquals":{"s3:max-keys":["9","11"]}}"#,
                vec![(&anon, with(S3MaxKeys, "11"), false)],
            ),
            (
                r#"{"NumericLessThanEqualsIfExists":{"s3:max-keys":"10"}}"#,
                vec![
                    (&anon, none.clone(), true),
                    (&anon, with(S3MaxKeys, "11"), false),
                ],
            ),
            (
                r#"{"StringEquals":{"aws:username":"alice"}}"#,
                vec![
                    (&alice, none.clone(), true),
                    (&bob, none.clone(), false),
                    (&session, none.clone(), false),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"StringLike":{"aws:PrincipalArn":"arn:aws:iam::123456789012:role/r"}}"#,
                vec![
                    (&session, none.clone(), true),
                    (&other_session, none.clone(), false),
                    (&alice, none.clone(), false),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"StringEquals":{"aws:PrincipalArn":"arn:aws:sts::123456789012:assumed-role/r/s1"}}"#,
                vec![(&session, none.clone(), false)],
            ),
            (
                r#"{"StringLike":{"aws:PrincipalArn":"arn:aws:iam::*:user/*"}}"#,
                vec![(&alice, none.clone(), true)],
            ),
            (
                r#"{"StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/alice"}}"#,
                vec![(&bob, none.clone(), true), (&alice, none.clone(), false)],
            ),
            (
                r#"{"StringEquals":{"s3:x-amz-storage-class":"GLACIER"}}"#,
                vec![
                    (&anon, with(S3StorageClass, "GLACIER"), true),
                    (&anon, with(S3StorageClass, "glacier"), false),
                    (&anon, none.clone(), false),
                ],
            ),
            (
                r#"{"StringEquals":{"s3:VersionId":"v1"}}"#,
                vec![(&anon, with(S3VersionId, "v1"), true)],
            ),
            (
                r#"{"StringEquals":{"s3:versionid":"v1"}}"#,
                vec![(&anon, with(S3VersionId, "v1"), true)],
            ),
            (
                r#"{"StringEquals":{"s3:VersionId":"v1"}}"#,
                vec![(&anon, with(S3VersionId, "v2"), false)],
            ),
            (
                r#"{"StringEquals":{"s3:delimiter":"/"}}"#,
                vec![
                    (&anon, with(S3Delimiter, "/"), true),
                    (&anon, with(S3Prefix, "/"), false),
                ],
            ),
            (
                r#"{"StringEquals":{"s3:prefix":"a/","s3:delimiter":"/"},"Bool":{"aws:SecureTransport":"true"}}"#,
                vec![
                    (&anon, three.clone(), true),
                    (&anon, no_delimiter.clone(), false),
                    (&anon, insecure.clone(), false),
                    (&anon, wrong_prefix.clone(), false),
                ],
            ),
            (
                r#"{"StringLike":{"s3:prefix":"a/*"},"StringNotLike":{"s3:prefix":"a/secret/*"}}"#,
                vec![
                    (&anon, with(S3Prefix, "a/x"), true),
                    (&anon, with(S3Prefix, "a/secret/x"), false),
                ],
            ),
        ];
        for (condition, cases) in rows {
            let p = bp(&[st("Allow", Some("*"), "s3:ListBucket", BKT, condition)]);
            let as_deny = bp(&[
                allow("*", "s3:ListBucket", BKT),
                st("Deny", Some("*"), "s3:ListBucket", BKT, condition),
            ]);
            for (caller, context, holds) in cases {
                let list = |p: &Policy| {
                    ask_in(caller, Some(p), false, "s3:ListBucket", BKT, &context, ACCT)
                };
                let (want, want_deny) = if holds {
                    (Allow, ExplicitDeny)
                } else {
                    (ImplicitDeny, Allow)
                };
                assert_eq!(list(&p), want, "{condition} {caller:?} {context:?}");
                assert_eq!(
                    list(&as_deny),
                    want_deny,
                    "Deny {condition} {caller:?} {context:?}"
                );
            }
        }
    }

    #[test]
    fn unresolvable_variable_fails_only_its_own_value() {
        let mixed = r#"["arn:aws:s3:::b/secret/*","arn:aws:s3:::b/home/${aws:username}/priv/*"]"#;
        let p = bp(&[
            allow("*", "s3:GetObject", "arn:aws:s3:::b/*"),
            deny("*", "s3:GetObject", mixed),
        ]);
        let mixed_condition = bp(&[
            allow("*", "s3:ListBucket", BKT),
            st(
                "Deny",
                Some("*"),
                "s3:ListBucket",
                BKT,
                r#"{"StringLike":{"s3:prefix":["secret/*","home/${aws:username}/priv/*"]}}"#,
            ),
        ]);
        let grant = idp(&[iallow("s3:GetObject", mixed)]);
        let secret = cx("10.1.2.3", false, &[(ConditionKey::S3Prefix, "secret/x")]);
        let open = cx("10.1.2.3", false, &[(ConditionKey::S3Prefix, "pub/x")]);
        for caller in [
            Caller::Anonymous,
            Caller::Root,
            role("r", "s1", slice::from_ref(&grant), None),
        ] {
            let get = |res: &str| ask(&caller, Some(&p), "s3:GetObject", res);
            assert_eq!(get("arn:aws:s3:::b/secret/x"), ExplicitDeny, "{caller:?}");
            assert_eq!(get("arn:aws:s3:::b/pub/x"), Allow, "{caller:?}");
            let list = |c: &Context| {
                ask_in(
                    &caller,
                    Some(&mixed_condition),
                    false,
                    "s3:ListBucket",
                    BKT,
                    c,
                    ACCT,
                )
            };
            assert_eq!(list(&secret), ExplicitDeny, "{caller:?}");
            assert_eq!(list(&open), Allow, "{caller:?}");
        }
        let s = role("r", "s1", slice::from_ref(&grant), None);
        assert_eq!(
            ask(&s, None, "s3:GetObject", "arn:aws:s3:::b/secret/x"),
            Allow
        );
        assert_eq!(
            ask(&s, None, "s3:GetObject", "arn:aws:s3:::b/home//priv/x"),
            ImplicitDeny
        );
        let alice = user("alice", &[]);
        assert_eq!(
            ask(
                &alice,
                Some(&p),
                "s3:GetObject",
                "arn:aws:s3:::b/home/alice/priv/x"
            ),
            ExplicitDeny
        );
        assert_eq!(
            ask(
                &alice,
                Some(&p),
                "s3:GetObject",
                "arn:aws:s3:::b/home/bob/priv/x"
            ),
            Allow
        );
    }

    // unverified: an unresolvable value in `NotResource` or under a negated operator makes the
    // statement not apply.
    #[test]
    fn unresolvable_variable_in_negated_lists_drops_the_statement() {
        let p = bp(&[
            allow("*", "s3:GetObject", "arn:aws:s3:::b/*"),
            deny(
                "*",
                "s3:GetObject",
                r#"not ["arn:aws:s3:::b/pub/*","arn:aws:s3:::b/home/${aws:username}/*"]"#,
            ),
        ]);
        assert_eq!(
            ask(&Caller::Anonymous, Some(&p), "s3:GetObject", OBJ),
            Allow
        );
        assert_eq!(
            ask(&user("alice", &[]), Some(&p), "s3:GetObject", OBJ),
            ExplicitDeny
        );
        let q = bp(&[
            allow("*", "s3:ListBucket", BKT),
            st(
                "Deny",
                Some("*"),
                "s3:ListBucket",
                BKT,
                r#"{"StringNotLike":{"s3:prefix":["pub/*","home/${aws:username}/*"]}}"#,
            ),
        ]);
        let c = cx("10.1.2.3", false, &[(ConditionKey::S3Prefix, "x")]);
        let list =
            |caller: &Caller| ask_in(caller, Some(&q), false, "s3:ListBucket", BKT, &c, ACCT);
        assert_eq!(list(&Caller::Anonymous), Allow);
        assert_eq!(list(&user("alice", &[])), ExplicitDeny);
    }

    // source: observed on AWS 2026-12-02 run 6 (403 AccessDenied "…with an explicit deny in a resource-based policy": GetObject by an IAM user under a bucket-policy Deny whose NotPrincipal lists the user ARN and the account ARN (runs 3-6), or the user ARN alone (run 6))
    // source: observed on AWS 2026-12-02 run 7 (403 AccessDenied "…with an explicit deny in a resource-based policy": GetObject by a role session under a bucket-policy Deny whose NotPrincipal lists the session, role and account ARNs)
    // unverified: a role session listed by its session ARN without the role or account ARN is denied too
    #[test]
    fn not_principal_matches_exactly() {
        let deny_except = |principal: &str| {
            bp(&[
                allow("*", "s3:GetObject", "arn:aws:s3:::b/*"),
                deny(
                    &format!("not {principal}"),
                    "s3:GetObject",
                    "arn:aws:s3:::b/*",
                ),
            ])
        };
        let s = role("r", "s1", &[], None);
        let get = |caller: &Caller, p: &Policy| ask(caller, Some(p), "s3:GetObject", OBJ);
        assert_eq!(get(&s, &deny_except("role/r")), ExplicitDeny);
        assert_eq!(get(&s, &deny_except("role/r,session/r/s1")), ExplicitDeny);
        assert_eq!(get(&s, &deny_except("session/r/s1")), ExplicitDeny);
        assert_eq!(
            get(&s, &deny_except("account,role/r,session/r/s1")),
            ExplicitDeny
        );
        let alice = user("alice", &[]);
        assert_eq!(get(&alice, &deny_except("user/alice")), ExplicitDeny);
        assert_eq!(
            get(&alice, &deny_except("account,user/alice")),
            ExplicitDeny
        );
        assert_eq!(get(&s, &deny_except("account")), ExplicitDeny);
        assert_eq!(
            get(&user("alice", &[]), &deny_except("account")),
            ExplicitDeny
        );
        assert_eq!(get(&Caller::Root, &deny_except("account")), Allow);
        assert_eq!(get(&Caller::Root, &deny_except("root")), Allow);
        assert_eq!(get(&Caller::Anonymous, &deny_except("*")), Allow);
    }

    #[test]
    fn mapped_cidrs_match_ipv4_peers() {
        let alice = user("alice", &[]);
        let deny = bp(&[
            allow("*", "s3:ListBucket", BKT),
            st(
                "Deny",
                Some("*"),
                "s3:ListBucket",
                BKT,
                r#"{"IpAddress":{"aws:SourceIp":"::ffff:203.0.113.0/120"}}"#,
            ),
        ]);
        let grant = bp(&[st(
            "Allow",
            Some("*"),
            "s3:ListBucket",
            BKT,
            r#"{"NotIpAddress":{"aws:SourceIp":"::ffff:10.0.0.0/104"}}"#,
        )]);
        let list = |p: &Policy, ip: &str| {
            ask_in(
                &alice,
                Some(p),
                false,
                "s3:ListBucket",
                BKT,
                &cx(ip, false, &[]),
                ACCT,
            )
        };
        assert_eq!(list(&deny, "203.0.113.5"), ExplicitDeny);
        assert_eq!(list(&deny, "203.0.114.5"), Allow);
        assert_eq!(list(&grant, "10.1.2.3"), ImplicitDeny);
        assert_eq!(list(&grant, "::ffff:10.1.2.3"), ImplicitDeny);
        assert_eq!(list(&grant, "11.0.0.1"), Allow);

        let mut unparsed = deny.clone();
        unparsed.statements[1].conditions[0].values = vec!["::ffff:203.0.113.0/120".into()];
        assert_eq!(list(&unparsed, "203.0.113.5"), ExplicitDeny);
    }

    #[test]
    fn max_keys_beyond_i64_never_matches() {
        for condition in [
            r#"{"NumericLessThanEquals":{"s3:max-keys":"10"}}"#,
            r#"{"NumericGreaterThan":{"s3:max-keys":"10"}}"#,
            r#"{"NumericNotEquals":{"s3:max-keys":"10"}}"#,
        ] {
            let p = bp(&[st("Allow", Some("*"), "s3:ListBucket", BKT, condition)]);
            let c = cx(
                "10.1.2.3",
                false,
                &[(ConditionKey::S3MaxKeys, "99999999999999999999")],
            );
            assert_eq!(
                ask_in(
                    &Caller::Anonymous,
                    Some(&p),
                    false,
                    "s3:ListBucket",
                    BKT,
                    &c,
                    ACCT
                ),
                ImplicitDeny,
                "{condition}"
            );
        }
    }

    #[test]
    fn mapped_cidr_deny_matches_ipv4_and_mapped_peers() {
        let alice = user("alice", &[]);
        let p = bp(&[
            allow("*", "s3:ListBucket", BKT),
            st(
                "Deny",
                Some("*"),
                "s3:ListBucket",
                BKT,
                r#"{"IpAddress":{"aws:SourceIp":"::ffff:10.0.0.0/104"}}"#,
            ),
        ]);
        for (ip, expected) in [
            ("10.1.2.3", ExplicitDeny),
            ("::ffff:10.1.2.3", ExplicitDeny),
            ("11.0.0.1", Allow),
        ] {
            let c = cx(ip, false, &[]);
            assert_eq!(
                ask_in(&alice, Some(&p), false, "s3:ListBucket", BKT, &c, ACCT),
                expected,
                "{ip}"
            );
        }
    }

    #[test]
    fn stored_policy_matches_under_any_account_id() {
        let original = bp(&[st(
            "Allow",
            Some("user/alice"),
            "s3:GetObject",
            "arn:aws:s3:::b/*",
            r#"{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/alice"}}"#,
        )]);
        let stored = original.to_json(ACCOUNT_PLACEHOLDER);
        assert!(
            stored.contains(ACCOUNT_PLACEHOLDER) && !stored.contains(ACCT),
            "{stored}"
        );
        let p = Policy::parse(
            &stored,
            PolicyKind::Bucket { bucket: "b" },
            ACCOUNT_PLACEHOLDER,
        )
        .expect("stored bucket policy");
        let assume = idp(&[iallow("sts:AssumeRole", "arn:aws:iam::123456789012:role/r")])
            .to_json(ACCOUNT_PLACEHOLDER);
        let assume = Policy::parse(&assume, PolicyKind::Identity, ACCOUNT_PLACEHOLDER)
            .expect("stored identity policy");
        let trust = tp(&[allow("account", "sts:AssumeRole", "")]).to_json(ACCOUNT_PLACEHOLDER);
        let trust = Policy::parse(&trust, PolicyKind::Trust, ACCOUNT_PLACEHOLDER)
            .expect("stored trust policy");
        let c = ctx();
        for account in [ACCT, OTHER] {
            let alice = user("alice", slice::from_ref(&assume));
            let ask_at =
                |caller: &Caller| ask_in(caller, Some(&p), false, "s3:GetObject", OBJ, &c, account);
            assert_eq!(ask_at(&alice), Allow, "{account}");
            assert_eq!(ask_at(&user("bob", &[])), ImplicitDeny, "{account}");
            let role_arn = format!("arn:aws:iam::{account}:role/r");
            assert_eq!(may_assume(&alice, &trust, &role_arn, &c, account), Allow);
        }
        let alice = user("alice", &[assume]);
        let foreign = format!("arn:aws:iam::{OTHER}:role/r");
        assert_eq!(may_assume(&alice, &trust, &foreign, &c, ACCT), ImplicitDeny);

        let mut foreign_arn = original.clone();
        foreign_arn.statements[0].conditions[0].values =
            vec!["arn:aws:iam::999999999999:user/alice".to_string()];
        assert_eq!(
            ask(&user("alice", &[]), Some(&foreign_arn), "s3:GetObject", OBJ),
            ImplicitDeny
        );
        let mut foreign_resource = idp(&[iallow("s3:GetObject", "*")]);
        foreign_resource.statements[0].resources = Some(Selector::Is(vec![format!(
            "arn:aws:iam::{OTHER}:user/alice"
        )]));
        let alice = user("alice", &[foreign_resource]);
        assert_eq!(
            ask(
                &alice,
                None,
                "s3:GetObject",
                "arn:aws:iam::123456789012:user/alice"
            ),
            ImplicitDeny
        );
    }

    // unverified: a trust policy naming the role ARN (`role/r1`) delegates like the account, so the
    // session also needs an identity allow; this errs to deny.
    #[test]
    fn may_assume_rules() {
        const R: &str = "arn:aws:iam::123456789012:role/r";
        let c = ctx();
        let named = tp(&[allow("user/alice", "sts:AssumeRole", "")]);
        assert_eq!(may_assume(&user("alice", &[]), &named, R, &c, ACCT), Allow);
        assert_eq!(
            may_assume(&user("bob", &[]), &named, R, &c, ACCT),
            ImplicitDeny
        );

        let account = tp(&[allow("account", "sts:AssumeRole", "")]);
        let granted = user("alice", &[idp(&[iallow("sts:AssumeRole", R)])]);
        let elsewhere = user(
            "alice",
            &[idp(&[iallow(
                "sts:AssumeRole",
                "arn:aws:iam::123456789012:role/other",
            )])],
        );
        let forbidden = user(
            "alice",
            &[idp(&[iallow("sts:*", "*"), ideny("sts:AssumeRole", R)])],
        );
        assert_eq!(
            may_assume(&user("alice", &[]), &account, R, &c, ACCT),
            ImplicitDeny
        );
        assert_eq!(may_assume(&granted, &account, R, &c, ACCT), Allow);
        assert_eq!(may_assume(&elsewhere, &account, R, &c, ACCT), ImplicitDeny);
        assert_eq!(may_assume(&forbidden, &account, R, &c, ACCT), ExplicitDeny);
        assert_eq!(may_assume(&forbidden, &named, R, &c, ACCT), ExplicitDeny);
        assert_eq!(
            may_assume(
                &user("alice", &[idp(&[iallow("s3:*", "*")])]),
                &account,
                R,
                &c,
                ACCT
            ),
            ImplicitDeny
        );

        for caller in [Caller::Root, Caller::Anonymous] {
            for trust in [&named, &account, &tp(&[allow("*", "sts:AssumeRole", "")])] {
                assert_eq!(may_assume(&caller, trust, R, &c, ACCT), ImplicitDeny);
            }
        }

        let by_role = tp(&[allow("role/r1", "sts:AssumeRole", "")]);
        let assume_any = idp(&[iallow("sts:AssumeRole", "*")]);
        let chained = role("r1", "s1", slice::from_ref(&assume_any), None);
        assert_eq!(may_assume(&chained, &by_role, R, &c, ACCT), Allow);
        assert_eq!(
            may_assume(&role("r1", "s1", &[], None), &by_role, R, &c, ACCT),
            ImplicitDeny
        );
        assert_eq!(
            may_assume(
                &role("r2", "s1", slice::from_ref(&assume_any), None),
                &by_role,
                R,
                &c,
                ACCT
            ),
            ImplicitDeny
        );
        let narrowed = role(
            "r1",
            "s1",
            slice::from_ref(&assume_any),
            Some(sp(&[iallow("s3:*", "*")])),
        );
        assert_eq!(may_assume(&narrowed, &by_role, R, &c, ACCT), ImplicitDeny);
        let by_session = tp(&[allow("session/r1/s1", "sts:AssumeRole", "")]);
        assert_eq!(may_assume(&narrowed, &by_session, R, &c, ACCT), Allow);
        let session_deny = role(
            "r1",
            "s1",
            &[assume_any],
            Some(sp(&[ideny("sts:AssumeRole", "*")])),
        );
        assert_eq!(
            may_assume(&session_deny, &by_session, R, &c, ACCT),
            ExplicitDeny
        );

        let anyone = tp(&[allow("*", "sts:AssumeRole", "")]);
        assert_eq!(
            may_assume(&user("bob", &[]), &anyone, R, &c, ACCT),
            ImplicitDeny
        );
        let bob_granted = user("bob", &[idp(&[iallow("sts:AssumeRole", R)])]);
        assert_eq!(may_assume(&bob_granted, &anyone, R, &c, ACCT), Allow);
        assert_eq!(
            may_assume(&role("r1", "s1", &[], None), &anyone, R, &c, ACCT),
            ImplicitDeny
        );
        let anyone_and_alice = tp(&[
            allow("*", "sts:AssumeRole", ""),
            allow("user/alice", "sts:AssumeRole", ""),
        ]);
        assert_eq!(
            may_assume(&user("alice", &[]), &anyone_and_alice, R, &c, ACCT),
            Allow
        );

        let from_ten = tp(&[st(
            "Allow",
            Some("user/alice"),
            "sts:AssumeRole",
            "",
            r#"{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
        )]);
        let alice = user("alice", &[]);
        assert_eq!(may_assume(&alice, &from_ten, R, &c, ACCT), Allow);
        assert_eq!(
            may_assume(&alice, &from_ten, R, &cx("11.0.0.1", false, &[]), ACCT),
            ImplicitDeny
        );
    }

    #[test]
    fn identity_deny_on_assume_role() {
        const R: &str = "arn:aws:iam::123456789012:role/r";
        let c = ctx();
        let denied_only = user("alice", &[idp(&[ideny("sts:AssumeRole", R)])]);
        let named = tp(&[allow("user/alice", "sts:AssumeRole", "")]);
        assert_eq!(may_assume(&denied_only, &named, R, &c, ACCT), ExplicitDeny);

        let allowed_and_denied = user(
            "alice",
            &[
                idp(&[iallow("sts:AssumeRole", R)]),
                idp(&[ideny("sts:AssumeRole", "*")]),
            ],
        );
        let anyone = tp(&[allow("*", "sts:AssumeRole", "")]);
        assert_eq!(
            may_assume(&allowed_and_denied, &anyone, R, &c, ACCT),
            ExplicitDeny
        );
    }

    #[test]
    fn inconsistent_input_fails_closed() {
        let alice = user("alice", &[]);
        let open = allow("*", "s3:ListBucket", BKT);
        let deny_on = |cond: &str| st("Deny", Some("*"), "s3:ListBucket", BKT, cond);
        let allow_on = |cond: &str| st("Allow", Some("*"), "s3:ListBucket", BKT, cond);
        let list =
            |p: &Policy, c: &Context| ask_in(&alice, Some(p), false, "s3:ListBucket", BKT, c, ACCT);

        let mut bad_number = bp(&[allow_on(r#"{"NumericLessThan":{"s3:max-keys":"10"}}"#)]);
        bad_number.statements[0].conditions[0].values = vec!["ten".into()];
        let c = cx("10.1.2.3", false, &[(ConditionKey::S3MaxKeys, "5")]);
        assert_eq!(list(&bad_number, &c), ImplicitDeny);
        let mut bad_number_deny = bp(&[
            open.clone(),
            deny_on(r#"{"NumericLessThan":{"s3:max-keys":"10"}}"#),
        ]);
        bad_number_deny.statements[1].conditions[0].values = vec!["ten".into()];
        assert_eq!(list(&bad_number_deny, &c), ExplicitDeny);

        let mut bad_ip = bp(&[
            open.clone(),
            deny_on(r#"{"NotIpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#),
        ]);
        bad_ip.statements[1].conditions[0].values = vec!["10.0.0.0/33".into()];
        assert_eq!(list(&bad_ip, &ctx()), ExplicitDeny);
        let mut bad_bool = bp(&[
            open.clone(),
            deny_on(r#"{"Bool":{"aws:SecureTransport":"false"}}"#),
        ]);
        bad_bool.statements[1].conditions[0].values = vec!["yes".into()];
        assert_eq!(list(&bad_bool, &cx("10.1.2.3", true, &[])), ExplicitDeny);
        let mut bad_null = bp(&[open.clone(), deny_on(r#"{"Null":{"s3:prefix":"false"}}"#)]);
        bad_null.statements[1].conditions[0].values = vec!["maybe".into()];
        assert_eq!(list(&bad_null, &ctx()), ExplicitDeny);
        let mut null_if_exists = bp(&[open.clone(), deny_on(r#"{"Null":{"s3:prefix":"false"}}"#)]);
        null_if_exists.statements[1].conditions[0].if_exists = true;
        assert_eq!(list(&null_if_exists, &ctx()), ExplicitDeny);
        let mut no_values = bp(&[
            open.clone(),
            deny_on(r#"{"StringEquals":{"s3:prefix":"x"}}"#),
        ]);
        no_values.statements[1].conditions[0].values.clear();
        assert_eq!(list(&no_values, &ctx()), ExplicitDeny);
        let mut wrong_key = bp(&[
            open.clone(),
            deny_on(r#"{"Bool":{"aws:SecureTransport":"false"}}"#),
        ]);
        wrong_key.statements[1].conditions[0].key = ConditionKey::S3Prefix;
        assert_eq!(list(&wrong_key, &cx("10.1.2.3", true, &[])), ExplicitDeny);
        let mut allow_wrong_key = bp(&[allow_on(r#"{"Bool":{"aws:SecureTransport":"true"}}"#)]);
        allow_wrong_key.statements[0].conditions[0] = Condition {
            op: Operator::NumericEquals,
            if_exists: false,
            key: ConditionKey::S3Prefix,
            values: vec!["1".into()],
        };
        let one = cx("10.1.2.3", true, &[(ConditionKey::S3Prefix, "1")]);
        assert_eq!(list(&allow_wrong_key, &one), ImplicitDeny);

        let derived = cx("10.1.2.3", false, &[(ConditionKey::SourceIp, "11.0.0.1")]);
        let ip_deny = bp(&[
            open.clone(),
            deny_on(r#"{"IpAddress":{"aws:SourceIp":"11.0.0.0/8"}}"#),
        ]);
        assert_eq!(list(&ip_deny, &derived), ExplicitDeny);
        let ip_allow = bp(&[allow_on(
            r#"{"NotIpAddress":{"aws:SourceIp":"11.0.0.0/8"}}"#,
        )]);
        assert_eq!(list(&ip_allow, &derived), ImplicitDeny);
        let username = cx("10.1.2.3", false, &[(ConditionKey::Username, "alice")]);
        let anon_named = bp(&[allow_on(r#"{"StringEquals":{"aws:username":"alice"}}"#)]);
        assert_eq!(
            ask_in(
                &Caller::Anonymous,
                Some(&anon_named),
                false,
                "s3:ListBucket",
                BKT,
                &username,
                ACCT
            ),
            ImplicitDeny
        );
        let twice = cx(
            "10.1.2.3",
            false,
            &[
                (ConditionKey::S3Prefix, "a/"),
                (ConditionKey::S3Prefix, "b/"),
            ],
        );
        for op in ["StringEquals", "StringNotEquals"] {
            let p = bp(&[allow_on(&format!(r#"{{"{op}":{{"s3:prefix":"a/"}}}}"#))]);
            assert_eq!(list(&p, &twice), ImplicitDeny, "{op}");
        }
        let twice_deny = bp(&[
            open.clone(),
            deny_on(r#"{"StringEquals":{"s3:prefix":"c/"}}"#),
        ]);
        assert_eq!(list(&twice_deny, &twice), ExplicitDeny);

        let mut not_principal_allow = bp(slice::from_ref(&open));
        not_principal_allow.statements[0].principals =
            Some(Principals::IsNot(vec![PrincipalRef::User("bob".into())]));
        assert_eq!(list(&not_principal_allow, &ctx()), ImplicitDeny);
        let mut no_principal = bp(slice::from_ref(&open));
        no_principal.statements[0].principals = None;
        assert_eq!(list(&no_principal, &ctx()), ImplicitDeny);
        let mut no_principal_deny = bp(&[open.clone(), deny("*", "s3:ListBucket", BKT)]);
        no_principal_deny.statements[1].principals = None;
        assert_eq!(list(&no_principal_deny, &ctx()), ExplicitDeny);
        let mut empty_principals = bp(&[open.clone(), deny("not user/bob", "s3:ListBucket", BKT)]);
        empty_principals.statements[1].principals = Some(Principals::IsNot(Vec::new()));
        assert_eq!(list(&empty_principals, &ctx()), ExplicitDeny);
        let mut no_resource = bp(slice::from_ref(&open));
        no_resource.statements[0].resources = None;
        assert_eq!(list(&no_resource, &ctx()), ImplicitDeny);
        let mut no_resource_deny = bp(&[open.clone(), deny("*", "s3:ListBucket", BKT)]);
        no_resource_deny.statements[1].resources = None;
        assert_eq!(list(&no_resource_deny, &ctx()), ExplicitDeny);
        let mut every_action = bp(slice::from_ref(&open));
        every_action.statements[0].actions = Selector::IsNot(Vec::new());
        assert_eq!(
            ask(&alice, Some(&every_action), "s3:DeleteBucket", BKT),
            ImplicitDeny
        );
        let mut every_resource = bp(&[allow("*", "s3:GetObject", OBJ)]);
        every_resource.statements[0].resources = Some(Selector::IsNot(Vec::new()));
        assert_eq!(
            ask(
                &alice,
                Some(&every_resource),
                "s3:GetObject",
                "arn:aws:s3:::b/z"
            ),
            ImplicitDeny
        );

        let mut identity_with_principal = idp(&[iallow("s3:*", "*")]);
        identity_with_principal.statements[0].principals =
            Some(Principals::Is(vec![PrincipalRef::Anyone]));
        assert_eq!(
            ask(
                &user("alice", &[identity_with_principal]),
                None,
                "s3:GetObject",
                OBJ
            ),
            ImplicitDeny
        );
        let mut unknown_variable = idp(&[iallow("s3:*", "*")]);
        unknown_variable.statements[0].resources =
            Some(Selector::Is(vec!["arn:aws:s3:::b/${aws:userid}/*".into()]));
        assert_eq!(
            ask(
                &user("alice", &[unknown_variable]),
                None,
                "s3:GetObject",
                "arn:aws:s3:::b/${aws:userid}/x"
            ),
            ImplicitDeny
        );
        let mut unknown_variable_deny = idp(&[iallow("s3:*", "*"), ideny("s3:*", "*")]);
        unknown_variable_deny.statements[1].resources =
            Some(Selector::Is(vec!["arn:aws:s3:::c/${aws:userid}".into()]));
        assert_eq!(
            ask(
                &user("alice", &[unknown_variable_deny]),
                None,
                "s3:GetObject",
                OBJ
            ),
            ExplicitDeny
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum Side {
        None,
        Allow,
        Deny,
    }

    #[derive(Clone, Copy, Debug)]
    enum Session {
        None,
        Allows,
        Lacks,
        Denies,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    enum Named {
        Account,
        Role,
        Direct,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Who {
        Anonymous,
        Root,
        Alice,
        SessionRS1,
    }

    fn named(principal: &str, who: Who) -> Option<Named> {
        match (principal, who) {
            ("*", _) => Some(Named::Direct),
            ("account" | "root", Who::Root | Who::Alice | Who::SessionRS1) => Some(Named::Account),
            ("user/alice", Who::Alice) => Some(Named::Direct),
            ("role/r", Who::SessionRS1) => Some(Named::Role),
            ("session/r/s1", Who::SessionRS1) => Some(Named::Direct),
            _ => None,
        }
    }

    fn exempt(principal: &str, who: Who) -> bool {
        matches!((principal, who), ("*", _) | ("account" | "root", Who::Root))
    }

    #[test]
    fn decision_table() {
        let principals = [
            "*",
            "account",
            "root",
            "user/alice",
            "user/bob",
            "role/r",
            "role/q",
            "session/r/s1",
            "session/r/s2",
        ];
        let mut buckets: Vec<BucketCase<'_>> = vec![(None, None)];
        for principal in principals {
            for effect in ["Allow", "Deny"] {
                let p = bp(&[st(
                    effect,
                    Some(principal),
                    "s3:GetObject",
                    "arn:aws:s3:::b/*",
                    "",
                )]);
                buckets.push((Some((effect, principal)), Some(p)));
            }
        }
        for principal in [
            "user/alice",
            "role/r",
            "session/r/s1",
            "account",
            "root",
            "*",
        ] {
            let p = bp(&[deny(
                &format!("not {principal}"),
                "s3:GetObject",
                "arn:aws:s3:::b/*",
            )]);
            buckets.push((Some(("NotDeny", principal)), Some(p)));
        }
        let identity = |side: Side| match side {
            Side::None => vec![],
            Side::Allow => vec![idp(&[iallow("s3:GetObject", "arn:aws:s3:::b/*")])],
            Side::Deny => vec![idp(&[ideny("s3:GetObject", "*")])],
        };
        let session_policy = |s: Session| match s {
            Session::None => None,
            Session::Allows => Some(sp(&[iallow("s3:GetObject", "*")])),
            Session::Lacks => Some(sp(&[iallow("s3:PutObject", "*")])),
            Session::Denies => Some(sp(&[iallow("s3:*", "*"), ideny("s3:GetObject", "*")])),
        };
        let mut callers: Vec<(Who, Side, Session, Caller)> = vec![
            (Who::Anonymous, Side::None, Session::None, Caller::Anonymous),
            (Who::Root, Side::None, Session::None, Caller::Root),
        ];
        for side in [Side::None, Side::Allow, Side::Deny] {
            callers.push((
                Who::Alice,
                side,
                Session::None,
                user("alice", &identity(side)),
            ));
            for s in [
                Session::None,
                Session::Allows,
                Session::Lacks,
                Session::Denies,
            ] {
                callers.push((
                    Who::SessionRS1,
                    side,
                    s,
                    role("r", "s1", &identity(side), session_policy(s)),
                ));
            }
        }
        let mut count = 0;
        for (bucket, policy) in &buckets {
            for (who, side, session, caller) in &callers {
                let bucket_deny = match bucket {
                    Some(("Deny", p)) => named(p, *who).is_some(),
                    Some(("NotDeny", p)) => !exempt(p, *who),
                    _ => false,
                };
                let bucket_allow = match bucket {
                    Some(("Allow", p)) => named(p, *who),
                    _ => None,
                };
                let identity_deny = matches!(side, Side::Deny);
                let identity_allow = matches!(side, Side::Allow);
                let session_deny = matches!(session, Session::Denies);
                let session_ok = matches!(session, Session::None | Session::Allows);
                let want = match who {
                    Who::Anonymous if bucket_deny => ExplicitDeny,
                    Who::Anonymous if bucket_allow.is_some() => Allow,
                    Who::Anonymous => ImplicitDeny,
                    Who::Root if bucket_deny => ExplicitDeny,
                    Who::Root => Allow,
                    _ if bucket_deny || identity_deny || session_deny => ExplicitDeny,
                    Who::Alice if bucket_allow == Some(Named::Direct) || identity_allow => Allow,
                    Who::SessionRS1 if bucket_allow == Some(Named::Direct) => Allow,
                    Who::SessionRS1
                        if (bucket_allow == Some(Named::Role) || identity_allow) && session_ok =>
                    {
                        Allow
                    }
                    _ => ImplicitDeny,
                };
                assert_eq!(
                    ask(caller, policy.as_ref(), "s3:GetObject", OBJ),
                    want,
                    "bucket {bucket:?}, {who:?}, identity {side:?}, session {session:?}"
                );
                count += 1;
            }
        }
        assert_eq!(count, buckets.len() * callers.len());
        assert!(count > 400, "{count}");
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[(self.next() % items.len() as u64) as usize]
        }
    }

    fn random_statement(rng: &mut Rng, effect: &str, bucket: bool) -> String {
        let principals: &[&str] = if effect == "Deny" {
            &[
                "*",
                "account",
                "user/alice",
                "role/r",
                "session/r/s1",
                "not user/alice",
                "not role/r",
            ]
        } else {
            &[
                "*",
                "account",
                "user/alice",
                "role/r",
                "session/r/s1",
                "user/bob",
            ]
        };
        let principal = bucket.then(|| *rng.pick(principals));
        let action = *rng.pick(&[
            "s3:GetObject",
            "s3:Get*",
            "s3:*",
            "not s3:Delete*",
            "s3:PutObject",
        ]);
        let resource = *rng.pick(&[
            "arn:aws:s3:::b/*",
            "arn:aws:s3:::b/k",
            "not arn:aws:s3:::b/x/*",
            "arn:aws:s3:::b",
        ]);
        let condition = *rng.pick(&[
            "",
            "",
            r#"{"Bool":{"aws:SecureTransport":"true"}}"#,
            r#"{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#,
            r#"{"StringEquals":{"s3:prefix":"a/"}}"#,
            r#"{"StringNotLike":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/*"}}"#,
        ]);
        st(effect, principal, action, resource, condition)
    }

    #[derive(Clone)]
    struct Scenario {
        bucket: Vec<String>,
        identity: Vec<String>,
        session: Option<Vec<String>>,
    }

    impl Scenario {
        fn decisions(&self) -> Vec<Decision> {
            let bucket = (!self.bucket.is_empty()).then(|| bp(&self.bucket));
            let identity: Vec<Policy> = if self.identity.is_empty() {
                vec![]
            } else {
                vec![idp(&self.identity)]
            };
            let session = self.session.as_ref().map(|s| {
                Policy::parse(&doc(V2012, s), PolicyKind::Session, ACCT).unwrap_or(Policy {
                    version: None,
                    id: None,
                    statements: vec![],
                })
            });
            let callers = [
                Caller::Anonymous,
                Caller::Root,
                user("alice", &identity),
                user("bob", &identity),
                role("r", "s1", &identity, session.clone()),
                role("r", "s2", &identity, None),
            ];
            let contexts = [
                ctx(),
                cx("11.0.0.1", true, &[(ConditionKey::S3Prefix, "a/")]),
            ];
            let mut out = Vec::new();
            for caller in &callers {
                for context in &contexts {
                    for (action, resource) in [
                        ("s3:GetObject", OBJ),
                        ("s3:PutObject", "arn:aws:s3:::b/x/1"),
                        ("s3:DeleteObject", OBJ),
                        ("s3:ListBucket", BKT),
                    ] {
                        out.push(ask_in(
                            caller,
                            bucket.as_ref(),
                            false,
                            action,
                            resource,
                            context,
                            ACCT,
                        ));
                    }
                }
            }
            out
        }
    }

    #[test]
    fn adding_deny_or_removing_allow_never_grants() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        let mut changed = 0;
        for _ in 0..300 {
            let make = |rng: &mut Rng, bucket: bool| -> Vec<String> {
                let n = rng.next() % 4;
                (0..n)
                    .map(|_| {
                        let effect = *rng.pick(&["Allow", "Allow", "Deny"]);
                        random_statement(rng, effect, bucket)
                    })
                    .collect()
            };
            let base = Scenario {
                bucket: make(&mut rng, true),
                identity: make(&mut rng, false),
                session: (rng.next().is_multiple_of(2)).then(|| make(&mut rng, false)),
            };
            let before = base.decisions();

            let mut denied = base.clone();
            match rng.next() % 3 {
                0 => denied.bucket.push(random_statement(&mut rng, "Deny", true)),
                1 => denied
                    .identity
                    .push(random_statement(&mut rng, "Deny", false)),
                _ => match &mut denied.session {
                    Some(s) => s.push(random_statement(&mut rng, "Deny", false)),
                    None => denied
                        .identity
                        .push(random_statement(&mut rng, "Deny", false)),
                },
            }
            let after = denied.decisions();
            for (b, a) in before.iter().zip(&after) {
                if *b != Allow {
                    assert_ne!(*a, Allow, "adding a Deny granted access");
                }
                if *b == ExplicitDeny {
                    assert_eq!(*a, ExplicitDeny, "adding a Deny lifted a Deny");
                }
                if b != a {
                    changed += 1;
                }
            }

            let mut reduced = base.clone();
            let lists: [&mut Vec<String>; 2] = [&mut reduced.bucket, &mut reduced.identity];
            for list in lists {
                if let Some(i) = list
                    .iter()
                    .position(|s| s.starts_with(r#"{"Effect":"Allow""#))
                {
                    list.remove(i);
                }
            }
            if let Some(s) = &mut reduced.session
                && let Some(i) = s.iter().position(|s| s.starts_with(r#"{"Effect":"Allow""#))
            {
                s.remove(i);
            }
            let after = reduced.decisions();
            for (b, a) in before.iter().zip(&after) {
                if *b != Allow {
                    assert_ne!(*a, Allow, "removing an Allow granted access");
                }
                if b != a {
                    changed += 1;
                }
            }
        }
        assert!(
            changed > 100,
            "generator too weak: {changed} changed decisions"
        );
    }
}
