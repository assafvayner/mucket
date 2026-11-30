use std::{collections::HashSet, net::IpAddr};

use ipnet::{IpNet, Ipv4Net};

use crate::{
    json::{self, Json, JsonError, quote},
    pattern::wildcard_match_ignore_ascii_case,
    s3_actions::S3_ACTIONS,
};

pub const ACCOUNT_PLACEHOLDER: &str = "{account}";
pub const MAX_BUCKET_POLICY_BYTES: usize = 20 * 1024;
pub const MAX_IAM_POLICY_BYTES: usize = 10_240;
pub const MAX_SESSION_POLICY_CHARS: usize = 2_048;

const NOT_JSON: &str = "Policies must be valid JSON and the first byte must be '{'";
const BAD_VERSION: &str = "The policy must contain a valid version string";
const EMPTY_STATEMENT: &str = "Could not parse the policy: Statement is empty!";
const MISSING_PRINCIPAL: &str = "Missing required field Principal";
const PRINCIPAL_NOT_ALLOWED: &str = "Policy document should not specify a principal.";
const BAD_PRINCIPAL: &str = "Invalid principal in policy";
const ALLOW_NOT_PRINCIPAL: &str = "Allow with NotPrincipal is not supported";
const MISSING_ACTION: &str = "Missing required field Action";
const BAD_ACTION: &str = "Policy has invalid action";
const MISSING_RESOURCE: &str = "Missing required field Resource";
const RESOURCE_NOT_ALLOWED: &str = "Has prohibited field Resource";
const BAD_RESOURCE: &str = "Policy has invalid resource";
const DUPLICATE_SID: &str = "Statement IDs (SID) in a single policy must be unique";
pub(crate) const USERNAME_VARIABLE: &str = "${aws:username}";

const TOP_LEVEL_FIELDS: &[&str] = &["Version", "Id", "Statement"];
const STATEMENT_FIELDS: &[&str] = &[
    "Sid",
    "Effect",
    "Principal",
    "NotPrincipal",
    "Action",
    "NotAction",
    "Resource",
    "NotResource",
    "Condition",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyKind<'a> {
    Bucket { bucket: &'a str },
    Identity,
    Trust,
    Session,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Version {
    V2008,
    V2012,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    Allow,
    Deny,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selector {
    Is(Vec<String>),
    IsNot(Vec<String>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrincipalRef {
    Anyone,
    Account,
    User(String),
    Role(String),
    Session { role: String, session: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Principals {
    Is(Vec<PrincipalRef>),
    IsNot(Vec<PrincipalRef>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operator {
    StringEquals,
    StringNotEquals,
    StringLike,
    StringNotLike,
    Bool,
    IpAddress,
    NotIpAddress,
    NumericEquals,
    NumericNotEquals,
    NumericLessThan,
    NumericLessThanEquals,
    NumericGreaterThan,
    NumericGreaterThanEquals,
    Null,
}

const OPERATORS: &[(&str, Operator)] = &[
    ("StringEquals", Operator::StringEquals),
    ("StringNotEquals", Operator::StringNotEquals),
    ("StringLike", Operator::StringLike),
    ("StringNotLike", Operator::StringNotLike),
    ("Bool", Operator::Bool),
    ("IpAddress", Operator::IpAddress),
    ("NotIpAddress", Operator::NotIpAddress),
    ("NumericEquals", Operator::NumericEquals),
    ("NumericNotEquals", Operator::NumericNotEquals),
    ("NumericLessThan", Operator::NumericLessThan),
    ("NumericLessThanEquals", Operator::NumericLessThanEquals),
    ("NumericGreaterThan", Operator::NumericGreaterThan),
    (
        "NumericGreaterThanEquals",
        Operator::NumericGreaterThanEquals,
    ),
    ("Null", Operator::Null),
];

impl Operator {
    fn name(self) -> &'static str {
        OPERATORS
            .iter()
            .find(|(_, op)| *op == self)
            .map(|(name, _)| *name)
            .unwrap_or_default()
    }

    fn parse(text: &str) -> Option<(Self, bool)> {
        let (base, if_exists) = match text.strip_suffix("IfExists") {
            Some(base) => (base, true),
            None => (text, false),
        };
        let op = OPERATORS
            .iter()
            .find(|(name, _)| *name == base)
            .map(|(_, op)| *op)?;
        if if_exists && op == Operator::Null {
            return None;
        }
        Some((op, if_exists))
    }

    pub(crate) fn supports(self, key: ConditionKey) -> bool {
        match self {
            Operator::StringEquals
            | Operator::StringNotEquals
            | Operator::StringLike
            | Operator::StringNotLike
            | Operator::Null => true,
            Operator::Bool => key == ConditionKey::SecureTransport,
            Operator::IpAddress | Operator::NotIpAddress => key == ConditionKey::SourceIp,
            Operator::NumericEquals
            | Operator::NumericNotEquals
            | Operator::NumericLessThan
            | Operator::NumericLessThanEquals
            | Operator::NumericGreaterThan
            | Operator::NumericGreaterThanEquals => key == ConditionKey::S3MaxKeys,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConditionKey {
    S3Prefix,
    S3Delimiter,
    S3MaxKeys,
    S3StorageClass,
    S3VersionId,
    SourceIp,
    SecureTransport,
    Username,
    PrincipalArn,
}

const CONDITION_KEYS: &[ConditionKey] = &[
    ConditionKey::S3Prefix,
    ConditionKey::S3Delimiter,
    ConditionKey::S3MaxKeys,
    ConditionKey::S3StorageClass,
    ConditionKey::S3VersionId,
    ConditionKey::SourceIp,
    ConditionKey::SecureTransport,
    ConditionKey::Username,
    ConditionKey::PrincipalArn,
];

impl ConditionKey {
    pub fn name(self) -> &'static str {
        match self {
            ConditionKey::S3Prefix => "s3:prefix",
            ConditionKey::S3Delimiter => "s3:delimiter",
            ConditionKey::S3MaxKeys => "s3:max-keys",
            ConditionKey::S3StorageClass => "s3:x-amz-storage-class",
            ConditionKey::S3VersionId => "s3:VersionId",
            ConditionKey::SourceIp => "aws:SourceIp",
            ConditionKey::SecureTransport => "aws:SecureTransport",
            ConditionKey::Username => "aws:username",
            ConditionKey::PrincipalArn => "aws:PrincipalArn",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        CONDITION_KEYS
            .iter()
            .copied()
            .find(|key| key.name().eq_ignore_ascii_case(name))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Condition {
    pub op: Operator,
    pub if_exists: bool,
    pub key: ConditionKey,
    pub values: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statement {
    pub sid: Option<String>,
    pub effect: Effect,
    pub principals: Option<Principals>,
    pub actions: Selector,
    pub resources: Option<Selector>,
    pub conditions: Vec<Condition>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    pub version: Option<Version>,
    pub id: Option<String>,
    pub statements: Vec<Statement>,
}

/// A refused policy: the message, and for some refusals the offending value S3 reports in a
/// `Detail` element.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct PolicyError(pub String, pub Option<String>);

fn fail<T>(message: impl Into<String>) -> Result<T, PolicyError> {
    Err(PolicyError(message.into(), None))
}

/// Actions S3 refuses in a bucket policy, which applies to an existing bucket.
const NOT_IN_BUCKET_POLICY: &[&str] = &["s3:CreateBucket"];

fn shown(value: &Json) -> String {
    match value {
        Json::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn member<'j>(members: &'j [(String, Json)], name: &str) -> Option<&'j Json> {
    members.iter().find(|(k, _)| k == name).map(|(_, v)| v)
}

fn reject_unknown(members: &[(String, Json)], known: &[&str]) -> Result<(), PolicyError> {
    match members.iter().find(|(k, _)| !known.contains(&k.as_str())) {
        Some((k, _)) => fail(format!("Unknown field {k}")),
        None => Ok(()),
    }
}

fn optional_string(value: Option<&Json>, name: &str) -> Result<Option<String>, PolicyError> {
    match value {
        None => Ok(None),
        Some(Json::String(s)) => Ok(Some(s.clone())),
        Some(_) => fail(format!("{name} must be a string")),
    }
}

fn string_list(value: &Json) -> Option<Vec<String>> {
    match value {
        Json::String(s) => Some(vec![s.clone()]),
        Json::Array(items) if !items.is_empty() => items
            .iter()
            .map(|item| match item {
                Json::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

fn check_variables(text: &str, version: Option<Version>) -> Result<(), PolicyError> {
    if version != Some(Version::V2012) {
        return Ok(());
    }
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        let candidate = &rest[start..];
        let token = match candidate.find('}') {
            Some(end) => &candidate[..=end],
            None => candidate,
        };
        if token != USERNAME_VARIABLE {
            return fail(format!("Unsupported policy variable: {token}"));
        }
        rest = &candidate[token.len()..];
    }
    Ok(())
}

fn is_iam_or_sts(service: &str) -> bool {
    service.eq_ignore_ascii_case("iam") || service.eq_ignore_ascii_case("sts")
}

/// Rewrites the account field from `account_id` to the placeholder. `None` unless the ARN has
/// six fields, `arn`, wildcard-free partition, service and region, and an account that is
/// `account_id`, `*`, or (outside `iam`/`sts`) empty.
fn account_free_arn(arn: &str, account_id: &str) -> Option<String> {
    let fields: Vec<&str> = arn.splitn(6, ':').collect();
    if fields.len() != 6 || fields[0] != "arn" {
        return None;
    }
    if fields[1..4].iter().any(|f| f.contains(['*', '?'])) {
        return None;
    }
    let account = match fields[4] {
        a if a == account_id => ACCOUNT_PLACEHOLDER,
        "*" => "*",
        "" if !is_iam_or_sts(fields[2]) => "",
        _ => return None,
    };
    Some(
        [
            fields[0], fields[1], fields[2], fields[3], account, fields[5],
        ]
        .join(":"),
    )
}

fn principal_arn_value(value: &str, account_id: &str) -> Option<String> {
    let service = value.split(':').nth(2)?;
    if !is_iam_or_sts(service) {
        return None;
    }
    account_free_arn(value, account_id)
}

pub(crate) fn render_arn(text: &str, account_id: &str) -> String {
    let fields: Vec<&str> = text.splitn(6, ':').collect();
    if fields.len() == 6 && fields[0] == "arn" && fields[4] == ACCOUNT_PLACEHOLDER {
        [
            fields[0], fields[1], fields[2], fields[3], account_id, fields[5],
        ]
        .join(":")
    } else {
        text.to_string()
    }
}

fn valid_name(name: &str, min: usize) -> bool {
    (min..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_+=,.@-".contains(&b))
}

fn parse_principal_value(value: &str, account_id: &str) -> Option<PrincipalRef> {
    if value == "*" {
        return Some(PrincipalRef::Anyone);
    }
    if value == account_id {
        return Some(PrincipalRef::Account);
    }
    if let Some(rest) = value.strip_prefix("arn:aws:iam::") {
        let resource = rest.strip_prefix(account_id)?.strip_prefix(':')?;
        if resource == "root" {
            return Some(PrincipalRef::Account);
        }
        if let Some(name) = resource.strip_prefix("user/") {
            return valid_name(name, 1).then(|| PrincipalRef::User(name.to_string()));
        }
        if let Some(name) = resource.strip_prefix("role/") {
            return valid_name(name, 1).then(|| PrincipalRef::Role(name.to_string()));
        }
        return None;
    }
    let rest = value.strip_prefix("arn:aws:sts::")?;
    let resource = rest.strip_prefix(account_id)?.strip_prefix(':')?;
    let (role, session) = resource.strip_prefix("assumed-role/")?.split_once('/')?;
    (valid_name(role, 1) && valid_name(session, 2)).then(|| PrincipalRef::Session {
        role: role.to_string(),
        session: session.to_string(),
    })
}

fn parse_principals(value: &Json, account_id: &str) -> Result<Vec<PrincipalRef>, PolicyError> {
    let aws = match value {
        Json::String(s) if s == "*" => return Ok(vec![PrincipalRef::Anyone]),
        Json::Object(members) if members.len() == 1 && members[0].0 == "AWS" => &members[0].1,
        _ => return fail(BAD_PRINCIPAL),
    };
    let Some(values) = string_list(aws) else {
        return fail(BAD_PRINCIPAL);
    };
    values
        .iter()
        .map(|v| parse_principal_value(v, account_id))
        .collect::<Option<Vec<_>>>()
        .map_or_else(|| fail(BAD_PRINCIPAL), Ok)
}

fn valid_action(action: &str, kind: PolicyKind<'_>) -> bool {
    if action == "*" {
        return !matches!(kind, PolicyKind::Trust);
    }
    let Some((service, pattern)) = action.split_once(':') else {
        return false;
    };
    if service.is_empty()
        || !service
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        || pattern.is_empty()
        || !pattern
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'*' || b == b'?')
    {
        return false;
    }
    let s3 = service.eq_ignore_ascii_case("s3");
    match kind {
        PolicyKind::Trust => action.eq_ignore_ascii_case("sts:AssumeRole"),
        PolicyKind::Bucket { .. } if !s3 => false,
        _ if s3 => S3_ACTIONS
            .iter()
            .any(|name| wildcard_match_ignore_ascii_case(pattern, name)),
        _ => true,
    }
}

fn parse_resource(
    resource: &str,
    kind: PolicyKind<'_>,
    version: Option<Version>,
    account_id: &str,
) -> Result<String, PolicyError> {
    check_variables(resource, version)?;
    match kind {
        PolicyKind::Bucket { bucket } => {
            let arn = format!("arn:aws:s3:::{bucket}");
            let under = resource
                .strip_prefix(arn.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'));
            if under {
                Ok(resource.to_string())
            } else {
                fail(BAD_RESOURCE)
            }
        }
        _ if resource == "*" => Ok(resource.to_string()),
        _ => account_free_arn(resource, account_id).map_or_else(|| fail(BAD_RESOURCE), Ok),
    }
}

fn condition_values(value: &Json) -> Option<Vec<String>> {
    let scalar = |v: &Json| match v {
        Json::String(s) => Some(s.clone()),
        Json::Bool(b) => Some(b.to_string()),
        Json::Integer(n) => Some(n.clone()),
        _ => None,
    };
    match value {
        Json::Array(items) if !items.is_empty() => items.iter().map(scalar).collect(),
        Json::Array(_) => None,
        other => scalar(other).map(|s| vec![s]),
    }
}

fn is_integer(value: &str) -> bool {
    let digits = value.strip_prefix('-').unwrap_or(value);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && value.parse::<i64>().is_ok()
}

pub(crate) fn unmapped_net(value: &str) -> Option<String> {
    let net = match value.parse::<IpNet>() {
        Ok(net) => net,
        Err(_) => IpNet::from(value.parse::<IpAddr>().ok()?),
    };
    let IpNet::V6(v6) = net else {
        return Some(value.to_string());
    };
    let Some(v4) = v6.addr().to_ipv4_mapped() else {
        return Some(value.to_string());
    };
    let prefix = v6.prefix_len().checked_sub(96)?;
    let v4 = Ipv4Net::new(v4, prefix).ok()?;
    Some(if value.contains('/') {
        v4.to_string()
    } else {
        v4.addr().to_string()
    })
}

fn parse_condition_value(
    value: &str,
    op: Operator,
    op_text: &str,
    key: ConditionKey,
    version: Option<Version>,
    account_id: &str,
) -> Result<String, PolicyError> {
    let invalid = || fail(format!("Invalid condition value for {op_text}: {value}"));
    let valid = match op {
        Operator::Bool | Operator::Null => value == "true" || value == "false",
        Operator::IpAddress | Operator::NotIpAddress => {
            return unmapped_net(value).map_or_else(invalid, Ok);
        }
        Operator::NumericEquals
        | Operator::NumericNotEquals
        | Operator::NumericLessThan
        | Operator::NumericLessThanEquals
        | Operator::NumericGreaterThan
        | Operator::NumericGreaterThanEquals => is_integer(value),
        Operator::StringEquals
        | Operator::StringNotEquals
        | Operator::StringLike
        | Operator::StringNotLike => {
            check_variables(value, version)?;
            if key == ConditionKey::PrincipalArn && value != "*" {
                return principal_arn_value(value, account_id).map_or_else(invalid, Ok);
            }
            true
        }
    };
    if valid {
        Ok(value.to_string())
    } else {
        invalid()
    }
}

fn parse_conditions(
    value: &Json,
    version: Option<Version>,
    account_id: &str,
) -> Result<Vec<Condition>, PolicyError> {
    let Json::Object(blocks) = value else {
        return fail(format!("Invalid condition block: {}", shown(value)));
    };
    let mut conditions: Vec<Condition> = Vec::new();
    for (op_text, body) in blocks {
        let Some((op, if_exists)) = Operator::parse(op_text) else {
            return fail(format!("Invalid Condition type : {op_text}"));
        };
        let Json::Object(entries) = body else {
            return fail(format!(
                "Invalid condition value for {op_text}: {}",
                shown(body)
            ));
        };
        if entries.is_empty() {
            return fail(format!("Invalid condition value for {op_text}: {{}}"));
        }
        for (key_text, raw) in entries {
            let Some(key) = ConditionKey::parse(key_text) else {
                return fail(format!("Policy has an invalid condition key: {key_text}"));
            };
            if !op.supports(key) {
                return fail(format!(
                    "Condition operator {op_text} is not supported with key {key_text}"
                ));
            }
            if conditions
                .iter()
                .any(|c| c.op == op && c.if_exists == if_exists && c.key == key)
            {
                return fail(format!("Duplicate condition key {key_text} in {op_text}"));
            }
            let Some(texts) = condition_values(raw) else {
                return fail(format!(
                    "Invalid condition value for {op_text}: {}",
                    shown(raw)
                ));
            };
            let values = texts
                .iter()
                .map(|v| parse_condition_value(v, op, op_text, key, version, account_id))
                .collect::<Result<Vec<_>, _>>()?;
            conditions.push(Condition {
                op,
                if_exists,
                key,
                values,
            });
        }
    }
    Ok(conditions)
}

fn parse_statement(
    value: &Json,
    kind: PolicyKind<'_>,
    version: Option<Version>,
    account_id: &str,
) -> Result<Statement, PolicyError> {
    let Json::Object(members) = value else {
        return fail(EMPTY_STATEMENT);
    };
    reject_unknown(members, STATEMENT_FIELDS)?;
    let get = |name| member(members, name);
    let sid = optional_string(get("Sid"), "Sid")?;
    let effect = match get("Effect") {
        Some(Json::String(s)) if s == "Allow" => Effect::Allow,
        Some(Json::String(s)) if s == "Deny" => Effect::Deny,
        Some(other) => return fail(format!("Invalid effect: {}", shown(other))),
        None => return fail("Invalid effect: "),
    };

    let principals = match (kind, get("Principal"), get("NotPrincipal")) {
        (PolicyKind::Identity | PolicyKind::Session, None, None) => None,
        (PolicyKind::Identity | PolicyKind::Session, _, _) => return fail(PRINCIPAL_NOT_ALLOWED),
        (_, None, None) => return fail(MISSING_PRINCIPAL),
        (_, Some(_), Some(_)) => return fail(BAD_PRINCIPAL),
        (_, Some(p), None) => Some(Principals::Is(parse_principals(p, account_id)?)),
        (_, None, Some(p)) => {
            if effect == Effect::Allow {
                return fail(ALLOW_NOT_PRINCIPAL);
            }
            Some(Principals::IsNot(parse_principals(p, account_id)?))
        }
    };

    let actions = match (get("Action"), get("NotAction")) {
        (Some(a), None) => (a, true),
        (None, Some(a)) => (a, false),
        _ => return fail(MISSING_ACTION),
    };
    let actions = match actions.0 {
        Json::Array(items) if items.is_empty() => return fail(MISSING_ACTION),
        raw => {
            let Some(list) = string_list(raw) else {
                return fail(BAD_ACTION);
            };
            let trust_ok =
                !matches!(kind, PolicyKind::Trust) || (actions.1 && effect == Effect::Allow);
            if !trust_ok || !list.iter().all(|a| valid_action(a, kind)) {
                return fail(BAD_ACTION);
            }
            if matches!(kind, PolicyKind::Bucket { .. })
                && actions.1
                && let Some(action) = list.iter().find(|a| {
                    NOT_IN_BUCKET_POLICY
                        .iter()
                        .any(|refused| a.eq_ignore_ascii_case(refused))
                })
            {
                return Err(PolicyError(BAD_ACTION.to_owned(), Some(action.clone())));
            }
            if actions.1 {
                Selector::Is(list)
            } else {
                Selector::IsNot(list)
            }
        }
    };

    let resources = match (kind, get("Resource"), get("NotResource")) {
        (PolicyKind::Trust, None, None) => None,
        (PolicyKind::Trust, _, _) => return fail(RESOURCE_NOT_ALLOWED),
        (_, Some(raw), None) | (_, None, Some(raw)) => {
            let is = get("Resource").is_some();
            let list = match raw {
                Json::Array(items) if items.is_empty() => return fail(MISSING_RESOURCE),
                raw => string_list(raw).map_or_else(|| fail(BAD_RESOURCE), Ok)?,
            };
            let list = list
                .iter()
                .map(|r| parse_resource(r, kind, version, account_id))
                .collect::<Result<Vec<_>, _>>()?;
            Some(if is {
                Selector::Is(list)
            } else {
                Selector::IsNot(list)
            })
        }
        _ => return fail(MISSING_RESOURCE),
    };

    let conditions = match get("Condition") {
        Some(c) => parse_conditions(c, version, account_id)?,
        None => Vec::new(),
    };

    Ok(Statement {
        sid,
        effect,
        principals,
        actions,
        resources,
        conditions,
    })
}

fn push_list(out: &mut String, items: &[String]) {
    if let [one] = items {
        out.push_str(&quote(one));
    } else {
        out.push('[');
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&quote(item));
        }
        out.push(']');
    }
}

fn render_principal(principal: &PrincipalRef, account_id: &str) -> String {
    match principal {
        PrincipalRef::Anyone => "*".to_string(),
        PrincipalRef::Account => format!("arn:aws:iam::{account_id}:root"),
        PrincipalRef::User(name) => format!("arn:aws:iam::{account_id}:user/{name}"),
        PrincipalRef::Role(name) => format!("arn:aws:iam::{account_id}:role/{name}"),
        PrincipalRef::Session { role, session } => {
            format!("arn:aws:sts::{account_id}:assumed-role/{role}/{session}")
        }
    }
}

impl Statement {
    fn write_json(&self, out: &mut String, account_id: &str) {
        out.push('{');
        if let Some(sid) = &self.sid {
            out.push_str(&format!("\"Sid\":{},", quote(sid)));
        }
        out.push_str(match self.effect {
            Effect::Allow => "\"Effect\":\"Allow\"",
            Effect::Deny => "\"Effect\":\"Deny\"",
        });
        if let Some(principals) = &self.principals {
            let (name, refs) = match principals {
                Principals::Is(refs) => ("Principal", refs),
                Principals::IsNot(refs) => ("NotPrincipal", refs),
            };
            out.push_str(&format!(",\"{name}\":"));
            if refs.as_slice() == [PrincipalRef::Anyone] {
                out.push_str("\"*\"");
            } else {
                let arns: Vec<String> = refs
                    .iter()
                    .map(|p| render_principal(p, account_id))
                    .collect();
                out.push_str("{\"AWS\":");
                push_list(out, &arns);
                out.push('}');
            }
        }
        let (name, actions) = match &self.actions {
            Selector::Is(a) => ("Action", a),
            Selector::IsNot(a) => ("NotAction", a),
        };
        out.push_str(&format!(",\"{name}\":"));
        push_list(out, actions);
        if let Some(resources) = &self.resources {
            let (name, resources) = match resources {
                Selector::Is(r) => ("Resource", r),
                Selector::IsNot(r) => ("NotResource", r),
            };
            let rendered: Vec<String> = resources
                .iter()
                .map(|r| render_arn(r, account_id))
                .collect();
            out.push_str(&format!(",\"{name}\":"));
            push_list(out, &rendered);
        }
        if !self.conditions.is_empty() {
            let mut blocks: Vec<((Operator, bool), Vec<&Condition>)> = Vec::new();
            for c in &self.conditions {
                match blocks.iter_mut().find(|(k, _)| *k == (c.op, c.if_exists)) {
                    Some((_, entries)) => entries.push(c),
                    None => blocks.push(((c.op, c.if_exists), vec![c])),
                }
            }
            out.push_str(",\"Condition\":{");
            for (i, ((op, if_exists), entries)) in blocks.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let suffix = if *if_exists { "IfExists" } else { "" };
                out.push_str(&format!("\"{}{suffix}\":{{", op.name()));
                for (j, c) in entries.iter().enumerate() {
                    if j > 0 {
                        out.push(',');
                    }
                    let values: Vec<String> = if c.key == ConditionKey::PrincipalArn {
                        c.values.iter().map(|v| render_arn(v, account_id)).collect()
                    } else {
                        c.values.clone()
                    };
                    out.push_str(&format!("{}:", quote(c.key.name())));
                    push_list(out, &values);
                }
                out.push('}');
            }
            out.push('}');
        }
        out.push('}');
    }
}

impl Policy {
    pub fn parse(
        json: &str,
        kind: PolicyKind<'_>,
        account_id: &str,
    ) -> Result<Policy, PolicyError> {
        let root = match json::parse(json) {
            Ok(root) => root,
            Err(JsonError::Syntax) => return fail(NOT_JSON),
            Err(JsonError::DuplicateKey(key)) => return fail(format!("Duplicate field {key}")),
        };
        let Json::Object(members) = &root else {
            return fail(NOT_JSON);
        };
        reject_unknown(members, TOP_LEVEL_FIELDS)?;
        let version = match member(members, "Version") {
            None => None,
            Some(Json::String(s)) if s == "2012-10-17" => Some(Version::V2012),
            Some(Json::String(s)) if s == "2008-10-17" => Some(Version::V2008),
            Some(_) => return fail(BAD_VERSION),
        };
        let id = optional_string(member(members, "Id"), "Id")?;
        let statements = match member(members, "Statement") {
            Some(statement @ Json::Object(_)) => std::slice::from_ref(statement),
            Some(Json::Array(items)) if !items.is_empty() => items.as_slice(),
            _ => return fail(EMPTY_STATEMENT),
        };
        let statements = statements
            .iter()
            .map(|s| parse_statement(s, kind, version, account_id))
            .collect::<Result<Vec<_>, _>>()?;
        let mut sids = HashSet::new();
        if statements
            .iter()
            .filter_map(|s| s.sid.as_deref())
            .any(|sid| !sids.insert(sid))
        {
            return fail(DUPLICATE_SID);
        }
        Ok(Policy {
            version,
            id,
            statements,
        })
    }

    pub fn to_json(&self, account_id: &str) -> String {
        let mut out = String::from("{");
        if let Some(version) = self.version {
            out.push_str(match version {
                Version::V2008 => "\"Version\":\"2008-10-17\",",
                Version::V2012 => "\"Version\":\"2012-10-17\",",
            });
        }
        if let Some(id) = &self.id {
            out.push_str(&format!("\"Id\":{},", quote(id)));
        }
        out.push_str("\"Statement\":[");
        for (i, statement) in self.statements.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            statement.write_json(&mut out, account_id);
        }
        out.push_str("]}");
        out
    }

    pub fn named_principals(&self) -> impl Iterator<Item = &PrincipalRef> {
        self.statements
            .iter()
            .filter_map(|s| s.principals.as_ref())
            .flat_map(|p| match p {
                Principals::Is(refs) | Principals::IsNot(refs) => refs.iter(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACCT: &str = "123456789012";
    const OTHER: &str = "210987654321";

    fn bucket(json: &str) -> Result<Policy, PolicyError> {
        Policy::parse(json, PolicyKind::Bucket { bucket: "b" }, ACCT)
    }

    fn identity(json: &str) -> Result<Policy, PolicyError> {
        Policy::parse(json, PolicyKind::Identity, ACCT)
    }

    fn doc(statement: &str) -> String {
        format!(r#"{{"Version":"2012-10-17","Statement":[{{{statement}}}]}}"#)
    }

    fn allow_get(extra: &str) -> String {
        doc(&format!(
            r#""Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"{extra}"#
        ))
    }

    fn with_condition(op: &str, key: &str, value: &str) -> String {
        allow_get(&format!(r#","Condition":{{"{op}":{{"{key}":{value}}}}}"#))
    }

    fn message(r: Result<Policy, PolicyError>) -> String {
        match r {
            Ok(p) => panic!("accepted: {p:?}"),
            Err(e) => e.0,
        }
    }

    fn strings(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn parses_a_typical_bucket_policy() {
        let p = bucket(
            r#"{"Version":"2012-10-17","Id":"i","Statement":[{"Sid":"s","Effect":"Allow","Principal":{"AWS":["arn:aws:iam::123456789012:user/alice",
            "123456789012"]},"Action":["s3:GetObject","s3:List*"],"Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"],
            "Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"},"StringLikeIfExists":{"s3:prefix":["a/*","b/*"]}}}]}"#,
        )
        .unwrap();
        assert_eq!(p.version, Some(Version::V2012));
        assert_eq!(p.id.as_deref(), Some("i"));
        assert_eq!(p.statements.len(), 1);
        let s = &p.statements[0];
        assert_eq!(s.sid.as_deref(), Some("s"));
        assert_eq!(s.effect, Effect::Allow);
        assert_eq!(
            s.principals,
            Some(Principals::Is(vec![
                PrincipalRef::User("alice".into()),
                PrincipalRef::Account
            ]))
        );
        assert_eq!(
            s.actions,
            Selector::Is(strings(&["s3:GetObject", "s3:List*"]))
        );
        assert_eq!(
            s.resources,
            Some(Selector::Is(strings(&[
                "arn:aws:s3:::b",
                "arn:aws:s3:::b/*"
            ])))
        );
        assert_eq!(
            s.conditions,
            vec![
                Condition {
                    op: Operator::IpAddress,
                    if_exists: false,
                    key: ConditionKey::SourceIp,
                    values: strings(&["10.0.0.0/8"]),
                },
                Condition {
                    op: Operator::StringLike,
                    if_exists: true,
                    key: ConditionKey::S3Prefix,
                    values: strings(&["a/*", "b/*"]),
                },
            ]
        );
    }

    #[test]
    fn scalar_and_array_forms_are_equal() {
        let stmt =
            r#"{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*"}"#;
        assert_eq!(
            bucket(&format!(r#"{{"Statement":{stmt}}}"#)).unwrap(),
            bucket(&format!(r#"{{"Statement":[{stmt}]}}"#)).unwrap()
        );
        let action = |a: &str| {
            bucket(&doc(&format!(
                r#""Effect":"Allow","Principal":"*","Action":{a},"Resource":"arn:aws:s3:::b/*""#
            )))
            .unwrap()
        };
        assert_eq!(action(r#""s3:*""#), action(r#"["s3:*"]"#));
        let principal = |p: &str| {
            bucket(&doc(&format!(
                r#""Effect":"Allow","Principal":{p},"Action":"s3:*","Resource":"arn:aws:s3:::b/*""#
            )))
            .unwrap()
        };
        assert_eq!(principal(r#""*""#), principal(r#"{"AWS":"*"}"#));
        assert_eq!(principal(r#""*""#), principal(r#"{"AWS":["*"]}"#));
        assert_eq!(
            principal(r#""*""#).statements[0].principals,
            Some(Principals::Is(vec![PrincipalRef::Anyone]))
        );
    }

    #[test]
    fn condition_keys_are_case_insensitive() {
        for (name, key) in [
            ("s3:versionid", ConditionKey::S3VersionId),
            ("S3:VersionId", ConditionKey::S3VersionId),
            ("AWS:sourceip", ConditionKey::SourceIp),
        ] {
            assert_eq!(ConditionKey::parse(name), Some(key));
            let p = bucket(&with_condition("StringEquals", name, r#""x""#)).unwrap();
            assert_eq!(p.statements[0].conditions[0].key, key);
        }
    }

    #[test]
    fn bucket_policies_refuse_create_bucket() {
        let granting = |action: &str| {
            doc(&format!(
                r#""Effect":"Allow","Principal":"*","Action":["s3:GetObject","{action}"],"Resource":"arn:aws:s3:::b/*""#
            ))
        };
        for action in ["s3:CreateBucket", "S3:createbucket"] {
            let err = bucket(&granting(action)).unwrap_err();
            assert_eq!(err.0, "Policy has invalid action");
            assert_eq!(err.1.as_deref(), Some(action));
        }
        for allowed in ["s3:*", "s3:Create*", "s3:ListBucket"] {
            assert!(bucket(&granting(allowed)).is_ok(), "{allowed}");
        }
        assert!(
            identity(&doc(
                r#""Effect":"Allow","Action":"s3:CreateBucket","Resource":"*""#
            ))
            .is_ok()
        );
    }

    #[test]
    fn rejects_everything_unsupported() {
        const NOT_JSON: &str = "Policies must be valid JSON and the first byte must be '{'";
        const BAD_PRINCIPAL: &str = "Invalid principal in policy";
        const BAD_ACTION: &str = "Policy has invalid action";
        const BAD_RESOURCE: &str = "Policy has invalid resource";
        let stmt = |s: &str| doc(s);
        let principal = |p: &str| {
            stmt(&format!(
                r#""Effect":"Allow","Principal":{p},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*""#
            ))
        };
        let action = |a: &str| {
            stmt(&format!(
                r#""Effect":"Allow","Principal":"*",{a}"Resource":"arn:aws:s3:::b/*""#
            ))
        };
        let resource = |r: &str| {
            stmt(&format!(
                r#""Effect":"Allow","Principal":"*","Action":"s3:GetObject"{r}"#
            ))
        };
        let mut rows: Vec<(String, String)> = vec![
            ("[]".into(), NOT_JSON.into()),
            ("not json".into(), NOT_JSON.into()),
            (
                r#"{"Version":"2012-10-17","Foo":1,"Statement":[]}"#.into(),
                "Unknown field Foo".into(),
            ),
            (allow_get(r#","Foo":1"#), "Unknown field Foo".into()),
            (
                r#"{"Version":"2020-01-01","Statement":[]}"#.into(),
                "The policy must contain a valid version string".into(),
            ),
            (
                r#"{"Version":"2012-10-17"}"#.into(),
                "Could not parse the policy: Statement is empty!".into(),
            ),
            (
                r#"{"Version":"2012-10-17","Statement":[]}"#.into(),
                "Could not parse the policy: Statement is empty!".into(),
            ),
            (
                stmt(
                    r#""Effect":"Permit","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*""#,
                ),
                "Invalid effect: Permit".into(),
            ),
            (
                stmt(r#""Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*""#),
                "Missing required field Principal".into(),
            ),
            (
                stmt(
                    r#""Effect":"Allow","NotPrincipal":{"AWS":"123456789012"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*""#,
                ),
                "Allow with NotPrincipal is not supported".into(),
            ),
            (action(""), "Missing required field Action".into()),
            (
                action(r#""Action":"s3:GetObject","NotAction":"s3:PutObject","#),
                "Missing required field Action".into(),
            ),
            (action(r#""Action":"GetObject","#), BAD_ACTION.into()),
            (action(r#""Action":"ec2:RunInstances","#), BAD_ACTION.into()),
            (action(r#""Action":"s3:Get Object","#), BAD_ACTION.into()),
            (resource(""), "Missing required field Resource".into()),
        ];
        for p in [
            r#"{"Service":"s3.amazonaws.com"}"#,
            r#"{"Federated":"x"}"#,
            r#"{"CanonicalUser":"abc"}"#,
            r#"{"AWS":"arn:aws:iam::999999999999:root"}"#,
            r#"{"AWS":"999999999999"}"#,
            r#"{"AWS":"arn:aws:iam::123456789012:group/g"}"#,
            r#"{"AWS":"AIDAEXAMPLE"}"#,
            r#""alice""#,
        ] {
            rows.push((principal(p), BAD_PRINCIPAL.into()));
        }
        for r in [
            "*",
            "arn:aws:s3:::other/*",
            "arn:aws:s3:::b2",
            "arn:aws:s3:::*",
            "b/*",
        ] {
            rows.push((
                resource(&format!(r#","Resource":"{r}""#)),
                BAD_RESOURCE.into(),
            ));
        }
        for op in [
            "ForAllValues:StringEquals",
            "ForAnyValue:StringLike",
            "ArnLike",
            "ArnEquals",
            "DateLessThan",
            "BinaryEquals",
            "StringEqualsIgnoreCase",
            "StringNotEqualsIgnoreCase",
            "Foo",
        ] {
            rows.push((
                with_condition(op, "s3:prefix", r#""x""#),
                format!("Invalid Condition type : {op}"),
            ));
        }
        for key in [
            "aws:Referer",
            "aws:userid",
            "s3:x-amz-acl",
            "aws:CurrentTime",
            "s3:ExistingObjectTag/k",
            "aws:PrincipalTag/x",
        ] {
            rows.push((
                with_condition("StringEquals", key, r#""x""#),
                format!("Policy has an invalid condition key: {key}"),
            ));
        }
        for (op, key, value) in [
            ("Bool", "s3:prefix", r#""true""#),
            ("IpAddress", "aws:username", r#""10.0.0.0/8""#),
            ("NumericLessThan", "s3:prefix", r#""1""#),
        ] {
            rows.push((
                with_condition(op, key, value),
                format!("Condition operator {op} is not supported with key {key}"),
            ));
        }
        for (op, key, value, shown) in [
            (
                "IpAddress",
                "aws:SourceIp",
                r#""10.0.0.0/33""#,
                "10.0.0.0/33",
            ),
            ("IpAddress", "aws:SourceIp", r#""nope""#, "nope"),
            ("NumericEquals", "s3:max-keys", r#""ten""#, "ten"),
            ("NumericEquals", "s3:max-keys", r#""1.5""#, "1.5"),
            ("Bool", "aws:SecureTransport", r#""yes""#, "yes"),
            ("Null", "s3:prefix", r#""maybe""#, "maybe"),
            ("StringEquals", "s3:prefix", r#"{"a":1}"#, r#"{"a":1}"#),
            (
                "StringEquals",
                "aws:PrincipalArn",
                r#""arn:aws:iam::999999999999:user/x""#,
                "arn:aws:iam::999999999999:user/x",
            ),
        ] {
            rows.push((
                with_condition(op, key, value),
                format!("Invalid condition value for {op}: {shown}"),
            ));
        }
        for value in [
            "*:aws:iam::123456789012:user/mallory",
            "ar?:aws:iam::999999999999:user/x",
            "ARN:aws:iam::999999999999:root",
            "*:aws:iam::{account}:user/x",
            "arn:aws:iam::{account}:user/x",
            "arn:aws:s3:::b",
            "alice",
            "",
        ] {
            rows.push((
                with_condition("StringLike", "aws:PrincipalArn", &format!(r#""{value}""#)),
                format!("Invalid condition value for StringLike: {value}"),
            ));
        }
        for (op, key, value, shown) in [
            ("StringEquals", "s3:prefix", "1e2", "100.0"),
            ("StringEquals", "s3:prefix", "1.0", "1.0"),
            ("StringEquals", "s3:prefix", "-0", "-0.0"),
            (
                "StringEquals",
                "s3:prefix",
                "18446744073709551616",
                "1.8446744073709552e+19",
            ),
            ("NumericEquals", "s3:max-keys", "1e2", "100.0"),
            (
                "IpAddress",
                "aws:SourceIp",
                r#""::ffff:10.0.0.0/80""#,
                "::ffff:10.0.0.0/80",
            ),
        ] {
            rows.push((
                with_condition(op, key, value),
                format!("Invalid condition value for {op}: {shown}"),
            ));
        }
        for p in [
            r#"{"AWS":"{account}"}"#,
            r#"{"AWS":"arn:aws:iam::{account}:root"}"#,
        ] {
            rows.push((principal(p), BAD_PRINCIPAL.into()));
        }
        rows.push((
            r#"{"Statement":[{"Sid":"a","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"},{"Sid":"a","Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"}]}"#.into(),
            "Statement IDs (SID) in a single policy must be unique".into(),
        ));
        rows.push(("\u{feff}".to_string() + &allow_get(""), NOT_JSON.into()));
        rows.push((
            format!(
                r#"{{"Statement":{}{}}}"#,
                "[".repeat(10_000),
                "]".repeat(10_000)
            ),
            NOT_JSON.into(),
        ));
        rows.push((
            format!(
                r#"{{"Id":{}1{}}}"#,
                r#"{"a":"#.repeat(10_000),
                "}".repeat(10_000)
            ),
            NOT_JSON.into(),
        ));
        rows.push((
            resource(r#","Resource":"arn:aws:s3:::b/${aws:userid}/*""#),
            "Unsupported policy variable: ${aws:userid}".into(),
        ));
        for (value, var) in [
            ("${s3:prefix}", "${s3:prefix}"),
            ("${*}", "${*}"),
            ("${aws:PrincipalTag/team}", "${aws:PrincipalTag/team}"),
        ] {
            rows.push((
                with_condition("StringLike", "s3:prefix", &format!(r#""{value}""#)),
                format!("Unsupported policy variable: {var}"),
            ));
        }
        for (json, expected) in rows {
            assert_eq!(message(bucket(&json)), expected, "{json}");
        }
    }

    #[test]
    fn rejects_duplicate_members() {
        for json in [
            r#"{"Version":"2012-10-17","Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}}"#,
            r#"{"Statement":{"Effect":"Deny","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}}"#,
            r#"{"Statement":{"Effect":"Deny","\u0045ffect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}}"#,
            r#"{"Statement":{"Effect":"Allow","Principal":{"AWS":"*","AWS":"*"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}}"#,
            r#"{"Statement":{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringLike":{"s3:prefix":"a","s3:prefix":"b"}}}}"#,
        ] {
            assert!(
                message(bucket(json)).starts_with("Duplicate field "),
                "{json}"
            );
        }
        assert_eq!(
            message(bucket(&with_condition(
                "StringLike",
                "s3:prefix\":\"a\",\"S3:Prefix",
                r#""b""#
            ))),
            "Duplicate condition key S3:Prefix in StringLike"
        );
    }

    #[test]
    fn actions_must_name_known_s3_actions() {
        let bucket_action = |a: &str| {
            bucket(&doc(&format!(
                r#""Effect":"Allow","Principal":"*","Action":"{a}","Resource":"arn:aws:s3:::b/*""#
            )))
        };
        for a in [
            "s3:Get*",
            "s3:*",
            "*",
            "S3:getobject",
            "s3:GetObject?ersion",
            "s3:ListBucket",
        ] {
            assert!(bucket_action(a).is_ok(), "{a}");
        }
        for a in ["s3:GetObjekt", "s3:Foo*", "s3:GetObject?"] {
            assert_eq!(
                message(bucket_action(a)),
                "Policy has invalid action",
                "{a}"
            );
        }
        let identity_not_action = |a: &str| {
            identity(&doc(&format!(
                r#""Effect":"Allow","NotAction":"{a}","Resource":"*""#
            )))
        };
        assert!(identity_not_action("s3:Delete*").is_ok());
        assert!(identity_not_action("iam:CreateUser").is_ok());
        assert_eq!(
            message(identity_not_action("s3:GetObjekt")),
            "Policy has invalid action"
        );
        let session = Policy::parse(
            &doc(r#""Effect":"Deny","Action":"s3:GetObjekt","Resource":"*""#),
            PolicyKind::Session,
            ACCT,
        );
        assert_eq!(message(session), "Policy has invalid action");
    }

    #[test]
    fn every_mapped_action_is_known() {
        for name in [
            "AbortMultipartUpload",
            "CreateBucket",
            "DeleteBucket",
            "DeleteBucketPolicy",
            "DeleteObject",
            "DeleteObjectTagging",
            "DeleteObjectVersion",
            "DeleteObjectVersionTagging",
            "GetBucketLocation",
            "GetBucketPolicy",
            "GetBucketPolicyStatus",
            "GetBucketPublicAccessBlock",
            "GetBucketTagging",
            "GetBucketVersioning",
            "GetObject",
            "GetObjectAttributes",
            "GetObjectTagging",
            "GetObjectVersion",
            "GetObjectVersionAttributes",
            "GetObjectVersionTagging",
            "ListAllMyBuckets",
            "ListBucket",
            "ListBucketMultipartUploads",
            "ListBucketVersions",
            "ListMultipartUploadParts",
            "PutBucketPolicy",
            "PutBucketPublicAccessBlock",
            "PutBucketTagging",
            "PutBucketVersioning",
            "PutObject",
            "PutObjectTagging",
            "PutObjectVersionTagging",
        ] {
            assert!(S3_ACTIONS.binary_search(&name).is_ok(), "{name}");
        }
        assert!(S3_ACTIONS.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn kinds_differ() {
        for kind in [PolicyKind::Identity, PolicyKind::Session] {
            let parse = |s: &str| Policy::parse(&doc(s), kind, ACCT);
            assert_eq!(
                message(parse(
                    r#""Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*""#
                )),
                "Policy document should not specify a principal."
            );
            assert!(
                parse(r#""Effect":"Allow","Action":"ec2:RunInstances","Resource":"*""#).is_ok()
            );
            assert!(parse(r#""Effect":"Allow","Action":"s3:GetObject","Resource":"*""#).is_ok());
            assert!(
                parse(
                    r#""Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::any/*""#
                )
                .is_ok()
            );
        }
        let trust = |s: &str| Policy::parse(&doc(s), PolicyKind::Trust, ACCT);
        let p = trust(
            r#""Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole""#,
        )
        .unwrap();
        assert_eq!(p.statements[0].resources, None);
        assert_eq!(
            message(trust(
                r#""Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole","Resource":"*""#
            )),
            "Has prohibited field Resource"
        );
        assert_eq!(
            message(trust(
                r#""Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:*""#
            )),
            "Policy has invalid action"
        );
        assert_eq!(
            message(trust(
                r#""Effect":"Deny","Principal":{"AWS":"arn:aws:iam::123456789012:root"},"Action":"sts:AssumeRole""#
            )),
            "Policy has invalid action"
        );
        assert_eq!(
            message(trust(r#""Effect":"Allow","Action":"sts:AssumeRole""#)),
            "Missing required field Principal"
        );
    }

    #[test]
    fn condition_values_are_normalised_or_kept_verbatim() {
        let values = |op: &str, key: &str, value: &str| {
            bucket(&with_condition(op, key, value)).unwrap().statements[0].conditions[0]
                .values
                .clone()
        };
        assert_eq!(
            values(
                "IpAddress",
                "aws:SourceIp",
                r#"["::ffff:10.0.0.0/104","::ffff:10.1.2.3","::ffff:10.1.2.3/128","2001:db8::/32","10.0.0.0/8"]"#
            ),
            strings(&[
                "10.0.0.0/8",
                "10.1.2.3",
                "10.1.2.3/32",
                "2001:db8::/32",
                "10.0.0.0/8"
            ])
        );
        assert_eq!(
            values(
                "StringEquals",
                "s3:prefix",
                "[18446744073709551615,-9223372036854775808,true]"
            ),
            strings(&["18446744073709551615", "-9223372036854775808", "true"])
        );
        assert_eq!(
            values(
                "StringLike",
                "aws:PrincipalArn",
                r#"["*","arn:aws:iam::*:user/*","arn:aws:sts::123456789012:assumed-role/r/*"]"#
            ),
            strings(&[
                "*",
                "arn:aws:iam::*:user/*",
                "arn:aws:sts::{account}:assumed-role/r/*"
            ])
        );
    }

    #[test]
    fn variable_is_allowed_only_as_aws_username() {
        let stmt = r#""Statement":{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/home/${aws:username}/*"}"#;
        assert!(bucket(&format!(r#"{{"Version":"2012-10-17",{stmt}}}"#)).is_ok());
        assert!(bucket(&format!(r#"{{"Version":"2008-10-17",{stmt}}}"#)).is_ok());
    }

    #[test]
    fn iam_and_sts_resource_arns_are_account_free() {
        let json = doc(
            r#""Effect":"Allow","Action":"sts:AssumeRole","NotResource":["arn:aws:iam::123456789012:role/r","arn:aws:sts::123456789012:assumed-role/r/s","arn:aws:iam::*:role/x","arn:aws:s3:::b/123456789012"]"#,
        );
        let p = identity(&json).unwrap();
        assert_eq!(
            p.statements[0].resources,
            Some(Selector::IsNot(strings(&[
                "arn:aws:iam::{account}:role/r",
                "arn:aws:sts::{account}:assumed-role/r/s",
                "arn:aws:iam::*:role/x",
                "arn:aws:s3:::b/123456789012",
            ])))
        );
        let rendered = p.to_json(OTHER);
        assert!(
            rendered.contains("arn:aws:iam::210987654321:role/r"),
            "{rendered}"
        );
        assert!(
            rendered.contains("arn:aws:sts::210987654321:assumed-role/r/s"),
            "{rendered}"
        );
        assert!(
            rendered.contains("arn:aws:s3:::b/123456789012"),
            "{rendered}"
        );
        assert_eq!(
            Policy::parse(&rendered, PolicyKind::Identity, OTHER).unwrap(),
            p
        );
        for r in [
            "arn:aws:iam::999999999999:role/r",
            "arn:aws:sts::999999999999:assumed-role/r/s",
            "arn:aws:iam::{account}:role/r",
            "arn:aws:iam::12345678901?:role/r",
            "arn:*:iam::123456789012:role/r",
            "arn:aws:iam",
        ] {
            assert_eq!(
                message(identity(&doc(&format!(
                    r#""Effect":"Allow","Action":"sts:AssumeRole","Resource":"{r}""#
                )))),
                "Policy has invalid resource",
                "{r}"
            );
        }
    }

    fn no_whitespace_outside_strings(json: &str) -> bool {
        let (mut in_string, mut escaped) = (false, false);
        for c in json.chars() {
            if in_string {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == '"' {
                    in_string = false;
                }
            } else if c == '"' {
                in_string = true;
            } else if c.is_whitespace() {
                return false;
            }
        }
        true
    }

    #[test]
    fn canonical_round_trip() {
        let docs: Vec<(PolicyKind<'_>, String)> = vec![
            (
                PolicyKind::Bucket { bucket: "b" },
                r#"{
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Sid": "pretty one",
                            "Effect": "Allow",
                            "Principal": {"AWS": ["arn:aws:iam::123456789012:user/alice", "arn:aws:iam::123456789012:role/r"]},
                            "Action": ["s3:GetObject", "s3:PutObject"],
                            "Resource": "arn:aws:s3:::b/*"
                        }
                    ]
                }"#
                .into(),
            ),
            (
                PolicyKind::Bucket { bucket: "b" },
                r#"{"Statement":[{"Resource":"arn:aws:s3:::b","Condition":{"NumericLessThanEquals":{"s3:max-keys":10}},"Action":"s3:ListBucket","Effect":"Deny","NotPrincipal":{"AWS":"arn:aws:sts::123456789012:assumed-role/r/sess"}}],"Id":"odd","Version":"2008-10-17"}"#.into(),
            ),
            (
                PolicyKind::Bucket { bucket: "b" },
                r#"{"Statement":{"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:GetObject","Resource":["arn:aws:s3:::b/a/*","arn:aws:s3:::b/c/*"],"Condition":{"Bool":{"aws:SecureTransport":true},"StringEquals":{"aws:PrincipalArn":["arn:aws:iam::123456789012:user/alice","*"]}}}}"#.into(),
            ),
            (
                PolicyKind::Trust,
                r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"AWS":"123456789012"},"Action":"sts:AssumeRole"}}"#.into(),
            ),
            (
                PolicyKind::Identity,
                r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::b/home/${aws:username}/*","Condition":{"IpAddressIfExists":{"aws:SourceIp":["10.0.0.0/8","2001:db8::/32"]},"StringLikeIfExists":{"s3:prefix":"home/${aws:username}/*"},"StringLike":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/*"}}},{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"arn:aws:iam::123456789012:role/r"}]}"#.into(),
            ),
            (
                PolicyKind::Bucket { bucket: "b" },
                r#"{"Version":"2012-10-17","Statement":[{"Sid":"a","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*","Condition":{"StringNotLike":{"aws:PrincipalArn":["*","arn:aws:sts::123456789012:assumed-role/r/*","arn:aws:iam::123456789012:user/x"]},"NotIpAddress":{"aws:SourceIp":"::ffff:10.0.0.0/104"},"StringEquals":{"s3:prefix":[7,true]}}},{"Sid":"b","Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#.into(),
            ),
            (
                PolicyKind::Session,
                r#"{"Version":"2012-10-17","Statement":{"Effect":"Deny","NotAction":["s3:Get*","s3:List*"],"Resource":"*","Condition":{"Null":{"s3:VersionId":"false","aws:username":true}}}}"#.into(),
            ),
        ];
        for (kind, json) in docs {
            let p = Policy::parse(&json, kind, ACCT).unwrap();
            let stored = p.to_json(ACCOUNT_PLACEHOLDER);
            assert!(!stored.contains(ACCT), "{stored}");
            assert_eq!(
                json.contains(ACCT),
                stored.contains(ACCOUNT_PLACEHOLDER),
                "{stored}"
            );
            assert!(no_whitespace_outside_strings(&stored), "{stored}");
            let reparsed = Policy::parse(&stored, kind, ACCOUNT_PLACEHOLDER).unwrap();
            assert_eq!(reparsed, p);
            assert_eq!(reparsed.to_json(ACCOUNT_PLACEHOLDER), stored);
            let other = p.to_json(OTHER);
            assert!(no_whitespace_outside_strings(&other), "{other}");
            assert!(!other.contains(ACCT), "{other}");
            assert_eq!(Policy::parse(&other, kind, OTHER).unwrap(), p);
            assert!(Policy::parse(&other, kind, ACCT).is_err() || !json.contains(ACCT));
        }
    }

    #[test]
    fn canonical_text_is_exact() {
        let p = bucket(
            r#"{"Statement":{"Resource":["arn:aws:s3:::b/*"],"Principal":{"AWS":["*"]},"Action":"s3:GetObject","Effect":"Allow"},"Version":"2012-10-17"}"#,
        )
        .unwrap();
        assert_eq!(
            p.to_json(ACCT),
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}"#
        );
        let p = bucket(
            r#"{"Id":"i","Statement":[{"Sid":"s","Effect":"Deny","NotPrincipal":{"AWS":["123456789012","arn:aws:iam::123456789012:user/u"]},"NotAction":["s3:Delete*","s3:Put*"],"NotResource":"arn:aws:s3:::b/keep/*","Condition":{"StringLike":{"s3:prefix":"a"},"StringLikeIfExists":{"s3:delimiter":["/","-"]},"NumericEquals":{"s3:max-keys":5}}}]}"#,
        )
        .unwrap();
        assert_eq!(
            p.to_json(ACCOUNT_PLACEHOLDER),
            r#"{"Id":"i","Statement":[{"Sid":"s","Effect":"Deny","NotPrincipal":{"AWS":["arn:aws:iam::{account}:root","arn:aws:iam::{account}:user/u"]},"NotAction":["s3:Delete*","s3:Put*"],"NotResource":"arn:aws:s3:::b/keep/*","Condition":{"StringLike":{"s3:prefix":"a"},"StringLikeIfExists":{"s3:delimiter":["/","-"]},"NumericEquals":{"s3:max-keys":"5"}}}]}"#
        );
        assert_eq!(
            p.named_principals().collect::<Vec<_>>(),
            vec![&PrincipalRef::Account, &PrincipalRef::User("u".into())]
        );
    }
}
