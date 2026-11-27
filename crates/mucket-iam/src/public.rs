use std::net::IpAddr;

use ipnet::IpNet;

use crate::policy::{Condition, ConditionKey, Effect, Operator, Policy, PrincipalRef, Principals};

const NARROWEST_PUBLIC_V4_PREFIX: u8 = 8;
const NARROWEST_PUBLIC_V6_PREFIX: u8 = 32;

/// A policy is public when an `Allow` statement names `*` and none of its conditions pins the
/// caller to fixed values: `IpAddress` on `aws:SourceIp` with every range at most a `/8` (IPv4) or
/// `/32` (IPv6), or `StringEquals` on `aws:PrincipalArn` with no `*`, `?` or `${` in any value.
pub fn is_public(policy: &Policy) -> bool {
    policy.statements.iter().any(|s| {
        s.effect == Effect::Allow
            && matches!(&s.principals, Some(Principals::Is(refs)) if refs.contains(&PrincipalRef::Anyone))
            && !s.conditions.iter().any(narrows)
    })
}

fn narrows(condition: &Condition) -> bool {
    if condition.if_exists || condition.values.is_empty() {
        return false;
    }
    match (condition.op, condition.key) {
        (Operator::IpAddress, ConditionKey::SourceIp) => {
            condition.values.iter().all(|v| fixed_range(v))
        }
        (Operator::StringEquals, ConditionKey::PrincipalArn) => condition
            .values
            .iter()
            .all(|v| !v.contains(['*', '?']) && !v.contains("${")),
        _ => false,
    }
}

fn fixed_range(value: &str) -> bool {
    let net = match value.parse::<IpNet>() {
        Ok(net) => net,
        Err(_) => match value.parse::<IpAddr>() {
            Ok(addr) => IpNet::from(addr),
            Err(_) => return false,
        },
    };
    match net {
        IpNet::V4(net) => net.prefix_len() >= NARROWEST_PUBLIC_V4_PREFIX,
        IpNet::V6(net) => net.prefix_len() >= NARROWEST_PUBLIC_V6_PREFIX,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policy::PolicyKind;

    const ACCT: &str = "123456789012";

    fn policy(statements: &[&str]) -> Policy {
        let text = format!(
            r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
            statements.join(",")
        );
        Policy::parse(&text, PolicyKind::Bucket { bucket: "b" }, ACCT)
            .unwrap_or_else(|e| panic!("{e}: {text}"))
    }

    fn statement(effect: &str, principal: &str, condition: &str) -> String {
        let condition = if condition.is_empty() {
            String::new()
        } else {
            format!(r#","Condition":{condition}"#)
        };
        format!(
            r#"{{"Effect":"{effect}","Principal":{principal},"Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"{condition}}}"#
        )
    }

    fn anyone(condition: &str) -> String {
        statement("Allow", r#""*""#, condition)
    }

    fn source_ip(values: &str) -> String {
        anyone(&format!(r#"{{"IpAddress":{{"aws:SourceIp":{values}}}}}"#))
    }

    #[test]
    fn public_rules() {
        let alice = statement(
            "Allow",
            r#"{"AWS":"arn:aws:iam::123456789012:user/alice"}"#,
            "",
        );
        let public = [
            vec![anyone("")],
            vec![statement(
                "Allow",
                r#"{"AWS":["arn:aws:iam::123456789012:user/alice","*"]}"#,
                "",
            )],
            vec![anyone(
                r#"{"StringLike":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/*"}}"#,
            )],
            vec![anyone(
                r#"{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/a?"}}"#,
            )],
            vec![anyone(
                r#"{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/${aws:username}"}}"#,
            )],
            vec![anyone(
                r#"{"StringEquals":{"aws:PrincipalArn":["arn:aws:iam::123456789012:user/alice","arn:aws:iam::123456789012:user/*"]}}"#,
            )],
            vec![anyone(
                r#"{"StringEqualsIfExists":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/alice"}}"#,
            )],
            vec![anyone(
                r#"{"StringNotEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/alice"}}"#,
            )],
            vec![source_ip(r#""0.0.0.0/1""#)],
            vec![source_ip(r#""10.0.0.0/7""#)],
            vec![source_ip(r#""2001:db8::/31""#)],
            vec![source_ip(r#""::ffff:0.0.0.0/96""#)],
            vec![source_ip(r#""::ffff:0.0.0.0/103""#)],
            vec![source_ip(r#"["10.0.0.0/8","0.0.0.0/0"]"#)],
            vec![anyone(
                r#"{"IpAddressIfExists":{"aws:SourceIp":"10.0.0.0/8"}}"#,
            )],
            vec![anyone(r#"{"StringLike":{"s3:prefix":"home/*"}}"#)],
            vec![anyone(r#"{"Bool":{"aws:SecureTransport":"true"}}"#)],
            vec![anyone(
                r#"{"StringEquals":{"s3:prefix":"a/"},"Bool":{"aws:SecureTransport":"true"}}"#,
            )],
            vec![anyone(r#"{"NotIpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#)],
            vec![anyone(r#"{"StringEquals":{"aws:SourceIp":"10.1.2.3"}}"#)],
            vec![anyone(r#"{"StringEquals":{"aws:username":"alice"}}"#)],
            vec![alice.clone(), anyone("")],
        ];
        for statements in public {
            let refs: Vec<&str> = statements.iter().map(String::as_str).collect();
            assert!(is_public(&policy(&refs)), "{statements:?}");
        }

        let not_public = [
            vec![alice.clone()],
            vec![statement("Allow", r#"{"AWS":"123456789012"}"#, "")],
            vec![statement(
                "Allow",
                r#"{"AWS":"arn:aws:iam::123456789012:root"}"#,
                "",
            )],
            vec![statement(
                "Allow",
                r#"{"AWS":"arn:aws:iam::123456789012:role/r"}"#,
                "",
            )],
            vec![statement(
                "Allow",
                r#"{"AWS":"arn:aws:sts::123456789012:assumed-role/r/s1"}"#,
                "",
            )],
            vec![source_ip(r#""203.0.113.0/24""#)],
            vec![source_ip(r#""10.0.0.0/8""#)],
            vec![source_ip(r#"["1.2.3.4","5.6.7.0/24"]"#)],
            vec![source_ip(r#""2001:db8::/32""#)],
            vec![source_ip(r#""::ffff:10.0.0.0/104""#)],
            vec![source_ip(r#""2001:db8::1""#)],
            vec![anyone(
                r#"{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/alice"}}"#,
            )],
            vec![anyone(
                r#"{"StringEquals":{"aws:PrincipalArn":"arn:aws:iam::123456789012:user/alice"},"StringLike":{"s3:prefix":"*"}}"#,
            )],
            vec![anyone(
                r#"{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"},"Bool":{"aws:SecureTransport":"false"}}"#,
            )],
            vec![statement("Deny", r#""*""#, "")],
            vec![statement("Deny", r#""*""#, ""), alice],
        ];
        for statements in not_public {
            let refs: Vec<&str> = statements.iter().map(String::as_str).collect();
            assert!(!is_public(&policy(&refs)), "{statements:?}");
        }
    }
}
