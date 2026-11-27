use std::fmt::Write as _;
use std::net::IpAddr;

use s3s::crypto::{Checksum as _, Sha256};

/// The caller's network facts, inserted into the request extensions by the HTTP layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerInfo {
    pub addr: IpAddr,
    pub secure: bool,
}

pub fn root_arn(account_id: &str) -> String {
    format!("arn:aws:iam::{account_id}:root")
}

pub fn user_arn(account_id: &str, name: &str) -> String {
    format!("arn:aws:iam::{account_id}:user/{name}")
}

pub fn role_arn(account_id: &str, name: &str) -> String {
    format!("arn:aws:iam::{account_id}:role/{name}")
}

pub fn session_arn(account_id: &str, role: &str, session: &str) -> String {
    format!("arn:aws:sts::{account_id}:assumed-role/{role}/{session}")
}

/// The canonical user id of the account: lower-hex SHA-256 of the account id.
pub fn owner_id(account_id: &str) -> String {
    Sha256::checksum(account_id.as_bytes())
        .iter()
        .fold(String::with_capacity(64), |mut hex, b| {
            let _ = write!(hex, "{b:02x}");
            hex
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arns_and_owner_id() {
        let a = "123456789012";
        assert_eq!(root_arn(a), "arn:aws:iam::123456789012:root");
        assert_eq!(user_arn(a, "alice"), "arn:aws:iam::123456789012:user/alice");
        assert_eq!(
            role_arn(a, "reader"),
            "arn:aws:iam::123456789012:role/reader"
        );
        assert_eq!(
            session_arn(a, "reader", "s1"),
            "arn:aws:sts::123456789012:assumed-role/reader/s1"
        );
        let id = owner_id(a);
        assert_eq!(id.len(), 64);
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "{id}"
        );
        assert_eq!(owner_id(a), id);
        assert_ne!(owner_id("000000000000"), id);
    }
}
