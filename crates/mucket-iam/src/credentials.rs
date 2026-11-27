use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use s3s::crypto::{Checksum as _, Sha256};

const BASE32: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";

#[derive(Debug, thiserror::Error)]
#[error("the operating system random source failed")]
pub struct CredentialError;

pub struct SessionToken {
    pub token: String,
    pub sha256: [u8; 32],
}

impl fmt::Debug for SessionToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionToken")
            .field("token", &"<redacted>")
            .field("sha256", &"<redacted>")
            .finish()
    }
}

fn random<const N: usize>() -> Result<[u8; N], CredentialError> {
    let mut bytes = [0u8; N];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| CredentialError)?;
    Ok(bytes)
}

fn base32_id<const N: usize>(prefix: &str) -> Result<String, CredentialError> {
    let bytes = random::<N>()?;
    let mut id = String::with_capacity(prefix.len() + N);
    id.push_str(prefix);
    id.extend(
        bytes
            .iter()
            .map(|b| char::from(BASE32[usize::from(b & 31)])),
    );
    Ok(id)
}

pub fn access_key_id() -> Result<String, CredentialError> {
    base32_id::<16>("AKIA")
}

pub fn temp_access_key_id() -> Result<String, CredentialError> {
    base32_id::<16>("ASIA")
}

pub fn secret_key() -> Result<String, CredentialError> {
    Ok(BASE64.encode(random::<30>()?))
}

pub fn user_id() -> Result<String, CredentialError> {
    base32_id::<17>("AIDA")
}

pub fn role_id() -> Result<String, CredentialError> {
    base32_id::<17>("AROA")
}

pub fn session_token() -> Result<SessionToken, CredentialError> {
    let token = BASE64.encode(random::<96>()?);
    let sha256 = token_sha256(&token);
    Ok(SessionToken { token, sha256 })
}

pub fn token_sha256(token: &str) -> [u8; 32] {
    Sha256::checksum(token.as_bytes())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::UNIX_EPOCH;

    use mucket_store::{NewSession, SessionOwner, Store, StoreOptions};

    use super::*;
    use crate::Identities;

    fn base32_with(id: &str, prefix: &str, len: usize) {
        assert_eq!(id.len(), len, "{id}");
        assert!(id.starts_with(prefix), "{id}");
        assert!(
            id[prefix.len()..]
                .bytes()
                .all(|b| b.is_ascii_uppercase() || (b'2'..=b'7').contains(&b)),
            "{id}"
        );
    }

    #[test]
    fn shapes() {
        base32_with(&access_key_id().unwrap(), "AKIA", 20);
        base32_with(&temp_access_key_id().unwrap(), "ASIA", 20);
        base32_with(&user_id().unwrap(), "AIDA", 21);
        base32_with(&role_id().unwrap(), "AROA", 21);
        let secret = secret_key().unwrap();
        assert_eq!(secret.len(), 40, "{secret}");
        assert!(
            secret
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/'),
            "{secret}"
        );
        let token = session_token().unwrap();
        assert_eq!(token.token.len(), 128);
        assert_eq!(BASE64.decode(&token.token).unwrap().len(), 96);
        assert_eq!(token_sha256(&token.token), token.sha256);
    }

    #[test]
    fn values_are_distinct() {
        type Generator = fn() -> Result<String, CredentialError>;
        let generators: [(&str, Generator); 6] = [
            ("access_key_id", access_key_id),
            ("temp_access_key_id", temp_access_key_id),
            ("secret_key", secret_key),
            ("user_id", user_id),
            ("role_id", role_id),
            ("session_token", || Ok(session_token()?.token)),
        ];
        for (name, generate) in generators {
            let values: HashSet<String> = (0..1000).map(|_| generate().unwrap()).collect();
            assert_eq!(values.len(), 1000, "{name}");
        }
    }

    #[test]
    fn debug_output_redacts_secrets() {
        let token = session_token().unwrap();
        let shown = format!("{token:?}");
        assert!(!shown.contains(&token.token), "{shown}");
        assert!(!shown.contains(&format!("{:?}", token.sha256)), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");

        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        let identities = Identities::new(
            store,
            "rootkey".to_owned(),
            "topsecretvalue".to_owned(),
            "123456789012".to_owned(),
        );
        let shown = format!("{identities:?}");
        assert!(!shown.contains("topsecretvalue"), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");

        let session = NewSession {
            access_key_id: "ASIAEXAMPLE".to_owned(),
            secret_key: "sk-visible".to_owned(),
            token_sha256: token.sha256,
            expires: UNIX_EPOCH,
            owner: SessionOwner::User {
                name: "alice".to_owned(),
            },
            session_policy: None,
        };
        let shown = format!("{session:?}");
        assert!(!shown.contains("sk-visible"), "{shown}");
        assert!(!shown.contains(&token.token), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");
    }
}
