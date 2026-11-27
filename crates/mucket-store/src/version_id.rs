use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit as _, Mac as _};
use rand::RngCore as _;
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use sha2::Sha256;

pub const NULL_VERSION_ID: &str = "null";

pub(crate) const KEY_LEN: usize = 32;
const ID_LEN: usize = 32;
const RANDOM_LEN: usize = 16;

/// The per-data-dir secret that masks the `seq` inside a version id. Never logged: `Debug`
/// prints no key material.
#[derive(Clone)]
pub(crate) struct VersionIdKey([u8; KEY_LEN]);

impl fmt::Debug for VersionIdKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("VersionIdKey(..)")
    }
}

impl VersionIdKey {
    pub(crate) fn generate() -> std::io::Result<Self> {
        let mut key = [0u8; KEY_LEN];
        OsRng
            .try_fill_bytes(&mut key)
            .map_err(std::io::Error::other)?;
        Ok(Self(key))
    }

    pub(crate) fn from_bytes(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self)
    }

    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    fn mask(&self, random: &[u8; RANDOM_LEN]) -> [u8; 8] {
        let mut mac = Hmac::<Sha256>::new_from_slice(&self.0).expect("HMAC takes any key length");
        mac.update(random);
        let tag = mac.finalize().into_bytes();
        let mut mask = [0u8; 8];
        mask.copy_from_slice(&tag[..8]);
        mask
    }

    pub(crate) fn new_version_id(&self, seq: i64) -> String {
        let mut random = [0u8; RANDOM_LEN];
        rand::rng().fill_bytes(&mut random);
        self.encode(random, seq)
    }

    fn encode(&self, random: [u8; RANDOM_LEN], seq: i64) -> String {
        let mut raw = [0u8; RANDOM_LEN + 8];
        raw[..RANDOM_LEN].copy_from_slice(&random);
        let mask = self.mask(&random);
        for (i, b) in seq.to_be_bytes().into_iter().enumerate() {
            raw[RANDOM_LEN + i] = b ^ mask[i];
        }
        URL_SAFE_NO_PAD.encode(raw).replace('-', ".")
    }

    pub(crate) fn version_seq(&self, id: &str) -> Option<i64> {
        if id.len() != ID_LEN
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_')
        {
            return None;
        }
        let raw: [u8; RANDOM_LEN + 8] = URL_SAFE_NO_PAD
            .decode(id.replace('.', "-"))
            .ok()?
            .try_into()
            .ok()?;
        let random: [u8; RANDOM_LEN] = raw[..RANDOM_LEN].try_into().ok()?;
        let mask = self.mask(&random);
        let mut seq = [0u8; 8];
        for (i, b) in seq.iter_mut().enumerate() {
            *b = raw[RANDOM_LEN + i] ^ mask[i];
        }
        Some(i64::from_be_bytes(seq))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn in_alphabet(id: &str) -> bool {
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_')
    }

    fn key() -> VersionIdKey {
        VersionIdKey::generate().unwrap()
    }

    #[test]
    fn round_trips() {
        let key = key();
        for seq in [1, 2, 255, 1 << 40, i64::MAX] {
            let id = key.new_version_id(seq);
            assert_eq!(id.len(), 32, "{id}");
            assert!(in_alphabet(&id), "{id}");
            assert_eq!(key.version_seq(&id), Some(seq), "{id}");
        }
    }

    #[test]
    fn ids_are_distinct_and_never_null() {
        let key = key();
        let ids: HashSet<String> = (0..1000).map(|_| key.new_version_id(7)).collect();
        assert_eq!(ids.len(), 1000);
        assert!(!ids.contains(NULL_VERSION_ID));
    }

    #[test]
    fn rejects_malformed() {
        let key = key();
        let valid = key.new_version_id(42);
        let malformed = vec![
            NULL_VERSION_ID.to_owned(),
            String::new(),
            "abc".to_owned(),
            valid[..31].to_owned(),
            format!("{valid}A"),
            format!("{}-", &valid[..31]),
            format!("{}/", &valid[..31]),
        ];
        for id in malformed {
            assert_eq!(key.version_seq(&id), None, "{id:?}");
        }
    }

    #[test]
    fn every_masked_value_decodes() {
        let key = key();
        let random = [9; RANDOM_LEN];
        let mut values = vec![0, -1, i64::MIN, 1, i64::MAX];
        values.extend((0..64).map(|bit| 1i64 << bit));
        values.extend((0..256).map(|_| rand::rng().next_u64() as i64));
        for seq in values {
            let id = key.encode(random, seq);
            assert_eq!(key.version_seq(&id), Some(seq), "{id}");
        }
    }

    #[test]
    fn ids_do_not_decode_under_another_key() {
        let (a, b) = (key(), key());
        for seq in 1..=1000 {
            let id = a.new_version_id(seq);
            assert_ne!(b.version_seq(&id), Some(seq), "{id}");
        }
    }

    #[test]
    fn debug_prints_no_key_material() {
        let key = VersionIdKey::from_bytes(&[0xab; KEY_LEN]).unwrap();
        assert_eq!(format!("{key:?}"), "VersionIdKey(..)");
    }
}
