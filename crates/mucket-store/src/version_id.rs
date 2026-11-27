use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore as _;

pub const NULL_VERSION_ID: &str = "null";

const ID_LEN: usize = 32;
const RANDOM_LEN: usize = 16;

pub(crate) fn new_version_id(seq: i64) -> String {
    let mut random = [0u8; RANDOM_LEN];
    rand::rng().fill_bytes(&mut random);
    encode(random, seq)
}

fn encode(random: [u8; RANDOM_LEN], seq: i64) -> String {
    let mut raw = [0u8; RANDOM_LEN + 8];
    raw[..RANDOM_LEN].copy_from_slice(&random);
    for (i, b) in seq.to_be_bytes().into_iter().enumerate() {
        raw[RANDOM_LEN + i] = b ^ random[i];
    }
    URL_SAFE_NO_PAD.encode(raw).replace('-', ".")
}

pub(crate) fn version_seq(id: &str) -> Option<i64> {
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
    let mut seq = [0u8; 8];
    for (i, b) in seq.iter_mut().enumerate() {
        *b = raw[RANDOM_LEN + i] ^ raw[i];
    }
    let seq = i64::from_be_bytes(seq);
    (seq >= 1).then_some(seq)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn in_alphabet(id: &str) -> bool {
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_')
    }

    #[test]
    fn round_trips() {
        for seq in [1, 2, 255, 1 << 40, i64::MAX] {
            let id = new_version_id(seq);
            assert_eq!(id.len(), 32, "{id}");
            assert!(in_alphabet(&id), "{id}");
            assert_eq!(version_seq(&id), Some(seq), "{id}");
        }
    }

    #[test]
    fn ids_are_distinct_and_never_null() {
        let ids: HashSet<String> = (0..1000).map(|_| new_version_id(7)).collect();
        assert_eq!(ids.len(), 1000);
        assert!(!ids.contains(NULL_VERSION_ID));
    }

    #[test]
    fn rejects_malformed() {
        let valid = new_version_id(42);
        let malformed = vec![
            NULL_VERSION_ID.to_owned(),
            String::new(),
            "abc".to_owned(),
            valid[..31].to_owned(),
            format!("{valid}A"),
            format!("{}-", &valid[..31]),
            format!("{}/", &valid[..31]),
            encode([9; 16], 0),
            encode([9; 16], -1),
            encode([9; 16], i64::MIN),
        ];
        for id in malformed {
            assert_eq!(version_seq(&id), None, "{id:?}");
        }
    }
}
