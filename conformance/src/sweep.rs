use std::time::{Duration, SystemTime};

fn prefixed_hex(name: &str, prefix: &str, len: usize) -> bool {
    name.strip_prefix(prefix).is_some_and(|rest| {
        rest.len() == len && rest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// `mucket-` + 20 lowercase hex digits (the shape of `random_bucket_name`), optionally followed
/// by `-` and one digit 1–9 (a `random_bucket_name` shared as a prefix by a few buckets, as in
/// `list_buckets_prefix_and_pagination`).
pub fn is_test_bucket(name: &str) -> bool {
    let base = match name.rsplit_once('-') {
        Some((base, tail)) if tail.len() == 1 && matches!(tail.as_bytes()[0], b'1'..=b'9') => base,
        _ => name,
    };
    prefixed_hex(base, "mucket-", 20)
}

/// `mucket-u-` + 12 lowercase hex digits: the shape of `random_user_name`.
pub fn is_test_user(name: &str) -> bool {
    prefixed_hex(name, "mucket-u-", 12)
}

/// `mucket-r-` + 12 lowercase hex digits: the shape of `random_role_name`.
pub fn is_test_role(name: &str) -> bool {
    prefixed_hex(name, "mucket-r-", 12)
}

/// Whether a resource created at `created` is at least `min_age` old at `now`; a creation time
/// in the future is never old enough.
pub fn old_enough(created: SystemTime, now: SystemTime, min_age: Duration) -> bool {
    now.duration_since(created).is_ok_and(|age| age >= min_age)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX20: &str = "0123456789abcdef0123";
    const HEX12: &str = "0123456789ab";

    #[test]
    fn name_shapes() {
        assert!(is_test_bucket(&format!("mucket-{HEX20}")));
        assert!(!is_test_bucket(&format!("mucket-{}", &HEX20[..19])));
        assert!(!is_test_bucket(&format!("mucket-{HEX20}0")));
        assert!(!is_test_bucket("mucket-0123456789Abcdef0123"));
        assert!(!is_test_bucket("mucket-prod"));
        assert!(!is_test_bucket(&format!("my-mucket-{HEX20}")));
        assert!(!is_test_bucket(&format!("mucket-u-{HEX12}")));
        for n in 1..=9 {
            assert!(is_test_bucket(&format!("mucket-{HEX20}-{n}")), "{n}");
        }
        assert!(!is_test_bucket(&format!("mucket-{HEX20}-0")));
        assert!(!is_test_bucket(&format!("mucket-{HEX20}-10")));
        assert!(!is_test_bucket(&format!("mucket-{HEX20}-a")));
        assert!(!is_test_bucket(&format!("mucket-{HEX20}-")));
        assert!(!is_test_bucket(&format!("mucket-{HEX20}-1-1")));
        assert!(!is_test_bucket(&format!("mucket-{}-1", &HEX20[..19])));
        assert!(!is_test_bucket(&format!("mucket-{HEX20}0-1")));
        assert!(!is_test_bucket("mucket-prod-1"));
        assert!(!is_test_bucket(&format!("my-mucket-{HEX20}-1")));

        for (check, prefix, other) in [
            (is_test_user as fn(&str) -> bool, "mucket-u-", "mucket-r-"),
            (is_test_role, "mucket-r-", "mucket-u-"),
        ] {
            assert!(check(&format!("{prefix}{HEX12}")), "{prefix}");
            assert!(!check(&format!("{prefix}{}", &HEX12[..11])), "{prefix}");
            assert!(!check(&format!("{prefix}{HEX12}0")), "{prefix}");
            assert!(!check(&format!("{prefix}0123456789aB")), "{prefix}");
            assert!(!check("mucket-prod"), "{prefix}");
            assert!(!check(&format!("my-{prefix}{HEX12}")), "{prefix}");
            assert!(!check(&format!("{other}{HEX12}")), "{prefix}");
            assert!(!check(&format!("mucket-{HEX20}")), "{prefix}");
        }
    }

    #[test]
    fn age_gate() {
        let now = SystemTime::now();
        let hour = Duration::from_secs(3600);
        let minutes = |m: u64| Duration::from_secs(m * 60);
        assert!(!old_enough(now - minutes(59), now, hour));
        assert!(old_enough(now - minutes(61), now, hour));
        assert!(!old_enough(now + minutes(5), now, hour));
    }
}
