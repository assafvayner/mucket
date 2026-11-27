pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    if pattern.is_ascii() && text.is_ascii() {
        matches(pattern.as_bytes(), text.as_bytes(), b'*', b'?', |p, t| {
            p == t
        })
    } else {
        let (p, t) = (chars(pattern), chars(text));
        matches(&p, &t, '*', '?', |p, t| p == t)
    }
}

pub fn wildcard_match_ignore_ascii_case(pattern: &str, text: &str) -> bool {
    if pattern.is_ascii() && text.is_ascii() {
        matches(pattern.as_bytes(), text.as_bytes(), b'*', b'?', |p, t| {
            p.eq_ignore_ascii_case(&t)
        })
    } else {
        let (p, t) = (chars(pattern), chars(text));
        matches(&p, &t, '*', '?', |p, t| p.eq_ignore_ascii_case(&t))
    }
}

fn chars(s: &str) -> Vec<char> {
    s.chars().collect()
}

fn matches<T: Copy + PartialEq>(
    p: &[T],
    t: &[T],
    star: T,
    one: T,
    eq: impl Fn(T, T) -> bool,
) -> bool {
    let (mut pi, mut ti) = (0, 0);
    let mut backtrack: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && p[pi] == star {
            backtrack = Some((pi + 1, ti));
            pi += 1;
        } else if pi < p.len() && (p[pi] == one || eq(p[pi], t[ti])) {
            pi += 1;
            ti += 1;
        } else if let Some((star_next, star_text)) = backtrack {
            backtrack = Some((star_next, star_text + 1));
            pi = star_next;
            ti = star_text + 1;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&c| c == star)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn wildcards() {
        for (p, t) in [
            ("*", ""),
            ("*", "a/b"),
            ("a*c", "abc"),
            ("a*c", "ac"),
            ("a?c", "abc"),
            ("s3:Get*", "s3:GetObject"),
            ("arn:aws:s3:::b/*", "arn:aws:s3:::b/x/y"),
            ("*a*b*", "xxaxxbxx"),
            ("caf?/*", "café/x"),
            ("é*", "éa"),
        ] {
            assert!(wildcard_match(p, t), "{p} vs {t}");
        }
        for (p, t) in [
            ("a?c", "ac"),
            ("a*c", "abd"),
            ("abc", "ABC"),
            ("", "a"),
            ("arn:aws:s3:::b/*", "arn:aws:s3:::b"),
            ("caf??", "café"),
            ("É", "é"),
        ] {
            assert!(!wildcard_match(p, t), "{p} vs {t}");
        }
        assert!(wildcard_match_ignore_ascii_case(
            "S3:getobject",
            "s3:GetObject"
        ));
        assert!(wildcard_match_ignore_ascii_case("CAF?", "café"));
        assert!(!wildcard_match_ignore_ascii_case("É", "é"));
    }

    #[test]
    fn pathological_pattern_is_fast() {
        let pattern = "a*".repeat(30) + "b";
        let text = "a".repeat(3_000);
        let start = Instant::now();
        assert!(!wildcard_match(&pattern, &text));
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}
