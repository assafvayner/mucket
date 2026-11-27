pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    matches(pattern, text, |p, t| p == t)
}

pub fn wildcard_match_ignore_ascii_case(pattern: &str, text: &str) -> bool {
    matches(pattern, text, |p, t| p.eq_ignore_ascii_case(&t))
}

fn matches(pattern: &str, text: &str, eq: impl Fn(char, char) -> bool) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let mut backtrack: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && p[pi] == '*' {
            backtrack = Some((pi + 1, ti));
            pi += 1;
        } else if pi < p.len() && (p[pi] == '?' || eq(p[pi], t[ti])) {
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
    p[pi..].iter().all(|&c| c == '*')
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
        ] {
            assert!(wildcard_match(p, t), "{p} vs {t}");
        }
        for (p, t) in [
            ("a?c", "ac"),
            ("a*c", "abd"),
            ("abc", "ABC"),
            ("", "a"),
            ("arn:aws:s3:::b/*", "arn:aws:s3:::b"),
        ] {
            assert!(!wildcard_match(p, t), "{p} vs {t}");
        }
        assert!(wildcard_match_ignore_ascii_case(
            "S3:getobject",
            "s3:GetObject"
        ));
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
