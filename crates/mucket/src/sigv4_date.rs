//! The SigV4 signing time from the `Date` header. s3s 0.17 reads it from `x-amz-date` only; S3
//! takes it from `Date` when there is no `x-amz-date` ("If both headers are present, `x-amz-date`
//! takes precedence").

use http::header::{AUTHORIZATION, DATE};
use http::{HeaderMap, HeaderName, HeaderValue, Uri};
use s3s::dto::{Timestamp, TimestampFormat};
use time::OffsetDateTime;

/// On s3s's unsigned-header allowlist, so that `supply_amz_date` can add it unsigned.
pub(crate) const X_AMZ_DATE: &str = "x-amz-date";
/// Never signed by a client, so s3s refuses a request carrying it as having an unsigned `x-amz-*`
/// header: added when the client's own `x-amz-date` is not provably signed, which s3s refused
/// before `x-amz-date` joined the allowlist. A client-sent one is removed first, so signing it
/// cannot get an unsigned `x-amz-date` through.
const UNSIGNED_AMZ_DATE: HeaderName = HeaderName::from_static("x-amz-mucket-unsigned-date");

/// Readies a request's headers for s3s's SigV4 check. A header-signed request without
/// `x-amz-date` whose `Date` is signed (and whose `SignedHeaders` does not name `x-amz-date`) gets
/// an `x-amz-date` holding the `Date` time; it is not in `SignedHeaders`, so the canonical request
/// still holds `Date` as sent while the string to sign uses its time. A client's `x-amz-date` that
/// its signature does not provably cover stays refused.
pub(crate) fn supply_amz_date(headers: &mut HeaderMap, uri: &Uri) {
    headers.remove(&UNSIGNED_AMZ_DATE);
    let presigned = query_value(uri, "X-Amz-Signature").is_some();
    if headers.contains_key(X_AMZ_DATE) {
        let signed = if presigned {
            query_value(uri, "X-Amz-SignedHeaders")
                .is_some_and(|names| names.split(';').any(is_x_amz_date))
        } else {
            header_signed_names(headers).is_some_and(|names| names.iter().any(|n| is_x_amz_date(n)))
        };
        if !signed {
            headers.insert(UNSIGNED_AMZ_DATE, HeaderValue::from_static("1"));
        }
        return;
    }
    if presigned {
        return;
    }
    let Some(names) = header_signed_names(headers) else {
        return;
    };
    let date_is_the_signing_time = names.iter().any(|n| n.eq_ignore_ascii_case(DATE.as_str()))
        && !names.iter().any(|n| is_x_amz_date(n));
    if !date_is_the_signing_time {
        return;
    }
    let mut dates = headers.get_all(DATE).iter();
    let (Some(date), None) = (dates.next(), dates.next()) else {
        return;
    };
    if let Some(amz_date) = date.to_str().ok().and_then(amz_date) {
        headers.insert(X_AMZ_DATE, amz_date);
    }
}

/// The `SignedHeaders` of a single `AWS4-HMAC-SHA256` `Authorization` header; the algorithm may be
/// followed by any ASCII whitespace, as s3s accepts.
fn header_signed_names(headers: &HeaderMap) -> Option<Vec<&str>> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return None;
    };
    let rest = value.to_str().ok()?.strip_prefix("AWS4-HMAC-SHA256")?;
    if !rest.starts_with(|c: char| c.is_ascii_whitespace()) {
        return None;
    }
    rest.split(',')
        .find_map(|part| part.trim().strip_prefix("SignedHeaders="))
        .map(|names| names.split(';').collect())
}

fn is_x_amz_date(name: &str) -> bool {
    name.eq_ignore_ascii_case(X_AMZ_DATE)
}

fn query_value(uri: &Uri, name: &str) -> Option<String> {
    let pairs: Vec<(String, String)> = serde_urlencoded::from_str(uri.query()?).ok()?;
    pairs.into_iter().find(|(n, _)| n == name).map(|(_, v)| v)
}

/// An RFC 1123 date (`GMT`, or the `-0000` / `+0000` that Python's `formatdate` writes) in ISO 8601
/// basic format.
fn amz_date(date: &str) -> Option<HeaderValue> {
    let gmt = date
        .strip_suffix(" -0000")
        .or_else(|| date.strip_suffix(" +0000"))
        .map(|rest| format!("{rest} GMT"));
    let ts = Timestamp::parse(TimestampFormat::HttpDate, gmt.as_deref().unwrap_or(date)).ok()?;
    let t = OffsetDateTime::from(ts);
    let basic = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        t.year(),
        u8::from(t.month()),
        t.day(),
        t.hour(),
        t.minute(),
        t.second()
    );
    HeaderValue::try_from(basic).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    const AUTH: &str = "AWS4-HMAC-SHA256 Credential=k/20261203/us-east-1/s3/aws4_request, \
                        SignedHeaders=date;host;x-amz-content-sha256, Signature=00";

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(*name, HeaderValue::from_static(value));
        }
        headers
    }

    fn uri(s: &str) -> Uri {
        s.parse().unwrap()
    }

    #[test]
    fn date_supplies_the_signing_time() {
        for date in [
            "Thu, 03 Dec 2026 12:34:56 GMT",
            "Thu, 03 Dec 2026 12:34:56 -0000",
            "Thu, 03 Dec 2026 12:34:56 +0000",
        ] {
            let mut hs = headers(&[("authorization", AUTH)]);
            hs.insert(DATE, HeaderValue::from_str(date).unwrap());
            supply_amz_date(&mut hs, &uri("/b/k"));
            assert_eq!(hs.get(X_AMZ_DATE).unwrap(), "20261203T123456Z", "{date}");
            assert_eq!(hs.get(DATE).unwrap(), date);
            assert!(!hs.contains_key(&UNSIGNED_AMZ_DATE));
        }
    }

    #[test]
    fn date_is_used_only_when_signed_and_well_formed() {
        let unsigned_date = "AWS4-HMAC-SHA256 Credential=k/20261203/us-east-1/s3/aws4_request, \
                             SignedHeaders=host;x-amz-content-sha256, Signature=00";
        let cases = [
            headers(&[
                ("authorization", unsigned_date),
                ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
            ]),
            headers(&[
                ("authorization", AUTH),
                ("date", "Thu, 03 Dec 2026 12:34:56 +0100"),
            ]),
            headers(&[("authorization", AUTH), ("date", "yesterday")]),
            headers(&[
                ("authorization", AUTH),
                ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
                ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
            ]),
            headers(&[("date", "Thu, 03 Dec 2026 12:34:56 GMT")]),
            headers(&[
                ("authorization", "AWS k:sig"),
                ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
            ]),
        ];
        for mut hs in cases {
            let before = hs.clone();
            supply_amz_date(&mut hs, &uri("/b/k"));
            assert_eq!(hs, before);
        }
    }

    #[test]
    fn presigned_requests_are_left_alone() {
        let mut hs = headers(&[
            ("authorization", AUTH),
            ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
        ]);
        let before = hs.clone();
        supply_amz_date(
            &mut hs,
            &uri("/b/k?X-Amz-SignedHeaders=host&X-Amz-Signature=00"),
        );
        assert_eq!(hs, before);
    }

    #[test]
    fn x_amz_date_wins_and_must_be_signed() {
        let signed = "AWS4-HMAC-SHA256 Credential=k/20261203/us-east-1/s3/aws4_request, \
                      SignedHeaders=date;host;X-Amz-Date, Signature=00";
        let mut hs = headers(&[
            ("authorization", signed),
            ("date", "Thu, 03 Dec 2026 10:00:00 GMT"),
            ("x-amz-date", "20261203T123456Z"),
        ]);
        let before = hs.clone();
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert_eq!(hs, before);

        let mut hs = headers(&[("authorization", AUTH), ("x-amz-date", "20261203T123456Z")]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert!(hs.contains_key(&UNSIGNED_AMZ_DATE));

        let mut hs = headers(&[("x-amz-date", "20261203T123456Z")]);
        supply_amz_date(
            &mut hs,
            &uri("/b/k?X-Amz-SignedHeaders=host&X-Amz-Signature=00"),
        );
        assert!(hs.contains_key(&UNSIGNED_AMZ_DATE));

        let mut hs = headers(&[("x-amz-date", "20261203T123456Z")]);
        supply_amz_date(
            &mut hs,
            &uri("/b/k?X-Amz-SignedHeaders=host%3Bx-amz-date&X-Amz-Signature=00"),
        );
        assert!(!hs.contains_key(&UNSIGNED_AMZ_DATE));

        let mut hs = headers(&[("x-amz-date", "20261203T123456Z")]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert!(hs.contains_key(&UNSIGNED_AMZ_DATE));
    }

    #[test]
    fn a_client_sent_guard_header_is_removed() {
        let spoofing = "AWS4-HMAC-SHA256 Credential=k/20261203/us-east-1/s3/aws4_request, \
                        SignedHeaders=host;x-amz-mucket-unsigned-date, Signature=00";
        let mut hs = headers(&[
            ("authorization", spoofing),
            ("x-amz-mucket-unsigned-date", "1"),
        ]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert!(!hs.contains_key(&UNSIGNED_AMZ_DATE));

        let mut hs = headers(&[
            ("authorization", spoofing),
            ("x-amz-mucket-unsigned-date", "1"),
            ("x-amz-date", "20261203T123456Z"),
        ]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert_eq!(hs.get_all(&UNSIGNED_AMZ_DATE).iter().count(), 1);
    }

    #[test]
    fn whitespace_after_the_algorithm_is_any_ascii_whitespace() {
        let tab = "AWS4-HMAC-SHA256\tCredential=k/20261203/us-east-1/s3/aws4_request, \
                   SignedHeaders=date;host;x-amz-content-sha256, Signature=00";
        let mut hs = headers(&[("authorization", tab), ("x-amz-date", "20261203T123456Z")]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert!(hs.contains_key(&UNSIGNED_AMZ_DATE));

        let mut hs = headers(&[
            ("authorization", tab),
            ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
        ]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert_eq!(hs.get(X_AMZ_DATE).unwrap(), "20261203T123456Z");

        let glued = "AWS4-HMAC-SHA256Credential=k/20261203/us-east-1/s3/aws4_request, \
                     SignedHeaders=date;host;x-amz-date, Signature=00";
        let mut hs = headers(&[("authorization", glued), ("x-amz-date", "20261203T123456Z")]);
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert!(hs.contains_key(&UNSIGNED_AMZ_DATE));
    }

    #[test]
    fn a_signed_but_missing_x_amz_date_is_not_supplied() {
        let names_it = "AWS4-HMAC-SHA256 Credential=k/20261203/us-east-1/s3/aws4_request, \
                        SignedHeaders=date;host;x-amz-date, Signature=00";
        let mut hs = headers(&[
            ("authorization", names_it),
            ("date", "Thu, 03 Dec 2026 12:34:56 GMT"),
        ]);
        let before = hs.clone();
        supply_amz_date(&mut hs, &uri("/b/k"));
        assert_eq!(hs, before);
    }
}
