// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: 2023-2026 The s3s Authors

//! timestamp

use std::io;
use std::num::ParseIntError;
use std::time::SystemTime;

use jiff::fmt::rfc2822;
use time::format_description::FormatItem;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(time::OffsetDateTime);

impl serde::Serialize for Timestamp {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::Error;
        let mut buf = Vec::new();
        self.format(TimestampFormat::DateTime, &mut buf).map_err(S::Error::custom)?;
        let s = std::str::from_utf8(&buf).map_err(S::Error::custom)?;
        serializer.serialize_str(s)
    }
}

impl<'de> serde::Deserialize<'de> for Timestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error;
        let s = String::deserialize(deserializer)?;
        Self::parse(TimestampFormat::DateTime, &s).map_err(D::Error::custom)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampFormat {
    DateTime,
    HttpDate,
    EpochSeconds,
}

impl From<time::OffsetDateTime> for Timestamp {
    fn from(value: time::OffsetDateTime) -> Self {
        Self(value)
    }
}

impl From<Timestamp> for time::OffsetDateTime {
    fn from(value: Timestamp) -> Self {
        value.0
    }
}

impl From<SystemTime> for Timestamp {
    fn from(value: SystemTime) -> Self {
        Self(time::OffsetDateTime::from(value))
    }
}

impl Default for Timestamp {
    fn default() -> Self {
        Self(time::OffsetDateTime::UNIX_EPOCH)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ParseTimestampError {
    #[error("time: {0}")]
    Time(#[from] time::error::Parse),
    #[error("int: {0}")]
    Int(#[from] ParseIntError),
    #[error("time overflow")]
    Overflow,
    #[error("component range: {0}")]
    ComponentRange(#[from] time::error::ComponentRange),
    #[error("invalid timestamp format")]
    InvalidFormat,
    #[error("timestamp is out of range")]
    OutOfRange,
}

#[derive(Debug, thiserror::Error)]
pub enum FormatTimestampError {
    #[error("time: {0}")]
    Time(#[from] time::error::Format),
    #[error("io: {0}")]
    Io(#[from] io::Error),
}

/// See <https://github.com/time-rs/time/issues/498>
const RFC1123: &[FormatItem<'_>] =
    format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");

/// The abbreviated weekday names of the HTTP date forms.
const WEEKDAYS: [&str; 7] = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

/// The full weekday names of the RFC 850 form.
const FULL_WEEKDAYS: [&str; 7] = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];

/// See <https://github.com/minio/minio-java/issues/1419>
const RFC3339: &[FormatItem<'_>] = format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");

impl Timestamp {
    /// Parses `Timestamp` from string
    ///
    /// # Errors
    /// Returns an error if the string is invalid
    pub fn parse(format: TimestampFormat, s: &str) -> Result<Self, ParseTimestampError> {
        let ans = match format {
            TimestampFormat::DateTime => time::OffsetDateTime::parse(s, &Rfc3339)?,
            TimestampFormat::HttpDate => time::PrimitiveDateTime::parse(s, RFC1123)?.assume_utc(),
            TimestampFormat::EpochSeconds => match s.split_once('.') {
                Some((secs, frac)) => {
                    let secs: i64 = secs.parse()?;
                    let val: u32 = frac.parse::<u32>()?;
                    let mul: u32 = match frac.len() {
                        1 => 100_000_000,
                        2 => 10_000_000,
                        3 => 1_000_000,
                        4 => 100_000,
                        5 => 10000,
                        6 => 1000,
                        7 => 100,
                        8 => 10,
                        9 => 1,
                        _ => return Err(ParseTimestampError::Overflow),
                    };
                    let nanos_part = i128::from(val * mul);
                    // In Smithy epoch-seconds format, the fractional part is always positive.
                    // For example, "-1.5" means -1 seconds + 0.5 fractional = -0.5 seconds total.
                    let nanos = i128::from(secs) * 1_000_000_000 + nanos_part;
                    time::OffsetDateTime::from_unix_timestamp_nanos(nanos)?
                }
                None => {
                    let secs: i64 = s.parse()?;
                    time::OffsetDateTime::from_unix_timestamp(secs)?
                }
            },
        };
        Ok(Self(ans))
    }

    /// Parses the HTTP `Date` header that times an AWS Signature Version 4 request
    /// without `x-amz-date`, as leniently as S3 does.
    ///
    /// Unlike [`TimestampFormat::HttpDate`], which reads IMF-fixdate only, this
    /// accepts the RFC 1123 / RFC 2822 form (case-insensitive names, a one- or
    /// two-digit day, a four-digit year, a numeric offset or a zone name such as
    /// `GMT`, `UTC` or `EST`, applied to the instant), the RFC 850 form
    /// (`Thursday, 03-Dec-26 02:17:37 GMT`) and the asctime form
    /// (`Thu Dec  3 02:17:58 2026`, read as UTC). The weekday is required and
    /// checked for spelling, not against the date.
    ///
    /// `now` is the current time. It only resolves the two-digit year of the RFC
    /// 850 form, by the rule of RFC 9110 §5.6.7: the latest year with those digits
    /// that is at most 50 years after `now`. The function reads no clock.
    ///
    /// # Errors
    ///
    /// Returns [`ParseTimestampError::InvalidFormat`] when the input is in none of
    /// the three forms and [`ParseTimestampError::OutOfRange`] when a field is
    /// outside its range.
    pub fn parse_sigv4_date(s: &str, now: &Timestamp) -> Result<Self, ParseTimestampError> {
        let now = jiff::Timestamp::from_second(now.0.unix_timestamp()).map_err(|_| ParseTimestampError::OutOfRange)?;
        let instant = sigv4_date(s, now)?;
        let instant =
            time::OffsetDateTime::from_unix_timestamp(instant.as_second()).map_err(|_| ParseTimestampError::OutOfRange)?;
        Ok(Self(instant))
    }

    /// Formats `Timestamp` into a writer
    ///
    /// # Errors
    /// Returns an error if the formatting fails
    pub fn format(&self, format: TimestampFormat, w: &mut impl io::Write) -> Result<(), FormatTimestampError> {
        match format {
            TimestampFormat::DateTime => {
                self.0.format_into(w, RFC3339)?;
            }
            TimestampFormat::HttpDate => {
                self.0.format_into(w, RFC1123)?;
            }
            TimestampFormat::EpochSeconds => {
                let val = self.0.unix_timestamp_nanos();

                #[allow(clippy::cast_precision_loss)] // FIXME: accurate conversion?
                {
                    let secs = (val / 1_000_000_000) as f64;
                    let nanos = (val % 1_000_000_000) as f64 / 1_000_000_000.0;
                    let ts = secs + nanos;
                    write!(w, "{ts}")?;
                }
            }
        }
        Ok(())
    }
}

/// Parses the `Date` header that times a `SigV4` request without `x-amz-date`; see
/// [`Timestamp::parse_sigv4_date`].
///
/// The RFC 1123 / RFC 2822 form goes to the RFC 2822 parser of the date library,
/// except that the weekday is required and the year has four digits, as S3 refuses
/// both. The library reads neither the RFC 850 nor the asctime form: their fields
/// are handed to it in RFC 2822 order. An RFC 850 two-digit year is resolved by RFC
/// 9110 §5.6.7 relative to `now`.
fn sigv4_date(s: &str, now: jiff::Timestamp) -> Result<jiff::Timestamp, ParseTimestampError> {
    let Some((weekday, rest)) = s.split_once(',') else {
        return asctime(s);
    };
    let weekday = weekday.trim_ascii();
    if is_weekday_name(weekday) {
        let year = rest
            .split_ascii_whitespace()
            .nth(2)
            .ok_or(ParseTimestampError::InvalidFormat)?;
        if !is_digits(year, 4) {
            return Err(ParseTimestampError::InvalidFormat);
        }
        parse_rfc2822(s)
    } else if is_full_weekday_name(weekday) {
        rfc850(rest, now)
    } else {
        Err(ParseTimestampError::InvalidFormat)
    }
}

/// Reads `DD-Mmm-YY HH:MM:SS zone`, the part of an RFC 850 date after the weekday.
fn rfc850(rest: &str, now: jiff::Timestamp) -> Result<jiff::Timestamp, ParseTimestampError> {
    let (date, time_and_zone) = rest
        .trim_ascii_start()
        .split_once(|c: char| c.is_ascii_whitespace())
        .ok_or(ParseTimestampError::InvalidFormat)?;
    let mut parts = date.split('-');
    let (Some(day), Some(month), Some(year), None) = (parts.next(), parts.next(), parts.next(), parts.next()) else {
        return Err(ParseTimestampError::InvalidFormat);
    };
    if !is_digits(year, 2) {
        return Err(ParseTimestampError::InvalidFormat);
    }
    let year: i16 = year.parse().map_err(|_| ParseTimestampError::InvalidFormat)?;
    let year = rfc850_year(year, jiff::tz::TimeZone::UTC.to_datetime(now).year());
    parse_rfc2822(&format!("{day} {month} {year:04} {time_and_zone}"))
}

/// Resolves a two-digit year by RFC 9110 §5.6.7: the year with these last two digits
/// that is at most 50 years after `now_year` and the latest such year.
fn rfc850_year(two_digits: i16, now_year: i16) -> i16 {
    let year = now_year - now_year.rem_euclid(100) + two_digits;
    if year > now_year + 50 {
        year - 100
    } else if year + 100 <= now_year + 50 {
        year + 100
    } else {
        year
    }
}

/// Reads `Www Mmm D HH:MM:SS YYYY`, an asctime date, as UTC.
fn asctime(s: &str) -> Result<jiff::Timestamp, ParseTimestampError> {
    let mut fields = s.split_ascii_whitespace();
    let (Some(weekday), Some(month), Some(day), Some(time), Some(year), None) =
        (fields.next(), fields.next(), fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(ParseTimestampError::InvalidFormat);
    };
    if !is_weekday_name(weekday) || !is_digits(year, 4) {
        return Err(ParseTimestampError::InvalidFormat);
    }
    parse_rfc2822(&format!("{day} {month} {year} {time} GMT"))
}

/// Parses with the RFC 2822 parser of the date library, without checking the
/// weekday against the date.
fn parse_rfc2822(s: &str) -> Result<jiff::Timestamp, ParseTimestampError> {
    rfc2822::DateTimeParser::new()
        .relaxed_weekday(true)
        .parse_timestamp(s)
        .map_err(|err| {
            if err.is_range() {
                ParseTimestampError::OutOfRange
            } else {
                ParseTimestampError::InvalidFormat
            }
        })
}

fn is_weekday_name(s: &str) -> bool {
    WEEKDAYS.iter().any(|name| name.eq_ignore_ascii_case(s))
}

fn is_full_weekday_name(s: &str) -> bool {
    FULL_WEEKDAYS.iter().any(|name| name.eq_ignore_ascii_case(s))
}

fn is_digits(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_unix_epoch() {
        let ts = Timestamp::default();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt, time::OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn text_repr() {
        let cases = [
            (TimestampFormat::DateTime, "1985-04-12T23:20:50.520Z"),
            (TimestampFormat::HttpDate, "Tue, 29 Apr 2014 18:30:38 GMT"),
            (TimestampFormat::HttpDate, "Wed, 21 Oct 2015 07:28:00 GMT"),
            // (TimestampFormat::HttpDate, "Sun, 02 Jan 2000 20:34:56.000 GMT"), // FIXME: optional fractional seconds
            (TimestampFormat::EpochSeconds, "1515531081.1234"),
        ];

        for (fmt, expected) in cases {
            let time = Timestamp::parse(fmt, expected).unwrap();

            let mut buf = Vec::new();
            time.format(fmt, &mut buf).unwrap();
            let text = String::from_utf8(buf).unwrap();

            assert_eq!(expected, text);
        }
    }

    #[test]
    fn parse_epoch_seconds_integer() {
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "0").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt, time::OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn parse_epoch_seconds_negative() {
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "-1").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.unix_timestamp(), -1);
    }

    #[test]
    fn parse_epoch_seconds_fractional_lengths() {
        // 1 digit fractional
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.5").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.unix_timestamp(), 100);
        assert_eq!(dt.nanosecond(), 500_000_000);

        // 3 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.123").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_000_000);

        // 6 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.123456").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_456_000);

        // 9 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.123456789").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_456_789);
    }

    #[test]
    fn parse_epoch_seconds_overflow_fractional() {
        // 10 digits should fail
        let result = Timestamp::parse(TimestampFormat::EpochSeconds, "100.1234567890");
        assert!(result.is_err());
    }

    #[test]
    fn parse_datetime_invalid() {
        let result = Timestamp::parse(TimestampFormat::DateTime, "not-a-date");
        assert!(result.is_err());
    }

    #[test]
    fn parse_http_date_invalid() {
        let result = Timestamp::parse(TimestampFormat::HttpDate, "not-a-date");
        assert!(result.is_err());
    }

    #[test]
    fn http_date_keeps_rejecting_what_only_the_sigv4_date_accepts() {
        for text in [
            "Sun, 06 Nov 1994 08:49:37 UTC",
            "Sun, 06 Nov 1994 08:49:37 -0000",
            "Sun, 06 Nov 1994 08:49:37 +0000",
        ] {
            assert!(Timestamp::parse(TimestampFormat::HttpDate, text).is_err(), "{text:?}");
        }
    }

    /// The time of the S3 probes, 2026-12-03T02:17:37Z.
    fn probe_time() -> Timestamp {
        Timestamp(time::OffsetDateTime::from_unix_timestamp(1_796_264_257).unwrap())
    }

    /// The forms S3 accepted for the `SigV4` `Date` header in probes on 2026-12-03,
    /// with the instant each one stands for.
    #[test]
    fn sigv4_date_accepts_what_s3_accepts() {
        let cases = [
            ("Thu, 03 Dec 2026 02:17:37 GMT", 1_796_264_257),
            ("Thu, 03 Dec 2026 02:17:37 -0000", 1_796_264_257),
            ("Thu, 03 Dec 2026 02:17:37 +0000", 1_796_264_257),
            // The weekday is checked for spelling, not against the date.
            ("Fri, 03 Dec 2026 02:17:37 GMT", 1_796_264_257),
            ("thu, 03 Dec 2026 02:17:37 GMT", 1_796_264_257),
            ("Thu, 03 dec 2026 02:17:37 GMT", 1_796_264_257),
            ("Thu, 3 Dec 2026 02:17:49 GMT", 1_796_264_269),
            ("Thu, 03 Dec 2026 02:17:37 UTC", 1_796_264_257),
            // Zones and offsets move the instant.
            ("Thu, 03 Dec 2026 02:17:37 EST", 1_796_282_257),
            ("Thu, 03 Dec 2026 02:17:37 -0500", 1_796_282_257),
            ("Thu, 03 Dec 2026 02:17:37 +0100", 1_796_260_657),
            ("Thursday, 03-Dec-26 02:17:37 GMT", 1_796_264_257),
            ("Thu Dec  3 02:17:58 2026", 1_796_264_278),
        ];
        for (text, expected) in cases {
            let timestamp = Timestamp::parse_sigv4_date(text, &probe_time()).unwrap_or_else(|error| panic!("{text:?}: {error}"));
            assert_eq!(timestamp.0.unix_timestamp_nanos(), expected * 1_000_000_000, "{text}");
        }
    }

    /// The forms S3 refused with `AccessDenied` in the same probes.
    #[test]
    fn sigv4_date_refuses_what_s3_refuses() {
        let cases = [
            // Misspelled weekday.
            "Thx, 03 Dec 2026 02:17:37 GMT",
            // No weekday.
            "03 Dec 2026 02:17:37 GMT",
            // Two-digit year in the RFC 1123 form.
            "Thu, 03 Dec 26 02:17:49 GMT",
        ];
        for text in cases {
            assert!(
                matches!(Timestamp::parse_sigv4_date(text, &probe_time()), Err(ParseTimestampError::InvalidFormat)),
                "{text:?}"
            );
        }
    }

    #[test]
    fn sigv4_date_refuses_malformed_input() {
        let cases = [
            "",
            "20261203T021737Z",
            "Thu, 03 Dec 126 02:17:49 GMT",
            "Thu, 03 Dek 2026 02:17:37 GMT",
            "Thu, 03 Dec 2026 02-17-37 GMT",
            "Thu, 03 Dec 2026",
            "Thursday, 03-Dec-2026 02:17:37 GMT",
            "Thursday, 03 Dec 26 02:17:37 GMT",
            "Thurs, 03-Dec-26 02:17:37 GMT",
            "Thu Dec  3 02:17:58 26",
            "Thu Dec  3 02:17:58",
            "Thx Dec  3 02:17:58 2026",
            "Thu Dec  3 02:17:58 2026 GMT",
        ];
        for text in cases {
            assert!(Timestamp::parse_sigv4_date(text, &probe_time()).is_err(), "{text:?}");
        }
    }

    #[test]
    fn rfc850_year_follows_the_fifty_year_rule() {
        assert_eq!(rfc850_year(26, 2026), 2026);
        assert_eq!(rfc850_year(76, 2026), 2076);
        assert_eq!(rfc850_year(77, 2026), 1977);
        assert_eq!(rfc850_year(99, 2026), 1999);
        assert_eq!(rfc850_year(0, 2026), 2000);
        assert_eq!(rfc850_year(1, 2099), 2101);
        assert_eq!(rfc850_year(49, 2099), 2149);
        assert_eq!(rfc850_year(50, 2099), 2050);
    }

    #[test]
    fn parse_epoch_seconds_invalid() {
        let result = Timestamp::parse(TimestampFormat::EpochSeconds, "abc");
        assert!(result.is_err());
    }

    #[test]
    fn from_system_time() {
        let st = SystemTime::UNIX_EPOCH;
        let ts = Timestamp::from(st);
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt, time::OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn from_offset_datetime() {
        let odt = time::OffsetDateTime::UNIX_EPOCH;
        let ts = Timestamp::from(odt);
        let back: time::OffsetDateTime = ts.into();
        assert_eq!(back, time::OffsetDateTime::UNIX_EPOCH);
    }

    #[test]
    fn serde_roundtrip() {
        let ts = Timestamp::parse(TimestampFormat::DateTime, "1985-04-12T23:20:50.520Z").unwrap();
        let json = serde_json::to_string(&ts).unwrap();
        assert!(json.contains("1985-04-12"));
        let parsed: Timestamp = serde_json::from_str(&json).unwrap();
        assert_eq!(ts, parsed);
    }

    #[test]
    fn serde_deserialize_invalid() {
        let result: Result<Timestamp, _> = serde_json::from_str("\"not-a-date\"");
        assert!(result.is_err());
    }

    #[test]
    fn format_epoch_seconds() {
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "0").unwrap();
        let mut buf = Vec::new();
        ts.format(TimestampFormat::EpochSeconds, &mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert_eq!(text, "0");
    }

    #[test]
    fn timestamp_ord() {
        let ts1 = Timestamp::parse(TimestampFormat::EpochSeconds, "100").unwrap();
        let ts2 = Timestamp::parse(TimestampFormat::EpochSeconds, "200").unwrap();
        assert!(ts1 < ts2);
        assert_eq!(ts1, ts1.clone());
    }

    #[test]
    fn timestamp_hash() {
        use std::collections::HashSet;
        let ts1 = Timestamp::parse(TimestampFormat::EpochSeconds, "100").unwrap();
        let ts2 = Timestamp::parse(TimestampFormat::EpochSeconds, "100").unwrap();
        let mut set = HashSet::new();
        set.insert(ts1);
        set.insert(ts2);
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn parse_epoch_seconds_all_frac_lengths() {
        // 2 digit fractional
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.12").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 120_000_000);

        // 4 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.1234").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_400_000);

        // 5 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.12345").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_450_000);

        // 7 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.1234567").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_456_700);

        // 8 digits
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "100.12345678").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        assert_eq!(dt.nanosecond(), 123_456_780);
    }

    #[test]
    fn parse_epoch_negative_with_frac() {
        // "-1.5" means -1 seconds + 0.5 fractional = -0.5 seconds
        let ts = Timestamp::parse(TimestampFormat::EpochSeconds, "-1.5").unwrap();
        let dt: time::OffsetDateTime = ts.into();
        let nanos = dt.unix_timestamp_nanos();
        assert_eq!(nanos, -500_000_000);
    }
}
