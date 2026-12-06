// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: 2023-2026 The s3s Authors

//! The `SigV4` request time

use std::fmt;
use std::fmt::Write as _;

use arrayvec::ArrayString;

/// The `SigV4` request time: an `x-amz-date` value, or a `Date` header value with its
/// verbatim timestamp line ([`AmzDate::from_timestamp_line`])
#[derive(Debug, Clone)]
pub struct AmzDate {
    /// year
    year: u16,
    /// month
    month: u8,
    /// day
    day: u8,
    /// hour
    hour: u8,
    /// minute
    minute: u8,
    /// second
    second: u8,
    /// The signed header value that is the timestamp line of the string to sign,
    /// when it is not the ISO 8601 form
    timestamp_line: Option<Box<str>>,
}

/// [`AmzDate`] parse error
#[derive(Debug, thiserror::Error)]
#[error("ParseAmzDateError")]
pub struct ParseAmzDateError(());

impl AmzDate {
    /// Parses `AmzDate` from header
    ///
    /// # Errors
    /// Returns an error if the header is invalid
    pub fn parse(header: &str) -> Result<Self, ParseAmzDateError> {
        self::parser::parse(header).map_err(|_| ParseAmzDateError(()))
    }

    /// Creates `AmzDate` for a request timed by its HTTP `Date` header instead of
    /// `x-amz-date`.
    ///
    /// `timestamp_line` is the header value as received, which the string-to-sign
    /// functions write verbatim ([`AmzDate::write_timestamp_line`]); `time` is the
    /// instant parsed from it, truncated to the second.
    ///
    /// # Security
    ///
    /// `time` MUST be the instant parsed from `timestamp_line`. This crate does not
    /// parse the line, so it cannot check that: a caller that checks the clock skew
    /// of `time` while the signature covers another line verifies a time the client
    /// never signed.
    ///
    /// # Errors
    /// Returns an error if `timestamp_line` is empty or holds a control character
    /// other than a horizontal tab (a line feed would reshape the string to sign), or
    /// if `time` is before the year 0
    pub fn from_timestamp_line(timestamp_line: &str, time: jiff::Timestamp) -> Result<Self, ParseAmzDateError> {
        if timestamp_line.is_empty() || timestamp_line.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
            return Err(ParseAmzDateError(()));
        }
        let dt = jiff::tz::TimeZone::UTC.to_datetime(time);
        let field = |v: i8| u8::try_from(v).map_err(|_| ParseAmzDateError(()));
        Ok(Self {
            year: u16::try_from(dt.year()).map_err(|_| ParseAmzDateError(()))?,
            month: field(dt.month())?,
            day: field(dt.day())?,
            hour: field(dt.hour())?,
            minute: field(dt.minute())?,
            second: field(dt.second())?,
            timestamp_line: Some(timestamp_line.into()),
        })
    }

    /// `{YYYY}{MM}{DD}T{HH}{MM}{SS}Z`
    ///
    /// # Panics
    ///
    /// `ArrayString<16>` has fixed capacity and the formatted value is exactly
    /// 16 bytes; `fmt::Write` cannot fail here. The lint is allowed so that a
    /// capacity regression panics instead of silently truncating.
    #[must_use]
    #[allow(clippy::unwrap_used)]
    pub fn fmt_iso8601(&self) -> ArrayString<16> {
        let mut buf = <ArrayString<16>>::new();
        let (y, m, d, hh, mm, ss) = (self.year, self.month, self.day, self.hour, self.minute, self.second);
        write!(&mut buf, "{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}Z").unwrap();
        buf
    }

    /// `{YYYY}{MM}{DD}`
    ///
    /// # Panics
    ///
    /// `ArrayString<8>` has fixed capacity and the formatted value is exactly
    /// 8 bytes; `fmt::Write` cannot fail here. The lint is allowed so that a
    /// capacity regression panics instead of silently truncating.
    #[must_use]
    #[allow(clippy::unwrap_used)]
    pub fn fmt_date(&self) -> ArrayString<8> {
        let mut buf = <ArrayString<8>>::new();
        write!(&mut buf, "{:04}{:02}{:02}", self.year, self.month, self.day).unwrap();
        buf
    }

    /// Writes the timestamp line of the string to sign: the value given to
    /// [`AmzDate::from_timestamp_line`], or the ISO 8601 form.
    ///
    /// # Errors
    /// Returns an error if writing into `w` fails
    pub fn write_timestamp_line(&self, w: &mut impl fmt::Write) -> fmt::Result {
        match &self.timestamp_line {
            Some(line) => w.write_str(line),
            None => w.write_str(&self.fmt_iso8601()),
        }
    }

    /// Converts to a UTC timestamp; returns `None` for out-of-range calendar values.
    #[must_use]
    pub fn to_time(&self) -> Option<jiff::Timestamp> {
        let dt = jiff::civil::DateTime::new(
            i16::try_from(self.year).ok()?,
            i8::try_from(self.month).ok()?,
            i8::try_from(self.day).ok()?,
            i8::try_from(self.hour).ok()?,
            i8::try_from(self.minute).ok()?,
            i8::try_from(self.second).ok()?,
            0,
        )
        .ok()?;
        Some(dt.to_zoned(jiff::tz::TimeZone::UTC).ok()?.timestamp())
    }
}

mod parser {
    use super::*;

    use crate::parser::{Error, digit2, digit4};

    macro_rules! ensure {
        ($cond:expr) => {
            if !$cond {
                return Err(Error);
            }
        };
    }

    pub fn parse(input: &str) -> Result<AmzDate, Error> {
        let x: &[u8; 16] = input.as_bytes().try_into().map_err(|_| Error)?;
        let (year, month, day, hour, minute, second) = parse_date_bytes(x)?;
        Ok(AmzDate {
            year,
            month,
            day,
            hour,
            minute,
            second,
            timestamp_line: None,
        })
    }

    /// Parses the sixteen fixed bytes of an ISO 8601 date string.
    ///
    /// The length is guaranteed by the `&[u8; 16]` reference type; all byte
    /// accesses are array indexing, checked at compile time.
    fn parse_date_bytes(x: &[u8; 16]) -> Result<(u16, u8, u8, u8, u8, u8), Error> {
        let year = digit4([x[0], x[1], x[2], x[3]])?;
        let month = digit2([x[4], x[5]])?;
        let day = digit2([x[6], x[7]])?;
        ensure!(x[8] == b'T');

        let hour = digit2([x[9], x[10]])?;
        let minute = digit2([x[11], x[12]])?;
        let second = digit2([x[13], x[14]])?;
        ensure!(x[15] == b'Z');

        Ok((year, month, day, hour, minute, second))
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::unreachable,
    clippy::unwrap_used
)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_fmt() {
        let date = AmzDate::parse("20130524T000000Z").unwrap();
        assert_eq!(date.fmt_iso8601().as_str(), "20130524T000000Z");
        assert_eq!(date.fmt_date().as_str(), "20130524");
    }

    #[test]
    fn to_time() {
        let date = AmzDate::parse("20130524T000000Z").unwrap();
        let ts = date.to_time().unwrap();
        assert_eq!(ts.as_second(), 1_369_353_600);
    }

    #[test]
    fn parse_rejects_invalid_input() {
        assert!(AmzDate::parse("20130524").is_err());
        assert!(AmzDate::parse("20130524000000Z").is_err());
        assert!(AmzDate::parse("20130524T000000").is_err());
        assert!(AmzDate::parse("abcdefghijklmnop").is_err());
    }

    #[test]
    fn parse_rejects_wrong_separators() {
        assert!(AmzDate::parse("20130524A000000Z").is_err()); // 8th char not 'T'
        assert!(AmzDate::parse("20130524T000000A").is_err()); // 15th char not 'Z'
    }

    #[test]
    fn parse_rejects_non_digit_fields() {
        assert!(AmzDate::parse("2013ab24T000000Z").is_err()); // month
        assert!(AmzDate::parse("201305abT000000Z").is_err()); // day
        assert!(AmzDate::parse("20130524Taa0000Z").is_err()); // hour
        assert!(AmzDate::parse("20130524T00aa00Z").is_err()); // minute
        assert!(AmzDate::parse("20130524T0000aaZ").is_err()); // second
    }

    #[test]
    fn from_timestamp_line_keeps_the_line_and_the_time() {
        let line = "Thu, 03 Dec 2026 01:25:45 -0000";
        let time = jiff::Timestamp::from_second(1_796_261_145).unwrap();
        let date = AmzDate::from_timestamp_line(line, time).unwrap();
        assert_eq!(date.fmt_iso8601().as_str(), "20261203T012545Z");
        assert_eq!(date.fmt_date().as_str(), "20261203");
        assert_eq!(date.to_time(), Some(time));
        let mut written = String::new();
        date.write_timestamp_line(&mut written).unwrap();
        assert_eq!(written, line);

        let date = AmzDate::parse("20261203T012545Z").unwrap();
        let mut written = String::new();
        date.write_timestamp_line(&mut written).unwrap();
        assert_eq!(written, "20261203T012545Z");
    }

    #[test]
    fn from_timestamp_line_rejects_control_characters() {
        let time = jiff::Timestamp::from_second(1_796_261_145).unwrap();
        for line in [
            "",
            "Thu, 03 Dec 2026\n01:25:45 GMT",
            "Thu, 03 Dec 2026 01:25:45 GMT\r",
            "a\u{7f}b",
            "a\0b",
        ] {
            assert!(AmzDate::from_timestamp_line(line, time).is_err(), "{line:?}");
        }
        assert!(AmzDate::from_timestamp_line("Thu,\t03 Dec 2026 01:25:45 GMT", time).is_ok());
    }

    #[test]
    fn from_timestamp_line_rejects_negative_years() {
        let before_year_0 = jiff::Timestamp::from_second(-62_167_219_201).unwrap();
        assert!(AmzDate::from_timestamp_line("x", before_year_0).is_err());
        let year_0 = jiff::Timestamp::from_second(-62_167_219_200).unwrap();
        assert!(AmzDate::from_timestamp_line("x", year_0).is_ok());
    }

    #[test]
    fn to_time_rejects_out_of_range_values() {
        // Digits parse, but the calendar value is out of range.
        assert!(matches!(AmzDate::parse("20130524T999999Z"), Ok(d) if d.to_time().is_none()));
        assert!(matches!(AmzDate::parse("20131324T000000Z"), Ok(d) if d.to_time().is_none()));
        assert!(matches!(AmzDate::parse("20130230T000000Z"), Ok(d) if d.to_time().is_none()));
    }
}
