use std::ops;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::{HeaderMap, HeaderName, HeaderValue, header};
use mucket_store::{ChecksumKind, ObjectMeta, ObjectVersion, WriteCondition};
use s3s::dto::{
    ChecksumMode, ETag, ETagCondition, GetObjectInput, GetObjectOutput, HeadObjectInput,
    HeadObjectOutput, Metadata, Range, ServerSideEncryption, StorageClass, StreamingBlob,
    Timestamp, TimestampFormat,
};
use s3s::{S3Error, S3ErrorCode, S3Result, s3_error};

use crate::checksum::{Algo, set_output_checksum};

pub(crate) const DEFAULT_CONTENT_TYPE: &str = "binary/octet-stream";
pub(crate) const CACHE_CONTROL: &str = "cache-control";
pub(crate) const CONTENT_DISPOSITION: &str = "content-disposition";
pub(crate) const CONTENT_ENCODING: &str = "content-encoding";
pub(crate) const CONTENT_LANGUAGE: &str = "content-language";
pub(crate) const EXPIRES: &str = "expires";
pub(crate) const WEBSITE_REDIRECT_LOCATION: &str = "x-amz-website-redirect-location";
pub(crate) const MAX_REDIRECT_LOCATION_LEN: usize = 2048;

/// S3's limit on user-defined metadata: the UTF-8 bytes of every name (without `x-amz-meta-`)
/// and value, summed.
const MAX_USER_METADATA_SIZE: usize = 2048;
const AWS_CHUNKED: &str = "aws-chunked";
const VERSION_ID: &str = "x-amz-version-id";

/// Set by the server on a request whose repeated `Content-Encoding` it folded into one value for
/// s3s: each header line, in order.
#[derive(Clone, Debug)]
pub struct RepeatedContentEncoding(pub Vec<String>);

/// The `Content-Encoding` the request sent: of repeated headers, the first line, which is the only
/// one S3 stores (observed, run 10), skipping lines that are only `aws-chunked` when s3s decoded
/// an aws-chunked body (`chunked_body`); else `parsed`.
pub(crate) fn sent_content_encoding(
    extensions: &http::Extensions,
    parsed: Option<String>,
    chunked_body: bool,
) -> Option<String> {
    let Some(RepeatedContentEncoding(lines)) = extensions.get() else {
        return parsed;
    };
    lines
        .iter()
        .find(|line| !(chunked_body && line.eq_ignore_ascii_case(AWS_CHUNKED)))
        .or(lines.first())
        .cloned()
}

/// `Content-Encoding` as S3 stores it: verbatim, except that the `aws-chunked` coding is removed
/// when s3s decoded an aws-chunked body (`chunked_body`); AWS stores `gzip, aws-chunked` as sent on
/// a plain body (observed, run 9).
pub(crate) fn stored_content_encoding(value: &str, chunked_body: bool) -> Option<String> {
    if !chunked_body
        || !value
            .split(',')
            .any(|c| c.trim().eq_ignore_ascii_case(AWS_CHUNKED))
    {
        return (!value.trim().is_empty()).then(|| value.to_owned());
    }
    let kept: Vec<&str> = value
        .split(',')
        .map(str::trim)
        .filter(|c| !c.is_empty() && !c.eq_ignore_ascii_case(AWS_CHUNKED))
        .collect();
    (!kept.is_empty()).then(|| kept.join(", "))
}

fn invalid_redirect_location(message: &'static str) -> S3Error {
    let mut err = S3Error::with_message(
        S3ErrorCode::Custom("InvalidRedirectLocation".into()),
        message,
    );
    err.set_status_code(http::StatusCode::BAD_REQUEST);
    err
}

fn metadata_too_large() -> S3Error {
    s3_error!(
        MetadataTooLarge,
        "Your metadata headers exceed the maximum allowed metadata size."
    )
}

/// Validates an `x-amz-website-redirect-location` request value. One over 2,048 bytes is
/// `MetadataTooLarge`, as S3 answers (observed without other metadata; whether the location counts
/// toward the user-metadata total is unverified).
pub(crate) fn website_redirect(value: Option<&str>) -> S3Result<()> {
    let Some(value) = value else {
        return Ok(());
    };
    if value.len() > MAX_REDIRECT_LOCATION_LEN {
        return Err(metadata_too_large());
    }
    let prefixed = ["/", "http://", "https://"]
        .iter()
        .any(|p| value.starts_with(p));
    if !prefixed || !value.bytes().all(|b| (0x20..0x7f).contains(&b)) {
        return Err(invalid_redirect_location(
            "The website redirect location must have a prefix of 'http://' or 'https://' or '/'.",
        ));
    }
    Ok(())
}

pub(crate) fn stored_redirect(version: &ObjectVersion) -> Option<&str> {
    version
        .meta
        .headers
        .get(WEBSITE_REDIRECT_LOCATION)
        .map(String::as_str)
}

pub(crate) struct Conditionals<'a> {
    pub if_match: Option<&'a str>,
    pub if_none_match: Option<&'a str>,
    pub if_modified_since: Option<&'a Timestamp>,
    pub if_unmodified_since: Option<&'a Timestamp>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Precondition {
    Proceed,
    NotModified,
    Failed,
}

impl Conditionals<'_> {
    /// Evaluates in S3's order: `If-Match` (else `If-Unmodified-Since`) can fail the request;
    /// then `If-None-Match` (else `If-Modified-Since`) can answer 304. An `If-Modified-Since`
    /// later than `now` is ignored (RFC 9110 §13.1.3), as S3 does.
    pub(crate) fn evaluate(
        &self,
        etag: &str,
        last_modified: &Timestamp,
        now: &Timestamp,
    ) -> Precondition {
        match self.if_match {
            Some(list) if !etag_listed(list, etag) => return Precondition::Failed,
            Some(_) => {}
            None => {
                if self.if_unmodified_since.is_some_and(|t| last_modified > t) {
                    return Precondition::Failed;
                }
            }
        }
        match self.if_none_match {
            Some(list) if etag_listed(list, etag) => Precondition::NotModified,
            Some(_) => Precondition::Proceed,
            None if self
                .if_modified_since
                .is_some_and(|t| t <= now && last_modified <= t) =>
            {
                Precondition::NotModified
            }
            None => Precondition::Proceed,
        }
    }
}

fn etag_listed(list: &str, etag: &str) -> bool {
    list.split(',').map(str::trim).any(|candidate| {
        candidate == "*" || {
            let unweak = candidate.strip_prefix("W/").unwrap_or(candidate);
            unweak.trim_matches('"') == etag
        }
    })
}

/// All values of a request header joined as one comma-separated list.
pub(crate) fn header_list(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    let values: Vec<&str> = headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    (!values.is_empty()).then(|| values.join(","))
}

/// Maps the `If-Match` and `If-None-Match` headers of a write to a store condition.
/// S3 supports only `If-None-Match: *`, and not together with `If-Match`.
pub(crate) fn write_condition(
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
) -> S3Result<WriteCondition> {
    match (if_match, if_none_match) {
        (None, None) => Ok(WriteCondition::Always),
        (None, Some(ETagCondition::Any)) => Ok(WriteCondition::IfAbsent),
        (None, Some(ETagCondition::ETag(_))) => Err(s3_error!(
            NotImplemented,
            "If-None-Match with an ETag is not implemented; only If-None-Match: * is supported"
        )),
        (Some(ETagCondition::Any), None) => Ok(WriteCondition::IfMatch("*".to_owned())),
        (Some(ETagCondition::ETag(etag)), None) => {
            Ok(WriteCondition::IfMatch(etag.value().to_owned()))
        }
        (Some(_), Some(_)) => Err(s3_error!(
            NotImplemented,
            "If-Match together with If-None-Match is not implemented"
        )),
    }
}

/// Byte range to serve, or `None` for the whole object.
pub(crate) fn resolve_range(range: Option<&Range>, size: u64) -> S3Result<Option<ops::Range<u64>>> {
    let Some(range) = range else {
        return Ok(None);
    };
    if size == 0 {
        return Err(s3_error!(InvalidRange));
    }
    Ok(Some(range.check(size)?))
}

/// Last-Modified at the one-second precision S3 exposes and compares with.
pub(crate) fn last_modified(version: &ObjectVersion) -> Timestamp {
    whole_seconds(version.last_modified)
}

/// S3 reports times at second precision.
pub(crate) fn whole_seconds(time: SystemTime) -> Timestamp {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    Timestamp::from(UNIX_EPOCH + Duration::from_secs(secs))
}

pub(crate) fn http_date(ts: &Timestamp) -> S3Result<String> {
    let mut buf = Vec::new();
    ts.format(TimestampFormat::HttpDate, &mut buf)
        .map_err(S3Error::internal_error)?;
    String::from_utf8(buf).map_err(S3Error::internal_error)
}

/// The 304 answer: no body, but the validators, caching headers and version id of the object.
pub(crate) fn not_modified(version: &ObjectVersion, version_id: Option<&str>) -> S3Result<S3Error> {
    let mut headers = HeaderMap::new();
    let mut insert = |name: &'static str, value: &str| -> S3Result<()> {
        let value = HeaderValue::try_from(value).map_err(S3Error::internal_error)?;
        headers.insert(name, value);
        Ok(())
    };
    insert("etag", &format!("\"{}\"", version.etag))?;
    insert("last-modified", &http_date(&last_modified(version))?)?;
    for name in [CACHE_CONTROL, EXPIRES] {
        if let Some(value) = version.meta.headers.get(name) {
            insert(name, value)?;
        }
    }
    if let Some(version_id) = version_id {
        insert(VERSION_ID, version_id)?;
    }
    let mut err = s3_error!(NotModified);
    err.set_headers(headers);
    Ok(err)
}

#[derive(Default)]
pub(crate) struct ResponseOverrides {
    pub content_type: Option<String>,
    pub content_language: Option<String>,
    pub expires: Option<Timestamp>,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
}

macro_rules! overrides_from {
    ($input:expr) => {
        ResponseOverrides {
            content_type: $input.response_content_type.take(),
            content_language: $input.response_content_language.take(),
            expires: $input.response_expires.take(),
            cache_control: $input.response_cache_control.take(),
            content_disposition: $input.response_content_disposition.take(),
            content_encoding: $input.response_content_encoding.take(),
        }
    };
}

impl ResponseOverrides {
    pub(crate) fn take_from_get(input: &mut GetObjectInput) -> Self {
        overrides_from!(input)
    }

    pub(crate) fn take_from_head(input: &mut HeadObjectInput) -> Self {
        overrides_from!(input)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.content_type.is_none()
            && self.content_language.is_none()
            && self.expires.is_none()
            && self.cache_control.is_none()
            && self.content_disposition.is_none()
            && self.content_encoding.is_none()
    }
}

/// Response headers shared by GetObject and HeadObject.
pub(crate) struct ObjectHeaders {
    cache_control: Option<String>,
    content_disposition: Option<String>,
    content_encoding: Option<String>,
    content_language: Option<String>,
    content_length: i64,
    content_range: Option<String>,
    content_type: String,
    e_tag: ETag,
    expires: Option<String>,
    last_modified: Timestamp,
    metadata: Option<Metadata>,
    checksum: Option<(Algo, String, ChecksumKind)>,
    parts_count: Option<i32>,
    storage_class: Option<String>,
    tag_count: usize,
    version_id: Option<String>,
    website_redirect_location: Option<String>,
}

fn checksum_enabled(mode: Option<&ChecksumMode>) -> bool {
    mode.is_some_and(|m| m.as_str() == ChecksumMode::ENABLED)
}

pub(crate) fn known_algo(name: &str) -> S3Result<Algo> {
    Algo::from_s3_name(name).ok_or_else(|| {
        S3Error::internal_error(std::io::Error::other(format!(
            "stored checksum algorithm {name:?} is unknown"
        )))
    })
}

fn stored_checksum(version: &ObjectVersion) -> S3Result<Option<(Algo, String, ChecksumKind)>> {
    version
        .meta
        .checksum
        .as_ref()
        .map(|stored| Ok((known_algo(&stored.algo)?, stored.value.clone(), stored.kind)))
        .transpose()
}

/// The stored object checksum, returned only with `x-amz-checksum-mode: ENABLED` on a
/// whole-object read.
fn returned_checksum(
    version: &ObjectVersion,
    range: Option<&ops::Range<u64>>,
    mode: Option<&ChecksumMode>,
) -> S3Result<Option<(Algo, String, ChecksumKind)>> {
    if !checksum_enabled(mode) || range.is_some() {
        return Ok(None);
    }
    stored_checksum(version)
}

/// The checksum of one part read: the whole object's for a single-blob object, the part's own
/// for a composite multipart upload, none for a full-object one.
fn part_checksum(
    version: &ObjectVersion,
    part: Option<&str>,
) -> S3Result<Option<(Algo, String, ChecksumKind)>> {
    if version.parts_count.is_none() {
        return stored_checksum(version);
    }
    match (&version.meta.checksum, part) {
        (Some(stored), Some(value)) if stored.kind == ChecksumKind::Composite => Ok(Some((
            known_algo(&stored.algo)?,
            value.to_owned(),
            ChecksumKind::Composite,
        ))),
        _ => Ok(None),
    }
}

impl ObjectHeaders {
    pub(crate) fn new(
        version: &ObjectVersion,
        range: Option<&ops::Range<u64>>,
        overrides: ResponseOverrides,
        checksum_mode: Option<&ChecksumMode>,
    ) -> S3Result<Self> {
        let stored = |name: &str| version.meta.headers.get(name).cloned();
        let expires = match &overrides.expires {
            Some(ts) => Some(http_date(ts)?),
            None => stored(EXPIRES),
        };
        let length = range.map_or(version.size, |r| r.end - r.start);
        let metadata: Metadata = version
            .meta
            .user_meta
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Ok(Self {
            cache_control: overrides.cache_control.or_else(|| stored(CACHE_CONTROL)),
            content_disposition: overrides
                .content_disposition
                .or_else(|| stored(CONTENT_DISPOSITION)),
            content_encoding: overrides
                .content_encoding
                .or_else(|| stored(CONTENT_ENCODING)),
            content_language: overrides
                .content_language
                .or_else(|| stored(CONTENT_LANGUAGE)),
            content_length: i64::try_from(length).map_err(S3Error::internal_error)?,
            content_range: range
                .filter(|r| r.end > r.start)
                .map(|r| format!("bytes {}-{}/{}", r.start, r.end - 1, version.size)),
            content_type: overrides
                .content_type
                .or_else(|| version.meta.content_type.clone())
                .unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_owned()),
            e_tag: ETag::Strong(version.etag.clone()),
            expires,
            last_modified: last_modified(version),
            metadata: (!metadata.is_empty()).then_some(metadata),
            checksum: returned_checksum(version, range, checksum_mode)?,
            parts_count: None,
            storage_class: version.meta.storage_class.clone(),
            tag_count: version.meta.tags.len(),
            version_id: None,
            website_redirect_location: stored_redirect(version).map(str::to_owned),
        })
    }

    /// Marks the response as a `partNumber` read of `version`: `x-amz-mp-parts-count` for a
    /// multipart object, and with checksum mode the part's checksum.
    pub(crate) fn for_part(
        mut self,
        version: &ObjectVersion,
        part_checksum_value: Option<&str>,
        checksum_mode: Option<&ChecksumMode>,
    ) -> S3Result<Self> {
        self.parts_count = version
            .parts_count
            .map(|n| i32::try_from(n).map_err(S3Error::internal_error))
            .transpose()?;
        self.checksum = if checksum_enabled(checksum_mode) {
            part_checksum(version, part_checksum_value)?
        } else {
            None
        };
        Ok(self)
    }

    pub(crate) fn without_tag_count(mut self) -> Self {
        self.tag_count = 0;
        self
    }

    pub(crate) fn with_version_id(mut self, version_id: Option<String>) -> Self {
        self.version_id = version_id;
        self
    }

    /// SSE-S3 is a label only: every object is reported as `AES256`, but stored in plaintext.
    pub(crate) fn sse_s3() -> ServerSideEncryption {
        ServerSideEncryption::from_static(ServerSideEncryption::AES256)
    }

    pub(crate) fn into_get_output(self, body: StreamingBlob) -> GetObjectOutput {
        let mut output = GetObjectOutput {
            accept_ranges: Some("bytes".to_owned()),
            body: Some(body),
            cache_control: self.cache_control,
            content_disposition: self.content_disposition,
            content_encoding: self.content_encoding,
            content_language: self.content_language,
            content_length: Some(self.content_length),
            content_range: self.content_range,
            content_type: Some(self.content_type),
            e_tag: Some(self.e_tag),
            expires: self.expires,
            last_modified: Some(self.last_modified),
            metadata: self.metadata,
            server_side_encryption: Some(Self::sse_s3()),
            storage_class: self.storage_class.map(StorageClass::from),
            tag_count: i32::try_from(self.tag_count).ok().filter(|n| *n > 0),
            parts_count: self.parts_count,
            version_id: self.version_id,
            website_redirect_location: self.website_redirect_location,
            ..Default::default()
        };
        if let Some((algo, value, kind)) = self.checksum {
            set_output_checksum!(output, algo, value, kind);
        }
        output
    }

    pub(crate) fn into_head_output(self) -> HeadObjectOutput {
        let mut output = HeadObjectOutput {
            accept_ranges: Some("bytes".to_owned()),
            cache_control: self.cache_control,
            content_disposition: self.content_disposition,
            content_encoding: self.content_encoding,
            content_language: self.content_language,
            content_length: Some(self.content_length),
            content_range: self.content_range,
            content_type: Some(self.content_type),
            e_tag: Some(self.e_tag),
            expires: self.expires,
            last_modified: Some(self.last_modified),
            metadata: self.metadata,
            server_side_encryption: Some(Self::sse_s3()),
            storage_class: self.storage_class.map(StorageClass::from),
            tag_count: i32::try_from(self.tag_count).ok().filter(|n| *n > 0),
            parts_count: self.parts_count,
            version_id: self.version_id,
            website_redirect_location: self.website_redirect_location,
            ..Default::default()
        };
        if let Some((algo, value, kind)) = self.checksum {
            set_output_checksum!(output, algo, value, kind);
        }
        output
    }

    /// The headers of a website response: content and caching headers and user metadata, nothing
    /// about versions, storage, tags or checksums, each through [`website_header_value`].
    pub(crate) fn into_http_headers(self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        let mut put = |name: HeaderName, value: &str| {
            if let Some(value) = website_header_value(value) {
                headers.insert(name, value);
            }
        };
        put(header::CONTENT_TYPE, &self.content_type);
        put(header::CONTENT_LENGTH, &self.content_length.to_string());
        put(header::ETAG, &format!("\"{}\"", self.e_tag.value()));
        if let Ok(date) = http_date(&self.last_modified) {
            put(header::LAST_MODIFIED, &date);
        }
        put(header::ACCEPT_RANGES, "bytes");
        for (name, value) in [
            (header::CONTENT_RANGE, self.content_range),
            (header::CACHE_CONTROL, self.cache_control),
            (header::CONTENT_DISPOSITION, self.content_disposition),
            (header::CONTENT_ENCODING, self.content_encoding),
            (header::CONTENT_LANGUAGE, self.content_language),
            (header::EXPIRES, self.expires),
        ] {
            if let Some(value) = value {
                put(name, &value);
            }
        }
        for (name, value) in self.metadata.into_iter().flatten() {
            if let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(format!("x-amz-meta-{name}").as_bytes()),
                s3s_rfc2047::encode(&value),
            ) {
                put(name, &value);
            }
        }
        headers
    }
}

/// A stored header value as the website sends it: a tab becomes a space (both are whitespace to
/// HTTP); a value that is still not visible ASCII and space is left out.
pub(crate) fn website_header_value(value: &str) -> Option<HeaderValue> {
    let value = value.replace('\t', " ");
    if value.bytes().all(|b| (0x20..0x7f).contains(&b)) {
        HeaderValue::from_str(&value).ok()
    } else {
        None
    }
}

/// What `HeaderValue::to_str` accepts, and so what s3s reads from a request header: visible ASCII,
/// space and tab.
pub(crate) fn is_header_text(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b == b'\t' || (0x20..0x7f).contains(&b))
}

/// Whether every header `meta` would be served with can be rendered: system header values and the
/// content type are header text, user metadata names are header names with a non-empty suffix and
/// all of it fits [`MAX_USER_METADATA_SIZE`] (`MetadataTooLarge` otherwise; far below the 1 MiB
/// value s3s's RFC 2047 encoder renders). Checked before a write is committed, so that no stored
/// object answers every read with a 500.
pub(crate) fn check_renderable(meta: &ObjectMeta) -> S3Result<()> {
    let meta_size: usize = meta
        .user_meta
        .iter()
        .map(|(name, value)| name.len() + value.len())
        .sum();
    if meta_size > MAX_USER_METADATA_SIZE {
        return Err(metadata_too_large());
    }
    let text_ok = meta
        .content_type
        .iter()
        .chain(meta.headers.values())
        .all(|value| is_header_text(value));
    let meta_ok = meta.user_meta.keys().all(|name| {
        !name.is_empty() && HeaderName::from_bytes(format!("x-amz-meta-{name}").as_bytes()).is_ok()
    });
    if text_ok && meta_ok {
        Ok(())
    } else {
        Err(s3_error!(
            InvalidArgument,
            "An object header value cannot be returned in a response header"
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn unrenderable_meta_is_refused() {
        let meta = |edit: fn(&mut ObjectMeta)| {
            let mut meta = ObjectMeta {
                content_type: Some("text/plain".to_owned()),
                headers: [(CACHE_CONTROL.to_owned(), "max-age=1".to_owned())].into(),
                user_meta: [("color".to_owned(), "bl\u{e9}u\r\n".to_owned())].into(),
                checksum: None,
                storage_class: None,
                tags: Default::default(),
            };
            edit(&mut meta);
            check_renderable(&meta).is_ok()
        };
        assert!(meta(|_| {}));
        assert!(!meta(|m| m.content_type = Some("a\r\nb".to_owned())));
        assert!(!meta(|m| {
            m.headers.insert(EXPIRES.to_owned(), "\u{e9}".to_owned());
        }));
        assert!(!meta(|m| {
            m.user_meta.insert("a b".to_owned(), "v".to_owned());
        }));
        assert!(!meta(|m| {
            m.user_meta.insert(String::new(), "v".to_owned());
        }));
    }

    #[test]
    fn user_metadata_is_limited_to_2_kb() {
        let check = |user_meta: &[(&str, String)]| {
            check_renderable(&ObjectMeta {
                content_type: None,
                headers: Default::default(),
                user_meta: user_meta
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.clone()))
                    .collect(),
                checksum: None,
                storage_class: None,
                tags: Default::default(),
            })
            .map_err(|err| err.code().clone())
        };
        let at_limit = [("ab", "x".repeat(1000)), ("cd", "\u{e9}".repeat(522))];
        assert_eq!(check(&at_limit), Ok(()));
        let over = [("ab", "x".repeat(1000)), ("cde", "\u{e9}".repeat(522))];
        assert_eq!(check(&over), Err(S3ErrorCode::MetadataTooLarge));
        let err = check_renderable(&ObjectMeta {
            content_type: None,
            headers: Default::default(),
            user_meta: [("k".to_owned(), "v".repeat(2048))].into(),
            checksum: None,
            storage_class: None,
            tags: Default::default(),
        })
        .unwrap_err();
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
        assert_eq!(
            err.message(),
            Some("Your metadata headers exceed the maximum allowed metadata size.")
        );
    }

    const ETAG: &str = "5eb63bbbe01eeed093cb22bb8f5acdc3";

    fn ts(secs: u64) -> Timestamp {
        Timestamp::from(UNIX_EPOCH + Duration::from_secs(secs))
    }

    fn eval(
        if_match: Option<&str>,
        if_none_match: Option<&str>,
        if_modified_since: Option<u64>,
        if_unmodified_since: Option<u64>,
    ) -> Precondition {
        let ims = if_modified_since.map(ts);
        let ius = if_unmodified_since.map(ts);
        Conditionals {
            if_match,
            if_none_match,
            if_modified_since: ims.as_ref(),
            if_unmodified_since: ius.as_ref(),
        }
        .evaluate(ETAG, &ts(1000), &ts(5000))
    }

    #[test]
    fn no_conditions_proceed() {
        assert_eq!(eval(None, None, None, None), Precondition::Proceed);
    }

    #[test]
    fn if_match() {
        let quoted = format!("\"{ETAG}\"");
        assert_eq!(eval(Some(&quoted), None, None, None), Precondition::Proceed);
        assert_eq!(eval(Some(ETAG), None, None, None), Precondition::Proceed);
        assert_eq!(eval(Some("*"), None, None, None), Precondition::Proceed);
        assert_eq!(
            eval(Some("\"nope\""), None, None, None),
            Precondition::Failed
        );
    }

    #[test]
    fn etag_lists_and_weak_validators() {
        let list = format!("\"nope\", W/\"{ETAG}\"");
        assert_eq!(eval(Some(&list), None, None, None), Precondition::Proceed);
        assert_eq!(
            eval(None, Some(&list), None, None),
            Precondition::NotModified
        );
        assert_eq!(
            eval(Some("\"a\",\"b\""), None, None, None),
            Precondition::Failed
        );
    }

    #[test]
    fn if_none_match() {
        let quoted = format!("\"{ETAG}\"");
        assert_eq!(
            eval(None, Some(&quoted), None, None),
            Precondition::NotModified
        );
        assert_eq!(eval(None, Some("*"), None, None), Precondition::NotModified);
        assert_eq!(
            eval(None, Some("\"nope\""), None, None),
            Precondition::Proceed
        );
    }

    #[test]
    fn modified_since() {
        assert_eq!(
            eval(None, None, Some(1000), None),
            Precondition::NotModified
        );
        assert_eq!(
            eval(None, None, Some(2000), None),
            Precondition::NotModified
        );
        assert_eq!(eval(None, None, Some(999), None), Precondition::Proceed);
        assert_eq!(
            eval(None, None, Some(5000), None),
            Precondition::NotModified
        );
        assert_eq!(eval(None, None, Some(5001), None), Precondition::Proceed);
    }

    #[test]
    fn unmodified_since() {
        assert_eq!(eval(None, None, None, Some(1000)), Precondition::Proceed);
        assert_eq!(eval(None, None, None, Some(999)), Precondition::Failed);
    }

    #[test]
    fn s3_precedence() {
        assert_eq!(
            eval(Some(ETAG), None, None, Some(999)),
            Precondition::Proceed
        );
        assert_eq!(
            eval(None, Some("\"nope\""), Some(2000), None),
            Precondition::Proceed
        );
        assert_eq!(
            eval(Some("\"nope\""), Some(ETAG), None, None),
            Precondition::Failed
        );
    }

    fn range(header: &str, size: u64) -> Result<Option<ops::Range<u64>>, String> {
        let parsed = Range::parse(header).map_err(|e| e.to_string())?;
        resolve_range(Some(&parsed), size).map_err(|e| e.code().as_str().to_owned())
    }

    #[test]
    fn ranges() {
        assert_eq!(range("bytes=0-4", 11), Ok(Some(0..5)));
        assert_eq!(range("bytes=6-", 11), Ok(Some(6..11)));
        assert_eq!(range("bytes=-5", 11), Ok(Some(6..11)));
        assert_eq!(range("bytes=-50", 11), Ok(Some(0..11)));
        assert_eq!(range("bytes=0-99", 11), Ok(Some(0..11)));
        assert_eq!(range("bytes=10-10", 11), Ok(Some(10..11)));
        assert_eq!(range("bytes=11-", 11), Err("InvalidRange".to_owned()));
        assert_eq!(range("bytes=-0", 11), Err("InvalidRange".to_owned()));
        assert_eq!(resolve_range(None, 11).unwrap(), None);
    }

    #[test]
    fn any_range_on_empty_object_is_unsatisfiable() {
        for header in ["bytes=0-", "bytes=0-0", "bytes=-1"] {
            assert_eq!(range(header, 0), Err("InvalidRange".to_owned()), "{header}");
        }
    }

    #[test]
    fn last_modified_truncates_to_seconds() {
        let version = ObjectVersion {
            key: "k".to_owned(),
            version_id: "null".to_owned(),
            size: 0,
            etag: ETAG.to_owned(),
            last_modified: UNIX_EPOCH + Duration::from_millis(1_999),
            meta: Default::default(),
            parts_count: None,
            is_latest: true,
            is_delete_marker: false,
        };
        assert_eq!(last_modified(&version), ts(1));
    }

    #[test]
    fn repeated_content_encoding_keeps_the_first_line() {
        let stored = |lines: &[&str], chunked_body| {
            let mut extensions = http::Extensions::new();
            extensions.insert(RepeatedContentEncoding(
                lines.iter().map(|l| (*l).to_owned()).collect(),
            ));
            sent_content_encoding(&extensions, Some(lines.join(",")), chunked_body)
                .and_then(|e| stored_content_encoding(&e, chunked_body))
        };
        assert_eq!(
            stored(&["deflate", "gzip"], false),
            Some("deflate".to_owned())
        );
        assert_eq!(
            stored(&["gzip", "aws-chunked"], true),
            Some("gzip".to_owned())
        );
        // unverified: aws-chunked, then gzip, on an aws-chunked body stores gzip (no AWS run or
        // conformance case sends it): lines that are only aws-chunked are skipped.
        assert_eq!(
            stored(&["aws-chunked", "gzip"], true),
            Some("gzip".to_owned())
        );
        assert_eq!(stored(&["AWS-Chunked", "aws-chunked"], true), None);
        assert_eq!(
            stored(&["aws-chunked", "gzip"], false),
            Some("aws-chunked".to_owned())
        );
        assert_eq!(
            sent_content_encoding(&http::Extensions::new(), Some("a,b".to_owned()), true),
            Some("a,b".to_owned())
        );
    }

    #[test]
    fn aws_chunked_is_removed_from_a_chunked_body_only() {
        let chunked = |value| stored_content_encoding(value, true);
        assert_eq!(chunked("aws-chunked"), None);
        assert_eq!(chunked("aws-chunked,gzip"), Some("gzip".to_owned()));
        assert_eq!(chunked("gzip, aws-chunked"), Some("gzip".to_owned()));
        assert_eq!(
            chunked("aws-chunked,gzip,deflate"),
            Some("gzip, deflate".to_owned())
        );
        for plain in ["gzip", "deflate, gzip", "deflate,gzip"] {
            assert_eq!(chunked(plain), Some(plain.to_owned()));
        }
        for sent in ["aws-chunked", "gzip, aws-chunked", "deflate,gzip"] {
            assert_eq!(stored_content_encoding(sent, false), Some(sent.to_owned()));
        }
        assert_eq!(stored_content_encoding(" ", false), None);
    }

    #[test]
    fn write_condition_mapping() {
        let etag = ETagCondition::ETag(ETag::Strong("abc".to_owned()));
        let any = ETagCondition::Any;
        assert_eq!(write_condition(None, None).unwrap(), WriteCondition::Always);
        assert_eq!(
            write_condition(None, Some(&any)).unwrap(),
            WriteCondition::IfAbsent
        );
        assert_eq!(
            write_condition(Some(&etag), None).unwrap(),
            WriteCondition::IfMatch("abc".to_owned())
        );
        assert_eq!(
            write_condition(Some(&any), None).unwrap(),
            WriteCondition::IfMatch("*".to_owned())
        );
        for (m, n) in [
            (None, Some(&etag)),
            (Some(&any), Some(&any)),
            (Some(&etag), Some(&any)),
        ] {
            let err = write_condition(m, n).unwrap_err();
            assert_eq!(*err.code(), s3s::S3ErrorCode::NotImplemented);
        }
    }

    #[test]
    fn website_redirect_validation() {
        let longest = format!("/{}", "a".repeat(MAX_REDIRECT_LOCATION_LEN - 1));
        for ok in [
            None,
            Some("/a"),
            Some("/"),
            Some("http://x"),
            Some("https://x/y?z"),
        ]
        .into_iter()
        .chain([Some(longest.as_str())])
        {
            assert!(website_redirect(ok).is_ok(), "{ok:?}");
        }
        assert_eq!(longest.len(), MAX_REDIRECT_LOCATION_LEN);
        let too_long = format!("{longest}a");
        for bad in [
            "a",
            "ftp://x",
            "HTTP://x",
            "",
            "/a\r\nx: y",
            "/a\0",
            "/a\x7f",
            "/a\tb",
            "/é",
            "/\u{2028}",
            "/\u{200b}",
            "/\u{202e}",
            "/\u{85}",
        ] {
            let err = website_redirect(Some(bad)).unwrap_err();
            assert_eq!(
                err.code().as_str(),
                "InvalidRedirectLocation",
                "{}",
                &bad[..bad.len().min(16)]
            );
            assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
        }
        let err = website_redirect(Some(&too_long)).unwrap_err();
        assert_eq!(err.code().as_str(), "MetadataTooLarge");
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
    }

    #[test]
    fn http_headers_from_a_version() {
        let version = ObjectVersion {
            key: "k".to_owned(),
            version_id: "3HL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY".to_owned(),
            size: 5,
            etag: ETAG.to_owned(),
            last_modified: UNIX_EPOCH + Duration::from_millis(1_500),
            meta: ObjectMeta {
                content_type: Some("text/plain".to_owned()),
                headers: [
                    (CACHE_CONTROL.to_owned(), "max-age=60".to_owned()),
                    (
                        WEBSITE_REDIRECT_LOCATION.to_owned(),
                        "/elsewhere".to_owned(),
                    ),
                ]
                .into(),
                user_meta: [
                    ("a".to_owned(), "1".to_owned()),
                    ("u".to_owned(), "\u{e9}t\u{e9}".to_owned()),
                ]
                .into(),
                checksum: None,
                storage_class: Some("STANDARD_IA".to_owned()),
                tags: [("t".to_owned(), "v".to_owned())].into(),
            },
            parts_count: None,
            is_latest: true,
            is_delete_marker: false,
        };
        let headers = ObjectHeaders::new(&version, Some(&(1..4)), Default::default(), None)
            .unwrap()
            .with_version_id(Some(version.version_id.clone()))
            .into_http_headers();
        let mut names: Vec<&str> = headers.keys().map(HeaderName::as_str).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "accept-ranges",
                "cache-control",
                "content-length",
                "content-range",
                "content-type",
                "etag",
                "last-modified",
                "x-amz-meta-a",
                "x-amz-meta-u",
            ]
        );
        let get = |name: &str| headers.get(name).unwrap().to_str().unwrap();
        assert_eq!(get("content-type"), "text/plain");
        assert_eq!(get("content-length"), "3");
        assert_eq!(get("content-range"), "bytes 1-3/5");
        assert_eq!(get("etag"), format!("\"{ETAG}\""));
        assert_eq!(get("last-modified"), "Thu, 01 Jan 1970 00:00:01 GMT");
        assert_eq!(get("accept-ranges"), "bytes");
        assert_eq!(get("cache-control"), "max-age=60");
        assert_eq!(get("x-amz-meta-a"), "1");
        assert_eq!(get("x-amz-meta-u"), "=?UTF-8?B?w6l0w6k=?=");
        assert!(headers.get("x-amz-server-side-encryption").is_none());

        let mut bad = version.clone();
        bad.meta.content_type = Some("a\r\nb".to_owned());
        bad.meta
            .headers
            .insert(EXPIRES.to_owned(), "\u{e9}".to_owned());
        let headers = ObjectHeaders::new(&bad, None, Default::default(), None)
            .unwrap()
            .into_http_headers();
        assert!(headers.get("content-type").is_none());
        assert!(headers.get("expires").is_none());
        assert_eq!(headers.get("content-length").unwrap(), "5");
        assert!(headers.get("content-range").is_none());

        let mut tabbed = version.clone();
        tabbed
            .meta
            .headers
            .insert(CACHE_CONTROL.to_owned(), "max-age=1,\tpublic".to_owned());
        tabbed
            .meta
            .user_meta
            .insert("a".to_owned(), "x\ty".to_owned());
        let headers = ObjectHeaders::new(&tabbed, None, Default::default(), None)
            .unwrap()
            .into_http_headers();
        assert_eq!(headers.get("cache-control").unwrap(), "max-age=1, public");
        assert_eq!(headers.get("x-amz-meta-a").unwrap(), "=?UTF-8?B?eAl5?=");
        assert!(
            headers
                .values()
                .all(|v| v.as_bytes().iter().all(|b| (0x20..0x7f).contains(b)))
        );
    }

    #[test]
    fn header_list_joins_repeated_headers() {
        let mut headers = HeaderMap::new();
        headers.append("if-match", HeaderValue::from_static("\"a\""));
        headers.append("if-match", HeaderValue::from_static("\"b\""));
        assert_eq!(
            header_list(&headers, HeaderName::from_static("if-match")).as_deref(),
            Some("\"a\",\"b\"")
        );
        assert_eq!(
            header_list(&headers, HeaderName::from_static("if-none-match")),
            None
        );
    }
}
