use std::ops::Range;
use std::time::SystemTime;

use http::HeaderMap;
use mucket_iam::ConditionKey;
use mucket_store::{
    Bucket, ChecksumKind, NewPart, ObjectMeta, ObjectReader, ObjectVersion, Store, StoreError,
    StoredChecksum, VersionSelector, WriteCondition, Written,
};
use percent_encoding::percent_decode_str;
use s3s::dto::{
    CopyObjectInput, CopyObjectOutput, CopyObjectResult, CopyPartResult, CopySource, ETag,
    ETagCondition, MetadataDirective, TaggingDirective, Timestamp, UploadPartCopyInput,
    UploadPartCopyOutput,
};
use s3s::{S3Error, S3ErrorCode, S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::access::{Authz, authz, check_owner};
use crate::actions::copy_source_action;
use crate::checksum::{Algo, requested_algorithm, set_output_checksum};
use crate::error::to_s3_error;
use crate::multipart_ops::{upload_algorithm, valid_part_number};
use crate::object_headers::{
    Conditionals, ObjectHeaders, Precondition, WEBSITE_REDIRECT_LOCATION, check_renderable,
    known_algo, last_modified, sent_content_encoding, website_redirect, whole_seconds,
};
use crate::object_ops::{
    Ingested, MAX_KEY_LEN, READ_CHUNK, header_tags, ingest_stream, may_read_tags, object_meta,
};
use crate::storage_class::stored_storage_class;
use crate::unsupported::{check_copy_object, check_copy_source, check_upload_part_copy};
use crate::versions::{selector, version_header};

pub(crate) const MAX_COPY_SOURCE_SIZE: u64 = 5 * 1024 * 1024 * 1024;
const COPY_SOURCE: &str = "x-amz-copy-source";
const VERSION_ID_QUERY: &str = "?versionId=";

/// The `x-amz-copy-source-if-*` headers of a copy.
pub(crate) struct CopySourceConditions<'a> {
    pub if_match: Option<&'a ETagCondition>,
    pub if_none_match: Option<&'a ETagCondition>,
    pub if_modified_since: Option<&'a Timestamp>,
    pub if_unmodified_since: Option<&'a Timestamp>,
}

fn condition_value(condition: &ETagCondition) -> &str {
    match condition {
        ETagCondition::Any => "*",
        ETagCondition::ETag(etag) => etag.value(),
    }
}

impl CopySourceConditions<'_> {
    /// Evaluates the conditions against the source version that is copied, in S3's order
    /// ([`Conditionals::evaluate`]); any failure, including a "not modified", is 412.
    pub(crate) fn check(&self, version: &ObjectVersion) -> S3Result<()> {
        let conditionals = Conditionals {
            if_match: self.if_match.map(condition_value),
            if_none_match: self.if_none_match.map(condition_value),
            if_modified_since: self.if_modified_since,
            if_unmodified_since: self.if_unmodified_since,
        };
        let now = Timestamp::from(SystemTime::now());
        match conditionals.evaluate(&version.etag, &last_modified(version), &now) {
            Precondition::Proceed => Ok(()),
            Precondition::NotModified | Precondition::Failed => Err(s3_error!(PreconditionFailed)),
        }
    }
}

/// The version of a copy source, opened: the reader holds the bytes (open file or read pin) until
/// it is dropped, whatever happens to the key meanwhile.
pub(crate) struct CopySourceObject {
    pub bucket: Bucket,
    pub version: ObjectVersion,
    pub reader: ObjectReader,
    /// `x-amz-copy-source-version-id`.
    pub version_id: Option<String>,
    /// The source named a `versionId`.
    pub explicit: bool,
}

/// The bucket, key and `versionId` of `x-amz-copy-source`, already accepted by s3s and by
/// `check_copy_source`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SourceLocation {
    pub bucket: String,
    pub key: String,
    pub version_id: Option<String>,
}

impl SourceLocation {
    /// Reads the raw header as S3 does, which s3s's parse does not: the bucket and key are form
    /// decoded, so `+` is a space and a key's `+` arrives as `%2B`, and a `versionId` after
    /// another query parameter is refused.
    pub(crate) fn of(headers: &HeaderMap, source: &CopySource) -> S3Result<Self> {
        if let Some(header) = headers.get(COPY_SOURCE).and_then(|v| v.to_str().ok()) {
            return parse_copy_source(header);
        }
        match source {
            CopySource::Bucket {
                bucket,
                key,
                version_id,
            } => Ok(Self {
                bucket: bucket.to_string(),
                key: key.to_string(),
                version_id: version_id.as_deref().map(str::to_owned),
            }),
            CopySource::AccessPoint { .. } | CopySource::Outpost { .. } => {
                Err(s3_error!(NotImplemented))
            }
        }
    }
}

fn invalid_copy_source() -> S3Error {
    s3_error!(InvalidArgument, "Invalid copy source")
}

fn parse_copy_source(header: &str) -> S3Result<SourceLocation> {
    let (path, version_id) = match header.find(VERSION_ID_QUERY) {
        Some(at) => {
            let raw = &header[at + VERSION_ID_QUERY.len()..];
            let id = percent_decode_str(raw)
                .decode_utf8()
                .map_err(|_| invalid_copy_source())?;
            (&header[..at], Some(id.into_owned()))
        }
        None => (header, None),
    };
    if let Some((_, query)) = path.split_once('?')
        && query
            .split('&')
            .skip(1)
            .any(|pair| pair.starts_with("versionId="))
    {
        return Err(invalid_copy_source());
    }
    let spaced = path.replace('+', " ");
    let decoded = percent_decode_str(&spaced)
        .decode_utf8()
        .map_err(|_| invalid_copy_source())?;
    let decoded = decoded.strip_prefix('/').unwrap_or(&decoded);
    let (bucket, key) = decoded.split_once('/').ok_or_else(invalid_copy_source)?;
    Ok(SourceLocation {
        bucket: bucket.to_owned(),
        key: key.to_owned(),
        version_id,
    })
}

/// A copy source's version selector. A malformed version id is `InvalidRequest` there, where
/// GetObject answers `InvalidArgument`; an empty one stays `InvalidArgument`.
fn copy_source_selector(store: &Store, version_id: Option<&str>) -> S3Result<VersionSelector> {
    selector(store, version_id).map_err(|e| match version_id {
        Some(id) if !id.is_empty() && *e.code() == S3ErrorCode::InvalidArgument => {
            S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                e.message().unwrap_or_default().to_owned(),
            )
        }
        _ => e,
    })
}

/// Opens the copy source, if the caller may read it under the source bucket's policy (with
/// `s3:VersionId` in the context when the source names a version, as for its tags), and evaluates
/// `conds` against the opened version. A source whose latest version is a delete marker answers
/// GetObject's 404 (`x-amz-delete-marker`, the marker's version id), hidden like any missing key.
pub(crate) async fn open_copy_source(
    s3: &MucketS3,
    authz: &Authz,
    source: &SourceLocation,
    expected_owner: Option<&str>,
    conds: CopySourceConditions<'_>,
) -> S3Result<CopySourceObject> {
    let (key, version_id) = (source.key.as_str(), source.version_id.as_deref());
    let sel = copy_source_selector(&s3.store, version_id)?;
    let bucket = s3
        .store
        .get_bucket(&source.bucket)
        .await
        .map_err(to_s3_error)?;
    if let Some(expected_owner) = expected_owner {
        check_owner(expected_owner, &s3.account_id)?;
    }
    let extra: Vec<_> = version_id
        .map(|id| (ConditionKey::S3VersionId, id.to_owned()))
        .into_iter()
        .collect();
    authz.require(
        &bucket,
        copy_source_action(version_id.is_some()),
        Some(key),
        &extra,
    )?;
    let (version, reader) = s3
        .store
        .get_object(&bucket, key, &sel)
        .await
        .map_err(|e| {
            let err = match e {
                StoreError::DeleteMarker { explicit: true, .. } => s3_error!(
                    InvalidRequest,
                    "The source of a copy request may not specifically refer to a delete marker by version id."
                ),
                e => to_s3_error(e),
            };
            authz.hide_missing_key(&bucket, err)
        })?;
    conds.check(&version)?;
    let explicit = sel.is_explicit();
    Ok(CopySourceObject {
        version_id: version_header(bucket.versioning, &version.version_id, explicit),
        explicit,
        bucket,
        version,
        reader,
    })
}

pub(crate) fn check_copy_source_size(size: u64) -> S3Result<()> {
    if size > MAX_COPY_SOURCE_SIZE {
        return Err(s3_error!(
            InvalidRequest,
            "The specified copy source is larger than the maximum allowable size for a copy source: {MAX_COPY_SOURCE_SIZE}"
        ));
    }
    Ok(())
}

/// Streams `range` of an opened source into a new pending blob, computing MD5, CRC64NVME and
/// `algo` on the way.
pub(crate) async fn ingest_copy(
    store: &Store,
    reader: ObjectReader,
    range: Range<u64>,
    algo: Option<Algo>,
) -> S3Result<Ingested> {
    ingest_stream(
        store,
        reader.into_stream(range, READ_CHUNK),
        algo,
        S3Error::internal_error,
    )
    .await
}

const RANGE_FORM: &str = "The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy";

fn range_offset(digits: &str) -> S3Result<u64> {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(s3_error!(InvalidArgument, "{RANGE_FORM}"));
    }
    digits
        .parse()
        .map_err(|_| s3_error!(InvalidArgument, "{RANGE_FORM}"))
}

/// The bytes named by `x-amz-copy-source-range`: only `bytes=<first>-<last>` with
/// `first <= last < size`. A range starting past the source's end is `InvalidRequest`, one ending
/// past it `InvalidArgument`.
pub(crate) fn parse_copy_source_range(value: &str, size: u64) -> S3Result<Range<u64>> {
    let (first, last) = value
        .strip_prefix("bytes=")
        .and_then(|spec| spec.split_once('-'))
        .ok_or_else(|| s3_error!(InvalidArgument, "{RANGE_FORM}"))?;
    let (first, last) = (range_offset(first)?, range_offset(last)?);
    if first > last {
        return Err(s3_error!(InvalidArgument, "{RANGE_FORM}"));
    }
    if first > size {
        return Err(s3_error!(
            InvalidRequest,
            "Range specified is not valid for source object of size: {size}"
        ));
    }
    if last >= size {
        return Err(s3_error!(
            InvalidArgument,
            "Range specified is not valid for source object of size: {size}"
        ));
    }
    Ok(first..last + 1)
}

/// The bytes of the source one part copies: the requested range or the whole source, at most
/// 5 GiB.
pub(crate) fn copy_part_range(value: Option<&str>, size: u64) -> S3Result<Range<u64>> {
    let range = match value {
        Some(value) => parse_copy_source_range(value, size)?,
        None => 0..size,
    };
    check_copy_source_size(range.end - range.start)?;
    Ok(range)
}

pub(crate) async fn upload_part_copy(
    s3: &MucketS3,
    req: S3Request<UploadPartCopyInput>,
) -> S3Result<S3Response<UploadPartCopyOutput>> {
    let authz = authz(&req)?.clone();
    let input = req.input;
    check_upload_part_copy(&input)?;
    check_copy_source(&input.copy_source)?;
    let location = SourceLocation::of(&req.headers, &input.copy_source)?;
    let part_number = valid_part_number(input.part_number)?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    let (upload, _, _) = s3
        .store
        .list_parts(&bucket, &input.key, &input.upload_id, 0, 0)
        .await
        .map_err(to_s3_error)?;
    let upload_algo = upload_algorithm(&upload)?;

    let source = open_copy_source(
        s3,
        &authz,
        &location,
        input.expected_source_bucket_owner.as_deref(),
        CopySourceConditions {
            if_match: input.copy_source_if_match.as_ref(),
            if_none_match: input.copy_source_if_none_match.as_ref(),
            if_modified_since: input.copy_source_if_modified_since.as_ref(),
            if_unmodified_since: input.copy_source_if_unmodified_since.as_ref(),
        },
    )
    .await?;
    let range = copy_part_range(input.copy_source_range.as_deref(), source.version.size)?;
    let size = range.end - range.start;
    let Ingested {
        blob,
        checksum,
        crc64nvme,
    } = ingest_copy(&s3.store, source.reader, range, upload_algo).await?;
    let part = NewPart {
        blob,
        checksum: upload_algo.and(checksum.as_ref().map(|(_, value)| value.clone())),
        crc64nvme,
    };
    let info = s3
        .store
        .upload_part(&bucket, &input.key, &input.upload_id, part_number, part)
        .await
        .map_err(to_s3_error)?;
    tracing::debug!(
        source_bucket = %source.bucket.name,
        source_key = %source.version.key,
        bucket = %input.bucket,
        key = %input.key,
        part_number,
        size,
        "part copied"
    );

    let mut result = CopyPartResult {
        e_tag: Some(ETag::Strong(info.etag)),
        last_modified: Some(whole_seconds(info.last_modified)),
        ..Default::default()
    };
    if let Some((algo, value)) = checksum {
        set_output_checksum!(result, algo, value);
    }
    Ok(S3Response::new(UploadPartCopyOutput {
        copy_part_result: Some(result),
        copy_source_version_id: source.version_id,
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        ..Default::default()
    }))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Directive {
    Copy,
    Replace,
}

fn directive(value: Option<&str>, copy: &str, replace: &str, unknown: &str) -> S3Result<Directive> {
    match value {
        None => Ok(Directive::Copy),
        Some(v) if v == copy => Ok(Directive::Copy),
        Some(v) if v == replace => Ok(Directive::Replace),
        Some(_) => Err(s3_error!(InvalidArgument, "{unknown}")),
    }
}

pub(crate) async fn copy_object(
    s3: &MucketS3,
    req: S3Request<CopyObjectInput>,
) -> S3Result<S3Response<CopyObjectOutput>> {
    let authz = authz(&req)?.clone();
    let mut input = req.input;
    check_copy_object(&input, &s3.owner_id)?;
    website_redirect(input.website_redirect_location.as_deref())?;
    check_copy_source(&input.copy_source)?;
    let location = SourceLocation::of(&req.headers, &input.copy_source)?;
    let metadata = directive(
        input
            .metadata_directive
            .as_ref()
            .map(MetadataDirective::as_str),
        MetadataDirective::COPY,
        MetadataDirective::REPLACE,
        "Unknown metadata directive.",
    )?;
    let tagging = directive(
        input
            .tagging_directive
            .as_ref()
            .map(TaggingDirective::as_str),
        TaggingDirective::COPY,
        TaggingDirective::REPLACE,
        "Unknown tagging directive.",
    )?;
    let storage_class = stored_storage_class(input.storage_class.as_ref())?;
    let requested = input
        .checksum_algorithm
        .as_ref()
        .map(|a| requested_algorithm(a.as_str()))
        .transpose()?;
    let replaced_tags = match tagging {
        Directive::Replace => Some(header_tags(input.tagging.as_deref())?),
        Directive::Copy => None,
    };
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    if input.key.len() > MAX_KEY_LEN {
        return Err(s3_error!(KeyTooLongError));
    }

    let source = open_copy_source(
        s3,
        &authz,
        &location,
        input.expected_source_bucket_owner.as_deref(),
        CopySourceConditions {
            if_match: input.copy_source_if_match.as_ref(),
            if_none_match: input.copy_source_if_none_match.as_ref(),
            if_modified_since: input.copy_source_if_modified_since.as_ref(),
            if_unmodified_since: input.copy_source_if_unmodified_since.as_ref(),
        },
    )
    .await?;
    let unchanged = metadata == Directive::Copy
        && input.storage_class.is_none()
        && input.server_side_encryption.is_none()
        && input.website_redirect_location.is_none();
    if unchanged
        && !source.explicit
        && source.bucket.id == bucket.id
        && source.version.key == input.key
    {
        return Err(s3_error!(
            InvalidRequest,
            "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes."
        ));
    }
    if tagging == Directive::Copy
        && !source.version.meta.tags.is_empty()
        && !may_read_tags(
            &authz,
            &source.bucket,
            &source.version.key,
            location.version_id.as_deref(),
        )
    {
        return Err(s3_error!(AccessDenied));
    }
    if tagging == Directive::Copy && !source.version.meta.tags.is_empty() {
        authz.require(&bucket, "s3:PutObjectTagging", Some(&input.key), &[])?;
    }
    check_copy_source_size(source.version.size)?;

    let algo = match requested {
        Some(algo) => algo,
        None => source
            .version
            .meta
            .checksum
            .as_ref()
            .map(|stored| known_algo(&stored.algo))
            .transpose()?
            .unwrap_or(Algo::Crc64Nvme),
    };
    let tags = replaced_tags.unwrap_or_else(|| source.version.meta.tags.clone());
    let mut meta = match metadata {
        Directive::Replace => {
            input.content_encoding =
                sent_content_encoding(&req.extensions, input.content_encoding.take(), false);
            let meta = object_meta!(input, storage_class, tags, false);
            check_renderable(&meta)?;
            meta
        }
        Directive::Copy => {
            let mut headers = source.version.meta.headers.clone();
            headers.remove(WEBSITE_REDIRECT_LOCATION);
            if let Some(location) = input.website_redirect_location.take() {
                headers.insert(WEBSITE_REDIRECT_LOCATION.to_owned(), location);
            }
            ObjectMeta {
                content_type: source.version.meta.content_type.clone(),
                headers,
                user_meta: source.version.meta.user_meta.clone(),
                checksum: None,
                storage_class,
                tags,
            }
        }
    };
    let size = source.version.size;
    let Ingested { blob, checksum, .. } =
        ingest_copy(&s3.store, source.reader, 0..size, Some(algo)).await?;
    let (algo, value) = checksum.ok_or_else(|| {
        S3Error::internal_error(std::io::Error::other("copy computed no checksum"))
    })?;
    meta.checksum = Some(StoredChecksum {
        algo: algo.s3_name().to_owned(),
        value: value.clone(),
        kind: ChecksumKind::FullObject,
    });
    let Written {
        version,
        versioning,
    } = s3
        .store
        .put_object_if(&bucket, &input.key, blob, meta, WriteCondition::Always)
        .await
        .map_err(to_s3_error)?;
    tracing::debug!(
        source_bucket = %source.bucket.name,
        source_key = %source.version.key,
        bucket = %input.bucket,
        key = %input.key,
        size,
        "object copied"
    );

    let mut result = CopyObjectResult {
        e_tag: Some(ETag::Strong(version.etag.clone())),
        last_modified: Some(whole_seconds(version.last_modified)),
        ..Default::default()
    };
    set_output_checksum!(result, algo, value, ChecksumKind::FullObject);
    Ok(S3Response::new(CopyObjectOutput {
        copy_object_result: Some(result),
        copy_source_version_id: source.version_id,
        // A copy into a Suspended bucket answers x-amz-version-id: null, unlike PutObject, POST and
        // CompleteMultipartUpload (all observed).
        version_id: version_header(versioning, &version.version_id, false),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        ..Default::default()
    }))
}

#[cfg(test)]
mod tests {
    use std::fs::read_dir;
    use std::net::Ipv4Addr;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::TryStreamExt as _;
    use http::HeaderValue;
    use mucket_iam::{ACCOUNT_PLACEHOLDER, PeerInfo, Policy, PolicyKind};
    use mucket_store::{Completion, Deletion, NewPart, PendingBlob, StoreOptions};
    use s3s::S3ErrorCode;
    use tempfile::tempdir;
    use tokio::time::sleep;

    use super::*;
    use crate::S3Settings;

    fn raw_source(header: &str) -> S3Result<SourceLocation> {
        let source = CopySource::parse(header).unwrap();
        check_copy_source(&source)?;
        let mut headers = HeaderMap::new();
        headers.insert(COPY_SOURCE, HeaderValue::try_from(header).unwrap());
        SourceLocation::of(&headers, &source)
    }

    #[test]
    fn copy_source_version_ids() {
        let d = tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        let code = |id| {
            copy_source_selector(&store, Some(id))
                .err()
                .map(|e| e.code().as_str().to_owned())
        };
        assert_eq!(code("abc").as_deref(), Some("InvalidRequest"));
        assert_eq!(code("").as_deref(), Some("InvalidArgument"));
        assert_eq!(code("null"), None);
        assert!(copy_source_selector(&store, None).is_ok());
    }

    #[test]
    fn copy_source_parsing() {
        for (header, bucket, key, version_id) in [
            ("bkt/per%25cent", "bkt", "per%cent", None),
            ("bkt/que%3Fstion", "bkt", "que?stion", None),
            ("bkt/a+b", "bkt", "a b", None),
            ("bkt/a%2Bb", "bkt", "a+b", None),
            ("bkt/sp ace+x%20y", "bkt", "sp ace x y", None),
            ("/bkt/lead", "bkt", "lead", None),
            ("bkt/k%3FversionId%3Dabc", "bkt", "k?versionId=abc", None),
            ("bkt/sp%20ace/%C3%BC", "bkt", "sp ace/ü", None),
            ("bkt/k?versionId=abc", "bkt", "k", Some("abc")),
            ("bkt/k?versionId=null", "bkt", "k", Some("null")),
            ("bkt/a+b?versionId=v%2B1", "bkt", "a b", Some("v+1")),
            ("bkt/k?x=1", "bkt", "k?x=1", None),
            ("bkt/k?versionId", "bkt", "k?versionId", None),
        ] {
            let want = SourceLocation {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
                version_id: version_id.map(str::to_owned),
            };
            assert_eq!(raw_source(header).unwrap(), want, "{header}");
        }
        for header in ["bkt/k?x=1&versionId=abc", "bkt/k?x=1&y=2&versionId=abc"] {
            let err = raw_source(header).map(|_| ()).unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{header}");
        }
        let source = CopySource::parse("bkt/a+b").unwrap();
        assert_eq!(
            SourceLocation::of(&HeaderMap::new(), &source).unwrap().key,
            "a+b"
        );
        for header in [
            "arn:aws:s3:us-east-1:123456789012:accesspoint/my-ap/object/k",
            "arn:aws:s3-outposts:us-east-1:123456789012:outpost/op-01234567890123456/object/k",
        ] {
            let source = CopySource::parse(header).unwrap();
            let err = check_copy_source(&source).unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::NotImplemented, "{header}");
        }
    }

    #[test]
    fn copy_source_size_limit() {
        check_copy_source_size(5_368_709_120).unwrap();
        let err = check_copy_source_size(5_368_709_121).unwrap_err();
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
        assert_eq!(
            err.message(),
            Some(
                "The specified copy source is larger than the maximum allowable size for a copy source: 5368709120"
            )
        );
    }

    #[test]
    fn copy_source_ranges() {
        assert_eq!(parse_copy_source_range("bytes=0-4", 11).unwrap(), 0..5);
        assert_eq!(parse_copy_source_range("bytes=10-10", 11).unwrap(), 10..11);
        for form in [
            "bytes=5-",
            "0-4",
            "bytes=4-3",
            "bytes=-5",
            "bytes=0-1,3-4",
            "bytes=+1-2",
            "",
        ] {
            let err = parse_copy_source_range(form, 11).unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{form}");
            assert_eq!(err.message(), Some(RANGE_FORM), "{form}");
        }
        for (past, code) in [
            ("bytes=0-11", S3ErrorCode::InvalidArgument),
            ("bytes=11-12", S3ErrorCode::InvalidArgument),
            ("bytes=12-12", S3ErrorCode::InvalidRequest),
            ("bytes=16-20", S3ErrorCode::InvalidRequest),
        ] {
            let err = parse_copy_source_range(past, 11).unwrap_err();
            assert_eq!(*err.code(), code, "{past}");
            assert_eq!(
                err.message(),
                Some("Range specified is not valid for source object of size: 11")
            );
        }
    }

    #[test]
    fn copy_part_range_limit() {
        const GIB: u64 = 1 << 30;
        let size = 6 * GIB;
        assert_eq!(
            copy_part_range(Some("bytes=0-1048575"), size).unwrap(),
            0..1_048_576
        );
        assert_eq!(
            copy_part_range(Some("bytes=0-5368709119"), size).unwrap(),
            0..5 * GIB
        );
        for over in [Some("bytes=0-5368709120"), None] {
            let err = copy_part_range(over, size).unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::InvalidRequest, "{over:?}");
        }
        assert_eq!(copy_part_range(None, 5 * GIB).unwrap(), 0..5 * GIB);
    }

    async fn blob(store: &Store, bytes: &[u8]) -> PendingBlob {
        let mut writer = store.begin_blob().await.unwrap();
        writer.write(bytes).await.unwrap();
        writer.finish().await.unwrap()
    }

    async fn multipart(store: &Store, bucket: &Bucket, key: &str, bodies: &[Vec<u8>]) {
        let upload = store
            .create_upload(bucket, key, ObjectMeta::default(), None, "i".to_owned())
            .await
            .unwrap();
        let mut parts = Vec::new();
        for (n, body) in (1..).zip(bodies) {
            let part = NewPart {
                blob: blob(store, body).await,
                checksum: None,
                crc64nvme: String::new(),
            };
            let info = store
                .upload_part(bucket, key, &upload.upload_id, n, part)
                .await
                .unwrap();
            parts.push((n, info.etag));
        }
        let completion = Completion {
            parts,
            etag: format!("test-{}", bodies.len()),
            checksum: None,
            cond: WriteCondition::Always,
            min_part_size: 0,
        };
        store
            .complete_upload(bucket, key, &upload.upload_id, completion)
            .await
            .unwrap();
    }

    async fn read_all(store: &Store, bucket: &Bucket, key: &str) -> Vec<u8> {
        let (version, reader) = store
            .get_object(bucket, key, &VersionSelector::Latest)
            .await
            .unwrap();
        let chunks: Vec<_> = reader
            .into_stream(0..version.size, 7)
            .try_collect()
            .await
            .unwrap();
        chunks.concat()
    }

    fn no_conditions() -> CopySourceConditions<'static> {
        CopySourceConditions {
            if_match: None,
            if_none_match: None,
            if_modified_since: None,
            if_unmodified_since: None,
        }
    }

    /// The source is opened, then overwritten, deleted and its bucket removed before a byte is
    /// copied: the copy still gets the opened version's bytes, then the source's files go.
    #[tokio::test]
    async fn copy_survives_concurrent_source_delete() {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        let s3 = MucketS3::new(
            store.clone(),
            S3Settings {
                region: "us-east-1".to_owned(),
                account_id: "123456789012".to_owned(),
                default_public_access_block: true,
            },
        );
        let src = store.create_bucket("src").await.unwrap();
        let dst = store.create_bucket("dst").await.unwrap();
        let bodies = vec![vec![0x01; 300_000], vec![0x02; 5], vec![0x03; 70_000]];
        multipart(&store, &src, "mp", &bodies).await;
        store
            .put_object(
                &src,
                "single",
                blob(&store, b"single blob").await,
                ObjectMeta::default(),
            )
            .await
            .unwrap();

        let mut opened = Vec::new();
        for key in ["mp", "single"] {
            let source = SourceLocation {
                bucket: "src".to_owned(),
                key: key.to_owned(),
                version_id: None,
            };
            opened.push((
                key,
                open_copy_source(
                    &s3,
                    &Authz::root_for_tests(),
                    &source,
                    None,
                    no_conditions(),
                )
                .await
                .unwrap(),
            ));
        }
        for key in ["mp", "single"] {
            store
                .put_object(
                    &src,
                    key,
                    blob(&store, b"replacement").await,
                    ObjectMeta::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                store
                    .delete_object(&src, key, &VersionSelector::Latest)
                    .await
                    .unwrap(),
                Deletion::Plain { existed: true }
            );
        }
        store.delete_bucket("src").await.unwrap();

        for (key, source) in opened {
            let size = source.version.size;
            let ingested = ingest_copy(&store, source.reader, 0..size, Some(Algo::Crc32))
                .await
                .unwrap();
            store
                .put_object(&dst, key, ingested.blob, ObjectMeta::default())
                .await
                .unwrap();
        }
        assert_eq!(read_all(&store, &dst, "mp").await, bodies.concat());
        assert_eq!(read_all(&store, &dst, "single").await, b"single blob");
        let src_dir = dir.path().join("blobs").join(&src.uuid);
        let mut left = walk(&src_dir);
        for _ in 0..100 {
            if left.is_empty() {
                break;
            }
            sleep(Duration::from_millis(50)).await;
            left = walk(&src_dir);
        }
        assert!(left.is_empty(), "source blobs left behind: {left:?}");
    }

    /// A copy source naming a version carries `s3:VersionId`, so Allow and Deny statements
    /// conditioned on it both apply.
    #[tokio::test]
    async fn copy_source_version_conditions_see_the_version_id() {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        let account = "123456789012";
        let s3 = MucketS3::new(
            store.clone(),
            S3Settings {
                region: "us-east-1".to_owned(),
                account_id: account.to_owned(),
                default_public_access_block: false,
            },
        );
        let src = store.create_bucket("src").await.unwrap();
        store
            .put_object(&src, "k", blob(&store, b"x").await, ObjectMeta::default())
            .await
            .unwrap();
        let anonymous = Authz::anonymous(
            PeerInfo {
                addr: Ipv4Addr::LOCALHOST.into(),
                secure: false,
            },
            Arc::from(account),
        );
        let source = SourceLocation {
            bucket: "src".to_owned(),
            key: "k".to_owned(),
            version_id: Some("null".to_owned()),
        };
        let statement = |effect: &str, condition: &str| {
            format!(
                r#"{{"Effect":"{effect}","Principal":"*","Action":"s3:GetObjectVersion","Resource":"arn:aws:s3:::src/*"{condition}}}"#
            )
        };
        let equals = r#","Condition":{"StringEquals":{"s3:VersionId":"null"}}"#;
        let other = r#","Condition":{"StringEquals":{"s3:VersionId":"other"}}"#;
        let not_equals = r#","Condition":{"StringNotEquals":{"s3:VersionId":"null"}}"#;
        for (statements, allowed) in [
            (vec![statement("Allow", "")], true),
            (vec![statement("Allow", equals)], true),
            (vec![statement("Allow", other)], false),
            (
                vec![statement("Allow", ""), statement("Deny", equals)],
                false,
            ),
            (
                vec![statement("Allow", ""), statement("Deny", not_equals)],
                true,
            ),
        ] {
            let text = format!(
                r#"{{"Version":"2012-10-17","Statement":[{}]}}"#,
                statements.join(",")
            );
            let policy = Policy::parse(&text, PolicyKind::Bucket { bucket: "src" }, account)
                .unwrap()
                .to_json(ACCOUNT_PLACEHOLDER);
            let bucket = store.get_bucket("src").await.unwrap();
            store
                .set_bucket_policy(&bucket, Some(policy))
                .await
                .unwrap();
            let opened = open_copy_source(&s3, &anonymous, &source, None, no_conditions()).await;
            match opened {
                Ok(_) => assert!(allowed, "{text}"),
                Err(e) => {
                    assert!(!allowed, "{text}: {e:?}");
                    assert_eq!(*e.code(), S3ErrorCode::AccessDenied, "{text}");
                }
            }
        }
    }

    fn walk(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        for entry in read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(walk(&path));
            } else {
                out.push(path);
            }
        }
        out
    }
}
