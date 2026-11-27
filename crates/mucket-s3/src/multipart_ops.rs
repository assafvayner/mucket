use std::collections::HashMap;
use std::fmt::Write as _;

use http::header::HOST;
use mucket_store::{
    Bucket, ChecksumKind, Completion, NewPart, ObjectVersion, PartInfo, StoreError, StoredChecksum,
    Upload, UploadListQuery,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use s3s::crypto::{Checksum as _, Md5};
use s3s::dto::{
    AbortMultipartUploadInput, AbortMultipartUploadOutput, ChecksumAlgorithm, ChecksumType,
    CommonPrefix, CompleteMultipartUploadInput, CompleteMultipartUploadOutput,
    CreateMultipartUploadInput, CreateMultipartUploadOutput, ETag, Initiator,
    ListMultipartUploadsInput, ListMultipartUploadsOutput, ListPartsInput, ListPartsOutput,
    MultipartUpload, Part, StorageClass, UploadPartInput, UploadPartOutput,
};
use s3s::{S3Error, S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::checksum::{self, Algo, HeaderChecksums, set_output_checksum};
use crate::error::to_s3_error;
use crate::list_ops::{bucket_owner, parse_encoding, url_encode};
use crate::object_headers::{ObjectHeaders, whole_seconds, write_condition};
use crate::object_ops::{Ingested, MAX_KEY_LEN, header_tags, ingest_body, object_meta};
use crate::storage_class::stored_storage_class;
use crate::unsupported::{
    check_abort_multipart_upload, check_complete_multipart_upload, check_create_multipart_upload,
    check_list_multipart_uploads, check_list_parts, check_upload_part,
};

const MAX_PART_NUMBER: u32 = 10_000;
pub(crate) const MAX_PARTS: i32 = 1000;
const MAX_UPLOADS: i32 = 1000;
const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;
const MAX_OBJECT_SIZE: u64 = 5 * 1024 * 1024 * 1024 * 1024;

/// Characters of a key escaped in the `Location` of a completed upload: all but RFC 3986
/// unreserved ones.
const LOCATION_KEY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

pub(crate) async fn create_multipart_upload(
    s3: &MucketS3,
    req: S3Request<CreateMultipartUploadInput>,
) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
    let mut input = req.input;
    check_create_multipart_upload(&input)?;
    let storage_class = stored_storage_class(input.storage_class.as_ref())?;
    let tags = header_tags(input.tagging.as_deref())?;
    let checksum = checksum::multipart_checksum(
        input
            .checksum_algorithm
            .as_ref()
            .map(ChecksumAlgorithm::as_str),
        input.checksum_type.as_ref().map(ChecksumType::as_str),
    )?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    if input.key.len() > MAX_KEY_LEN {
        return Err(s3_error!(KeyTooLongError));
    }
    let meta = object_meta!(input, storage_class, tags);
    let upload = s3
        .store
        .create_upload(
            &bucket,
            &input.key,
            meta,
            checksum.map(|(algo, kind)| (algo.s3_name().to_owned(), kind)),
        )
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(CreateMultipartUploadOutput {
        bucket: Some(input.bucket),
        key: Some(input.key),
        upload_id: Some(upload.upload_id),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        checksum_algorithm: checksum
            .map(|(algo, _)| ChecksumAlgorithm::from_static(algo.s3_name())),
        checksum_type: checksum.map(|(_, kind)| ChecksumType::from_static(kind.as_str())),
        ..Default::default()
    }))
}

pub(crate) async fn upload_part(
    s3: &MucketS3,
    req: S3Request<UploadPartInput>,
) -> S3Result<S3Response<UploadPartOutput>> {
    let mut input = req.input;
    check_upload_part(&input)?;
    let part_number = u32::try_from(input.part_number)
        .ok()
        .filter(|n| (1..=MAX_PART_NUMBER).contains(n))
        .ok_or_else(|| {
            s3_error!(
                InvalidArgument,
                "Part number must be an integer between 1 and 10000, inclusive"
            )
        })?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    let requested = checksum::requested(&HeaderChecksums::from(&input), &req.headers)?;
    let (upload, _, _) = s3
        .store
        .list_parts(&bucket, &input.key, &input.upload_id, 0, 0)
        .await
        .map_err(to_s3_error)?;
    let upload_algo = upload_algorithm(&upload)?;
    if let (Some(expected), Some((claimed, _))) = (upload_algo, &requested)
        && expected != *claimed
    {
        return Err(checksum::type_mismatch(Some(expected), *claimed));
    }
    let Ingested {
        blob,
        checksum,
        crc64nvme,
    } = ingest_body(
        &s3.store,
        input.body.take(),
        input.content_length,
        input.content_md5.as_deref(),
        requested.as_ref(),
        upload_algo,
        req.trailing_headers.as_ref(),
    )
    .await?;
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
    let mut output = UploadPartOutput {
        e_tag: Some(ETag::Strong(info.etag)),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        ..Default::default()
    };
    if let Some((algo, value)) = checksum {
        set_output_checksum!(output, algo, value);
    }
    Ok(S3Response::new(output))
}

pub(crate) async fn abort_multipart_upload(
    s3: &MucketS3,
    req: S3Request<AbortMultipartUploadInput>,
) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
    let input = req.input;
    check_abort_multipart_upload(&input)?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .abort_upload(&bucket, &input.key, &input.upload_id)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(AbortMultipartUploadOutput::default()))
}

pub(crate) fn non_negative(value: Option<i32>, default: i32, name: &str) -> S3Result<i32> {
    match value {
        None => Ok(default),
        Some(n) if n < 0 => Err(s3_error!(
            InvalidArgument,
            "Argument {name} must be an integer between 0 and 2147483647"
        )),
        Some(n) => Ok(n),
    }
}

fn known_algorithm(name: &str) -> S3Result<Algo> {
    Algo::from_s3_name(name).ok_or_else(|| {
        S3Error::internal_error(std::io::Error::other(format!(
            "stored checksum algorithm {name:?} is unknown"
        )))
    })
}

/// The checksum algorithm the upload was created with.
fn upload_algorithm(upload: &Upload) -> S3Result<Option<Algo>> {
    upload
        .checksum
        .as_ref()
        .map(|(name, _)| known_algorithm(name))
        .transpose()
}

fn listed_part(part: PartInfo, algo: Option<Algo>) -> Part {
    let mut listed = Part {
        e_tag: Some(ETag::Strong(part.etag)),
        last_modified: Some(whole_seconds(part.last_modified)),
        part_number: Some(part.part_number as i32),
        size: Some(part.size as i64),
        ..Default::default()
    };
    if let (Some(algo), Some(value)) = (algo, part.checksum) {
        set_output_checksum!(listed, algo, value);
    }
    listed
}

pub(crate) async fn list_parts(
    s3: &MucketS3,
    req: S3Request<ListPartsInput>,
) -> S3Result<S3Response<ListPartsOutput>> {
    let input = req.input;
    check_list_parts(&input)?;
    let max_parts = non_negative(input.max_parts, MAX_PARTS, "max-parts")?.min(MAX_PARTS);
    let marker = non_negative(input.part_number_marker, 0, "part-number-marker")?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    let (upload, parts, truncated) = s3
        .store
        .list_parts(
            &bucket,
            &input.key,
            &input.upload_id,
            marker as u32,
            max_parts as u32,
        )
        .await
        .map_err(to_s3_error)?;
    let algo = upload_algorithm(&upload)?;
    let next_marker = parts.last().map(|p| p.part_number as i32);
    let owner = bucket_owner();
    Ok(S3Response::new(ListPartsOutput {
        bucket: Some(input.bucket),
        key: Some(input.key),
        upload_id: Some(input.upload_id),
        part_number_marker: Some(marker),
        next_part_number_marker: next_marker,
        max_parts: Some(max_parts),
        is_truncated: Some(truncated),
        checksum_algorithm: algo.map(|a| ChecksumAlgorithm::from_static(a.s3_name())),
        checksum_type: upload
            .checksum
            .as_ref()
            .map(|(_, kind)| ChecksumType::from_static(kind.as_str())),
        initiator: Some(Initiator {
            display_name: owner.display_name.clone(),
            id: owner.id.clone(),
        }),
        owner: Some(owner),
        storage_class: Some(StorageClass::from(
            upload
                .meta
                .storage_class
                .unwrap_or_else(|| StorageClass::STANDARD.to_owned()),
        )),
        parts: Some(
            parts
                .into_iter()
                .map(|part| listed_part(part, algo))
                .collect(),
        ),
        ..Default::default()
    }))
}

fn listed_upload(upload: Upload, encode: bool) -> MultipartUpload {
    let owner = bucket_owner();
    MultipartUpload {
        checksum_algorithm: upload
            .checksum
            .as_ref()
            .map(|(algo, _)| ChecksumAlgorithm::from(algo.clone())),
        checksum_type: upload
            .checksum
            .as_ref()
            .map(|(_, kind)| ChecksumType::from(kind.as_str().to_owned())),
        initiated: Some(whole_seconds(upload.initiated)),
        initiator: Some(Initiator {
            display_name: owner.display_name.clone(),
            id: owner.id.clone(),
        }),
        key: Some(if encode {
            url_encode(&upload.key)
        } else {
            upload.key
        }),
        owner: Some(owner),
        storage_class: Some(StorageClass::from(
            upload
                .meta
                .storage_class
                .unwrap_or_else(|| StorageClass::STANDARD.to_owned()),
        )),
        upload_id: Some(upload.upload_id),
    }
}

pub(crate) async fn list_multipart_uploads(
    s3: &MucketS3,
    req: S3Request<ListMultipartUploadsInput>,
) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
    let input = req.input;
    check_list_multipart_uploads(&input)?;
    let encode = parse_encoding(input.encoding_type.as_ref())?;
    let max_uploads = non_negative(input.max_uploads, MAX_UPLOADS, "max-uploads")?.min(MAX_UPLOADS);
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    let prefix = input.prefix.unwrap_or_default();
    let delimiter = input.delimiter.filter(|d| !d.is_empty());
    let key_marker = input.key_marker.filter(|m| !m.is_empty());
    let upload_id_marker = input.upload_id_marker.filter(|m| !m.is_empty());
    let page = s3
        .store
        .list_uploads(
            &bucket,
            UploadListQuery {
                prefix: prefix.clone(),
                delimiter: delimiter.clone(),
                key_marker: key_marker.clone(),
                upload_id_marker: upload_id_marker.clone(),
                max_uploads: max_uploads as u32,
            },
        )
        .await
        .map_err(to_s3_error)?;
    let text = |s: String| if encode { url_encode(&s) } else { s };
    Ok(S3Response::new(ListMultipartUploadsOutput {
        bucket: Some(input.bucket),
        prefix: Some(text(prefix)),
        delimiter: delimiter.map(text),
        key_marker: Some(text(key_marker.unwrap_or_default())),
        upload_id_marker: Some(upload_id_marker.unwrap_or_default()),
        next_key_marker: page.next_key_marker.map(text),
        next_upload_id_marker: page.next_upload_id_marker,
        max_uploads: Some(max_uploads),
        is_truncated: Some(page.is_truncated),
        encoding_type: input.encoding_type,
        uploads: Some(
            page.uploads
                .into_iter()
                .map(|u| listed_upload(u, encode))
                .collect(),
        ),
        common_prefixes: Some(
            page.common_prefixes
                .into_iter()
                .map(|p| CommonPrefix {
                    prefix: Some(text(p)),
                })
                .collect(),
        ),
        ..Default::default()
    }))
}

fn md5_bytes(etag: &str) -> S3Result<[u8; 16]> {
    let mut out = [0u8; 16];
    let valid = etag.len() == 32
        && out.iter_mut().enumerate().all(|(i, b)| {
            etag.get(2 * i..2 * i + 2)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .map(|v| *b = v)
                .is_some()
        });
    if !valid {
        return Err(S3Error::internal_error(std::io::Error::other(format!(
            "stored part ETag {etag:?} is not an MD5"
        ))));
    }
    Ok(out)
}

/// S3's multipart ETag: the MD5 of the listed parts' binary MD5s, a dash, and the part count.
fn multipart_etag(parts: &[&PartInfo]) -> S3Result<String> {
    let mut md5 = Md5::new();
    for part in parts {
        md5.update(&md5_bytes(&part.etag)?);
    }
    let mut etag = String::with_capacity(40);
    for b in md5.finalize() {
        let _ = write!(etag, "{b:02x}");
    }
    let _ = write!(etag, "-{}", parts.len());
    Ok(etag)
}

/// The listed `(part number, unquoted ETag)` pairs, in request order.
fn listed_parts(input: &CompleteMultipartUploadInput) -> S3Result<Vec<(u32, String)>> {
    let parts = input
        .multipart_upload
        .as_ref()
        .and_then(|m| m.parts.as_deref())
        .unwrap_or_default();
    if parts.is_empty() {
        return Err(s3_error!(MalformedXML));
    }
    let listed = parts
        .iter()
        .map(|p| match (p.part_number, &p.e_tag) {
            (Some(n), Some(etag)) => Ok((u32::try_from(n).unwrap_or(0), etag.value().to_owned())),
            _ => Err(s3_error!(MalformedXML)),
        })
        .collect::<S3Result<Vec<_>>>()?;
    if listed.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err(s3_error!(InvalidPartOrder));
    }
    Ok(listed)
}

fn location(host: Option<&str>, bucket: &str, key: &str) -> String {
    let host = host.unwrap_or_default();
    let key = utf8_percent_encode(key, LOCATION_KEY);
    if host
        .strip_prefix(bucket)
        .is_some_and(|rest| rest.starts_with('.'))
    {
        format!("http://{host}/{key}")
    } else {
        format!("http://{host}/{bucket}/{key}")
    }
}

fn completed_output(
    version: ObjectVersion,
    bucket: String,
    location: String,
) -> S3Result<CompleteMultipartUploadOutput> {
    let mut output = CompleteMultipartUploadOutput {
        bucket: Some(bucket),
        key: Some(version.key),
        location: Some(location),
        e_tag: Some(ETag::Strong(version.etag)),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        ..Default::default()
    };
    if let Some(stored) = version.meta.checksum {
        let algo = known_algorithm(&stored.algo)?;
        set_output_checksum!(output, algo, stored.value, stored.kind);
    }
    Ok(output)
}

/// The object a previous Complete of this upload produced from the same parts, for a retried
/// Complete.
async fn retried(
    s3: &MucketS3,
    bucket: &Bucket,
    key: &str,
    upload_id: &str,
    parts: &[(u32, String)],
    claims: &CompleteClaims<'_>,
) -> S3Result<ObjectVersion> {
    let version = s3
        .store
        .retried_completion(bucket, key, upload_id, parts)
        .await
        .map_err(to_s3_error)?
        .ok_or_else(|| s3_error!(NoSuchUpload))?;
    if let Some(stored) = &version.meta.checksum {
        claims.check_kind(stored.kind)?;
        if let Some((algo, value)) = claims.object
            && algo.s3_name() == stored.algo
            && value != stored.value
        {
            return Err(bad_object_checksum(algo));
        }
    }
    Ok(version)
}

/// The checksum named among `fields`, if any; more than one is `InvalidRequest`.
fn single_checksum(fields: [(Algo, Option<&String>); 5]) -> S3Result<Option<(Algo, &str)>> {
    let mut named = fields
        .into_iter()
        .filter_map(|(algo, value)| value.map(|v| (algo, v.as_str())));
    let first = named.next();
    if named.next().is_some() {
        return Err(checksum::multiple_checksums());
    }
    Ok(first)
}

macro_rules! named_checksums {
    ($x:expr) => {{
        let x = $x;
        [
            (Algo::Crc32, x.checksum_crc32.as_ref()),
            (Algo::Crc32c, x.checksum_crc32c.as_ref()),
            (Algo::Crc64Nvme, x.checksum_crc64nvme.as_ref()),
            (Algo::Sha1, x.checksum_sha1.as_ref()),
            (Algo::Sha256, x.checksum_sha256.as_ref()),
        ]
    }};
}

/// The checksums a CompleteMultipartUpload request states.
struct CompleteClaims<'a> {
    /// One entry per listed part, in request order.
    parts: Vec<Option<(Algo, &'a str)>>,
    /// The `x-amz-checksum-<algorithm>` header.
    object: Option<(Algo, &'a str)>,
    /// The `x-amz-checksum-type` header.
    kind: Option<ChecksumKind>,
}

impl<'a> CompleteClaims<'a> {
    fn new(input: &'a CompleteMultipartUploadInput) -> S3Result<Self> {
        let parts = input
            .multipart_upload
            .as_ref()
            .and_then(|m| m.parts.as_deref())
            .unwrap_or_default()
            .iter()
            .map(|p| single_checksum(named_checksums!(p)))
            .collect::<S3Result<_>>()?;
        Ok(Self {
            parts,
            object: single_checksum(named_checksums!(input))?,
            kind: input
                .checksum_type
                .as_ref()
                .map(|t| checksum::parse_kind(t.as_str()))
                .transpose()?,
        })
    }

    fn check_kind(&self, kind: ChecksumKind) -> S3Result<()> {
        match self.kind {
            Some(claimed) if claimed != kind => Err(s3_error!(
                BadDigest,
                "The upload was created using the {} checksum mode. The complete request must use the same checksum mode.",
                kind.as_str()
            )),
            _ => Ok(()),
        }
    }
}

fn bad_object_checksum(algo: Algo) -> S3Error {
    s3_error!(
        BadDigest,
        "The {} you specified did not match the calculated checksum.",
        algo.s3_name()
    )
}

/// The object checksum of a Complete, from the stored part checksums, after checking the
/// request's claims against them. An upload created without an algorithm gets a full-object
/// CRC64NVME; the other algorithms' object headers are then accepted unchecked, as S3 does.
fn completed_checksum(
    upload: Option<(Algo, ChecksumKind)>,
    parts: &[&PartInfo],
    claims: &CompleteClaims<'_>,
) -> S3Result<StoredChecksum> {
    let (algo, kind, value) = match upload {
        None => {
            if let Some((claimed, _)) = claims.parts.iter().flatten().next() {
                return Err(checksum::type_mismatch(None, *claimed));
            }
            claims.check_kind(ChecksumKind::FullObject)?;
            let crcs: Vec<(&str, u64)> = parts
                .iter()
                .map(|p| (p.crc64nvme.as_str(), p.size))
                .collect();
            let value = checksum::combine(Algo::Crc64Nvme, &crcs)?;
            (Algo::Crc64Nvme, ChecksumKind::FullObject, value)
        }
        Some((algo, kind)) => {
            claims.check_kind(kind)?;
            let values = parts
                .iter()
                .map(|p| {
                    p.checksum.as_deref().ok_or_else(|| {
                        S3Error::internal_error(std::io::Error::other(format!(
                            "part {} has no {} checksum",
                            p.part_number,
                            algo.s3_name()
                        )))
                    })
                })
                .collect::<S3Result<Vec<&str>>>()?;
            for ((claim, value), part) in claims.parts.iter().zip(&values).zip(parts) {
                match claim {
                    None if kind == ChecksumKind::Composite => {
                        return Err(s3_error!(
                            InvalidRequest,
                            "The upload was created using a {} checksum. The complete request must include the checksum for each part. It was missing for part {} in the request.",
                            algo.s3_name().to_ascii_lowercase(),
                            part.part_number
                        ));
                    }
                    Some((claimed, _)) if *claimed != algo => {
                        return Err(checksum::type_mismatch(Some(algo), *claimed));
                    }
                    Some((_, claimed)) if claimed != value => return Err(s3_error!(InvalidPart)),
                    _ => {}
                }
            }
            let value = match kind {
                ChecksumKind::Composite => checksum::composite(algo, &values)?,
                ChecksumKind::FullObject => {
                    let listed: Vec<(&str, u64)> = values
                        .iter()
                        .zip(parts)
                        .map(|(v, p)| (*v, p.size))
                        .collect();
                    checksum::combine(algo, &listed)?
                }
            };
            if let Some((claimed, _)) = claims.object
                && claimed != algo
            {
                return Err(checksum::type_mismatch(Some(algo), claimed));
            }
            (algo, kind, value)
        }
    };
    if let Some((claimed, claimed_value)) = claims.object
        && claimed == algo
        && claimed_value != value
    {
        return Err(bad_object_checksum(algo));
    }
    Ok(StoredChecksum {
        algo: algo.s3_name().to_owned(),
        value,
        kind,
    })
}

pub(crate) async fn complete_multipart_upload(
    s3: &MucketS3,
    req: S3Request<CompleteMultipartUploadInput>,
) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
    let input = req.input;
    check_complete_multipart_upload(&input)?;
    let listed = listed_parts(&input)?;
    let claims = CompleteClaims::new(&input)?;
    let cond = write_condition(input.if_match.as_ref(), input.if_none_match.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    let location = location(
        req.headers.get(HOST).and_then(|h| h.to_str().ok()),
        &input.bucket,
        &input.key,
    );
    let key = &input.key;
    let id = &input.upload_id;

    let (upload, stored) = match s3
        .store
        .list_parts(&bucket, key, id, 0, MAX_PART_NUMBER)
        .await
    {
        Ok((upload, parts, _)) => (upload, parts),
        Err(StoreError::NoSuchUpload) => {
            let version = retried(s3, &bucket, key, id, &listed, &claims).await?;
            let output = completed_output(version, input.bucket, location)?;
            return Ok(S3Response::new(output));
        }
        Err(e) => return Err(to_s3_error(e)),
    };
    let by_number: HashMap<u32, &PartInfo> = stored.iter().map(|p| (p.part_number, p)).collect();
    let parts = listed
        .iter()
        .map(|(n, etag)| {
            by_number
                .get(n)
                .copied()
                .filter(|p| p.etag == *etag)
                .ok_or_else(|| s3_error!(InvalidPart))
        })
        .collect::<S3Result<Vec<&PartInfo>>>()?;
    if let Some((_, init)) = parts.split_last()
        && init.iter().any(|p| p.size < MIN_PART_SIZE)
    {
        return Err(s3_error!(EntityTooSmall));
    }
    let total: u64 = parts.iter().map(|p| p.size).sum();
    if total > MAX_OBJECT_SIZE {
        return Err(s3_error!(EntityTooLarge));
    }
    if input
        .mpu_object_size
        .is_some_and(|declared| u64::try_from(declared).ok() != Some(total))
    {
        return Err(s3_error!(
            InvalidRequest,
            "The provided 'x-amz-mp-object-size' header value does not match the object size"
        ));
    }
    let upload_checksum = upload_algorithm(&upload)?.zip(upload.checksum.map(|(_, kind)| kind));
    let checksum = completed_checksum(upload_checksum, &parts, &claims)?;
    let retry_parts = listed.clone();
    let completion = Completion {
        etag: multipart_etag(&parts)?,
        checksum: Some(checksum),
        parts: listed,
        cond,
        min_part_size: MIN_PART_SIZE,
    };
    let version = match s3.store.complete_upload(&bucket, key, id, completion).await {
        Ok(version) => version,
        Err(StoreError::NoSuchUpload) => {
            retried(s3, &bucket, key, id, &retry_parts, &claims).await?
        }
        Err(e) => return Err(to_s3_error(e)),
    };
    let output = completed_output(version, input.bucket, location)?;
    Ok(S3Response::new(output))
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64;

    use super::*;
    use crate::checksum::Hasher;

    const BODIES: [&[u8]; 2] = [b"hello", b" world"];

    fn digest(algo: Algo, bytes: &[u8]) -> String {
        let mut hasher = Hasher::new(algo);
        hasher.update(bytes);
        hasher.finish_base64()
    }

    fn parts(algo: Option<Algo>) -> Vec<PartInfo> {
        BODIES
            .iter()
            .enumerate()
            .map(|(i, body)| PartInfo {
                part_number: i as u32 + 1,
                size: body.len() as u64,
                etag: String::new(),
                last_modified: UNIX_EPOCH,
                checksum: algo.map(|a| digest(a, body)),
                crc64nvme: digest(Algo::Crc64Nvme, body),
            })
            .collect()
    }

    fn claims(parts: Vec<Option<(Algo, &str)>>) -> CompleteClaims<'_> {
        CompleteClaims {
            parts,
            object: None,
            kind: None,
        }
    }

    fn code(result: S3Result<StoredChecksum>) -> String {
        result.unwrap_err().code().as_str().to_owned()
    }

    #[test]
    fn completed_checksum_matrix() {
        use ChecksumKind::{Composite, FullObject};
        for (algo, kind) in [
            (Algo::Crc32, Composite),
            (Algo::Crc32, FullObject),
            (Algo::Crc32c, Composite),
            (Algo::Crc32c, FullObject),
            (Algo::Crc64Nvme, FullObject),
            (Algo::Sha1, Composite),
            (Algo::Sha256, Composite),
        ] {
            let what = format!("{algo:?} {kind:?}");
            let stored = parts(Some(algo));
            let refs: Vec<&PartInfo> = stored.iter().collect();
            let values: Vec<&str> = stored
                .iter()
                .map(|p| p.checksum.as_deref().unwrap())
                .collect();
            let expected = match kind {
                Composite => {
                    let mut concat = Vec::new();
                    for v in &values {
                        concat.extend(BASE64.decode(v).unwrap());
                    }
                    format!("{}-2", digest(algo, &concat))
                }
                FullObject => digest(algo, &BODIES.concat()),
            };
            let all = claims(values.iter().map(|v| Some((algo, *v))).collect());
            let done = completed_checksum(Some((algo, kind)), &refs, &all).unwrap();
            assert_eq!(done.algo, algo.s3_name(), "{what}");
            assert_eq!(done.kind, kind, "{what}");
            assert_eq!(done.value, expected, "{what}");

            let missing = claims(vec![Some((algo, values[0])), None]);
            let result = completed_checksum(Some((algo, kind)), &refs, &missing);
            match kind {
                Composite => assert_eq!(code(result), "InvalidRequest", "{what}"),
                FullObject => assert_eq!(result.unwrap().value, expected, "{what}"),
            }

            let other = if algo == Algo::Crc32 {
                Algo::Sha1
            } else {
                Algo::Crc32
            };
            let foreign = claims(vec![Some((algo, values[0])), Some((other, values[1]))]);
            assert_eq!(
                code(completed_checksum(Some((algo, kind)), &refs, &foreign)),
                "InvalidRequest",
                "{what}"
            );
            let wrong = claims(vec![Some((algo, values[1])), Some((algo, values[1]))]);
            assert_eq!(
                code(completed_checksum(Some((algo, kind)), &refs, &wrong)),
                "InvalidPart",
                "{what}"
            );

            let mut header = claims(values.iter().map(|v| Some((algo, *v))).collect());
            header.object = Some((algo, expected.as_str()));
            assert!(
                completed_checksum(Some((algo, kind)), &refs, &header).is_ok(),
                "{what}"
            );
            header.object = Some((algo, values[0]));
            assert_eq!(
                code(completed_checksum(Some((algo, kind)), &refs, &header)),
                "BadDigest",
                "{what}"
            );

            let mut mode = claims(values.iter().map(|v| Some((algo, *v))).collect());
            mode.kind = Some(kind);
            assert!(
                completed_checksum(Some((algo, kind)), &refs, &mode).is_ok(),
                "{what}"
            );
            mode.kind = Some(if kind == Composite {
                FullObject
            } else {
                Composite
            });
            assert_eq!(
                code(completed_checksum(Some((algo, kind)), &refs, &mode)),
                "BadDigest",
                "{what}"
            );
        }
    }

    #[test]
    fn completed_checksum_without_algorithm() {
        let stored = parts(None);
        let refs: Vec<&PartInfo> = stored.iter().collect();
        let crc64 = digest(Algo::Crc64Nvme, &BODIES.concat());
        let done = completed_checksum(None, &refs, &claims(vec![None, None])).unwrap();
        assert_eq!(
            done,
            StoredChecksum {
                algo: "CRC64NVME".to_owned(),
                value: crc64.clone(),
                kind: ChecksumKind::FullObject,
            }
        );

        for algo in [Algo::Crc32, Algo::Crc32c, Algo::Sha1, Algo::Sha256] {
            let mut ignored = claims(vec![None, None]);
            ignored.object = Some((algo, "not checked"));
            assert_eq!(
                completed_checksum(None, &refs, &ignored).unwrap().value,
                crc64,
                "{algo:?}"
            );
        }
        let mut right = claims(vec![None, None]);
        right.object = Some((Algo::Crc64Nvme, crc64.as_str()));
        assert!(completed_checksum(None, &refs, &right).is_ok());
        let mut wrong = claims(vec![None, None]);
        wrong.object = Some((Algo::Crc64Nvme, "AAAAAAAAAAA="));
        assert_eq!(code(completed_checksum(None, &refs, &wrong)), "BadDigest");

        let part = claims(vec![Some((Algo::Crc32, "AAAAAA==")), None]);
        assert_eq!(
            code(completed_checksum(None, &refs, &part)),
            "InvalidRequest"
        );
        let mut composite = claims(vec![None, None]);
        composite.kind = Some(ChecksumKind::Composite);
        assert_eq!(
            code(completed_checksum(None, &refs, &composite)),
            "BadDigest"
        );
        composite.kind = Some(ChecksumKind::FullObject);
        assert!(completed_checksum(None, &refs, &composite).is_ok());
    }

    #[test]
    fn location_is_path_or_virtual_host_style() {
        assert_eq!(
            location(Some("localhost:9000"), "b", "dir/a b"),
            "http://localhost:9000/b/dir%2Fa%20b"
        );
        assert_eq!(
            location(Some("b.s3.example.com"), "b", "k"),
            "http://b.s3.example.com/k"
        );
        assert_eq!(
            location(Some("bb.example.com"), "b", "k"),
            "http://bb.example.com/b/k"
        );
    }
}
