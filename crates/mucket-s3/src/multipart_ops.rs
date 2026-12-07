use std::collections::HashMap;
use std::fmt::Write as _;

use http::header::HOST;
use mucket_iam::Caller;
use mucket_store::{
    Bucket, ChecksumKind, Completion, NULL_VERSION_ID, NewPart, PartInfo, StoreError,
    StoredChecksum, Upload, UploadListQuery, Written,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use s3s::crypto::{Checksum as _, Md5};
use s3s::dto::{
    AbortMultipartUploadInput, AbortMultipartUploadOutput, ChecksumAlgorithm, ChecksumType,
    CommonPrefix, CompleteMultipartUploadInput, CompleteMultipartUploadOutput,
    CreateMultipartUploadInput, CreateMultipartUploadOutput, ETag, Initiator,
    ListMultipartUploadsInput, ListMultipartUploadsOutput, ListPartsInput, ListPartsOutput,
    MultipartUpload, Part, UploadPartInput, UploadPartOutput,
};
use s3s::{S3Error, S3ErrorCode, S3Request, S3Response, S3Result, s3_error};

use crate::access::authz;
use crate::checksum::{self, Algo, HeaderChecksums, set_output_checksum};
use crate::error::to_s3_error;
use crate::list_ops::{bucket_owner, parse_encoding, url_encode};
use crate::object_headers::{
    ObjectHeaders, check_renderable, known_algo, sent_content_encoding, website_redirect,
    whole_seconds, write_condition,
};
use crate::object_ops::{
    Ingested, MAX_KEY_LEN, check_content_md5_not_empty, header_tags, ingest_body, object_meta,
};
use crate::storage_class::{reported_storage_class, stored_storage_class};
use crate::unsupported::{
    check_abort_multipart_upload, check_complete_multipart_upload, check_create_multipart_upload,
    check_list_multipart_uploads, check_list_parts, check_upload_part,
};
use crate::{MucketS3, OWNER_DISPLAY_NAME};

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
    let initiator = initiator_tag(authz(&req)?.caller());
    let mut input = req.input;
    check_create_multipart_upload(&input, &s3.owner_id)?;
    website_redirect(input.website_redirect_location.as_deref())?;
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
    input.content_encoding =
        sent_content_encoding(&req.extensions, input.content_encoding.take(), false);
    let meta = object_meta!(input, storage_class, tags, false);
    check_renderable(&meta)?;
    let upload = s3
        .store
        .create_upload(
            &bucket,
            &input.key,
            meta,
            checksum.map(|(algo, kind)| (algo.s3_name().to_owned(), kind)),
            initiator,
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

const ROOT_INITIATOR: &str = "root";
const ANONYMOUS_INITIATOR: &str = "anonymous";

/// The stored, account-free form of the principal that creates an upload; `reported_initiator`
/// renders it with the account id of the running server.
fn initiator_tag(caller: &Caller) -> String {
    match caller {
        Caller::Root => ROOT_INITIATOR.to_owned(),
        Caller::Anonymous => ANONYMOUS_INITIATOR.to_owned(),
        Caller::User { name, .. } => format!("user/{name}"),
        Caller::Role { role, session, .. } => format!("assumed-role/{role}/{session}"),
    }
}

/// Root and anonymous uploads report the account as the bucket owner does; an IAM principal its
/// ARN, without a display name. A tag of no known form is an `InternalError`.
fn reported_initiator(s3: &MucketS3, tag: &str) -> S3Result<Initiator> {
    let (id, display_name) = match tag {
        ROOT_INITIATOR | ANONYMOUS_INITIATOR => {
            (s3.owner_id.clone(), Some(OWNER_DISPLAY_NAME.to_owned()))
        }
        _ if tag.starts_with("user/") => (format!("arn:aws:iam::{}:{tag}", s3.account_id), None),
        _ if tag.starts_with("assumed-role/") => {
            (format!("arn:aws:sts::{}:{tag}", s3.account_id), None)
        }
        _ => {
            tracing::error!(initiator = tag, "stored upload initiator has no known form");
            return Err(s3_error!(InternalError));
        }
    };
    Ok(Initiator {
        id: Some(id),
        display_name,
    })
}

pub(crate) fn valid_part_number(n: i32) -> S3Result<u32> {
    u32::try_from(n)
        .ok()
        .filter(|n| (1..=MAX_PART_NUMBER).contains(n))
        .ok_or_else(|| {
            s3_error!(
                InvalidArgument,
                "Part number must be an integer between 1 and 10000, inclusive"
            )
        })
}

pub(crate) async fn upload_part(
    s3: &MucketS3,
    req: S3Request<UploadPartInput>,
) -> S3Result<S3Response<UploadPartOutput>> {
    let mut input = req.input;
    check_upload_part(&input)?;
    check_content_md5_not_empty(&req.headers)?;
    let part_number = valid_part_number(input.part_number)?;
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
    match (upload_algo, &requested) {
        (Some(expected), Some((claimed, _))) if expected != *claimed => {
            return Err(checksum::type_mismatch(Some(expected), *claimed));
        }
        (Some(Algo::Sha256), None) => {
            return Err(s3_error!(
                InvalidRequest,
                "The upload was created using a sha256 checksum. The part request must include the checksum."
            ));
        }
        _ => {}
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

/// The checksum algorithm the upload was created with.
pub(crate) fn upload_algorithm(upload: &Upload) -> S3Result<Option<Algo>> {
    upload
        .checksum
        .as_ref()
        .map(|(name, _)| known_algo(name))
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
    let authz = authz(&req)?.clone();
    let input = req.input;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    if let Some(denial) = authz.unless_initiator() {
        // A missing upload is NoSuchUpload before the denial (observed): upload ids are
        // unguessable, so this tells nothing about another caller's uploads.
        let initiator = match s3
            .store
            .list_parts(&bucket, &input.key, &input.upload_id, 0, 0)
            .await
        {
            Ok((upload, ..)) => upload.initiator,
            Err(e @ StoreError::NoSuchUpload) => return Err(to_s3_error(e)),
            Err(e) => {
                tracing::error!(error = %e, "looking up an upload's initiator");
                return Err(s3_error!(InternalError));
            }
        };
        // The tag names a user, not a unique id Mucket lacks: a user recreated under the same
        // name passes as the initiator of the old user's uploads (unverified).
        if initiator != initiator_tag(authz.caller()) {
            return Err(denial);
        }
    }
    check_list_parts(&input)?;
    let max_parts = non_negative(input.max_parts, MAX_PARTS, "max-parts")?.min(MAX_PARTS);
    let marker = non_negative(input.part_number_marker, 0, "part-number-marker")?;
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
    let next_marker = parts
        .last()
        .map(|p| p.part_number as i32)
        .or((max_parts == 0).then_some(0));
    let owner = bucket_owner(s3);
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
        initiator: Some(reported_initiator(s3, &upload.initiator)?),
        owner: Some(owner),
        storage_class: Some(reported_storage_class(upload.meta.storage_class.as_deref())),
        parts: Some(
            parts
                .into_iter()
                .map(|part| listed_part(part, algo))
                .collect(),
        ),
        ..Default::default()
    }))
}

fn listed_upload(s3: &MucketS3, upload: Upload, encode: bool) -> S3Result<MultipartUpload> {
    let owner = bucket_owner(s3);
    Ok(MultipartUpload {
        checksum_algorithm: upload
            .checksum
            .as_ref()
            .map(|(algo, _)| ChecksumAlgorithm::from(algo.clone())),
        checksum_type: upload
            .checksum
            .as_ref()
            .map(|(_, kind)| ChecksumType::from(kind.as_str().to_owned())),
        initiated: Some(whole_seconds(upload.initiated)),
        initiator: Some(reported_initiator(s3, &upload.initiator)?),
        key: Some(if encode {
            url_encode(&upload.key)
        } else {
            upload.key
        }),
        owner: Some(owner),
        storage_class: Some(reported_storage_class(upload.meta.storage_class.as_deref())),
        upload_id: Some(upload.upload_id),
    })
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
    let (next_key_marker, next_upload_id_marker) = match page.next_key_marker {
        Some(key) if page.is_truncated || !page.uploads.is_empty() => {
            (text(key), page.next_upload_id_marker)
        }
        _ => (String::new(), Some(String::new())),
    };
    Ok(S3Response::new(ListMultipartUploadsOutput {
        bucket: Some(input.bucket),
        prefix: Some(text(prefix)),
        delimiter: delimiter.map(text),
        key_marker: Some(text(key_marker.unwrap_or_default())),
        upload_id_marker: Some(upload_id_marker.unwrap_or_default()),
        next_key_marker: Some(next_key_marker),
        next_upload_id_marker,
        max_uploads: Some(max_uploads),
        is_truncated: Some(page.is_truncated),
        encoding_type: input.encoding_type,
        uploads: Some(
            page.uploads
                .into_iter()
                .map(|u| listed_upload(s3, u, encode))
                .collect::<S3Result<_>>()?,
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

/// S3 answers a Complete that wrote the null version without `x-amz-version-id`, and a retried
/// Complete without the object checksum.
fn completed_output(
    bucket: &Bucket,
    Written { version, .. }: Written,
    location: String,
    with_checksum: bool,
) -> S3Result<CompleteMultipartUploadOutput> {
    let mut output = CompleteMultipartUploadOutput {
        bucket: Some(bucket.name.clone()),
        key: Some(version.key),
        location: Some(location),
        e_tag: Some(ETag::Strong(version.etag)),
        version_id: (version.version_id != NULL_VERSION_ID).then_some(version.version_id),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        ..Default::default()
    };
    if let Some(stored) = version.meta.checksum.filter(|_| with_checksum) {
        let algo = known_algo(&stored.algo)?;
        set_output_checksum!(output, algo, stored.value, stored.kind);
    }
    Ok(output)
}

/// The answer to a retried Complete: the version a previous Complete of this upload produced
/// from exactly the listed parts, as committed. As S3 does, its checksum claims are not checked
/// and any other part list is `NoSuchUpload`, the upload being gone.
async fn retried(
    s3: &MucketS3,
    bucket: &Bucket,
    key: &str,
    upload_id: &str,
    parts: &[(u32, String)],
    location: String,
) -> S3Result<CompleteMultipartUploadOutput> {
    let version = s3
        .store
        .retried_completion(bucket, key, upload_id, parts)
        .await
        .map_err(to_s3_error)?
        .ok_or_else(|| s3_error!(NoSuchUpload))?;
    let written = Written {
        version,
        versioning: bucket.versioning,
    };
    completed_output(bucket, written, location, false)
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

/// An object-level checksum claim in canonical base64, keeping a composite `-N` suffix. A value
/// that is no digest of `algo` is `InvalidRequest`, as S3 answers a malformed composite header.
fn canonical_object_value(algo: Algo, value: &str) -> S3Result<String> {
    let (digest, suffix) = match value.rsplit_once('-') {
        Some((digest, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => {
            (digest, Some(n))
        }
        _ => (value, None),
    };
    let canonical = checksum::canonical_value(algo, digest)?;
    Ok(match suffix {
        Some(n) => format!("{canonical}-{n}"),
        None => canonical,
    })
}

/// The checksums a CompleteMultipartUpload request states, in canonical base64.
struct CompleteClaims {
    /// One entry per listed part, in request order.
    parts: Vec<Option<(Algo, String)>>,
    /// The `x-amz-checksum-<algorithm>` header.
    object: Option<(Algo, String)>,
    /// The `x-amz-checksum-type` header.
    kind: Option<ChecksumKind>,
}

impl CompleteClaims {
    /// A part or object claim that is no digest of its algorithm is `InvalidRequest`.
    fn new(input: &CompleteMultipartUploadInput) -> S3Result<Self> {
        let parts = input
            .multipart_upload
            .as_ref()
            .and_then(|m| m.parts.as_deref())
            .unwrap_or_default()
            .iter()
            .map(|p| {
                single_checksum(named_checksums!(p))?
                    .map(|(algo, value)| Ok((algo, checksum::canonical_value(algo, value)?)))
                    .transpose()
            })
            .collect::<S3Result<_>>()?;
        Ok(Self {
            parts,
            object: single_checksum(named_checksums!(input))?
                .map(|(algo, value)| canonical_object_value(algo, value).map(|v| (algo, v)))
                .transpose()?,
            kind: input
                .checksum_type
                .as_ref()
                .map(|t| checksum::parse_kind(t.as_str()))
                .transpose()?,
        })
    }

    /// A claimed type other than the upload's is `code`.
    fn check_kind(&self, kind: ChecksumKind, code: S3ErrorCode) -> S3Result<()> {
        match self.kind {
            Some(claimed) if claimed != kind => Err(S3Error::with_message(
                code,
                format!(
                    "The upload was created using the {} checksum mode. The complete request must use the same checksum mode.",
                    kind.as_str()
                ),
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

/// The object checksum of the listed parts, from their stored checksums. An upload created
/// without an algorithm gets a full-object CRC64NVME.
fn object_checksum(
    upload: Option<(Algo, ChecksumKind)>,
    parts: &[&PartInfo],
) -> S3Result<StoredChecksum> {
    let Some((algo, kind)) = upload else {
        let crcs: Vec<(&str, u64)> = parts
            .iter()
            .map(|p| (p.crc64nvme.as_str(), p.size))
            .collect();
        return Ok(StoredChecksum {
            algo: Algo::Crc64Nvme.s3_name().to_owned(),
            value: checksum::combine(Algo::Crc64Nvme, &crcs)?,
            kind: ChecksumKind::FullObject,
        });
    };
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
    Ok(StoredChecksum {
        algo: algo.s3_name().to_owned(),
        value,
        kind,
    })
}

/// Checks a Complete request's checksum claims against the upload's algorithm and type, the
/// listed parts' stored checksums (`(part number, value)`, request order) and the object
/// checksum. For an upload created without an algorithm, a part checksum is `InvalidPart` and
/// object headers in algorithms other than CRC64NVME are accepted unchecked, as S3 does.
fn verify_claims(
    upload: Option<(Algo, ChecksumKind)>,
    parts: &[(u32, Option<&str>)],
    object: &StoredChecksum,
    claims: &CompleteClaims,
) -> S3Result<()> {
    match upload {
        None => {
            if claims.parts.iter().any(Option::is_some) {
                return Err(s3_error!(InvalidPart));
            }
            claims.check_kind(ChecksumKind::FullObject, S3ErrorCode::BadDigest)?;
        }
        Some((algo, kind)) => {
            claims.check_kind(kind, S3ErrorCode::InvalidRequest)?;
            for (claim, (number, stored)) in claims.parts.iter().zip(parts) {
                match claim {
                    None if kind == ChecksumKind::Composite => {
                        return Err(s3_error!(
                            InvalidRequest,
                            "The upload was created using a {} checksum. The complete request must include the checksum for each part. It was missing for part {number} in the request.",
                            algo.s3_name().to_ascii_lowercase()
                        ));
                    }
                    Some((claimed, _)) if *claimed != algo => {
                        return Err(checksum::type_mismatch(Some(algo), *claimed));
                    }
                    Some((_, claimed)) if Some(claimed.as_str()) != *stored => {
                        return Err(s3_error!(InvalidPart));
                    }
                    _ => {}
                }
            }
            if let Some((claimed, _)) = &claims.object
                && *claimed != algo
            {
                return Err(checksum::type_mismatch(Some(algo), *claimed));
            }
        }
    }
    if let Some((claimed, value)) = &claims.object
        && claimed.s3_name() == object.algo
        && *value != object.value
    {
        return Err(bad_object_checksum(*claimed));
    }
    Ok(())
}

/// The object checksum of a first Complete, after checking the request's claims against it.
fn completed_checksum(
    upload: Option<(Algo, ChecksumKind)>,
    parts: &[&PartInfo],
    claims: &CompleteClaims,
) -> S3Result<StoredChecksum> {
    let object = object_checksum(upload, parts)?;
    let manifest: Vec<(u32, Option<&str>)> = parts
        .iter()
        .map(|p| (p.part_number, p.checksum.as_deref()))
        .collect();
    verify_claims(upload, &manifest, &object, claims)?;
    Ok(object)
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
            let output = retried(s3, &bucket, key, id, &listed, location).await?;
            return Ok(S3Response::new(output));
        }
        Err(e) => return Err(to_s3_error(e)),
    };
    let parts = resolve_parts(&listed, &stored)?;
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
    let output = match s3.store.complete_upload(&bucket, key, id, completion).await {
        Ok(written) => completed_output(&bucket, written, location, true)?,
        Err(StoreError::NoSuchUpload) => {
            retried(s3, &bucket, key, id, &retry_parts, location).await?
        }
        Err(e) => return Err(to_s3_error(e)),
    };
    Ok(S3Response::new(output))
}

/// The stored parts the request lists, checked in request order as S3 does: a part that is not
/// stored with that ETag is `InvalidPart`, a part under 5 MiB that is not the last listed
/// `EntityTooSmall`, whichever comes first.
fn resolve_parts<'a>(
    listed: &[(u32, String)],
    stored: &'a [PartInfo],
) -> S3Result<Vec<&'a PartInfo>> {
    let by_number: HashMap<u32, &PartInfo> = stored.iter().map(|p| (p.part_number, p)).collect();
    let last = listed.len().saturating_sub(1);
    let mut parts = Vec::with_capacity(listed.len());
    for (i, (n, etag)) in listed.iter().enumerate() {
        let part = by_number
            .get(n)
            .copied()
            .filter(|p| p.etag == *etag)
            .ok_or_else(|| s3_error!(InvalidPart))?;
        if i < last && part.size < MIN_PART_SIZE {
            return Err(s3_error!(EntityTooSmall));
        }
        parts.push(part);
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD as BASE64;
    use s3s::dto::{CompletedMultipartUpload, CompletedPart};

    use super::*;
    use crate::checksum::Hasher;

    const BODIES: [&[u8]; 2] = [b"hello", b" world"];

    #[tokio::test]
    async fn initiators_are_stored_account_free() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            mucket_store::Store::open(dir.path(), mucket_store::StoreOptions::default()).unwrap();
        let s3 = |account: &str| {
            MucketS3::new(
                store.clone(),
                crate::S3Settings {
                    region: "us-east-1".to_owned(),
                    account_id: account.to_owned(),
                    default_public_access_block: true,
                },
            )
        };
        let user = Caller::User {
            name: "alice".to_owned(),
            unique_id: "AIDA".to_owned(),
            policies: Vec::new(),
            temporary: false,
        };
        let role = Caller::Role {
            role: "r".to_owned(),
            role_unique_id: "AROA".to_owned(),
            session: "s".to_owned(),
            policies: Vec::new(),
            session_policy: None,
        };
        let tags: Vec<String> = [Caller::Root, Caller::Anonymous, user, role]
            .iter()
            .map(initiator_tag)
            .collect();
        assert_eq!(
            tags,
            ["root", "anonymous", "user/alice", "assumed-role/r/s"]
        );
        for account in ["111122223333", "444455556666"] {
            let s3 = s3(account);
            let owner = Initiator {
                id: Some(s3.owner_id.clone()),
                display_name: Some(OWNER_DISPLAY_NAME.to_owned()),
            };
            let reported: Vec<Initiator> = tags
                .iter()
                .map(|tag| reported_initiator(&s3, tag).unwrap())
                .collect();
            assert_eq!(
                reported,
                [
                    owner.clone(),
                    owner,
                    Initiator {
                        id: Some(format!("arn:aws:iam::{account}:user/alice")),
                        display_name: None,
                    },
                    Initiator {
                        id: Some(format!("arn:aws:sts::{account}:assumed-role/r/s")),
                        display_name: None,
                    },
                ]
            );
            let err = reported_initiator(&s3, "arn:aws:iam::1:user/x").unwrap_err();
            assert_eq!(err.code(), &s3s::S3ErrorCode::InternalError);
        }
    }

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

    fn claims(parts: Vec<Option<(Algo, &str)>>) -> CompleteClaims {
        CompleteClaims {
            parts: parts
                .into_iter()
                .map(|c| c.map(|(algo, v)| (algo, v.to_owned())))
                .collect(),
            object: None,
            kind: None,
        }
    }

    fn outcome<T>(result: S3Result<T>) -> Result<T, String> {
        result.map_err(|e| e.code().as_str().to_owned())
    }

    /// The object checksum value a first Complete decides for `claims`, or the error code.
    fn decide(
        upload: Option<(Algo, ChecksumKind)>,
        parts: &[&PartInfo],
        claims: &CompleteClaims,
    ) -> Result<String, String> {
        outcome(completed_checksum(upload, parts, claims).map(|c| c.value))
    }

    fn code(result: Result<String, String>) -> String {
        result.unwrap_err()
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
            assert_eq!(
                decide(Some((algo, kind)), &refs, &all),
                Ok(expected.clone())
            );
            assert_eq!(done.algo, algo.s3_name(), "{what}");
            assert_eq!(done.kind, kind, "{what}");
            assert_eq!(done.value, expected, "{what}");

            let missing = claims(vec![Some((algo, values[0])), None]);
            let result = decide(Some((algo, kind)), &refs, &missing);
            match kind {
                Composite => assert_eq!(code(result), "InvalidRequest", "{what}"),
                FullObject => assert_eq!(result, Ok(expected.clone()), "{what}"),
            }

            let other = if algo == Algo::Crc32 {
                Algo::Sha1
            } else {
                Algo::Crc32
            };
            let foreign = claims(vec![Some((algo, values[0])), Some((other, values[1]))]);
            assert_eq!(
                code(decide(Some((algo, kind)), &refs, &foreign)),
                "InvalidRequest",
                "{what}"
            );
            let wrong = claims(vec![Some((algo, values[1])), Some((algo, values[1]))]);
            assert_eq!(
                code(decide(Some((algo, kind)), &refs, &wrong)),
                "InvalidPart",
                "{what}"
            );

            let mut header = claims(values.iter().map(|v| Some((algo, *v))).collect());
            header.object = Some((algo, expected.clone()));
            assert!(decide(Some((algo, kind)), &refs, &header).is_ok(), "{what}");
            header.object = Some((algo, values[0].to_owned()));
            assert_eq!(
                code(decide(Some((algo, kind)), &refs, &header)),
                "BadDigest",
                "{what}"
            );

            let mut mode = claims(values.iter().map(|v| Some((algo, *v))).collect());
            mode.kind = Some(kind);
            assert!(decide(Some((algo, kind)), &refs, &mode).is_ok(), "{what}");
            mode.kind = Some(if kind == Composite {
                FullObject
            } else {
                Composite
            });
            assert_eq!(
                code(decide(Some((algo, kind)), &refs, &mode)),
                "InvalidRequest",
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
            decide(None, &refs, &claims(vec![None, None])),
            Ok(crc64.clone())
        );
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
            ignored.object = Some((algo, "not checked".to_owned()));
            assert_eq!(decide(None, &refs, &ignored).unwrap(), crc64, "{algo:?}");
        }
        let mut right = claims(vec![None, None]);
        right.object = Some((Algo::Crc64Nvme, crc64.clone()));
        assert!(decide(None, &refs, &right).is_ok());
        let mut wrong = claims(vec![None, None]);
        wrong.object = Some((Algo::Crc64Nvme, "AAAAAAAAAAA=".to_owned()));
        assert_eq!(code(decide(None, &refs, &wrong)), "BadDigest");

        let part = claims(vec![Some((Algo::Crc32, "AAAAAA==")), None]);
        assert_eq!(code(decide(None, &refs, &part)), "InvalidPart");
        let mut composite = claims(vec![None, None]);
        composite.kind = Some(ChecksumKind::Composite);
        assert_eq!(code(decide(None, &refs, &composite)), "BadDigest");
        composite.kind = Some(ChecksumKind::FullObject);
        assert!(decide(None, &refs, &composite).is_ok());
    }

    #[test]
    fn foreign_object_header_is_a_type_mismatch() {
        let stored = parts(Some(Algo::Crc32));
        let refs: Vec<&PartInfo> = stored.iter().collect();
        let values: Vec<&str> = stored
            .iter()
            .map(|p| p.checksum.as_deref().unwrap())
            .collect();
        let mut foreign = claims(values.iter().map(|v| Some((Algo::Crc32, *v))).collect());
        foreign.object = Some((Algo::Sha256, "x".to_owned()));
        assert_eq!(
            code(decide(
                Some((Algo::Crc32, ChecksumKind::Composite)),
                &refs,
                &foreign
            )),
            "InvalidRequest"
        );
    }

    #[test]
    fn claims_are_canonicalised() {
        let crc = digest(Algo::Crc32, b"hello");
        let part = |value: &str| CompletedPart {
            part_number: Some(1),
            e_tag: Some(ETag::Strong("e".to_owned())),
            checksum_crc32: Some(value.to_owned()),
            ..Default::default()
        };
        let input = |part: CompletedPart, header: Option<String>| CompleteMultipartUploadInput {
            multipart_upload: Some(CompletedMultipartUpload {
                parts: Some(vec![part]),
            }),
            checksum_crc32: header,
            ..Default::default()
        };
        let parsed = CompleteClaims::new(&input(part(&crc), Some(format!("{crc}-1")))).unwrap();
        assert_eq!(parsed.parts, [Some((Algo::Crc32, crc.clone()))]);
        assert_eq!(parsed.object, Some((Algo::Crc32, format!("{crc}-1"))));
        for malformed in ["not-base64!", "AAAA", "AAAAAAAAAAA="] {
            assert_eq!(
                CompleteClaims::new(&input(part(malformed), None))
                    .err()
                    .map(|e| e.code().as_str().to_owned())
                    .as_deref(),
                Some("InvalidRequest"),
                "{malformed}"
            );
        }
        for malformed in ["bad", "bad-2", "AAAA-1", &format!("{crc}-x")] {
            assert_eq!(
                CompleteClaims::new(&input(part(&crc), Some(malformed.to_owned())))
                    .err()
                    .map(|e| e.code().as_str().to_owned())
                    .as_deref(),
                Some("InvalidRequest"),
                "{malformed}"
            );
        }
        let plain = CompleteClaims::new(&input(part(&crc), Some(crc.clone()))).unwrap();
        assert_eq!(plain.object, Some((Algo::Crc32, crc)));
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
