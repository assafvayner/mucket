use http::header::LAST_MODIFIED;
use mucket_store::{ChecksumKind, ObjectPartInfo};
use s3s::dto::{
    Checksum, ETag, GetObjectAttributesInput, GetObjectAttributesOutput, GetObjectAttributesParts,
    ObjectAttributes, ObjectPart,
};
use s3s::{S3Error, S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::access::authz;
use crate::checksum::{Algo, set_output_checksum};
use crate::error::to_s3_error;
use crate::multipart_ops::{MAX_PARTS, non_negative};
use crate::object_headers::{known_algo, last_modified};
use crate::storage_class::reported_storage_class;
use crate::unsupported::check_get_object_attributes;
use crate::versions::{selector, version_header};

#[derive(Default)]
struct Wanted {
    etag: bool,
    checksum: bool,
    object_parts: bool,
    object_size: bool,
    storage_class: bool,
}

impl Wanted {
    /// Each header value may itself be a comma-separated list.
    fn parse(attributes: &[ObjectAttributes]) -> S3Result<Self> {
        let mut wanted = Self::default();
        for name in attributes
            .iter()
            .flat_map(|a| a.as_str().split(','))
            .map(str::trim)
        {
            match name {
                ObjectAttributes::ETAG => wanted.etag = true,
                ObjectAttributes::CHECKSUM => wanted.checksum = true,
                ObjectAttributes::OBJECT_PARTS => wanted.object_parts = true,
                ObjectAttributes::OBJECT_SIZE => wanted.object_size = true,
                ObjectAttributes::STORAGE_CLASS => wanted.storage_class = true,
                _ => {
                    return Err(s3_error!(
                        InvalidArgument,
                        "Invalid attribute name specified."
                    ));
                }
            }
        }
        Ok(wanted)
    }
}

fn object_part(part: ObjectPartInfo, algo: Option<Algo>) -> ObjectPart {
    let mut listed = ObjectPart {
        part_number: Some(part.part_number as i32),
        size: Some(part.size as i64),
        ..Default::default()
    };
    if let (Some(algo), Some(value)) = (algo, part.checksum) {
        set_output_checksum!(listed, algo, value);
    }
    listed
}

/// S3 reports a composite object checksum here without its `-<parts>` suffix.
fn attribute_value(value: &str, kind: ChecksumKind) -> String {
    match (kind, value.rsplit_once('-')) {
        (ChecksumKind::Composite, Some((digest, _))) => digest.to_owned(),
        _ => value.to_owned(),
    }
}

/// S3's 405 for a delete-marker version carries no `Last-Modified` here, unlike GetObject's.
fn without_last_modified(mut err: S3Error) -> S3Error {
    if let Some(mut headers) = err.headers().cloned() {
        headers.remove(LAST_MODIFIED);
        err.set_headers(headers);
    }
    err
}

pub(crate) async fn get_object_attributes(
    s3: &MucketS3,
    req: S3Request<GetObjectAttributesInput>,
) -> S3Result<S3Response<GetObjectAttributesOutput>> {
    let authz = authz(&req)?.clone();
    let input = req.input;
    check_get_object_attributes(&input)?;
    let wanted = Wanted::parse(&input.object_attributes)?;
    let max_parts = input
        .max_parts
        .filter(|n| *n >= 0)
        .unwrap_or(MAX_PARTS)
        .min(MAX_PARTS);
    let marker = non_negative(input.part_number_marker, 0, "x-amz-part-number-marker")?;
    let sel = selector(&s3.store, input.version_id.as_deref())?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    let (version, parts, truncated) = if wanted.object_parts {
        s3.store
            .object_parts(&bucket, &input.key, &sel, marker as u32, max_parts as u32)
            .await
    } else {
        s3.store
            .head_object(&bucket, &input.key, &sel)
            .await
            .map(|version| (version, Vec::new(), false))
    }
    .map_err(|e| without_last_modified(authz.hide_missing_key(&bucket, to_s3_error(e))))?;

    let mut output = GetObjectAttributesOutput {
        last_modified: Some(last_modified(&version)),
        // ?versionId=null of an unversioned bucket sends null, unlike GET and HEAD (unverified).
        version_id: version_header(bucket.versioning, &version.version_id, sel.is_explicit()),
        ..Default::default()
    };
    if wanted.etag {
        output.e_tag = Some(ETag::Strong(version.etag.clone()));
    }
    if wanted.object_size {
        output.object_size =
            Some(i64::try_from(version.size).map_err(s3s::S3Error::internal_error)?);
    }
    if wanted.storage_class {
        output.storage_class = Some(reported_storage_class(
            version.meta.storage_class.as_deref(),
        ));
    }
    let stored_algo = if wanted.checksum || wanted.object_parts {
        version
            .meta
            .checksum
            .as_ref()
            .map(|stored| known_algo(&stored.algo))
            .transpose()?
    } else {
        None
    };
    if let (true, Some(stored), Some(algo)) = (wanted.checksum, &version.meta.checksum, stored_algo)
    {
        let mut checksum = Checksum::default();
        set_output_checksum!(
            checksum,
            algo,
            attribute_value(&stored.value, stored.kind),
            stored.kind
        );
        output.checksum = Some(checksum);
    }
    if let (true, Some(total)) = (wanted.object_parts, version.parts_count) {
        let has_checksums = parts.iter().any(|p| p.checksum.is_some());
        let next_marker = truncated
            .then(|| parts.last().map(|p| p.part_number as i32))
            .flatten();
        output.object_parts = Some(GetObjectAttributesParts {
            total_parts_count: Some(i32::try_from(total).map_err(s3s::S3Error::internal_error)?),
            part_number_marker: Some(marker),
            next_part_number_marker: next_marker,
            max_parts: Some(max_parts),
            is_truncated: Some(truncated),
            parts: has_checksums.then(|| {
                parts
                    .into_iter()
                    .map(|part| object_part(part, stored_algo))
                    .collect()
            }),
        });
    }
    Ok(S3Response::new(output))
}
