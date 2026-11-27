use mucket_store::{NewPart, PartInfo};
use s3s::dto::{
    AbortMultipartUploadInput, AbortMultipartUploadOutput, CreateMultipartUploadInput,
    CreateMultipartUploadOutput, ETag, Initiator, ListPartsInput, ListPartsOutput, Part,
    StorageClass, UploadPartInput, UploadPartOutput,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::checksum::{self, Algo, HeaderChecksums, set_output_checksum};
use crate::error::to_s3_error;
use crate::list_ops::bucket_owner;
use crate::object_headers::{ObjectHeaders, whole_seconds};
use crate::object_ops::{Ingested, MAX_KEY_LEN, header_tags, ingest_body, object_meta};
use crate::storage_class::stored_storage_class;
use crate::unsupported::{
    check_abort_multipart_upload, check_create_multipart_upload, check_list_parts,
    check_upload_part,
};

const MAX_PART_NUMBER: u32 = 10_000;
const MAX_PARTS: i32 = 1000;

pub(crate) async fn create_multipart_upload(
    s3: &MucketS3,
    req: S3Request<CreateMultipartUploadInput>,
) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
    let mut input = req.input;
    check_create_multipart_upload(&input)?;
    let storage_class = stored_storage_class(input.storage_class.as_ref())?;
    let tags = header_tags(input.tagging.as_deref())?;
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
        .create_upload(&bucket, &input.key, meta, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(CreateMultipartUploadOutput {
        bucket: Some(input.bucket),
        key: Some(input.key),
        upload_id: Some(upload.upload_id),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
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
        req.trailing_headers.as_ref(),
    )
    .await?;
    let part = NewPart {
        blob,
        checksum: None,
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

fn non_negative(value: Option<i32>, default: i32, name: &str) -> S3Result<i32> {
    match value {
        None => Ok(default),
        Some(n) if n < 0 => Err(s3_error!(
            InvalidArgument,
            "Argument {name} must be an integer between 0 and 2147483647"
        )),
        Some(n) => Ok(n),
    }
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
    let algo = upload
        .checksum
        .as_ref()
        .and_then(|(name, _)| Algo::from_s3_name(name));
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
