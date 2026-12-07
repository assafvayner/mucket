use http::{HeaderMap, HeaderValue};
use s3s::dto::{
    AbortMultipartUploadInput, AnnotationDirective, CompleteMultipartUploadInput, CopyObjectInput,
    CopySource, CreateMultipartUploadInput, DeleteObjectInput, DeleteObjectsInput,
    GetBucketAccelerateConfigurationInput, GetObjectAclInput, GetObjectAttributesInput,
    GetObjectInput, GetObjectTaggingInput, HeadObjectInput, ListMultipartUploadsInput,
    ListObjectVersionsInput, ListObjectsInput, ListObjectsV2Input, ListPartsInput,
    PutBucketPolicyInput, PutBucketVersioningInput, PutObjectAclInput, PutObjectInput,
    PutObjectTaggingInput, ServerSideEncryption, UploadPartCopyInput, UploadPartInput,
};
use s3s::{S3Result, s3_error};

use crate::acl::check_object_write_acl;

fn reject(present: bool, header: &str) -> S3Result<()> {
    if present {
        return Err(s3_error!(NotImplemented, "{header} is not supported"));
    }
    Ok(())
}

/// s3s decodes an unsigned request's aws-chunked body only in the unsigned form
/// (`STREAMING-UNSIGNED-PAYLOAD-TRAILER`) and only when the header is not repeated. S3 refuses an
/// unsigned request naming a signed-chunk form (observed for STREAMING-AWS4-HMAC-SHA256-PAYLOAD on
/// PutObject and UploadPart). `Content-Encoding: aws-chunked` alone does not make a body
/// aws-chunked.
pub fn check_unsigned_streaming(headers: &HeaderMap) -> S3Result<()> {
    let values = headers.get_all("x-amz-content-sha256");
    let streaming = |v: &&HeaderValue| v.as_bytes().starts_with(b"STREAMING-");
    reject(
        values.iter().nth(1).is_some() && values.iter().any(|v| streaming(&v)),
        "a repeated x-amz-content-sha256 naming an aws-chunked body",
    )?;
    if values
        .iter()
        .filter(streaming)
        .any(|v| v.as_bytes() != b"STREAMING-UNSIGNED-PAYLOAD-TRAILER")
    {
        return Err(s3_error!(
            InvalidRequest,
            "Anonymous requests don't support this x-amz-content-sha256 value. Please use UNSIGNED-PAYLOAD or STREAMING-UNSIGNED-PAYLOAD-TRAILER."
        ));
    }
    Ok(())
}

/// Headers PutObject and CreateMultipartUpload share that Mucket does not implement.
macro_rules! check_object_write_input {
    ($input:expr, $owner_id:expr) => {{
        let input = $input;
        let grants: Vec<&str> = [
            &input.grant_full_control,
            &input.grant_read,
            &input.grant_read_acp,
            &input.grant_write_acp,
        ]
        .into_iter()
        .filter_map(Option::as_deref)
        .collect();
        check_object_write_acl(input.acl.as_ref(), &grants, $owner_id)?;
        reject(
            input
                .server_side_encryption
                .as_ref()
                .is_some_and(|e| e.as_str() != ServerSideEncryption::AES256),
            "x-amz-server-side-encryption other than AES256",
        )?;
        reject(
            input.ssekms_key_id.is_some(),
            "x-amz-server-side-encryption-aws-kms-key-id",
        )?;
        reject(
            input.ssekms_encryption_context.is_some(),
            "x-amz-server-side-encryption-context",
        )?;
        reject(
            input.bucket_key_enabled.is_some(),
            "x-amz-server-side-encryption-bucket-key-enabled",
        )?;
        reject(
            input.sse_customer_algorithm.is_some()
                || input.sse_customer_key.is_some()
                || input.sse_customer_key_md5.is_some(),
            "x-amz-server-side-encryption-customer-*",
        )?;
        reject(input.object_lock_mode.is_some(), "x-amz-object-lock-mode")?;
        reject(
            input.object_lock_retain_until_date.is_some(),
            "x-amz-object-lock-retain-until-date",
        )?;
        reject(
            input.object_lock_legal_hold_status.is_some(),
            "x-amz-object-lock-legal-hold",
        )?;
        reject(input.request_payer.is_some(), "x-amz-request-payer")?;
        Ok::<(), s3s::S3Error>(())
    }};
}

pub fn check_put_object(input: &PutObjectInput, owner_id: &str) -> S3Result<()> {
    check_object_write_input!(input, owner_id)?;
    reject(
        input.write_offset_bytes.is_some(),
        "x-amz-write-offset-bytes",
    )
}

pub fn check_create_multipart_upload(
    input: &CreateMultipartUploadInput,
    owner_id: &str,
) -> S3Result<()> {
    check_object_write_input!(input, owner_id)
}

pub fn check_copy_object(input: &CopyObjectInput, owner_id: &str) -> S3Result<()> {
    check_object_write_input!(input, owner_id)?;
    reject(
        input.copy_source_sse_customer_algorithm.is_some()
            || input.copy_source_sse_customer_key.is_some()
            || input.copy_source_sse_customer_key_md5.is_some(),
        "x-amz-copy-source-server-side-encryption-customer-*",
    )?;
    reject(input.if_match.is_some(), "If-Match")?;
    reject(input.if_none_match.is_some(), "If-None-Match")?;
    reject(
        input.annotation_directive.as_ref().is_some_and(|d| {
            d.as_str() != AnnotationDirective::COPY && d.as_str() != AnnotationDirective::EXCLUDE
        }),
        "x-amz-object-annotation-directive other than COPY or EXCLUDE",
    )
}

/// An access point or Outposts ARN copy source.
pub fn check_copy_source(source: &CopySource) -> S3Result<()> {
    match source {
        CopySource::Bucket { .. } => Ok(()),
        CopySource::AccessPoint { .. } => Err(s3_error!(
            NotImplemented,
            "access point ARNs in x-amz-copy-source are not supported"
        )),
        CopySource::Outpost { .. } => Err(s3_error!(
            NotImplemented,
            "Outposts ARNs in x-amz-copy-source are not supported"
        )),
    }
}

macro_rules! reject_sse_c {
    ($input:expr) => {{
        let input = $input;
        reject(
            input.sse_customer_algorithm.is_some()
                || input.sse_customer_key.is_some()
                || input.sse_customer_key_md5.is_some(),
            "x-amz-server-side-encryption-customer-*",
        )
    }};
}

pub fn check_upload_part(input: &UploadPartInput) -> S3Result<()> {
    reject_sse_c!(input)?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_upload_part_copy(input: &UploadPartCopyInput) -> S3Result<()> {
    reject_sse_c!(input)?;
    reject(
        input.copy_source_sse_customer_algorithm.is_some()
            || input.copy_source_sse_customer_key.is_some()
            || input.copy_source_sse_customer_key_md5.is_some(),
        "x-amz-copy-source-server-side-encryption-customer-*",
    )?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_list_parts(input: &ListPartsInput) -> S3Result<()> {
    reject_sse_c!(input)?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_list_multipart_uploads(input: &ListMultipartUploadsInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_abort_multipart_upload(input: &AbortMultipartUploadInput) -> S3Result<()> {
    reject(
        input.if_match_initiated_time.is_some(),
        "x-amz-if-match-initiated-time",
    )?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

/// Checksums of the algorithms Mucket does not implement (see `checksum::UNSUPPORTED`).
macro_rules! reject_extra_checksums {
    ($x:expr) => {{
        let x = $x;
        reject(x.checksum_md5.is_some(), "x-amz-checksum-md5")?;
        reject(x.checksum_sha512.is_some(), "x-amz-checksum-sha512")?;
        reject(x.checksum_xxhash64.is_some(), "x-amz-checksum-xxhash64")?;
        reject(x.checksum_xxhash3.is_some(), "x-amz-checksum-xxhash3")?;
        reject(x.checksum_xxhash128.is_some(), "x-amz-checksum-xxhash128")
    }};
}

pub fn check_complete_multipart_upload(input: &CompleteMultipartUploadInput) -> S3Result<()> {
    reject_sse_c!(input)?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject_extra_checksums!(input)?;
    let parts = input
        .multipart_upload
        .as_ref()
        .and_then(|m| m.parts.as_deref())
        .unwrap_or_default();
    for part in parts {
        reject_extra_checksums!(part)?;
    }
    Ok(())
}

macro_rules! check_read_input {
    ($input:expr) => {{
        let input = $input;
        reject(
            input.sse_customer_algorithm.is_some()
                || input.sse_customer_key.is_some()
                || input.sse_customer_key_md5.is_some(),
            "x-amz-server-side-encryption-customer-*",
        )?;
        reject(input.request_payer.is_some(), "x-amz-request-payer")?;
        Ok(())
    }};
}

pub fn check_get_object(input: &GetObjectInput) -> S3Result<()> {
    check_read_input!(input)
}

pub fn check_head_object(input: &HeadObjectInput) -> S3Result<()> {
    check_read_input!(input)
}

pub fn check_get_object_attributes(input: &GetObjectAttributesInput) -> S3Result<()> {
    check_read_input!(input)
}

pub fn check_delete_object(input: &DeleteObjectInput) -> S3Result<()> {
    reject(input.mfa.is_some(), "x-amz-mfa")?;
    reject(
        input.bypass_governance_retention.is_some(),
        "x-amz-bypass-governance-retention",
    )?;
    reject(input.if_match.is_some(), "If-Match")?;
    reject(
        input.if_match_last_modified_time.is_some(),
        "x-amz-if-match-last-modified-time",
    )?;
    reject(input.if_match_size.is_some(), "x-amz-if-match-size")?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    Ok(())
}

pub fn check_delete_objects(input: &DeleteObjectsInput) -> S3Result<()> {
    reject(input.mfa.is_some(), "x-amz-mfa")?;
    reject(
        input.bypass_governance_retention.is_some(),
        "x-amz-bypass-governance-retention",
    )?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    for object in &input.delete.objects {
        reject(object.e_tag.is_some(), "ETag")?;
        reject(object.last_modified_time.is_some(), "LastModifiedTime")?;
        reject(object.size.is_some(), "Size")?;
    }
    Ok(())
}

pub fn check_list_objects(input: &ListObjectsInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}

pub fn check_list_objects_v2(input: &ListObjectsV2Input) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}

pub fn check_list_object_versions(input: &ListObjectVersionsInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}

pub fn check_get_object_tagging(input: &GetObjectTaggingInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_put_object_tagging(input: &PutObjectTaggingInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

/// s3s drops `x-amz-request-payer` from the DeleteObjectTagging input, so it is read from the headers.
pub fn check_delete_object_tagging(headers: &HeaderMap) -> S3Result<()> {
    reject(
        headers.contains_key("x-amz-request-payer"),
        "x-amz-request-payer",
    )
}

pub fn check_put_bucket_versioning(input: &PutBucketVersioningInput) -> S3Result<()> {
    reject(input.mfa.is_some(), "x-amz-mfa")?;
    reject(
        input.versioning_configuration.mfa_delete.is_some(),
        "MfaDelete",
    )
}

pub fn check_put_bucket_policy(input: &PutBucketPolicyInput) -> S3Result<()> {
    reject(
        input.confirm_remove_self_bucket_access.is_some(),
        "x-amz-confirm-remove-self-bucket-access",
    )
}

pub fn check_get_object_acl(input: &GetObjectAclInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_get_bucket_accelerate_configuration(
    input: &GetBucketAccelerateConfigurationInput,
) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_put_object_acl(input: &PutObjectAclInput) -> S3Result<()> {
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}
