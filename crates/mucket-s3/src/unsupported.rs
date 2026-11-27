use http::HeaderMap;
use s3s::dto::{
    AbortMultipartUploadInput, AnnotationDirective, CompleteMultipartUploadInput, CopyObjectInput,
    CopySource, CreateMultipartUploadInput, DeleteBucketTaggingInput, DeleteObjectInput,
    DeleteObjectTaggingInput, DeleteObjectsInput, GetBucketTaggingInput, GetBucketVersioningInput,
    GetObjectAttributesInput, GetObjectInput, GetObjectTaggingInput, HeadObjectInput,
    ListMultipartUploadsInput, ListObjectVersionsInput, ListObjectsInput, ListObjectsV2Input,
    ListPartsInput, ObjectCannedACL, PutBucketTaggingInput, PutBucketVersioningInput,
    PutObjectInput, PutObjectTaggingInput, ServerSideEncryption, UploadPartCopyInput,
    UploadPartInput,
};
use s3s::{S3Result, s3_error};

pub(crate) fn reject_expected_owner(owner: Option<&String>) -> S3Result<()> {
    if owner.is_some() {
        return Err(s3_error!(
            NotImplemented,
            "x-amz-expected-bucket-owner is not supported"
        ));
    }
    Ok(())
}

fn reject(present: bool, header: &str) -> S3Result<()> {
    if present {
        return Err(s3_error!(NotImplemented, "{header} is not supported"));
    }
    Ok(())
}

/// Headers PutObject and CreateMultipartUpload share that Mucket does not implement.
macro_rules! check_object_write_input {
    ($input:expr) => {{
        let input = $input;
        reject_expected_owner(input.expected_bucket_owner.as_ref())?;
        reject(
            input.acl.as_ref().is_some_and(|a| {
                a.as_str() != ObjectCannedACL::PRIVATE
                    && a.as_str() != ObjectCannedACL::BUCKET_OWNER_FULL_CONTROL
            }),
            "x-amz-acl",
        )?;
        reject(
            input.grant_full_control.is_some(),
            "x-amz-grant-full-control",
        )?;
        reject(input.grant_read.is_some(), "x-amz-grant-read")?;
        reject(input.grant_read_acp.is_some(), "x-amz-grant-read-acp")?;
        reject(input.grant_write_acp.is_some(), "x-amz-grant-write-acp")?;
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
        reject(
            input.website_redirect_location.is_some(),
            "x-amz-website-redirect-location",
        )?;
        reject(input.request_payer.is_some(), "x-amz-request-payer")?;
        Ok::<(), s3s::S3Error>(())
    }};
}

pub fn check_put_object(input: &PutObjectInput) -> S3Result<()> {
    check_object_write_input!(input)?;
    reject(
        input.write_offset_bytes.is_some(),
        "x-amz-write-offset-bytes",
    )
}

pub fn check_create_multipart_upload(input: &CreateMultipartUploadInput) -> S3Result<()> {
    check_object_write_input!(input)
}

pub fn check_copy_object(input: &CopyObjectInput) -> S3Result<()> {
    check_object_write_input!(input)?;
    reject(
        input.expected_source_bucket_owner.is_some(),
        "x-amz-source-expected-bucket-owner",
    )?;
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

/// A copy source other than a plain `bucket/key` of the current version.
pub fn check_copy_source(source: &CopySource) -> S3Result<()> {
    match source {
        CopySource::Bucket { version_id, .. } => {
            reject(version_id.is_some(), "versionId in x-amz-copy-source")
        }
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
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject_sse_c!(input)?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_upload_part_copy(input: &UploadPartCopyInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(
        input.expected_source_bucket_owner.is_some(),
        "x-amz-source-expected-bucket-owner",
    )?;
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
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject_sse_c!(input)?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_list_multipart_uploads(input: &ListMultipartUploadsInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_abort_multipart_upload(input: &AbortMultipartUploadInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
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
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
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
        reject_expected_owner(input.expected_bucket_owner.as_ref())?;
        reject(input.version_id.is_some(), "versionId")?;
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
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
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
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.mfa.is_some(), "x-amz-mfa")?;
    reject(
        input.bypass_governance_retention.is_some(),
        "x-amz-bypass-governance-retention",
    )?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    for object in &input.delete.objects {
        reject(object.version_id.is_some(), "VersionId")?;
        reject(object.e_tag.is_some(), "ETag")?;
        reject(object.last_modified_time.is_some(), "LastModifiedTime")?;
        reject(object.size.is_some(), "Size")?;
    }
    Ok(())
}

pub fn check_list_objects(input: &ListObjectsInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}

pub fn check_list_objects_v2(input: &ListObjectsV2Input) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}

pub fn check_list_object_versions(input: &ListObjectVersionsInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}

fn check_object_tagging_input(owner: Option<&String>, version_id: Option<&String>) -> S3Result<()> {
    reject_expected_owner(owner)?;
    reject(version_id.is_some(), "versionId")
}

pub fn check_get_object_tagging(input: &GetObjectTaggingInput) -> S3Result<()> {
    check_object_tagging_input(
        input.expected_bucket_owner.as_ref(),
        input.version_id.as_ref(),
    )?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

pub fn check_put_object_tagging(input: &PutObjectTaggingInput) -> S3Result<()> {
    check_object_tagging_input(
        input.expected_bucket_owner.as_ref(),
        input.version_id.as_ref(),
    )?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")
}

/// s3s drops `x-amz-request-payer` from the DeleteObjectTagging input, so it is read from the headers.
pub fn check_delete_object_tagging(
    input: &DeleteObjectTaggingInput,
    headers: &HeaderMap,
) -> S3Result<()> {
    check_object_tagging_input(
        input.expected_bucket_owner.as_ref(),
        input.version_id.as_ref(),
    )?;
    reject(
        headers.contains_key("x-amz-request-payer"),
        "x-amz-request-payer",
    )
}

pub fn check_get_bucket_tagging(input: &GetBucketTaggingInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())
}

pub fn check_delete_bucket_tagging(input: &DeleteBucketTaggingInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())
}

pub fn check_put_bucket_tagging(input: &PutBucketTaggingInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())
}

pub fn check_put_bucket_versioning(input: &PutBucketVersioningInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.mfa.is_some(), "x-amz-mfa")?;
    reject(
        input.versioning_configuration.mfa_delete.is_some(),
        "MfaDelete",
    )
}

pub fn check_get_bucket_versioning(input: &GetBucketVersioningInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())
}
