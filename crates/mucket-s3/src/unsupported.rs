use s3s::dto::{
    DeleteObjectInput, GetObjectInput, HeadObjectInput, ListObjectsV2Input, ObjectCannedACL,
    PutObjectInput, ServerSideEncryption, StorageClass,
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

pub fn check_put_object(input: &PutObjectInput) -> S3Result<()> {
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
    reject(input.tagging.is_some(), "x-amz-tagging")?;
    reject(
        input
            .storage_class
            .as_ref()
            .is_some_and(|c| c.as_str() != StorageClass::STANDARD),
        "x-amz-storage-class",
    )?;
    reject(
        input.website_redirect_location.is_some(),
        "x-amz-website-redirect-location",
    )?;
    reject(input.if_match.is_some(), "If-Match")?;
    reject(input.if_none_match.is_some(), "If-None-Match")?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.write_offset_bytes.is_some(),
        "x-amz-write-offset-bytes",
    )?;
    Ok(())
}

macro_rules! check_read_input {
    ($input:expr) => {{
        let input = $input;
        reject_expected_owner(input.expected_bucket_owner.as_ref())?;
        reject(input.version_id.is_some(), "versionId")?;
        reject(input.part_number.is_some(), "partNumber")?;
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

pub fn check_delete_object(input: &DeleteObjectInput) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.version_id.is_some(), "versionId")?;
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

pub fn check_list_objects_v2(input: &ListObjectsV2Input) -> S3Result<()> {
    reject_expected_owner(input.expected_bucket_owner.as_ref())?;
    reject(input.request_payer.is_some(), "x-amz-request-payer")?;
    reject(
        input.optional_object_attributes.is_some(),
        "x-amz-optional-object-attributes",
    )?;
    Ok(())
}
