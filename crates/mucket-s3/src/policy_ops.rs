use http::StatusCode;
use mucket_iam::{
    ACCOUNT_PLACEHOLDER, MAX_BUCKET_POLICY_BYTES, Policy, PolicyKind, PrincipalRef, is_public,
};
use mucket_store::{Bucket, PublicAccessBlock, Store, StoreError};
use s3s::dto::{
    DeleteBucketPolicyInput, DeleteBucketPolicyOutput, DeletePublicAccessBlockInput,
    DeletePublicAccessBlockOutput, GetBucketPolicyInput, GetBucketPolicyOutput,
    GetBucketPolicyStatusInput, GetBucketPolicyStatusOutput, GetPublicAccessBlockInput,
    GetPublicAccessBlockOutput, PolicyStatus, PublicAccessBlockConfiguration, PutBucketPolicyInput,
    PutBucketPolicyOutput, PutPublicAccessBlockInput, PutPublicAccessBlockOutput,
};
use s3s::{S3Error, S3ErrorCode, S3Request, S3Response, S3Result, s3_error};

use crate::checksum::{body_digest, verify_body_digest};
use crate::error::to_s3_error;
use crate::unsupported::{check_put_bucket_policy, reject_expected_owner};
use crate::{MucketS3, StatusOverride};

const INVALID_PRINCIPAL: &str = "Invalid principal in policy";

pub(crate) async fn put_bucket_policy(
    s3: &MucketS3,
    req: S3Request<PutBucketPolicyInput>,
) -> S3Result<S3Response<PutBucketPolicyOutput>> {
    check_put_bucket_policy(&req.input)?;
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    if req.input.policy.len() > MAX_BUCKET_POLICY_BYTES {
        return Err(s3_error!(
            MaxMessageLengthExceeded,
            "Your request was too big."
        ));
    }
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
    let policy = Policy::parse(
        &req.input.policy,
        PolicyKind::Bucket {
            bucket: &bucket.name,
        },
        &s3.account_id,
    )
    .map_err(|e| S3Error::with_message(S3ErrorCode::MalformedPolicy, e.0))?;
    check_principals_exist(&s3.store, &policy).await?;
    if bucket
        .public_access_block
        .is_some_and(|b| b.block_public_policy)
        && is_public(&policy)
    {
        return Err(s3_error!(AccessDenied));
    }
    s3.store
        .set_bucket_policy(&bucket, Some(policy.to_json(ACCOUNT_PLACEHOLDER)))
        .await
        .map_err(to_s3_error)?;
    let mut resp = S3Response::new(PutBucketPolicyOutput::default());
    resp.extensions
        .insert(StatusOverride(StatusCode::NO_CONTENT));
    Ok(resp)
}

pub(crate) async fn get_bucket_policy(
    s3: &MucketS3,
    req: S3Request<GetBucketPolicyInput>,
) -> S3Result<S3Response<GetBucketPolicyOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let policy = stored_bucket_policy(&bucket)?.ok_or_else(no_such_bucket_policy)?;
    Ok(S3Response::new(GetBucketPolicyOutput {
        policy: Some(policy.to_json(&s3.account_id)),
    }))
}

pub(crate) async fn delete_bucket_policy(
    s3: &MucketS3,
    req: S3Request<DeleteBucketPolicyInput>,
) -> S3Result<S3Response<DeleteBucketPolicyOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .set_bucket_policy(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketPolicyOutput::default()))
}

pub(crate) async fn get_bucket_policy_status(
    s3: &MucketS3,
    req: S3Request<GetBucketPolicyStatusInput>,
) -> S3Result<S3Response<GetBucketPolicyStatusOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let policy = stored_bucket_policy(&bucket)?.ok_or_else(no_such_bucket_policy)?;
    Ok(S3Response::new(GetBucketPolicyStatusOutput {
        policy_status: Some(PolicyStatus {
            is_public: Some(is_public(&policy)),
        }),
    }))
}

pub(crate) fn stored_bucket_policy(bucket: &Bucket) -> S3Result<Option<Policy>> {
    let Some(text) = bucket.policy.as_deref() else {
        return Ok(None);
    };
    Policy::parse(
        text,
        PolicyKind::Bucket {
            bucket: &bucket.name,
        },
        ACCOUNT_PLACEHOLDER,
    )
    .map(Some)
    .map_err(|e| {
        tracing::error!(bucket = %bucket.name, error = %e, "stored bucket policy does not parse");
        s3_error!(InternalError)
    })
}

pub(crate) async fn check_principals_exist(store: &Store, policy: &Policy) -> S3Result<()> {
    for principal in policy.named_principals() {
        let found = match principal {
            PrincipalRef::Anyone | PrincipalRef::Account => continue,
            PrincipalRef::User(name) => store.get_user(name).await.map(drop),
            PrincipalRef::Role(role) | PrincipalRef::Session { role, .. } => {
                store.get_role(role).await.map(drop)
            }
        };
        match found {
            Ok(()) => {}
            Err(StoreError::NoSuchEntity) => {
                return Err(s3_error!(MalformedPolicy, "{INVALID_PRINCIPAL}"));
            }
            Err(e) => return Err(to_s3_error(e)),
        }
    }
    Ok(())
}

pub(crate) async fn put_public_access_block(
    s3: &MucketS3,
    req: S3Request<PutPublicAccessBlockInput>,
) -> S3Result<S3Response<PutPublicAccessBlockOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
    let config = &req.input.public_access_block_configuration;
    let flags = PublicAccessBlock {
        block_public_acls: config.block_public_acls.unwrap_or(false),
        ignore_public_acls: config.ignore_public_acls.unwrap_or(false),
        block_public_policy: config.block_public_policy.unwrap_or(false),
        restrict_public_buckets: config.restrict_public_buckets.unwrap_or(false),
    };
    s3.store
        .set_public_access_block(&bucket, Some(flags))
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(PutPublicAccessBlockOutput::default()))
}

pub(crate) async fn get_public_access_block(
    s3: &MucketS3,
    req: S3Request<GetPublicAccessBlockInput>,
) -> S3Result<S3Response<GetPublicAccessBlockOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let flags = bucket.public_access_block.ok_or_else(|| {
        let mut err = S3Error::with_message(
            S3ErrorCode::Custom("NoSuchPublicAccessBlockConfiguration".into()),
            "The public access block configuration was not found",
        );
        err.set_status_code(StatusCode::NOT_FOUND);
        err
    })?;
    Ok(S3Response::new(GetPublicAccessBlockOutput {
        public_access_block_configuration: Some(PublicAccessBlockConfiguration {
            block_public_acls: Some(flags.block_public_acls),
            ignore_public_acls: Some(flags.ignore_public_acls),
            block_public_policy: Some(flags.block_public_policy),
            restrict_public_buckets: Some(flags.restrict_public_buckets),
        }),
    }))
}

pub(crate) async fn delete_public_access_block(
    s3: &MucketS3,
    req: S3Request<DeletePublicAccessBlockInput>,
) -> S3Result<S3Response<DeletePublicAccessBlockOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .set_public_access_block(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeletePublicAccessBlockOutput::default()))
}

fn no_such_bucket_policy() -> S3Error {
    s3_error!(NoSuchBucketPolicy, "The bucket policy does not exist")
}
