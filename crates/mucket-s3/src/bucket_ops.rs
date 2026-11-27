use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use http::StatusCode;
use mucket_store::{PublicAccessBlock, StoreError, Versioning};
use s3s::dto::{
    Bucket, BucketCannedACL, BucketVersioningStatus, Buckets, CreateBucketInput,
    CreateBucketOutput, DeleteBucketInput, DeleteBucketOutput, DeleteBucketTaggingInput,
    DeleteBucketTaggingOutput, GetBucketLocationInput, GetBucketLocationOutput,
    GetBucketTaggingInput, GetBucketTaggingOutput, GetBucketVersioningInput,
    GetBucketVersioningOutput, HeadBucketInput, HeadBucketOutput, ListBucketsInput,
    ListBucketsOutput, ObjectOwnership, PutBucketTaggingInput, PutBucketTaggingOutput,
    PutBucketVersioningInput, PutBucketVersioningOutput, Timestamp,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::checksum::{body_digest, verify_body_digest};
use crate::error::to_s3_error;
use crate::list_ops::bucket_owner;
use crate::tagging::{TagSource, pairs, tag_set, validate_tags};
use crate::unsupported::{
    check_delete_bucket_tagging, check_get_bucket_tagging, check_get_bucket_versioning,
    check_put_bucket_tagging, check_put_bucket_versioning, reject_expected_owner,
};
use crate::{MucketS3, StatusOverride};

const DEFAULT_REGION: &str = "us-east-1";

fn reject_unsupported(input: &CreateBucketInput) -> S3Result<()> {
    if input
        .acl
        .as_ref()
        .is_some_and(|a| a.as_str() != BucketCannedACL::PRIVATE)
    {
        return Err(s3_error!(
            NotImplemented,
            "ACLs other than private are not supported"
        ));
    }
    if input.grant_full_control.is_some()
        || input.grant_read.is_some()
        || input.grant_read_acp.is_some()
        || input.grant_write.is_some()
        || input.grant_write_acp.is_some()
    {
        return Err(s3_error!(NotImplemented, "ACL grants are not supported"));
    }
    if input.object_lock_enabled_for_bucket == Some(true) {
        return Err(s3_error!(NotImplemented, "Object Lock is not supported"));
    }
    if input
        .object_ownership
        .as_ref()
        .is_some_and(|o| o.as_str() != ObjectOwnership::BUCKET_OWNER_ENFORCED)
    {
        return Err(s3_error!(
            NotImplemented,
            "Only the BucketOwnerEnforced object ownership is supported"
        ));
    }
    if input.bucket_namespace.is_some() {
        return Err(s3_error!(
            NotImplemented,
            "Bucket namespaces are not supported"
        ));
    }
    if input
        .create_bucket_configuration
        .as_ref()
        .is_some_and(|c| c.bucket.is_some() || c.location.is_some() || c.tags.is_some())
    {
        return Err(s3_error!(
            NotImplemented,
            "Directory bucket and tag configuration are not supported"
        ));
    }
    Ok(())
}

fn check_location(input: &CreateBucketInput, region: &str) -> S3Result<()> {
    let constraint = input
        .create_bucket_configuration
        .as_ref()
        .and_then(|c| c.location_constraint.as_ref())
        .map(|l| l.as_str())
        .filter(|l| !l.is_empty());
    let ok = match constraint {
        Some(c) => c == region,
        None => region == DEFAULT_REGION,
    };
    if ok {
        Ok(())
    } else {
        Err(s3_error!(
            IllegalLocationConstraintException,
            "The location constraint is incompatible for the region specific endpoint this request was sent to."
        ))
    }
}

pub(crate) async fn create_bucket(
    s3: &MucketS3,
    req: S3Request<CreateBucketInput>,
) -> S3Result<S3Response<CreateBucketOutput>> {
    reject_unsupported(&req.input)?;
    check_location(&req.input, &s3.region)?;
    let name = req.input.bucket;
    match s3
        .store
        .create_bucket_with(
            &name,
            s3.default_public_access_block
                .then_some(PublicAccessBlock::ALL),
        )
        .await
    {
        Ok(_) => {}
        Err(StoreError::BucketAlreadyExists) if s3.region == DEFAULT_REGION => {}
        Err(e) => return Err(to_s3_error(e)),
    }
    Ok(S3Response::new(CreateBucketOutput {
        location: Some(format!("/{name}")),
        ..Default::default()
    }))
}

pub(crate) async fn head_bucket(
    s3: &MucketS3,
    req: S3Request<HeadBucketInput>,
) -> S3Result<S3Response<HeadBucketOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    s3.store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(HeadBucketOutput {
        bucket_region: Some(s3.region.clone()),
        ..Default::default()
    }))
}

pub(crate) async fn delete_bucket(
    s3: &MucketS3,
    req: S3Request<DeleteBucketInput>,
) -> S3Result<S3Response<DeleteBucketOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    s3.store
        .delete_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketOutput {}))
}

const MAX_BUCKETS_LIMIT: i32 = 10_000;

pub(crate) async fn list_buckets(
    s3: &MucketS3,
    req: S3Request<ListBucketsInput>,
) -> S3Result<S3Response<ListBucketsOutput>> {
    let input = req.input;
    let limit = match input.max_buckets {
        None => usize::MAX,
        Some(n) if (1..=MAX_BUCKETS_LIMIT).contains(&n) => n as usize,
        Some(_) => {
            return Err(s3_error!(
                InvalidArgument,
                "Argument max-buckets must be an integer between 1 and 10000"
            ));
        }
    };
    let after = input
        .continuation_token
        .as_deref()
        .map(|t| {
            URL_SAFE_NO_PAD
                .decode(t)
                .ok()
                .and_then(|b| String::from_utf8(b).ok())
                .ok_or_else(|| s3_error!(InvalidArgument, "The continuation token is invalid"))
        })
        .transpose()?;
    let region_matches = input
        .bucket_region
        .as_deref()
        .is_none_or(|r| r == s3.region);
    let prefix = input.prefix.as_deref().unwrap_or("");

    let mut matching = if region_matches {
        s3.store.list_buckets().await.map_err(to_s3_error)?
    } else {
        Vec::new()
    };
    matching.retain(|b| {
        b.name.starts_with(prefix) && after.as_ref().is_none_or(|a| b.name.as_str() > a.as_str())
    });
    let truncated = matching.len() > limit;
    matching.truncate(limit);
    let continuation_token = truncated
        .then(|| matching.last())
        .flatten()
        .map(|b| URL_SAFE_NO_PAD.encode(b.name.as_bytes()));

    let buckets: Buckets = matching
        .into_iter()
        .map(|b| Bucket {
            name: Some(b.name),
            creation_date: Some(Timestamp::from(b.created)),
            ..Default::default()
        })
        .collect();
    Ok(S3Response::new(ListBucketsOutput {
        buckets: Some(buckets),
        continuation_token,
        prefix: input.prefix.filter(|p| !p.is_empty()),
        owner: Some(bucket_owner(s3)),
    }))
}

pub(crate) async fn get_bucket_location(
    s3: &MucketS3,
    req: S3Request<GetBucketLocationInput>,
) -> S3Result<S3Response<GetBucketLocationOutput>> {
    reject_expected_owner(req.input.expected_bucket_owner.as_ref())?;
    s3.store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let location_constraint = (s3.region != DEFAULT_REGION).then(|| s3.region.clone().into());
    Ok(S3Response::new(GetBucketLocationOutput {
        location_constraint,
    }))
}

pub(crate) async fn get_bucket_tagging(
    s3: &MucketS3,
    req: S3Request<GetBucketTaggingInput>,
) -> S3Result<S3Response<GetBucketTaggingOutput>> {
    check_get_bucket_tagging(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let tags = s3
        .store
        .bucket_tags(&bucket)
        .await
        .map_err(to_s3_error)?
        .ok_or_else(|| s3_error!(NoSuchTagSet, "The TagSet does not exist"))?;
    Ok(S3Response::new(GetBucketTaggingOutput {
        tag_set: tag_set(&tags),
    }))
}

pub(crate) async fn put_bucket_tagging(
    s3: &MucketS3,
    req: S3Request<PutBucketTaggingInput>,
) -> S3Result<S3Response<PutBucketTaggingOutput>> {
    check_put_bucket_tagging(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let pairs = pairs(req.input.tagging.tag_set)?;
    if pairs.is_empty() {
        return Err(s3_error!(MalformedXML));
    }
    let tags = validate_tags(pairs, TagSource::BucketBody)?;
    s3.store
        .set_bucket_tags(&bucket, Some(tags))
        .await
        .map_err(to_s3_error)?;
    let mut resp = S3Response::new(PutBucketTaggingOutput::default());
    resp.extensions
        .insert(StatusOverride(StatusCode::NO_CONTENT));
    Ok(resp)
}

pub(crate) async fn delete_bucket_tagging(
    s3: &MucketS3,
    req: S3Request<DeleteBucketTaggingInput>,
) -> S3Result<S3Response<DeleteBucketTaggingOutput>> {
    check_delete_bucket_tagging(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .set_bucket_tags(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketTaggingOutput::default()))
}

pub(crate) async fn put_bucket_versioning(
    s3: &MucketS3,
    req: S3Request<PutBucketVersioningInput>,
) -> S3Result<S3Response<PutBucketVersioningOutput>> {
    check_put_bucket_versioning(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
    let enabled = match req.input.versioning_configuration.status.as_ref() {
        None => {
            return Err(s3_error!(
                IllegalVersioningConfigurationException,
                "The Versioning element must be specified"
            ));
        }
        Some(s) if s.as_str() == BucketVersioningStatus::ENABLED => true,
        Some(s) if s.as_str() == BucketVersioningStatus::SUSPENDED => false,
        Some(_) => return Err(s3_error!(MalformedXML)),
    };
    s3.store
        .set_bucket_versioning(&bucket, enabled)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(PutBucketVersioningOutput::default()))
}

pub(crate) async fn get_bucket_versioning(
    s3: &MucketS3,
    req: S3Request<GetBucketVersioningInput>,
) -> S3Result<S3Response<GetBucketVersioningOutput>> {
    check_get_bucket_versioning(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let status = match bucket.versioning {
        Versioning::Unversioned => None,
        Versioning::Enabled => Some(BucketVersioningStatus::ENABLED),
        Versioning::Suspended => Some(BucketVersioningStatus::SUSPENDED),
    };
    Ok(S3Response::new(GetBucketVersioningOutput {
        status: status.map(BucketVersioningStatus::from_static),
        mfa_delete: None,
    }))
}
