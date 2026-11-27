use s3s::dto::{
    Bucket, BucketCannedACL, Buckets, CreateBucketInput, CreateBucketOutput, DeleteBucketInput,
    DeleteBucketOutput, GetBucketLocationInput, GetBucketLocationOutput, HeadBucketInput,
    HeadBucketOutput, ListBucketsInput, ListBucketsOutput, ObjectOwnership, Owner, Timestamp,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::error::to_s3_error;
use crate::{BucketdS3, OWNER_DISPLAY_NAME, OWNER_ID};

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
    s3: &BucketdS3,
    req: S3Request<CreateBucketInput>,
) -> S3Result<S3Response<CreateBucketOutput>> {
    reject_unsupported(&req.input)?;
    check_location(&req.input, &s3.region)?;
    let name = req.input.bucket;
    match s3.store.create_bucket(&name).await {
        Ok(_) => {}
        Err(bucketd_store::StoreError::BucketAlreadyExists) if s3.region == DEFAULT_REGION => {}
        Err(e) => return Err(to_s3_error(e)),
    }
    Ok(S3Response::new(CreateBucketOutput {
        location: Some(format!("/{name}")),
        ..Default::default()
    }))
}

pub(crate) async fn head_bucket(
    s3: &BucketdS3,
    req: S3Request<HeadBucketInput>,
) -> S3Result<S3Response<HeadBucketOutput>> {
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
    s3: &BucketdS3,
    req: S3Request<DeleteBucketInput>,
) -> S3Result<S3Response<DeleteBucketOutput>> {
    s3.store
        .delete_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketOutput {}))
}

pub(crate) async fn list_buckets(
    s3: &BucketdS3,
    _req: S3Request<ListBucketsInput>,
) -> S3Result<S3Response<ListBucketsOutput>> {
    let buckets: Buckets = s3
        .store
        .list_buckets()
        .await
        .map_err(to_s3_error)?
        .into_iter()
        .map(|b| Bucket {
            name: Some(b.name),
            creation_date: Some(Timestamp::from(b.created)),
            ..Default::default()
        })
        .collect();
    Ok(S3Response::new(ListBucketsOutput {
        buckets: Some(buckets),
        owner: Some(Owner {
            id: Some(OWNER_ID.to_owned()),
            display_name: Some(OWNER_DISPLAY_NAME.to_owned()),
        }),
        ..Default::default()
    }))
}

pub(crate) async fn get_bucket_location(
    s3: &BucketdS3,
    req: S3Request<GetBucketLocationInput>,
) -> S3Result<S3Response<GetBucketLocationOutput>> {
    s3.store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let location_constraint = (s3.region != DEFAULT_REGION).then(|| s3.region.clone().into());
    Ok(S3Response::new(GetBucketLocationOutput {
        location_constraint,
    }))
}
