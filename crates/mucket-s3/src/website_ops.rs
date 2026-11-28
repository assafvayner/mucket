use s3s::dto::{
    DeleteBucketWebsiteInput, DeleteBucketWebsiteOutput, GetBucketWebsiteInput,
    GetBucketWebsiteOutput, PutBucketWebsiteInput, PutBucketWebsiteOutput,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::checksum::{body_digest, verify_body_digest};
use crate::error::to_s3_error;
use crate::website::WebsiteConfig;

pub(crate) async fn put_bucket_website(
    s3: &MucketS3,
    req: S3Request<PutBucketWebsiteInput>,
) -> S3Result<S3Response<PutBucketWebsiteOutput>> {
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
    let config = WebsiteConfig::from_dto(&req.input.website_configuration)?;
    s3.store
        .set_bucket_website(&bucket, Some(config.to_json()))
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(PutBucketWebsiteOutput::default()))
}

pub(crate) async fn get_bucket_website(
    s3: &MucketS3,
    req: S3Request<GetBucketWebsiteInput>,
) -> S3Result<S3Response<GetBucketWebsiteOutput>> {
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let text = s3
        .store
        .bucket_website(&bucket)
        .await
        .map_err(to_s3_error)?
        .ok_or_else(|| {
            s3_error!(
                NoSuchWebsiteConfiguration,
                "The specified bucket does not have a website configuration"
            )
        })?;
    let config = WebsiteConfig::from_json(&text).map_err(|error| {
        tracing::error!(bucket = %req.input.bucket, %error, "stored website configuration does not parse");
        s3_error!(InternalError)
    })?;
    Ok(S3Response::new(config.to_output()))
}

pub(crate) async fn delete_bucket_website(
    s3: &MucketS3,
    req: S3Request<DeleteBucketWebsiteInput>,
) -> S3Result<S3Response<DeleteBucketWebsiteOutput>> {
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .set_bucket_website(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketWebsiteOutput::default()))
}
