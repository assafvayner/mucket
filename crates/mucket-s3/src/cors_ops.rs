use s3s::dto::{
    DeleteBucketCorsInput, DeleteBucketCorsOutput, GetBucketCorsInput, GetBucketCorsOutput,
    PutBucketCorsInput, PutBucketCorsOutput,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::checksum::{body_digest, verify_body_digest};
use crate::cors::CorsConfig;
use crate::error::to_s3_error;
use crate::http_error::with_elements;

pub(crate) async fn put_bucket_cors(
    s3: &MucketS3,
    req: S3Request<PutBucketCorsInput>,
) -> S3Result<S3Response<PutBucketCorsOutput>> {
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let config = CorsConfig::from_dto(&req.input.cors_configuration)?;
    s3.store
        .set_bucket_cors(&bucket, Some(config.to_json()))
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(PutBucketCorsOutput::default()))
}

pub(crate) async fn get_bucket_cors(
    s3: &MucketS3,
    req: S3Request<GetBucketCorsInput>,
) -> S3Result<S3Response<GetBucketCorsOutput>> {
    let text = s3
        .store
        .bucket_cors(&req.input.bucket)
        .await
        .map_err(to_s3_error)?
        .ok_or_else(|| {
            with_elements(
                s3_error!(
                    NoSuchCORSConfiguration,
                    "The CORS configuration does not exist"
                ),
                &[("BucketName", &req.input.bucket)],
            )
        })?;
    let config = CorsConfig::from_json(&text).map_err(|error| {
        tracing::error!(bucket = %req.input.bucket, %error, "stored cors configuration does not parse");
        s3_error!(InternalError)
    })?;
    Ok(S3Response::new(GetBucketCorsOutput {
        cors_rules: Some(config.to_dto()),
    }))
}

pub(crate) async fn delete_bucket_cors(
    s3: &MucketS3,
    req: S3Request<DeleteBucketCorsInput>,
) -> S3Result<S3Response<DeleteBucketCorsOutput>> {
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .set_bucket_cors(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketCorsOutput::default()))
}
