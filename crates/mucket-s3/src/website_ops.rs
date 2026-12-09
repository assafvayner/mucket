use s3s::dto::{
    DeleteBucketWebsiteInput, DeleteBucketWebsiteOutput, GetBucketWebsiteInput,
    GetBucketWebsiteOutput, PutBucketWebsiteInput, PutBucketWebsiteOutput,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::access::request_bucket;
use crate::checksum::{body_digest, verify_body_digest};
use crate::error::to_s3_error;
use crate::http_error::with_elements;
use crate::website::WebsiteConfig;

pub(crate) async fn put_bucket_website(
    s3: &MucketS3,
    req: S3Request<PutBucketWebsiteInput>,
) -> S3Result<S3Response<PutBucketWebsiteOutput>> {
    let bucket = request_bucket(&s3.store, &req.extensions).await?;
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
    let bucket = request_bucket(&s3.store, &req.extensions).await?;
    let text = s3
        .store
        .bucket_website(&bucket)
        .await
        .map_err(to_s3_error)?
        .ok_or_else(|| {
            with_elements(
                s3_error!(
                    NoSuchWebsiteConfiguration,
                    "The specified bucket does not have a website configuration"
                ),
                &[("BucketName", &req.input.bucket)],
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
    let bucket = request_bucket(&s3.store, &req.extensions).await?;
    s3.store
        .set_bucket_website(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteBucketWebsiteOutput::default()))
}

#[cfg(test)]
mod tests {
    use http::{Extensions, HeaderMap, Method, Uri};
    use mucket_store::{Store, StoreOptions};
    use s3s::S3ErrorCode;

    use super::*;
    use crate::S3Settings;

    #[tokio::test]
    async fn corrupt_stored_configuration_is_internal_error() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path(), StoreOptions::default()).unwrap();
        let s3 = MucketS3::new(
            store.clone(),
            S3Settings {
                region: "us-east-1".to_owned(),
                account_id: "123456789012".to_owned(),
                default_public_access_block: true,
            },
        );
        let bucket = store.create_bucket("b").await.unwrap();
        let get = || S3Request {
            input: GetBucketWebsiteInput::builder()
                .bucket("b".to_owned())
                .build()
                .unwrap(),
            method: Method::GET,
            uri: Uri::from_static("/b?website"),
            headers: HeaderMap::new(),
            extensions: {
                let mut extensions = Extensions::new();
                extensions.insert(bucket.clone());
                extensions
            },
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        };
        for stored in [
            "{",
            r#"{"index_suffix":null,"error_key":null,"redirect_all":null,"rules":[]}"#,
        ] {
            store
                .set_bucket_website(&bucket, Some(stored.to_owned()))
                .await
                .unwrap();
            let err = get_bucket_website(&s3, get()).await.unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InternalError, "{stored}");
        }
    }
}
