use http::StatusCode;
use s3s::dto::{
    DeleteBucketEncryptionInput, DeleteBucketEncryptionOutput, GetBucketEncryptionInput,
    GetBucketEncryptionOutput, PutBucketEncryptionInput, PutBucketEncryptionOutput,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::access::request_bucket;
use crate::checksum::{body_digest, verify_body_digest};
use crate::encryption::EncryptionConfig;
use crate::error::to_s3_error;
use crate::{MucketS3, StatusOverride};

pub(crate) async fn put_bucket_encryption(
    s3: &MucketS3,
    req: S3Request<PutBucketEncryptionInput>,
) -> S3Result<S3Response<PutBucketEncryptionOutput>> {
    let bucket = request_bucket(&s3.store, &req.extensions).await?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
    let config = EncryptionConfig::from_dto(&req.input.server_side_encryption_configuration)?;
    s3.store
        .set_bucket_encryption(&bucket, Some(config.to_json()))
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(PutBucketEncryptionOutput::default()))
}

pub(crate) async fn get_bucket_encryption(
    s3: &MucketS3,
    req: S3Request<GetBucketEncryptionInput>,
) -> S3Result<S3Response<GetBucketEncryptionOutput>> {
    let bucket = request_bucket(&s3.store, &req.extensions).await?;
    let config = match s3
        .store
        .bucket_encryption(&bucket)
        .await
        .map_err(to_s3_error)?
    {
        None => EncryptionConfig::default(),
        Some(text) => EncryptionConfig::from_json(&text).map_err(|error| {
            tracing::error!(bucket = %req.input.bucket, %error, "stored encryption configuration does not parse");
            s3_error!(InternalError)
        })?,
    };
    Ok(S3Response::new(GetBucketEncryptionOutput {
        server_side_encryption_configuration: Some(config.to_dto()),
    }))
}

pub(crate) async fn delete_bucket_encryption(
    s3: &MucketS3,
    req: S3Request<DeleteBucketEncryptionInput>,
) -> S3Result<S3Response<DeleteBucketEncryptionOutput>> {
    let bucket = request_bucket(&s3.store, &req.extensions).await?;
    s3.store
        .set_bucket_encryption(&bucket, None)
        .await
        .map_err(to_s3_error)?;
    let mut resp = S3Response::new(DeleteBucketEncryptionOutput::default());
    resp.extensions
        .insert(StatusOverride(StatusCode::NO_CONTENT));
    Ok(resp)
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
            input: GetBucketEncryptionInput::builder()
                .bucket("b".to_owned())
                .build()
                .unwrap(),
            method: Method::GET,
            uri: Uri::from_static("/b?encryption"),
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
        for stored in ["{", r#"{"bucket_key_enabled":"yes"}"#] {
            store
                .set_bucket_encryption(&bucket, Some(stored.to_owned()))
                .await
                .unwrap();
            let err = get_bucket_encryption(&s3, get()).await.unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InternalError, "{stored}");
        }
    }
}
