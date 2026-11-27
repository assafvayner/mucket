use mucket_store::StoreError;
use s3s::{S3Error, s3_error};

pub fn to_s3_error(e: StoreError) -> S3Error {
    match e {
        StoreError::NoSuchBucket => s3_error!(NoSuchBucket),
        StoreError::NoSuchKey | StoreError::DeleteMarker { .. } => s3_error!(NoSuchKey),
        StoreError::NoSuchUpload => s3_error!(NoSuchUpload),
        StoreError::InvalidVersionId => {
            s3_error!(InvalidArgument, "Invalid version id specified")
        }
        StoreError::NoSuchVersion => {
            s3_error!(NoSuchVersion, "The specified version does not exist.")
        }
        StoreError::PreconditionFailed => s3_error!(PreconditionFailed),
        StoreError::InvalidPart => s3_error!(InvalidPart),
        StoreError::InvalidPartOrder => s3_error!(InvalidPartOrder),
        StoreError::EntityTooSmall => s3_error!(EntityTooSmall),
        StoreError::BucketNotEmpty => s3_error!(BucketNotEmpty),
        StoreError::BucketAlreadyExists => s3_error!(BucketAlreadyOwnedByYou),
        StoreError::InvalidContinuationToken => {
            s3_error!(
                InvalidArgument,
                "The continuation token provided is incorrect"
            )
        }
        e @ (StoreError::Io(_)
        | StoreError::MissingBlob { .. }
        | StoreError::Db(_)
        | StoreError::NotWritable(..)
        | StoreError::Locked
        | StoreError::UnknownFormat { .. }
        | StoreError::StaleSchema) => {
            tracing::error!(error = %e, "store error");
            s3_error!(InternalError)
        }
    }
}
