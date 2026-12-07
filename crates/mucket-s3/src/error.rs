use std::time::SystemTime;

use http::{HeaderMap, HeaderValue};
use mucket_store::StoreError;
use s3s::{S3Error, S3Result, s3_error};

use crate::object_headers::{http_date, whole_seconds};

pub fn to_s3_error(e: StoreError) -> S3Error {
    match e {
        StoreError::NoSuchBucket => s3_error!(NoSuchBucket),
        StoreError::NoSuchKey => s3_error!(NoSuchKey),
        StoreError::DeleteMarker {
            version_id,
            last_modified,
            explicit,
        } => delete_marker_error(&version_id, last_modified, explicit),
        StoreError::NoSuchUpload => s3_error!(
            NoSuchUpload,
            "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed."
        ),
        StoreError::InvalidVersionId => {
            s3_error!(InvalidArgument, "Invalid version id specified")
        }
        StoreError::NoSuchVersion => {
            s3_error!(NoSuchVersion, "The specified version does not exist.")
        }
        StoreError::PreconditionFailed => s3_error!(PreconditionFailed),
        StoreError::ConditionalRequestConflict => s3_error!(
            ConditionalRequestConflict,
            "A conflicting operation occurred. If using PutObject you can retry the request. If using multipart upload you should initiate another CreateMultipartUpload request and re-upload each part."
        ),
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
        | StoreError::StaleSchema(_)
        | StoreError::NoSuchEntity
        | StoreError::EntityAlreadyExists
        | StoreError::DeleteConflict(_)
        | StoreError::LimitExceeded) => {
            tracing::error!(error = %e, "store error");
            s3_error!(InternalError)
        }
    }
}

/// A read that addressed a delete marker: 404 `NoSuchKey` for the latest version, 405
/// `MethodNotAllowed` when the request named the marker's `versionId`.
fn delete_marker_error(version_id: &str, last_modified: SystemTime, explicit: bool) -> S3Error {
    let mut err = if explicit {
        s3_error!(
            MethodNotAllowed,
            "The specified method is not allowed against this resource."
        )
    } else {
        s3_error!(NoSuchKey)
    };
    match marker_headers(version_id, last_modified, explicit) {
        Ok(headers) => err.set_headers(headers),
        Err(e) => return e,
    }
    err
}

fn marker_headers(
    version_id: &str,
    last_modified: SystemTime,
    explicit: bool,
) -> S3Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-delete-marker", HeaderValue::from_static("true"));
    headers.insert(
        "x-amz-version-id",
        HeaderValue::try_from(version_id).map_err(S3Error::internal_error)?,
    );
    if explicit {
        let date = http_date(&whole_seconds(last_modified))?;
        headers.insert(
            "last-modified",
            HeaderValue::try_from(date).map_err(S3Error::internal_error)?,
        );
        headers.insert("allow", HeaderValue::from_static("DELETE"));
    }
    Ok(headers)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use http::StatusCode;
    use s3s::S3ErrorCode;

    use super::*;

    const ID: &str = "AbCdEfGhIjKlMnOpQrStUvWxYz012345";

    fn header<'a>(err: &'a S3Error, name: &str) -> Option<&'a str> {
        err.headers()?.get(name)?.to_str().ok()
    }

    #[test]
    fn delete_marker_errors_carry_headers() {
        let last_modified = UNIX_EPOCH + Duration::from_millis(1_900);
        let latest = to_s3_error(StoreError::DeleteMarker {
            version_id: ID.to_owned(),
            last_modified,
            explicit: false,
        });
        assert_eq!(latest.status_code(), Some(StatusCode::NOT_FOUND));
        assert_eq!(*latest.code(), S3ErrorCode::NoSuchKey);
        assert_eq!(header(&latest, "x-amz-delete-marker"), Some("true"));
        assert_eq!(header(&latest, "x-amz-version-id"), Some(ID));
        assert_eq!(header(&latest, "allow"), None);

        let explicit = to_s3_error(StoreError::DeleteMarker {
            version_id: ID.to_owned(),
            last_modified,
            explicit: true,
        });
        assert_eq!(explicit.status_code(), Some(StatusCode::METHOD_NOT_ALLOWED));
        assert_eq!(*explicit.code(), S3ErrorCode::MethodNotAllowed);
        assert_eq!(
            explicit.message(),
            Some("The specified method is not allowed against this resource.")
        );
        assert_eq!(header(&explicit, "x-amz-delete-marker"), Some("true"));
        assert_eq!(header(&explicit, "x-amz-version-id"), Some(ID));
        assert_eq!(
            header(&explicit, "last-modified"),
            Some("Thu, 01 Jan 1970 00:00:01 GMT")
        );
        assert_eq!(header(&explicit, "allow"), Some("DELETE"));
    }
}
