use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("data directory {0} is not writable by uid {1}")]
    NotWritable(PathBuf, u32),
    #[error("data directory is in use by another process")]
    Locked,
    #[error("data format version {found} is not supported (this build supports {supported})")]
    UnknownFormat { found: i32, supported: i32 },
    #[error(
        "data directory was created by an older pre-release build with a different schema; remove it and start empty"
    )]
    StaleSchema,
    #[error("no such bucket")]
    NoSuchBucket,
    #[error("bucket already exists")]
    BucketAlreadyExists,
    #[error("bucket not empty")]
    BucketNotEmpty,
    #[error("no such key")]
    NoSuchKey,
    #[error("no such upload")]
    NoSuchUpload,
    #[error("precondition failed")]
    PreconditionFailed,
    #[error("blob file {blob_id} of the latest version is missing")]
    MissingBlob { blob_id: String },
    #[error("invalid continuation token")]
    InvalidContinuationToken,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Db(#[from] rusqlite::Error),
}
