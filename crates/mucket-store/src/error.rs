use std::path::PathBuf;
use std::time::SystemTime;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("data directory {0} is not writable by uid {1}")]
    NotWritable(PathBuf, u32),
    #[error("data directory is in use by another process")]
    Locked,
    #[error("data format version {found} is not supported (this build supports {supported})")]
    UnknownFormat { found: i32, supported: i32 },
    #[error(
        "data directory {0} was created by a different (older or newer) pre-release build with another schema; move it aside or remove it and start with an empty data directory, or run the build that created it"
    )]
    StaleSchema(PathBuf),
    #[error("no such bucket")]
    NoSuchBucket,
    #[error("bucket already exists")]
    BucketAlreadyExists,
    #[error("bucket not empty")]
    BucketNotEmpty,
    #[error("public policy blocked by bucket configuration")]
    BlockPublicPolicy,
    #[error("no such key")]
    NoSuchKey,
    #[error("invalid version id")]
    InvalidVersionId,
    #[error("no such version")]
    NoSuchVersion,
    #[error("the addressed version is a delete marker")]
    DeleteMarker {
        version_id: String,
        last_modified: SystemTime,
        explicit: bool,
    },
    #[error("no such upload")]
    NoSuchUpload,
    #[error("a listed part was not uploaded or its ETag does not match")]
    InvalidPart,
    #[error("the listed part numbers are not in ascending order")]
    InvalidPartOrder,
    #[error("a part other than the last is smaller than the minimum part size")]
    EntityTooSmall,
    #[error("precondition failed")]
    PreconditionFailed,
    #[error("the key was deleted after the upload was created")]
    ConditionalRequestConflict,
    #[error("blob file {blob_id} of the addressed version is missing")]
    MissingBlob { blob_id: String },
    #[error("invalid continuation token")]
    InvalidContinuationToken,
    #[error("no such entity")]
    NoSuchEntity,
    #[error("entity already exists")]
    EntityAlreadyExists,
    #[error("entity still has {0}")]
    DeleteConflict(&'static str),
    #[error("limit exceeded")]
    LimitExceeded,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Db(#[from] rusqlite::Error),
}
