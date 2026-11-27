mod access;
mod auth;
mod error;
mod op_table;

use bucketd_store::Store;

pub use access::Access;
pub use auth::RootAuth;
pub use error::to_s3_error;
pub use op_table::{OP_TABLE, Support, support};

#[expect(
    dead_code,
    reason = "fields are read by the operations added in Tasks 6-9"
)]
pub struct BucketdS3 {
    pub(crate) store: Store,
    pub(crate) region: String,
}

impl BucketdS3 {
    pub fn new(store: Store, region: String) -> Self {
        Self { store, region }
    }
}

#[async_trait::async_trait]
impl s3s::S3 for BucketdS3 {}
