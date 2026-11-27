use s3s::access::{S3Access, S3AccessContext};
use s3s::{S3Result, s3_error};

use crate::op_table::{Support, support};

pub struct Access;

#[async_trait::async_trait]
impl S3Access for Access {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        let op = cx.s3_op().name();
        let Some(support) = support(op) else {
            tracing::error!(op, "operation missing from the operation table");
            return Err(s3_error!(InternalError));
        };
        if cx.credentials().is_none() {
            return Err(s3_error!(AccessDenied));
        }
        match support {
            Support::NotImplemented => Err(s3_error!(NotImplemented)),
            Support::Implemented | Support::Stubbed => Ok(()),
        }
    }
}
