use s3s::{S3Result, s3_error};

pub(crate) fn reject_expected_owner(owner: Option<&String>) -> S3Result<()> {
    if owner.is_some() {
        return Err(s3_error!(
            NotImplemented,
            "x-amz-expected-bucket-owner is not supported"
        ));
    }
    Ok(())
}
