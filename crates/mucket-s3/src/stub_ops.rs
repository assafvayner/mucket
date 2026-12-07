use s3s::dto::{
    GetBucketAccelerateConfigurationInput, GetBucketAccelerateConfigurationOutput,
    GetBucketAclInput, GetBucketAclOutput, GetBucketLifecycleConfigurationInput,
    GetBucketLifecycleConfigurationOutput, GetBucketLoggingInput, GetBucketLoggingOutput,
    GetBucketNotificationConfigurationInput, GetBucketNotificationConfigurationOutput,
    GetBucketOwnershipControlsInput, GetBucketOwnershipControlsOutput, GetBucketReplicationInput,
    GetBucketReplicationOutput, GetBucketRequestPaymentInput, GetBucketRequestPaymentOutput,
    GetObjectAclInput, GetObjectAclOutput, GetObjectLockConfigurationInput,
    GetObjectLockConfigurationOutput, Grant, Grantee, Grants, ObjectOwnership, Owner,
    OwnershipControls, OwnershipControlsRule, Payer, Permission, Type,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::access::authz;
use crate::http_error::with_elements;
use crate::object_ops::lookup_for_head;
use crate::unsupported::{check_get_bucket_accelerate_configuration, check_get_object_acl};

/// The owner and the one grant S3 reports for every bucket and object while ACLs are disabled.
pub(crate) fn owner_grant(owner_id: &str) -> (Owner, Grants) {
    let owner = Owner {
        display_name: None,
        id: Some(owner_id.to_owned()),
    };
    let grant = Grant {
        grantee: Some(Grantee {
            display_name: None,
            email_address: None,
            id: Some(owner_id.to_owned()),
            type_: Type::from_static(Type::CANONICAL_USER),
            uri: None,
        }),
        permission: Some(Permission::from_static(Permission::FULL_CONTROL)),
    };
    (owner, vec![grant])
}

pub(crate) async fn get_bucket_acl(
    s3: &MucketS3,
    _req: S3Request<GetBucketAclInput>,
) -> S3Result<S3Response<GetBucketAclOutput>> {
    let (owner, grants) = owner_grant(&s3.owner_id);
    Ok(S3Response::new(GetBucketAclOutput {
        grants: Some(grants),
        owner: Some(owner),
    }))
}

pub(crate) async fn get_object_acl(
    s3: &MucketS3,
    req: S3Request<GetObjectAclInput>,
) -> S3Result<S3Response<GetObjectAclOutput>> {
    check_get_object_acl(&req.input)?;
    lookup_for_head(
        s3,
        authz(&req)?,
        &req.input.bucket,
        &req.input.key,
        req.input.version_id.as_deref(),
    )
    .await?;
    let (owner, grants) = owner_grant(&s3.owner_id);
    Ok(S3Response::new(GetObjectAclOutput {
        grants: Some(grants),
        owner: Some(owner),
        request_charged: None,
    }))
}

pub(crate) async fn get_bucket_ownership_controls(
    _s3: &MucketS3,
    _req: S3Request<GetBucketOwnershipControlsInput>,
) -> S3Result<S3Response<GetBucketOwnershipControlsOutput>> {
    Ok(S3Response::new(GetBucketOwnershipControlsOutput {
        ownership_controls: Some(OwnershipControls {
            rules: vec![OwnershipControlsRule {
                object_ownership: ObjectOwnership::from_static(
                    ObjectOwnership::BUCKET_OWNER_ENFORCED,
                ),
            }],
        }),
    }))
}

pub(crate) async fn get_bucket_lifecycle_configuration(
    _s3: &MucketS3,
    req: S3Request<GetBucketLifecycleConfigurationInput>,
) -> S3Result<S3Response<GetBucketLifecycleConfigurationOutput>> {
    Err(with_elements(
        s3_error!(
            NoSuchLifecycleConfiguration,
            "The lifecycle configuration does not exist"
        ),
        &[("BucketName", &req.input.bucket)],
    ))
}

pub(crate) async fn get_bucket_replication(
    _s3: &MucketS3,
    req: S3Request<GetBucketReplicationInput>,
) -> S3Result<S3Response<GetBucketReplicationOutput>> {
    Err(with_elements(
        s3_error!(
            ReplicationConfigurationNotFoundError,
            "The replication configuration was not found"
        ),
        &[("BucketName", &req.input.bucket)],
    ))
}

pub(crate) async fn get_object_lock_configuration(
    _s3: &MucketS3,
    req: S3Request<GetObjectLockConfigurationInput>,
) -> S3Result<S3Response<GetObjectLockConfigurationOutput>> {
    Err(with_elements(
        s3_error!(
            ObjectLockConfigurationNotFoundError,
            "Object Lock configuration does not exist for this bucket"
        ),
        &[("BucketName", &req.input.bucket)],
    ))
}

pub(crate) async fn get_bucket_notification_configuration(
    _s3: &MucketS3,
    _req: S3Request<GetBucketNotificationConfigurationInput>,
) -> S3Result<S3Response<GetBucketNotificationConfigurationOutput>> {
    Ok(S3Response::new(
        GetBucketNotificationConfigurationOutput::default(),
    ))
}

pub(crate) async fn get_bucket_logging(
    _s3: &MucketS3,
    _req: S3Request<GetBucketLoggingInput>,
) -> S3Result<S3Response<GetBucketLoggingOutput>> {
    Ok(S3Response::new(GetBucketLoggingOutput::default()))
}

pub(crate) async fn get_bucket_accelerate_configuration(
    _s3: &MucketS3,
    req: S3Request<GetBucketAccelerateConfigurationInput>,
) -> S3Result<S3Response<GetBucketAccelerateConfigurationOutput>> {
    check_get_bucket_accelerate_configuration(&req.input)?;
    Ok(S3Response::new(
        GetBucketAccelerateConfigurationOutput::default(),
    ))
}

pub(crate) async fn get_bucket_request_payment(
    _s3: &MucketS3,
    _req: S3Request<GetBucketRequestPaymentInput>,
) -> S3Result<S3Response<GetBucketRequestPaymentOutput>> {
    Ok(S3Response::new(GetBucketRequestPaymentOutput {
        payer: Some(Payer::from_static(Payer::BUCKET_OWNER)),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_grant_shape() {
        let (owner, grants) = owner_grant("abc");
        assert_eq!(owner.id.as_deref(), Some("abc"));
        assert_eq!(owner.display_name, None);
        assert_eq!(grants.len(), 1);
        let grantee = grants[0].grantee.as_ref().unwrap();
        assert_eq!(grantee.type_.as_str(), Type::CANONICAL_USER);
        assert_eq!(grantee.id.as_deref(), Some("abc"));
        assert_eq!(grantee.display_name, None);
        assert_eq!(grantee.email_address, None);
        assert_eq!(grantee.uri, None);
        assert_eq!(
            grants[0].permission.as_ref().map(Permission::as_str),
            Some(Permission::FULL_CONTROL)
        );
    }
}
