use s3s::dto::{
    AccessControlPolicy, BucketCannedACL, ObjectCannedACL, Permission, PutBucketAclInput,
    PutBucketAclOutput, PutObjectAclInput, PutObjectAclOutput, Type,
};
use s3s::{S3Error, S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::access::authz;
use crate::checksum::{body_digest, verify_body_digest};
use crate::object_ops::lookup_for_head;
use crate::unsupported::check_put_object_acl;

const OBJECT_CANNED_ACLS: [&str; 7] = [
    ObjectCannedACL::PRIVATE,
    ObjectCannedACL::PUBLIC_READ,
    ObjectCannedACL::PUBLIC_READ_WRITE,
    ObjectCannedACL::AUTHENTICATED_READ,
    ObjectCannedACL::AWS_EXEC_READ,
    ObjectCannedACL::BUCKET_OWNER_READ,
    ObjectCannedACL::BUCKET_OWNER_FULL_CONTROL,
];
const BUCKET_CANNED_ACLS: [&str; 4] = [
    BucketCannedACL::PRIVATE,
    BucketCannedACL::PUBLIC_READ,
    BucketCannedACL::PUBLIC_READ_WRITE,
    BucketCannedACL::AUTHENTICATED_READ,
];

/// Every bucket is `BucketOwnerEnforced`: S3 refuses any ACL that would grant more than the
/// owner's full control.
pub(crate) fn acl_not_supported() -> S3Error {
    s3_error!(
        AccessControlListNotSupported,
        "The bucket does not allow ACLs"
    )
}

fn known_canned(known: &[&str], value: &str) -> S3Result<()> {
    if !known.contains(&value) {
        return Err(s3_error!(InvalidArgument, "Invalid canned ACL {value}"));
    }
    Ok(())
}

/// The canned ACLs an object write may carry: owner-only, so nothing is ignored by accepting them.
pub(crate) fn check_object_write_acl(
    canned: Option<&ObjectCannedACL>,
    grants: bool,
) -> S3Result<()> {
    if let Some(acl) = canned {
        known_canned(&OBJECT_CANNED_ACLS, acl.as_str())?;
    }
    if grants || canned.is_some_and(|a| !owner_only_object_acl(a)) {
        return Err(acl_not_supported());
    }
    Ok(())
}

pub(crate) fn check_create_bucket_acl(
    canned: Option<&BucketCannedACL>,
    grants: bool,
) -> S3Result<()> {
    if let Some(acl) = canned {
        known_canned(&BUCKET_CANNED_ACLS, acl.as_str())?;
    }
    if grants || canned.is_some_and(|a| a.as_str() != BucketCannedACL::PRIVATE) {
        return Err(s3_error!(
            InvalidBucketAclWithObjectOwnership,
            "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting"
        ));
    }
    Ok(())
}

fn owner_only_object_acl(acl: &ObjectCannedACL) -> bool {
    matches!(
        acl.as_str(),
        ObjectCannedACL::PRIVATE | ObjectCannedACL::BUCKET_OWNER_FULL_CONTROL
    )
}

/// Whether an `AccessControlPolicy` names the bucket owner as owner and grants only the owner's
/// `FULL_CONTROL`; a policy without `Owner` is malformed.
fn owner_only_policy(policy: &AccessControlPolicy, owner_id: &str) -> S3Result<bool> {
    let Some(owner) = &policy.owner else {
        return Err(s3_error!(
            MalformedACLError,
            "The XML you provided was not well-formed or did not validate against our published schema"
        ));
    };
    let grants = policy.grants.as_deref().unwrap_or_default();
    let grant_ok = match grants {
        [grant] => {
            grant.permission.as_ref().map(Permission::as_str) == Some(Permission::FULL_CONTROL)
                && grant.grantee.as_ref().is_some_and(|g| {
                    g.type_.as_str() == Type::CANONICAL_USER
                        && g.id.as_deref() == Some(owner_id)
                        && g.email_address.is_none()
                        && g.uri.is_none()
                })
        }
        _ => false,
    };
    Ok(owner.id.as_deref() == Some(owner_id) && grant_ok)
}

/// The ACL of a PutBucketAcl or PutObjectAcl request: accepted only when it says what the bucket
/// already enforces, owner full control, and nothing else. `canned_ok` is whether the (known)
/// canned ACL is owner-only.
fn check_acl_write(
    canned_ok: Option<bool>,
    policy: Option<&AccessControlPolicy>,
    grants: bool,
    owner_id: &str,
) -> S3Result<()> {
    if policy.is_some() && (canned_ok.is_some() || grants) {
        return Err(s3_error!(
            UnexpectedContent,
            "This request does not support content"
        ));
    }
    let policy_ok = policy.map(|p| owner_only_policy(p, owner_id)).transpose()?;
    if grants || (canned_ok != Some(true) && policy_ok != Some(true)) {
        return Err(acl_not_supported());
    }
    Ok(())
}

fn any_grant(full_control: bool, read: bool, read_acp: bool, write: bool, write_acp: bool) -> bool {
    full_control || read || read_acp || write || write_acp
}

pub(crate) async fn put_bucket_acl(
    s3: &MucketS3,
    req: S3Request<PutBucketAclInput>,
) -> S3Result<S3Response<PutBucketAclOutput>> {
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let input = &req.input;
    let canned_ok = input
        .acl
        .as_ref()
        .map(|a| {
            known_canned(&BUCKET_CANNED_ACLS, a.as_str())
                .map(|()| a.as_str() == BucketCannedACL::PRIVATE)
        })
        .transpose()?;
    check_acl_write(
        canned_ok,
        input.access_control_policy.as_ref(),
        any_grant(
            input.grant_full_control.is_some(),
            input.grant_read.is_some(),
            input.grant_read_acp.is_some(),
            input.grant_write.is_some(),
            input.grant_write_acp.is_some(),
        ),
        &s3.owner_id,
    )?;
    Ok(S3Response::new(PutBucketAclOutput::default()))
}

pub(crate) async fn put_object_acl(
    s3: &MucketS3,
    req: S3Request<PutObjectAclInput>,
) -> S3Result<S3Response<PutObjectAclOutput>> {
    check_put_object_acl(&req.input)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let input = &req.input;
    let canned_ok = input
        .acl
        .as_ref()
        .map(|a| known_canned(&OBJECT_CANNED_ACLS, a.as_str()).map(|()| owner_only_object_acl(a)))
        .transpose()?;
    check_acl_write(
        canned_ok,
        input.access_control_policy.as_ref(),
        any_grant(
            input.grant_full_control.is_some(),
            input.grant_read.is_some(),
            input.grant_read_acp.is_some(),
            input.grant_write.is_some(),
            input.grant_write_acp.is_some(),
        ),
        &s3.owner_id,
    )?;
    lookup_for_head(
        s3,
        authz(&req)?,
        &input.bucket,
        &input.key,
        input.version_id.as_deref(),
    )
    .await?;
    Ok(S3Response::new(PutObjectAclOutput::default()))
}

#[cfg(test)]
mod tests {
    use s3s::S3ErrorCode;
    use s3s::dto::{Grant, Grantee, Owner};

    use super::*;
    use crate::stub_ops::owner_grant;

    fn policy(owner: Option<&str>, grants: Vec<Grant>) -> AccessControlPolicy {
        AccessControlPolicy {
            owner: owner.map(|id| Owner {
                display_name: None,
                id: Some(id.to_owned()),
            }),
            grants: Some(grants),
        }
    }

    fn grant(type_: &str, id: Option<&str>, uri: Option<&str>, permission: &str) -> Grant {
        Grant {
            grantee: Some(Grantee {
                display_name: None,
                email_address: None,
                id: id.map(str::to_owned),
                type_: Type::from(type_.to_owned()),
                uri: uri.map(str::to_owned),
            }),
            permission: Some(Permission::from(permission.to_owned())),
        }
    }

    fn code(result: S3Result<()>) -> Option<S3ErrorCode> {
        result.err().map(|e| e.code().clone())
    }

    fn rejected(result: S3Result<()>) -> bool {
        code(result) == Some(S3ErrorCode::AccessControlListNotSupported)
    }

    #[test]
    fn object_write_acls() {
        let canned = |s: &str| ObjectCannedACL::from(s.to_owned());
        assert!(check_object_write_acl(None, false).is_ok());
        assert!(check_object_write_acl(Some(&canned("private")), false).is_ok());
        assert!(check_object_write_acl(Some(&canned("bucket-owner-full-control")), false).is_ok());
        for other in [
            "public-read",
            "public-read-write",
            "authenticated-read",
            "aws-exec-read",
            "bucket-owner-read",
        ] {
            assert!(
                rejected(check_object_write_acl(Some(&canned(other)), false)),
                "{other}"
            );
        }
        for unknown in ["bogus", "Private", "log-delivery-write"] {
            assert_eq!(
                code(check_object_write_acl(Some(&canned(unknown)), false)),
                Some(S3ErrorCode::InvalidArgument),
                "{unknown}"
            );
        }
        assert!(rejected(check_object_write_acl(None, true)));
        assert!(rejected(check_object_write_acl(
            Some(&canned("private")),
            true
        )));
    }

    #[test]
    fn create_bucket_acls() {
        let canned = |s: &str| BucketCannedACL::from(s.to_owned());
        let ownership = Some(S3ErrorCode::InvalidBucketAclWithObjectOwnership);
        assert!(check_create_bucket_acl(None, false).is_ok());
        assert!(check_create_bucket_acl(Some(&canned("private")), false).is_ok());
        for other in ["public-read", "public-read-write", "authenticated-read"] {
            assert_eq!(
                code(check_create_bucket_acl(Some(&canned(other)), false)),
                ownership,
                "{other}"
            );
        }
        assert_eq!(
            code(check_create_bucket_acl(
                Some(&canned("bucket-owner-full-control")),
                false
            )),
            Some(S3ErrorCode::InvalidArgument)
        );
        assert_eq!(code(check_create_bucket_acl(None, true)), ownership);
    }

    #[test]
    fn acl_write_table() {
        let me = "owner";
        let (owner, grants) = owner_grant(me);
        let mine = AccessControlPolicy {
            owner: Some(owner),
            grants: Some(grants.clone()),
        };
        let check = |canned, policy: Option<&AccessControlPolicy>, grants| {
            check_acl_write(canned, policy, grants, me)
        };
        assert!(check(Some(true), None, false).is_ok());
        assert!(check(None, Some(&mine), false).is_ok());
        assert!(rejected(check(None, None, false)));
        assert!(rejected(check(Some(false), None, false)));
        assert!(rejected(check(Some(true), None, true)));
        assert!(rejected(check(None, None, true)));
        for (canned, grants) in [(Some(true), false), (Some(false), false), (None, true)] {
            assert_eq!(
                code(check(canned, Some(&mine), grants)),
                Some(S3ErrorCode::UnexpectedContent),
                "{canned:?} {grants}"
            );
        }
        assert_eq!(
            code(check(None, Some(&policy(None, grants.clone())), false)),
            Some(S3ErrorCode::MalformedACLError)
        );
        let full = |type_, id, uri| grant(type_, id, uri, "FULL_CONTROL");
        for (what, bad) in [
            ("other owner", policy(Some("other"), grants.clone())),
            ("no grant", policy(Some(me), vec![])),
            (
                "two grants",
                policy(Some(me), vec![grants[0].clone(), grants[0].clone()]),
            ),
            (
                "read",
                policy(
                    Some(me),
                    vec![grant("CanonicalUser", Some(me), None, "READ")],
                ),
            ),
            (
                "other grantee",
                policy(Some(me), vec![full("CanonicalUser", Some("other"), None)]),
            ),
            (
                "group",
                policy(
                    Some(me),
                    vec![full(
                        "Group",
                        None,
                        Some("http://acs.amazonaws.com/groups/global/AllUsers"),
                    )],
                ),
            ),
            (
                "owner with a uri",
                policy(
                    Some(me),
                    vec![full("CanonicalUser", Some(me), Some("http://x"))],
                ),
            ),
        ] {
            assert!(rejected(check(None, Some(&bad), false)), "{what}");
        }
    }
}
