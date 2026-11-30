use s3s::dto::{
    AccessControlPolicy, BucketCannedACL, ObjectCannedACL, PutBucketAclInput, PutBucketAclOutput,
    PutObjectAclInput, PutObjectAclOutput,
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
const CANONICAL_ID_LEN: usize = 64;
const BUCKET_CANNED_ACLS: [&str; 4] = [
    BucketCannedACL::PRIVATE,
    BucketCannedACL::PUBLIC_READ,
    BucketCannedACL::PUBLIC_READ_WRITE,
    BucketCannedACL::AUTHENTICATED_READ,
];

/// Every bucket is `BucketOwnerEnforced`: S3 refuses every ACL write, and any ACL on an object
/// write that would grant more than the bucket owner already has.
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

/// `grants` are the values of the request's grant headers.
pub(crate) fn check_create_bucket_acl(
    canned: Option<&BucketCannedACL>,
    grants: &[&str],
) -> S3Result<()> {
    if let Some(acl) = canned {
        known_canned(&BUCKET_CANNED_ACLS, acl.as_str())?;
    }
    for value in grants {
        check_grantee_ids(value)?;
    }
    if !grants.is_empty() || canned.is_some_and(|a| a.as_str() != BucketCannedACL::PRIVATE) {
        return Err(s3_error!(
            InvalidBucketAclWithObjectOwnership,
            "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting"
        ));
    }
    Ok(())
}

/// A grant header lists `type="value"` grantees separated by commas; an `id` grantee must be a
/// canonical user id, 64 hex digits.
fn check_grantee_ids(value: &str) -> S3Result<()> {
    for grantee in value.split(',') {
        let Some((kind, id)) = grantee.split_once('=') else {
            continue;
        };
        if !kind.trim().eq_ignore_ascii_case("id") {
            continue;
        }
        let id = id.trim();
        let id = id
            .strip_prefix('"')
            .and_then(|id| id.strip_suffix('"'))
            .unwrap_or(id);
        if id.len() != CANONICAL_ID_LEN || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(s3_error!(InvalidArgument, "Invalid id"));
        }
    }
    Ok(())
}

/// Owner-only: `bucket-owner-read` and `bucket-owner-full-control` name the bucket owner, who
/// owns every object of a `BucketOwnerEnforced` bucket.
fn owner_only_object_acl(acl: &ObjectCannedACL) -> bool {
    matches!(
        acl.as_str(),
        ObjectCannedACL::PRIVATE
            | ObjectCannedACL::BUCKET_OWNER_READ
            | ObjectCannedACL::BUCKET_OWNER_FULL_CONTROL
    )
}

/// The form checks of a PutBucketAcl or PutObjectAcl request, made before it is refused: a body
/// together with a canned ACL or grant headers, a body without `Owner`.
fn check_acl_form(
    policy: Option<&AccessControlPolicy>,
    canned: bool,
    grants: bool,
) -> S3Result<()> {
    let Some(policy) = policy else {
        return Ok(());
    };
    if canned || grants {
        return Err(s3_error!(
            UnexpectedContent,
            "This request does not support content"
        ));
    }
    if policy.owner.is_none() {
        return Err(s3_error!(
            MalformedACLError,
            "The XML you provided was not well-formed or did not validate against our published schema"
        ));
    }
    Ok(())
}

fn any_grant(full_control: bool, read: bool, read_acp: bool, write: bool, write_acp: bool) -> bool {
    full_control || read || read_acp || write || write_acp
}

pub(crate) async fn put_bucket_acl(
    req: S3Request<PutBucketAclInput>,
) -> S3Result<S3Response<PutBucketAclOutput>> {
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let input = &req.input;
    if let Some(acl) = &input.acl {
        known_canned(&BUCKET_CANNED_ACLS, acl.as_str())?;
    }
    check_acl_form(
        input.access_control_policy.as_ref(),
        input.acl.is_some(),
        any_grant(
            input.grant_full_control.is_some(),
            input.grant_read.is_some(),
            input.grant_read_acp.is_some(),
            input.grant_write.is_some(),
            input.grant_write_acp.is_some(),
        ),
    )?;
    Err(acl_not_supported())
}

pub(crate) async fn put_object_acl(
    s3: &MucketS3,
    req: S3Request<PutObjectAclInput>,
) -> S3Result<S3Response<PutObjectAclOutput>> {
    check_put_object_acl(&req.input)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let input = &req.input;
    if let Some(acl) = &input.acl {
        known_canned(&OBJECT_CANNED_ACLS, acl.as_str())?;
    }
    check_acl_form(
        input.access_control_policy.as_ref(),
        input.acl.is_some(),
        any_grant(
            input.grant_full_control.is_some(),
            input.grant_read.is_some(),
            input.grant_read_acp.is_some(),
            input.grant_write.is_some(),
            input.grant_write_acp.is_some(),
        ),
    )?;
    lookup_for_head(
        s3,
        authz(&req)?,
        &input.bucket,
        &input.key,
        input.version_id.as_deref(),
    )
    .await?;
    Err(acl_not_supported())
}

#[cfg(test)]
mod tests {
    use s3s::S3ErrorCode;

    use super::*;
    use crate::stub_ops::owner_grant;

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
        for owner_only in ["private", "bucket-owner-read", "bucket-owner-full-control"] {
            assert!(
                check_object_write_acl(Some(&canned(owner_only)), false).is_ok(),
                "{owner_only}"
            );
        }
        for other in [
            "public-read",
            "public-read-write",
            "authenticated-read",
            "aws-exec-read",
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
        let owner = "a".repeat(64);
        let owner_grant = format!("id=\"{owner}\"");
        assert!(check_create_bucket_acl(None, &[]).is_ok());
        assert!(check_create_bucket_acl(Some(&canned("private")), &[]).is_ok());
        for other in ["public-read", "public-read-write", "authenticated-read"] {
            assert_eq!(
                code(check_create_bucket_acl(Some(&canned(other)), &[])),
                ownership,
                "{other}"
            );
        }
        assert_eq!(
            code(check_create_bucket_acl(
                Some(&canned("bucket-owner-full-control")),
                &[]
            )),
            Some(S3ErrorCode::InvalidArgument)
        );
        for grant in [
            owner_grant.as_str(),
            "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"",
            "emailAddress=\"a@example.com\"",
            &format!("id={owner}, uri=\"http://x\""),
        ] {
            assert_eq!(
                code(check_create_bucket_acl(None, &[grant])),
                ownership,
                "{grant}"
            );
        }
        for malformed in [
            "id=\"0123456789abcdef\"",
            "id=\"\"",
            &format!("uri=\"http://x\", id=\"{}\"", "g".repeat(64)),
        ] {
            assert_eq!(
                code(check_create_bucket_acl(
                    None,
                    &[owner_grant.as_str(), malformed]
                )),
                Some(S3ErrorCode::InvalidArgument),
                "{malformed}"
            );
        }
    }

    #[test]
    fn acl_write_forms() {
        let (owner, grants) = owner_grant("owner");
        let mine = AccessControlPolicy {
            owner: Some(owner),
            grants: Some(grants.clone()),
        };
        let ownerless = AccessControlPolicy {
            owner: None,
            grants: Some(grants),
        };
        for (canned, grants) in [(false, false), (true, false), (false, true), (true, true)] {
            assert!(check_acl_form(None, canned, grants).is_ok());
        }
        assert!(check_acl_form(Some(&mine), false, false).is_ok());
        for (canned, grants) in [(true, false), (false, true)] {
            assert_eq!(
                code(check_acl_form(Some(&mine), canned, grants)),
                Some(S3ErrorCode::UnexpectedContent),
                "{canned} {grants}"
            );
        }
        assert_eq!(
            code(check_acl_form(Some(&ownerless), false, false)),
            Some(S3ErrorCode::MalformedACLError)
        );
    }
}
