use s3s::dto::{
    AccessControlPolicy, BucketCannedACL, ObjectCannedACL, PutBucketAclInput, PutBucketAclOutput,
    PutObjectAclInput, PutObjectAclOutput,
};
use s3s::{S3Error, S3Request, S3Response, S3Result, s3_error};

use crate::MucketS3;
use crate::access::{Authz, authz};
use crate::actions::{bucket_arn, object_arn};
use crate::checksum::{body_digest, verify_body_digest};
use crate::error::to_s3_error;
use crate::http_error::with_elements;
use crate::unsupported::check_put_object_acl;
use crate::versions::selector;

/// PutBucketAcl knows these too, refusing each with the ownership answer rather than as an unknown
/// canned ACL (observed: aws-exec-read in run 8, bucket-owner-read in run 9).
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

/// A PutBucketAcl with neither a canned ACL, nor a grant header, nor a body (observed: the code
/// in run 7, the message in run 8, the MissingHeaderName element in runs 9 and 10).
fn missing_acl() -> S3Error {
    with_elements(
        s3_error!(
            MissingSecurityHeader,
            "Your request was missing a required header"
        ),
        &[("MissingHeaderName", "x-amz-acl")],
    )
}

fn known_canned(known: &[&str], value: &str) -> S3Result<()> {
    if !known.contains(&value) {
        return Err(s3_error!(InvalidArgument, "Invalid canned ACL {value}"));
    }
    Ok(())
}

/// The canned ACLs an object write may carry: owner-only, so nothing is ignored by accepting them.
/// `grants` are the values of the request's grant headers; `owner_id` is the account's canonical
/// id.
pub(crate) fn check_object_write_acl(
    canned: Option<&ObjectCannedACL>,
    grants: &[&str],
    owner_id: &str,
) -> S3Result<()> {
    if let Some(acl) = canned {
        known_canned(&OBJECT_CANNED_ACLS, acl.as_str())?;
    }
    check_grant_headers(grants, owner_id)?;
    if !grants.is_empty() || canned.is_some_and(|a| !owner_only_object_acl(a)) {
        return Err(acl_not_supported());
    }
    Ok(())
}

/// `full_control` is the `x-amz-grant-full-control` value, accepted when it names only the owner
/// (`owner_id`), as `private` is; `grants` are the values of the other grant headers.
pub(crate) fn check_create_bucket_acl(
    canned: Option<&BucketCannedACL>,
    full_control: Option<&str>,
    grants: &[&str],
    owner_id: &str,
) -> S3Result<()> {
    if let Some(acl) = canned {
        known_canned(&BUCKET_CANNED_ACLS, acl.as_str())?;
    }
    for value in full_control.iter().chain(grants) {
        check_grantee_ids(value, owner_id)?;
    }
    if !grants.is_empty()
        || full_control.is_some_and(|value| !names_only(value, owner_id))
        || canned.is_some_and(|a| a.as_str() != BucketCannedACL::PRIVATE)
    {
        return Err(s3_error!(
            InvalidBucketAclWithObjectOwnership,
            "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting"
        ));
    }
    Ok(())
}

/// The `(type, value)` grantees of a grant header: `type="value"` pairs separated by commas.
fn grantees(value: &str) -> impl Iterator<Item = (&str, &str)> {
    value.split(',').map(|grantee| {
        let (kind, id) = grantee.split_once('=').unwrap_or((grantee, ""));
        let id = id.trim();
        let id = id
            .strip_prefix('"')
            .and_then(|id| id.strip_suffix('"'))
            .unwrap_or(id);
        (kind.trim(), id)
    })
}

/// A grantee id must be the canonical id of an account, as S3 resolves grantees before it refuses
/// the ACL (observed: a well-formed id of no account is 400 InvalidArgument, in a grant header and
/// in an AccessControlPolicy body). Mucket has one account, so every id other than `owner_id` is
/// unknown. Unverified consequence: the comparison is exact, so the owner's id in uppercase is
/// InvalidArgument. A POST grant field is ignored, not resolved.
fn check_grantee_id(id: &str, owner_id: &str) -> S3Result<()> {
    if id.len() != CANONICAL_ID_LEN || !id.bytes().all(|b| b.is_ascii_hexdigit()) || id != owner_id
    {
        return Err(s3_error!(InvalidArgument, "Invalid id"));
    }
    Ok(())
}

/// `check_grantee_id` of every `id` grantee of a grant header value.
fn check_grantee_ids(value: &str, owner_id: &str) -> S3Result<()> {
    grantees(value)
        .filter(|(kind, _)| kind.eq_ignore_ascii_case("id"))
        .try_for_each(|(_, id)| check_grantee_id(id, owner_id))
}

/// `check_grantee_id` of every grantee id of an AccessControlPolicy body; its message is the grant
/// header's (the body's is unobserved).
fn check_policy_grantees(policy: Option<&AccessControlPolicy>, owner_id: &str) -> S3Result<()> {
    policy
        .and_then(|p| p.grants.as_ref())
        .into_iter()
        .flatten()
        .filter_map(|grant| grant.grantee.as_ref()?.id.as_deref())
        .try_for_each(|id| check_grantee_id(id, owner_id))
}

/// `check_grantee_ids` of each grant header value.
pub(crate) fn check_grant_headers(grants: &[&str], owner_id: &str) -> S3Result<()> {
    grants
        .iter()
        .try_for_each(|value| check_grantee_ids(value, owner_id))
}

fn names_only(value: &str, owner_id: &str) -> bool {
    grantees(value).all(|(kind, id)| kind.eq_ignore_ascii_case("id") && id == owner_id)
}

/// The groups whose grant makes an ACL public.
const PUBLIC_GROUPS: [&str; 2] = [
    "http://acs.amazonaws.com/groups/global/AllUsers",
    "http://acs.amazonaws.com/groups/global/AuthenticatedUsers",
];

/// AWS counts an ACL as public when it grants to AllUsers or AuthenticatedUsers.
fn public_canned(acl: &str) -> bool {
    matches!(
        acl,
        BucketCannedACL::PUBLIC_READ
            | BucketCannedACL::PUBLIC_READ_WRITE
            | BucketCannedACL::AUTHENTICATED_READ
    )
}

/// A public canned ACL, a grant header naming a public group (`uri="…"`), or an
/// AccessControlPolicy body granting a public group.
fn public_acl(canned: Option<&str>, grants: &[&str], policy: Option<&AccessControlPolicy>) -> bool {
    let public_uri = |uri: &str| PUBLIC_GROUPS.contains(&uri);
    canned.is_some_and(public_canned)
        || grants.iter().any(|value| {
            grantees(value).any(|(kind, uri)| kind.eq_ignore_ascii_case("uri") && public_uri(uri))
        })
        || policy
            .and_then(|p| p.grants.as_ref())
            .into_iter()
            .flatten()
            .filter_map(|grant| grant.grantee.as_ref()?.uri.as_deref())
            .any(public_uri)
}

/// BlockPublicAcls refuses a public ACL (`public_acl`) as part of authorization, ahead of the
/// refusal every ACL write gets (observed for a public canned ACL, run 3, and for a body granting
/// AllUsers READ, run 5).
async fn check_block_public_acls(
    s3: &MucketS3,
    authz: &Authz,
    bucket: &str,
    public: bool,
    action: &str,
    resource: &str,
) -> S3Result<()> {
    if !public {
        return Ok(());
    }
    let bucket = s3.store.get_bucket(bucket).await.map_err(to_s3_error)?;
    if bucket
        .public_access_block
        .is_some_and(|b| b.block_public_acls)
    {
        return Err(authz.blocked_public_acls(action, resource));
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

fn grant_values<const N: usize>(headers: [&Option<String>; N]) -> Vec<&str> {
    headers.into_iter().filter_map(Option::as_deref).collect()
}

fn any_grant(full_control: bool, read: bool, read_acp: bool, write: bool, write_acp: bool) -> bool {
    full_control || read || read_acp || write || write_acp
}

/// Content-MD5 is not required: the ownership refusal comes first (observed, run 10); a digest
/// sent is still checked.
pub(crate) async fn put_bucket_acl(
    s3: &MucketS3,
    req: S3Request<PutBucketAclInput>,
) -> S3Result<S3Response<PutBucketAclOutput>> {
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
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
    let grants = grant_values([
        &input.grant_full_control,
        &input.grant_read,
        &input.grant_read_acp,
        &input.grant_write,
        &input.grant_write_acp,
    ]);
    if input.acl.is_none() && grants.is_empty() && input.access_control_policy.is_none() {
        return Err(missing_acl());
    }
    check_grant_headers(&grants, &s3.owner_id)?;
    check_policy_grantees(input.access_control_policy.as_ref(), &s3.owner_id)?;
    check_block_public_acls(
        s3,
        authz(&req)?,
        &input.bucket,
        public_acl(
            input.acl.as_ref().map(BucketCannedACL::as_str),
            &grants,
            input.access_control_policy.as_ref(),
        ),
        "s3:PutBucketAcl",
        &bucket_arn(&input.bucket),
    )
    .await?;
    Err(acl_not_supported())
}

/// Refused before the key is looked up: ownership is a bucket setting, so the answer for a
/// missing key tells nothing about it (observed, run 7). Content-MD5 is not required: the
/// refusal comes first (observed, run 8); a digest sent is still checked.
pub(crate) async fn put_object_acl(
    s3: &MucketS3,
    req: S3Request<PutObjectAclInput>,
) -> S3Result<S3Response<PutObjectAclOutput>> {
    check_put_object_acl(&req.input)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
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
    let grants = grant_values([
        &input.grant_full_control,
        &input.grant_read,
        &input.grant_read_acp,
        &input.grant_write,
        &input.grant_write_acp,
    ]);
    check_grant_headers(&grants, &s3.owner_id)?;
    check_policy_grantees(input.access_control_policy.as_ref(), &s3.owner_id)?;
    check_block_public_acls(
        s3,
        authz(&req)?,
        &input.bucket,
        public_acl(
            input.acl.as_ref().map(ObjectCannedACL::as_str),
            &grants,
            input.access_control_policy.as_ref(),
        ),
        "s3:PutObjectAcl",
        &object_arn(&input.bucket, &input.key),
    )
    .await?;
    selector(&s3.store, input.version_id.as_deref())?;
    Err(acl_not_supported())
}

#[cfg(test)]
mod tests {
    use s3s::S3ErrorCode;
    use s3s::dto::{Grant, Grantee, Permission, Type};

    use super::*;
    use crate::http_error::ERROR_ELEMENT;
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
        let owner = "a".repeat(64);
        let check = |acl: Option<&ObjectCannedACL>, grants: &[&str]| {
            check_object_write_acl(acl, grants, &owner)
        };
        assert!(check(None, &[]).is_ok());
        for owner_only in ["private", "bucket-owner-read", "bucket-owner-full-control"] {
            assert!(
                check(Some(&canned(owner_only)), &[]).is_ok(),
                "{owner_only}"
            );
        }
        for other in [
            "public-read",
            "public-read-write",
            "authenticated-read",
            "aws-exec-read",
        ] {
            assert!(rejected(check(Some(&canned(other)), &[])), "{other}");
        }
        for unknown in ["bogus", "Private", "log-delivery-write"] {
            assert_eq!(
                code(check(Some(&canned(unknown)), &[])),
                Some(S3ErrorCode::InvalidArgument),
                "{unknown}"
            );
        }
        let mine = format!("id=\"{owner}\"");
        assert!(rejected(check(None, &[&mine])));
        assert!(rejected(check(Some(&canned("private")), &[&mine])));
        let unknown = format!("id=\"{}\"", "b".repeat(64));
        for invalid in [unknown.as_str(), "id=\"0123456789abcdef\"", "id=\"\""] {
            assert_eq!(
                code(check(None, &[&mine, invalid])),
                Some(S3ErrorCode::InvalidArgument),
                "{invalid}"
            );
        }
    }

    #[test]
    fn create_bucket_acls() {
        let canned = |s: &str| BucketCannedACL::from(s.to_owned());
        let ownership = Some(S3ErrorCode::InvalidBucketAclWithObjectOwnership);
        let owner = "a".repeat(64);
        let owner_grant = format!("id=\"{owner}\"");
        let check = |acl: Option<&str>, full: Option<&str>, grants: &[&str]| {
            check_create_bucket_acl(acl.map(canned).as_ref(), full, grants, &owner)
        };
        assert!(check(None, None, &[]).is_ok());
        assert!(check(Some("private"), None, &[]).is_ok());
        assert!(check(None, Some(&owner_grant), &[]).is_ok());
        assert!(check(None, Some(&format!("id={owner}")), &[]).is_ok());
        for other in ["public-read", "public-read-write", "authenticated-read"] {
            assert_eq!(code(check(Some(other), None, &[])), ownership, "{other}");
        }
        assert_eq!(
            code(check(Some("bucket-owner-full-control"), None, &[])),
            Some(S3ErrorCode::InvalidArgument)
        );
        for grant in [
            "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"",
            "emailAddress=\"a@example.com\"",
            &format!("id={owner}, uri=\"http://x\""),
        ] {
            assert_eq!(code(check(None, Some(grant), &[])), ownership, "{grant}");
            assert_eq!(code(check(None, None, &[grant])), ownership, "{grant}");
        }
        assert_eq!(
            code(check(None, None, &[owner_grant.as_str()])),
            ownership,
            "x-amz-grant-read naming the owner"
        );
        for malformed in [
            "id=\"0123456789abcdef\"",
            "id=\"\"",
            &format!("uri=\"http://x\", id=\"{}\"", "g".repeat(64)),
            &format!("id=\"{}\"", "b".repeat(64)),
            &format!("{owner_grant}, id=\"{}\"", "b".repeat(64)),
        ] {
            assert_eq!(
                code(check(None, None, &[owner_grant.as_str(), malformed])),
                Some(S3ErrorCode::InvalidArgument),
                "{malformed}"
            );
            assert_eq!(
                code(check(None, Some(malformed), &[])),
                Some(S3ErrorCode::InvalidArgument),
                "{malformed}"
            );
        }
    }

    #[test]
    fn public_canned_acls() {
        for public in ["public-read", "public-read-write", "authenticated-read"] {
            assert!(public_canned(public), "{public}");
        }
        for other in [
            "private",
            "aws-exec-read",
            "bucket-owner-read",
            "bucket-owner-full-control",
        ] {
            assert!(!public_canned(other), "{other}");
        }
    }

    #[test]
    fn public_acls() {
        let all_users = "uri=\"http://acs.amazonaws.com/groups/global/AllUsers\"";
        let authenticated = "uri=http://acs.amazonaws.com/groups/global/AuthenticatedUsers";
        let owner = format!("id=\"{}\"", "a".repeat(64));
        assert!(public_acl(Some("public-read"), &[], None));
        assert!(!public_acl(Some("private"), &[&owner], None));
        assert!(public_acl(None, &[&owner, all_users], None));
        assert!(public_acl(None, &[authenticated], None));
        assert!(!public_acl(
            None,
            &["uri=\"http://acs.amazonaws.com/groups/s3/LogDelivery\""],
            None
        ));
        let body = |uri: Option<&str>| {
            let (owner, mut grants) = owner_grant("owner");
            grants.push(Grant {
                grantee: Some(Grantee {
                    display_name: None,
                    email_address: None,
                    id: None,
                    type_: Type::from_static(Type::GROUP),
                    uri: uri.map(str::to_owned),
                }),
                permission: Some(Permission::from_static(Permission::READ)),
            });
            AccessControlPolicy {
                owner: Some(owner),
                grants: Some(grants),
            }
        };
        assert!(public_acl(None, &[], Some(&body(Some(PUBLIC_GROUPS[0])))));
        assert!(public_acl(None, &[], Some(&body(Some(PUBLIC_GROUPS[1])))));
        assert!(!public_acl(None, &[], Some(&body(None))));
        let (owner, grants) = owner_grant("owner");
        let mine = AccessControlPolicy {
            owner: Some(owner),
            grants: Some(grants),
        };
        assert!(!public_acl(None, &[], Some(&mine)));
    }

    #[test]
    fn policy_grantee_ids() {
        let owner_id = "a".repeat(64);
        let body = |id: &str| {
            let (owner, mut grants) = owner_grant(&owner_id);
            grants.push(Grant {
                grantee: Some(Grantee {
                    display_name: None,
                    email_address: None,
                    id: Some(id.to_owned()),
                    type_: Type::from_static(Type::CANONICAL_USER),
                    uri: None,
                }),
                permission: Some(Permission::from_static(Permission::READ)),
            });
            AccessControlPolicy {
                owner: Some(owner),
                grants: Some(grants),
            }
        };
        assert!(check_policy_grantees(None, &owner_id).is_ok());
        assert!(check_policy_grantees(Some(&body(&owner_id)), &owner_id).is_ok());
        for id in ["0".repeat(64), "A".repeat(64), "abc".to_owned()] {
            assert_eq!(
                code(check_policy_grantees(Some(&body(&id)), &owner_id)),
                Some(S3ErrorCode::InvalidArgument),
                "{id}"
            );
        }
    }

    #[test]
    fn put_bucket_acl_canned_acls() {
        for known in [
            "private",
            "public-read",
            "public-read-write",
            "authenticated-read",
            "aws-exec-read",
            "bucket-owner-read",
            "bucket-owner-full-control",
        ] {
            assert!(known_canned(&OBJECT_CANNED_ACLS, known).is_ok(), "{known}");
        }
        assert_eq!(
            code(known_canned(&OBJECT_CANNED_ACLS, "bogus")),
            Some(S3ErrorCode::InvalidArgument)
        );
        assert_eq!(
            code(known_canned(&BUCKET_CANNED_ACLS, "aws-exec-read")),
            Some(S3ErrorCode::InvalidArgument)
        );
    }

    #[test]
    fn missing_acl_answer() {
        let err = missing_acl();
        assert_eq!(*err.code(), S3ErrorCode::MissingSecurityHeader);
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
        assert_eq!(
            err.message(),
            Some("Your request was missing a required header")
        );
        assert_eq!(
            err.headers().map(|h| &h[ERROR_ELEMENT]),
            Some(&http::HeaderValue::from_static(
                "MissingHeaderName=x-amz-acl"
            ))
        );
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
