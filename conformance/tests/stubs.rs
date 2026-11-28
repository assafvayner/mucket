use aws_sdk_s3::types::{ObjectOwnership, Payer, Permission, Type};
use conformance::{RawClient, RawResponse, Target, case, put, put_version, versioned_bucket};
use http::{Method, StatusCode};

const STUB_READS: [(&str, &str); 9] = [
    ("acl", "s3:GetBucketAcl"),
    ("ownershipControls", "s3:GetBucketOwnershipControls"),
    ("lifecycle", "s3:GetLifecycleConfiguration"),
    ("replication", "s3:GetReplicationConfiguration"),
    ("object-lock", "s3:GetBucketObjectLockConfiguration"),
    ("notification", "s3:GetBucketNotification"),
    ("logging", "s3:GetBucketLogging"),
    ("accelerate", "s3:GetAccelerateConfiguration"),
    ("requestPayment", "s3:GetBucketRequestPayment"),
];

const MISSING_CONFIGS: [(&str, &str, &str); 3] = [
    (
        "lifecycle",
        "NoSuchLifecycleConfiguration",
        "The lifecycle configuration does not exist",
    ),
    (
        "replication",
        "ReplicationConfigurationNotFoundError",
        "The replication configuration was not found",
    ),
    (
        "object-lock",
        "ObjectLockConfigurationNotFoundError",
        "Object Lock configuration does not exist for this bucket",
    ),
];

async fn get(raw: &RawClient, path: &str) -> RawResponse {
    raw.request(Method::GET, path).send().await
}

async fn owner_id(t: &Target) -> String {
    t.client
        .list_buckets()
        .send()
        .await
        .expect("ListBuckets")
        .owner()
        .and_then(|o| o.id())
        .expect("owner id")
        .to_owned()
}

/// `(owner id, owner display name, [(grantee type, grantee id, grantee display name, permission)])`.
type AclShape = (
    Option<String>,
    Option<String>,
    Vec<(
        Option<Type>,
        Option<String>,
        Option<String>,
        Option<Permission>,
    )>,
);

fn acl_shape(
    owner: Option<&aws_sdk_s3::types::Owner>,
    grants: &[aws_sdk_s3::types::Grant],
) -> AclShape {
    (
        owner.and_then(|o| o.id()).map(str::to_owned),
        owner.and_then(|o| o.display_name()).map(str::to_owned),
        grants
            .iter()
            .map(|g| {
                let grantee = g.grantee();
                (
                    grantee.map(|g| g.r#type().clone()),
                    grantee.and_then(|g| g.id()).map(str::to_owned),
                    grantee.and_then(|g| g.display_name()).map(str::to_owned),
                    g.permission().cloned(),
                )
            })
            .collect(),
    )
}

fn owner_full_control(owner: &str) -> AclShape {
    (
        Some(owner.to_owned()),
        None,
        vec![(
            Some(Type::CanonicalUser),
            Some(owner.to_owned()),
            None,
            Some(Permission::FullControl),
        )],
    )
}

#[track_caller]
fn assert_error(resp: &RawResponse, status: StatusCode, code: &str, what: &str) {
    assert_eq!(resp.status, status, "{what}: {:?}", resp.body);
    assert_eq!(resp.error_code().as_deref(), Some(code), "{what}");
}

/// The element children of the document's root element.
fn root_children(resp: &RawResponse) -> Vec<String> {
    let text = std::str::from_utf8(&resp.body).expect("utf-8 body");
    let doc = roxmltree::Document::parse(text).expect("XML body");
    doc.root_element()
        .children()
        .filter(|n| n.is_element())
        .map(|n| n.tag_name().name().to_owned())
        .collect()
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketAcl.html
#[tokio::test]
async fn fresh_bucket_acl_is_owner_full_control() {
    let t = case("fresh_bucket_acl_is_owner_full_control").await;
    let bucket = t.fresh_bucket().await;
    let owner = owner_id(&t).await;
    let acl = t.client.get_bucket_acl().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;

    let acl = acl.expect("GetBucketAcl");
    assert_eq!(
        acl_shape(acl.owner(), acl.grants()),
        owner_full_control(&owner)
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketAcl.html
// unverified: GetObjectAcl reads the object as HeadObject does (404 NoSuchKey, version ids; another key's version id is 404 NoSuchVersion)
#[tokio::test]
async fn object_acl_is_owner_full_control() {
    let t = case("object_acl_is_owner_full_control").await;
    let bucket = t.fresh_bucket().await;
    let owner = owner_id(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let acl = t
        .client
        .get_object_acl()
        .bucket(&bucket)
        .key("k")
        .send()
        .await;
    let missing = get(&t.raw(), &format!("/{bucket}/missing?acl")).await;
    let versioned = versioned_bucket(&t).await;
    let first = put_version(&t, &versioned, "k", b"one").await;
    put_version(&t, &versioned, "k", b"two").await;
    let other = put_version(&t, &versioned, "other", b"y").await;
    let by_id = t
        .client
        .get_object_acl()
        .bucket(&versioned)
        .key("k")
        .version_id(&first)
        .send()
        .await;
    let wrong_id = get(&t.raw(), &format!("/{versioned}/k?acl&versionId={other}")).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_bucket(&versioned).await;

    let acl = acl.expect("GetObjectAcl");
    assert_eq!(
        acl_shape(acl.owner(), acl.grants()),
        owner_full_control(&owner)
    );
    assert_error(&missing, StatusCode::NOT_FOUND, "NoSuchKey", "missing key");
    let by_id = by_id.expect("GetObjectAcl with versionId");
    assert_eq!(
        acl_shape(by_id.owner(), by_id.grants()),
        owner_full_control(&owner)
    );
    assert_error(
        &wrong_id,
        StatusCode::NOT_FOUND,
        "NoSuchVersion",
        "another key's version id",
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketOwnershipControls.html
#[tokio::test]
async fn fresh_bucket_ownership_controls_are_bucket_owner_enforced() {
    let t = case("fresh_bucket_ownership_controls_are_bucket_owner_enforced").await;
    let bucket = t.fresh_bucket().await;
    let got = t
        .client
        .get_bucket_ownership_controls()
        .bucket(&bucket)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let rules: Vec<ObjectOwnership> = got
        .expect("GetBucketOwnershipControls")
        .ownership_controls()
        .map(|c| c.rules())
        .unwrap_or_default()
        .iter()
        .map(|r| r.object_ownership().clone())
        .collect();
    assert_eq!(rules, [ObjectOwnership::BucketOwnerEnforced]);
}

async fn missing_config(t: &Target, query: &str) -> (String, RawResponse) {
    let bucket = t.fresh_bucket().await;
    let resp = get(&t.raw(), &format!("/{bucket}?{query}")).await;
    t.destroy_bucket(&bucket).await;
    (bucket, resp)
}

#[track_caller]
fn assert_missing_config(resp: &RawResponse, code: &str, message: &str) {
    assert_error(resp, StatusCode::NOT_FOUND, code, code);
    assert_eq!(resp.error_field("Message").as_deref(), Some(message));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLifecycleConfiguration.html
#[tokio::test]
async fn fresh_bucket_has_no_lifecycle() {
    let t = case("fresh_bucket_has_no_lifecycle").await;
    let (_, resp) = missing_config(&t, "lifecycle").await;
    let (_, code, message) = MISSING_CONFIGS[0];
    assert_missing_config(&resp, code, message);
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn fresh_bucket_has_no_replication() {
    let t = case("fresh_bucket_has_no_replication").await;
    let (_, resp) = missing_config(&t, "replication").await;
    let (_, code, message) = MISSING_CONFIGS[1];
    assert_missing_config(&resp, code, message);
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3_api.snapshot.json
#[tokio::test]
async fn fresh_bucket_has_no_object_lock() {
    let t = case("fresh_bucket_has_no_object_lock").await;
    let (_, resp) = missing_config(&t, "object-lock").await;
    let (_, code, message) = MISSING_CONFIGS[2];
    assert_missing_config(&resp, code, message);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketNotificationConfiguration.html
#[tokio::test]
async fn fresh_bucket_notification_is_empty() {
    let t = case("fresh_bucket_notification_is_empty").await;
    let bucket = t.fresh_bucket().await;
    let sdk = t
        .client
        .get_bucket_notification_configuration()
        .bucket(&bucket)
        .send()
        .await;
    let raw = get(&t.raw(), &format!("/{bucket}?notification")).await;
    t.destroy_bucket(&bucket).await;

    let sdk = sdk.expect("GetBucketNotificationConfiguration");
    assert!(sdk.topic_configurations().is_empty(), "{sdk:?}");
    assert!(sdk.queue_configurations().is_empty(), "{sdk:?}");
    assert!(sdk.lambda_function_configurations().is_empty(), "{sdk:?}");
    assert!(sdk.event_bridge_configuration().is_none(), "{sdk:?}");
    assert_eq!(raw.status, StatusCode::OK, "{:?}", raw.body);
    assert_eq!(root_children(&raw), Vec::<String>::new());
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketLogging.html
// unverified: the root element's namespace (the documentation sample uses http://doc.s3.amazonaws.com/2006-03-01)
#[tokio::test]
async fn fresh_bucket_logging_is_disabled() {
    let t = case("fresh_bucket_logging_is_disabled").await;
    let bucket = t.fresh_bucket().await;
    let got = t.client.get_bucket_logging().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;

    assert!(got.expect("GetBucketLogging").logging_enabled().is_none());
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketAccelerateConfiguration.html
#[tokio::test]
async fn fresh_bucket_accelerate_is_unset() {
    let t = case("fresh_bucket_accelerate_is_unset").await;
    let bucket = t.fresh_bucket().await;
    let got = t
        .client
        .get_bucket_accelerate_configuration()
        .bucket(&bucket)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        got.expect("GetBucketAccelerateConfiguration").status(),
        None
    );
}

// unverified: Payer defaults to BucketOwner
#[tokio::test]
async fn fresh_bucket_request_payment_is_bucket_owner() {
    let t = case("fresh_bucket_request_payment_is_bucket_owner").await;
    let bucket = t.fresh_bucket().await;
    let got = t
        .client
        .get_bucket_request_payment()
        .bucket(&bucket)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        got.expect("GetBucketRequestPayment").payer(),
        Some(&Payer::BucketOwner)
    );
}

async fn missing_configs(t: &Target) -> Vec<(String, RawResponse)> {
    let mut out = Vec::new();
    for (query, _, _) in MISSING_CONFIGS {
        out.push(missing_config(t, query).await);
    }
    out
}

// source: https://raw.githubusercontent.com/localstack/localstack/master/tests/aws/services/s3/test_s3.snapshot.json
#[tokio::test]
async fn stub_config_errors_name_the_bucket() {
    let t = case("stub_config_errors_name_the_bucket").await;
    if !t.is_aws {
        return;
    }
    for (bucket, resp) in missing_configs(&t).await {
        assert_eq!(
            resp.error_field("BucketName").as_deref(),
            Some(bucket.as_str()),
            "{:?}",
            resp.body
        );
    }
}

#[tokio::test]
async fn stub_config_errors_current_behavior() {
    let t = case("stub_config_errors_current_behavior").await;
    if t.is_aws {
        return;
    }
    for ((_, code, _), (_, resp)) in MISSING_CONFIGS.iter().zip(missing_configs(&t).await) {
        assert_eq!(resp.error_code().as_deref(), Some(*code));
        assert_eq!(resp.error_field("BucketName"), None, "{code}");
    }
}

/// `(what, status)` of every stub read against `bucket` (GetObjectAcl on `k`).
async fn stub_statuses(raw: &RawClient, bucket: &str) -> Vec<(String, StatusCode)> {
    let mut out = Vec::new();
    for (query, _) in STUB_READS {
        out.push((
            query.to_owned(),
            get(raw, &format!("/{bucket}?{query}")).await.status,
        ));
    }
    out.push((
        "object acl".to_owned(),
        get(raw, &format!("/{bucket}/k?acl")).await.status,
    ));
    out
}

fn expected_statuses() -> Vec<(String, StatusCode)> {
    let mut out: Vec<(String, StatusCode)> = STUB_READS
        .iter()
        .map(|(query, _)| {
            let missing = MISSING_CONFIGS.iter().any(|(q, _, _)| q == query);
            let status = if missing {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::OK
            };
            ((*query).to_owned(), status)
        })
        .collect();
    out.push(("object acl".to_owned(), StatusCode::OK));
    out
}

// unverified: each stub read needs the IAM action the service authorization reference names
#[tokio::test]
async fn stubs_need_permission() {
    let t = case("stubs_need_permission").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let user = t.fresh_user().await;
    let raw = t.raw_as(&user.creds);
    let before = stub_statuses(&raw, &bucket).await;
    let unsigned = t
        .raw()
        .request(Method::GET, &format!("/{bucket}?acl"))
        .unsigned()
        .send()
        .await;
    let actions: Vec<String> = STUB_READS
        .iter()
        .map(|(_, action)| format!(r#""{action}""#))
        .collect();
    t.put_user_policy(
        &user.name,
        &format!(
            r#"{{"Effect":"Allow","Action":[{}],"Resource":"arn:aws:s3:::{bucket}"}},{{"Effect":"Allow","Action":"s3:GetObjectAcl","Resource":"arn:aws:s3:::{bucket}/*"}}"#,
            actions.join(",")
        ),
    )
    .await;
    let expected = expected_statuses();
    let after = t
        .settle(|| async {
            let got = stub_statuses(&raw, &bucket).await;
            if got == expected { Ok(got) } else { Err(got) }
        })
        .await;
    let by_version = get(&raw, &format!("/{bucket}/k?acl&versionId=null")).await;
    t.destroy_bucket(&bucket).await;
    t.destroy_user(&user.name).await;

    for (what, status) in &before {
        assert_eq!(*status, StatusCode::FORBIDDEN, "{what} without a policy");
    }
    assert_error(
        &unsigned,
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "unsigned ?acl",
    );
    assert_eq!(after, Ok(expected));
    assert_error(
        &by_version,
        StatusCode::FORBIDDEN,
        "AccessDenied",
        "versionId with s3:GetObjectAcl only",
    );
}

// Mucket only: deviation unsupported-operations.
#[tokio::test]
async fn stub_writes_are_501() {
    let t = case("stub_writes_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let raw = t.raw();
    let mut results = Vec::new();
    for (method, query) in [
        (Method::PUT, "ownershipControls"),
        (Method::DELETE, "ownershipControls"),
        (Method::PUT, "lifecycle"),
        (Method::DELETE, "lifecycle"),
        (Method::PUT, "replication"),
        (Method::DELETE, "replication"),
        (Method::PUT, "object-lock"),
        (Method::PUT, "notification"),
        (Method::PUT, "logging"),
        (Method::PUT, "accelerate"),
        (Method::PUT, "requestPayment"),
    ] {
        let resp = raw
            .request(method.clone(), &format!("/{bucket}?{query}"))
            .body("<x/>")
            .send()
            .await;
        results.push((format!("{method} ?{query}"), resp));
    }
    put(&t, &bucket, "k", b"x").await;
    let after = stub_statuses(&raw, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (what, resp) in &results {
        assert_error(resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
    assert_eq!(after, expected_statuses());
}

// Mucket only: deviation stub-request-payer.
#[tokio::test]
async fn stub_request_payer_is_501() {
    let t = case("stub_request_payer_is_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let raw = t.raw();
    let mut results = Vec::new();
    for path in [format!("/{bucket}/k?acl"), format!("/{bucket}?accelerate")] {
        let resp = raw
            .request(Method::GET, &path)
            .header("x-amz-request-payer", "requester")
            .send()
            .await;
        results.push((path, resp));
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in &results {
        assert_error(resp, StatusCode::NOT_IMPLEMENTED, "NotImplemented", what);
    }
}
