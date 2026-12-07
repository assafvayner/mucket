use std::time::{Duration, SystemTime};

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
use conformance::{case, put_version, random_bucket_name, versioned_bucket};
use http::{Method, StatusCode};

#[tokio::test]
async fn create_head_delete() {
    let t = case("create_head_delete").await;
    let name = random_bucket_name();
    t.track_bucket(&name);
    let mut req = t.client.create_bucket().bucket(&name);
    if t.region != "us-east-1" {
        req = req.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::from(t.region.as_str()))
                .build(),
        );
    }
    let created = req.send().await.unwrap();
    let head = t.client.head_bucket().bucket(&name).send().await;
    t.client.delete_bucket().bucket(&name).send().await.unwrap();
    t.forget_bucket(&name);
    let after = t.client.head_bucket().bucket(&name).send().await;

    if !t.is_aws {
        assert_eq!(created.location(), Some(format!("/{name}").as_str()));
    }

    assert_eq!(head.unwrap().bucket_region(), Some(t.region.as_str()));
    let err = after.unwrap_err();
    assert_eq!(
        err.raw_response().map(|r| r.status().as_u16()),
        Some(404),
        "{err:?}"
    );
}

#[tokio::test]
async fn list_buckets_sorted_with_creation_date() {
    let t = case("list_buckets_sorted_with_creation_date").await;
    let mut names = vec![
        t.fresh_bucket().await,
        t.fresh_bucket().await,
        t.fresh_bucket().await,
    ];
    let listed = t.client.list_buckets().send().await;
    for name in &names {
        t.client.delete_bucket().bucket(name).send().await.unwrap();
        t.forget_bucket(name);
    }
    let listed = listed.unwrap();
    names.sort();
    let found: Vec<_> = listed
        .buckets()
        .iter()
        .filter(|b| b.name().is_some_and(|n| names.iter().any(|m| m == n)))
        .collect();
    let found_names: Vec<_> = found.iter().map(|b| b.name().unwrap().to_owned()).collect();
    assert_eq!(found_names, names);
    let now = SystemTime::now();
    for b in found {
        let created = SystemTime::try_from(*b.creation_date().expect("CreationDate")).unwrap();
        let skew = now.duration_since(created).unwrap_or_else(|e| e.duration());
        assert!(skew < Duration::from_secs(60), "CreationDate skew {skew:?}");
    }
    assert!(listed.owner().is_some_and(|o| o.id().is_some()));
}

#[tokio::test]
async fn owner_id_is_stable_and_canonical() {
    let t = case("owner_id_is_stable_and_canonical").await;
    let bucket = t.fresh_bucket().await;
    let listed = t.client.list_buckets().send().await;
    let put = t
        .client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"x"))
        .send()
        .await;
    let objects = t.client.list_objects().bucket(&bucket).send().await;
    let created = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("mp")
        .send()
        .await;
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let owner_id = listed
        .unwrap()
        .owner()
        .and_then(|o| o.id())
        .unwrap()
        .to_owned();
    assert_eq!(owner_id.len(), 64, "{owner_id}");
    assert!(
        owner_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "{owner_id}"
    );
    put.unwrap();
    let objects = objects.unwrap();
    assert_eq!(
        objects.contents()[0].owner().and_then(|o| o.id()),
        Some(owner_id.as_str())
    );
    created.unwrap();
    let uploads = uploads.unwrap();
    let upload = &uploads.uploads()[0];
    assert_eq!(
        upload.initiator().and_then(|i| i.id()),
        Some(t.initiator_id(&owner_id).await.as_str())
    );
    assert_eq!(upload.owner().and_then(|o| o.id()), Some(owner_id.as_str()));
}

async fn create_named(t: &conformance::Target, name: &str) {
    t.track_bucket(name);
    let mut req = t.client.create_bucket().bucket(name);
    if t.region != "us-east-1" {
        req = req.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::from(t.region.as_str()))
                .build(),
        );
    }
    req.send().await.unwrap();
}

#[tokio::test]
async fn list_buckets_prefix_and_pagination() {
    let t = case("list_buckets_prefix_and_pagination").await;
    let prefix = random_bucket_name();
    let names: Vec<String> = (1..=3).map(|i| format!("{prefix}-{i}")).collect();
    for n in &names {
        create_named(&t, n).await;
    }

    let by_prefix = t.client.list_buckets().prefix(&prefix).send().await;
    let mut pages = Vec::new();
    let mut token: Option<String> = None;
    let mut paging_error = None;
    for _ in 0..5 {
        let mut req = t.client.list_buckets().prefix(&prefix).max_buckets(1);
        if let Some(tok) = &token {
            req = req.continuation_token(tok);
        }
        match req.send().await {
            Ok(page) => {
                token = page.continuation_token().map(str::to_owned);
                let done = token.is_none();
                pages.push(page);
                if done {
                    break;
                }
            }
            Err(e) => {
                paging_error = Some(format!("{e:?}"));
                break;
            }
        }
    }
    let other_prefix = t
        .client
        .list_buckets()
        .prefix(format!("{prefix}-2"))
        .send()
        .await;

    for n in &names {
        t.client.delete_bucket().bucket(n).send().await.unwrap();
        t.forget_bucket(n);
    }

    let by_prefix = by_prefix.unwrap();
    let listed: Vec<_> = by_prefix
        .buckets()
        .iter()
        .map(|b| b.name().unwrap().to_owned())
        .collect();
    assert_eq!(listed, names);
    assert_eq!(by_prefix.prefix(), Some(prefix.as_str()));

    assert_eq!(paging_error, None);
    assert_eq!(pages.len(), 3);
    let paged: Vec<_> = pages
        .iter()
        .flat_map(|p| p.buckets())
        .map(|b| b.name().unwrap().to_owned())
        .collect();
    assert_eq!(paged, names);
    assert!(pages.iter().all(|p| p.buckets().len() == 1));

    let other_prefix = other_prefix.unwrap();
    let listed: Vec<_> = other_prefix
        .buckets()
        .iter()
        .map(|b| b.name().unwrap())
        .collect();
    assert_eq!(listed, [names[1].as_str()]);
}

#[tokio::test]
async fn list_buckets_bad_max_buckets() {
    let t = case("list_buckets_bad_max_buckets").await;
    for bad in ["0", "10001", "-1"] {
        let resp = t
            .raw()
            .request(Method::GET, &format!("/?max-buckets={bad}"))
            .send()
            .await;
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidArgument"),
            "{bad}"
        );
    }
}

#[tokio::test]
async fn list_buckets_bad_continuation_token() {
    let t = case("list_buckets_bad_continuation_token").await;
    if t.is_aws {
        return;
    }
    let resp = t
        .raw()
        .request(Method::GET, "/?continuation-token=%21%21not-base64")
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert_eq!(resp.error_code().as_deref(), Some("InvalidArgument"));
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidArgument: ListBuckets with another region's bucket-region; <ArgumentName>bucket-region</ArgumentName> and no ArgumentValue)
// unverified: a bucket-region of the endpoint's own region lists the bucket
#[tokio::test]
async fn list_buckets_other_region_is_refused() {
    let t = case("list_buckets_other_region_is_refused").await;
    let bucket = t.fresh_bucket().await;
    let other = if t.region == "eu-west-1" {
        "eu-central-1"
    } else {
        "eu-west-1"
    };
    let refused = t.client.list_buckets().bucket_region(other).send().await;
    let own = t
        .client
        .list_buckets()
        .bucket_region(&t.region)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let refused = refused.expect_err("ListBuckets with another region's bucket-region");
    assert_eq!(
        (
            refused.raw_response().map(|r| r.status().as_u16()),
            refused.code(),
            refused.message(),
        ),
        (
            Some(400),
            Some("InvalidArgument"),
            Some(
                "Requests with bucket-region specified must be made to the corresponding regional endpoint"
            ),
        )
    );
    let body = refused
        .raw_response()
        .and_then(|r| r.body().bytes())
        .map(String::from_utf8_lossy)
        .unwrap_or_default();
    assert!(
        body.contains("<ArgumentName>bucket-region</ArgumentName>")
            && !body.contains("<ArgumentValue>"),
        "{body}"
    );
    let own = own.expect("ListBuckets with the endpoint's bucket-region");
    assert!(
        own.buckets().iter().any(|b| b.name() == Some(&bucket)),
        "{own:?}"
    );
}

#[tokio::test]
async fn create_bucket_unsupported_inputs_are_501() {
    let t = case("create_bucket_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let config = |inner: &str| {
        format!(
            "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             {inner}</CreateBucketConfiguration>"
        )
    };
    let mut requests = Vec::new();
    for (header, value) in [
        ("x-amz-bucket-object-lock-enabled", "true"),
        ("x-amz-object-ownership", "ObjectWriter"),
        ("x-amz-bucket-namespace", "account-regional"),
    ] {
        let name = random_bucket_name();
        let req = t
            .raw()
            .request(Method::PUT, &format!("/{name}"))
            .header(header, value);
        requests.push((header.to_owned(), name, req));
    }
    for inner in [
        "<Bucket><Type>Directory</Type><DataRedundancy>SingleAvailabilityZone</DataRedundancy></Bucket>",
        "<Location><Type>AvailabilityZone</Type><Name>use1-az4</Name></Location>",
        "<Tags><Tag><Key>a</Key><Value>b</Value></Tag></Tags>",
    ] {
        let name = random_bucket_name();
        let req = t
            .raw()
            .request(Method::PUT, &format!("/{name}"))
            .body(config(inner));
        requests.push((inner.to_owned(), name, req));
    }
    for (what, name, req) in requests {
        t.track_bucket(&name);
        let resp = req.send().await;
        let head = t
            .raw()
            .request(Method::HEAD, &format!("/{name}"))
            .send()
            .await;
        if head.status == StatusCode::NOT_FOUND {
            t.forget_bucket(&name);
        }
        assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("NotImplemented"),
            "{what}"
        );
        assert_eq!(
            head.status,
            StatusCode::NOT_FOUND,
            "{what}: bucket was created"
        );
    }
}

#[tokio::test]
async fn get_location_us_east_1_is_empty() {
    let t = case("get_location_us_east_1_is_empty").await;
    if t.region != "us-east-1" {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let loc = t.client.get_bucket_location().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;
    let loc = loc.unwrap();
    assert!(
        loc.location_constraint()
            .is_none_or(|l| l.as_str().is_empty()),
        "{loc:?}"
    );
}

#[tokio::test]
async fn recreate_own_bucket_in_us_east_1_succeeds() {
    let t = case("recreate_own_bucket_in_us_east_1_succeeds").await;
    if t.region != "us-east-1" {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let again = t.client.create_bucket().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;
    again.unwrap();
}

/// PUT /`name` with a LocationConstraint naming a region other than the target's.
async fn create_in_other_region(t: &conformance::Target) -> (conformance::RawResponse, String) {
    let name = random_bucket_name();
    let other = if t.region == "eu-west-1" {
        "eu-central-1"
    } else {
        "eu-west-1"
    };
    let body = format!(
        "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>{other}</LocationConstraint></CreateBucketConfiguration>"
    );
    t.track_bucket_in(&name, other);
    let resp = t
        .raw()
        .request(Method::PUT, &format!("/{name}"))
        .body(body)
        .send()
        .await;
    if resp.status.is_success() {
        t.destroy_bucket_in(&name, other).await;
    } else {
        t.forget_bucket(&name);
    }
    (resp, name)
}

// source: observed on AWS 2026-11-30 run 2 (200: us-east-1 endpoint, LocationConstraint eu-west-1)
// unverified: another region's endpoint refuses it with 400 IllegalLocationConstraintException
#[tokio::test]
async fn wrong_location_constraint() {
    let t = case("wrong_location_constraint").await;
    if !t.is_aws {
        return;
    }
    let (resp, _) = create_in_other_region(&t).await;
    if t.region == "us-east-1" {
        assert_eq!(resp.status, StatusCode::OK, "{:?}", resp.body);
    } else {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{:?}", resp.body);
        assert_eq!(
            resp.error_code().as_deref(),
            Some("IllegalLocationConstraintException")
        );
    }
}

// Mucket only: deviation cross-region-create-bucket.
#[tokio::test]
async fn wrong_location_constraint_current_behavior() {
    let t = case("wrong_location_constraint_current_behavior").await;
    if t.is_aws {
        return;
    }
    let (resp, name) = create_in_other_region(&t).await;
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{name}"))
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{:?}", resp.body);
    assert_eq!(
        resp.error_code().as_deref(),
        Some("IllegalLocationConstraintException")
    );
    assert_eq!(head.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn invalid_names() {
    let t = case("invalid_names").await;
    let too_long = "a".repeat(64);
    for name in [
        "ab",
        "UPPER",
        "has_underscore",
        "-lead",
        "trail-",
        "a..b",
        "192.0.2.157",
        too_long.as_str(),
    ] {
        let resp = t
            .raw()
            .request(Method::PUT, &format!("/{name}"))
            .send()
            .await;
        if resp.status.is_success() {
            t.track_bucket(name);
            let deleted = t
                .raw()
                .request(Method::DELETE, &format!("/{name}"))
                .send()
                .await;
            if deleted.status.is_success() {
                t.forget_bucket(name);
            }
        }
        assert_eq!(
            resp.status,
            StatusCode::BAD_REQUEST,
            "{name}: {:?}",
            resp.body
        );
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidBucketName"),
            "{name}: {:?}",
            resp.body
        );
    }
}

#[tokio::test]
async fn delete_missing_bucket() {
    let t = case("delete_missing_bucket").await;
    let err = t
        .client
        .delete_bucket()
        .bucket(random_bucket_name())
        .send()
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("NoSuchBucket"), "{err:?}");
    assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(404));
}

#[tokio::test]
async fn head_missing_bucket_has_no_body() {
    let t = case("head_missing_bucket_has_no_body").await;
    let resp = t
        .raw()
        .request(Method::HEAD, &format!("/{}", random_bucket_name()))
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::NOT_FOUND);
    assert!(resp.body.is_empty());
}

#[tokio::test]
async fn delete_non_empty_bucket() {
    let t = case("delete_non_empty_bucket").await;
    let bucket = t.fresh_bucket().await;
    t.client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .unwrap();
    let refused = t.client.delete_bucket().bucket(&bucket).send().await;
    t.client
        .delete_object()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;
    let err = refused.unwrap_err();
    assert_eq!(err.code(), Some("BucketNotEmpty"), "{err:?}");
    assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(409));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucket.html
#[tokio::test]
async fn delete_bucket_with_versions_or_markers_is_not_empty() {
    let t = case("delete_bucket_with_versions_or_markers_is_not_empty").await;
    let bucket = versioned_bucket(&t).await;
    let version = put_version(&t, &bucket, "k", b"x").await;
    let delete = |query: String| {
        t.raw()
            .request(Method::DELETE, &format!("/{bucket}{query}"))
            .send()
    };
    let marker = delete("/k".to_owned()).await;
    let marker_id = marker
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let listed = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .send()
        .await
        .expect("listing")
        .key_count();
    let with_marker = delete(String::new()).await;
    delete(format!("/k?versionId={marker_id}")).await;
    let with_version = delete(String::new()).await;
    delete(format!("/k?versionId={version}")).await;
    let emptied = delete(String::new()).await;
    if emptied.status != StatusCode::NO_CONTENT {
        t.destroy_bucket(&bucket).await;
    }

    assert!(!marker_id.is_empty());
    assert_eq!(listed, Some(0));
    for (name, resp) in [("marker", &with_marker), ("version", &with_version)] {
        assert_eq!(resp.status, StatusCode::CONFLICT, "{name}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("BucketNotEmpty"),
            "{name}"
        );
    }
    assert_eq!(emptied.status, StatusCode::NO_CONTENT);
}
