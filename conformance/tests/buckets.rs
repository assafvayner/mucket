use std::time::{Duration, SystemTime};

use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
use conformance::{case, random_bucket_name};
use http::{Method, StatusCode};

#[tokio::test]
async fn create_head_delete() {
    let t = case("create_head_delete").await;
    let name = random_bucket_name();
    let mut req = t.client.create_bucket().bucket(&name);
    if t.region != "us-east-1" {
        req = req.create_bucket_configuration(
            CreateBucketConfiguration::builder()
                .location_constraint(BucketLocationConstraint::from(t.region.as_str()))
                .build(),
        );
    }
    let created = req.send().await.unwrap();
    if !t.is_aws {
        assert_eq!(created.location(), Some(format!("/{name}").as_str()));
    }

    let head = t.client.head_bucket().bucket(&name).send().await.unwrap();
    assert_eq!(head.bucket_region(), Some(t.region.as_str()));

    t.client.delete_bucket().bucket(&name).send().await.unwrap();

    let err = t
        .client
        .head_bucket()
        .bucket(&name)
        .send()
        .await
        .unwrap_err();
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
    let listed = t.client.list_buckets().send().await.unwrap();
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
    for name in &names {
        t.client.delete_bucket().bucket(name).send().await.unwrap();
    }
}

#[tokio::test]
async fn get_location_us_east_1_is_empty() {
    let t = case("get_location_us_east_1_is_empty").await;
    if t.region != "us-east-1" {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let loc = t
        .client
        .get_bucket_location()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    assert!(
        loc.location_constraint()
            .is_none_or(|l| l.as_str().is_empty()),
        "{loc:?}"
    );
    t.client
        .delete_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn recreate_own_bucket_in_us_east_1_succeeds() {
    let t = case("recreate_own_bucket_in_us_east_1_succeeds").await;
    if t.region != "us-east-1" {
        return;
    }
    let bucket = t.fresh_bucket().await;
    t.client
        .create_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    t.client
        .delete_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn wrong_location_constraint() {
    let t = case("wrong_location_constraint").await;
    let name = random_bucket_name();
    let other = if t.region == "eu-west-1" {
        "eu-central-1"
    } else {
        "eu-west-1"
    };
    let body = format!(
        "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LocationConstraint>{other}</LocationConstraint></CreateBucketConfiguration>"
    );
    let resp = t
        .raw()
        .request(Method::PUT, &format!("/{name}"))
        .body(body)
        .send()
        .await;
    assert_eq!(resp.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        resp.error_code().as_deref(),
        Some("IllegalLocationConstraintException")
    );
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
        "192.168.0.1",
        too_long.as_str(),
    ] {
        let resp = t
            .raw()
            .request(Method::PUT, &format!("/{name}"))
            .send()
            .await;
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{name}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidBucketName"),
            "{name}"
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
