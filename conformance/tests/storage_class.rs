use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{ObjectStorageClass, StorageClass};
use conformance::{RawResponse, Target, case, get_body};
use http::{Method, StatusCode};

const CLASSES: [&str; 8] = [
    "STANDARD",
    "REDUCED_REDUNDANCY",
    "STANDARD_IA",
    "ONEZONE_IA",
    "INTELLIGENT_TIERING",
    "GLACIER",
    "DEEP_ARCHIVE",
    "GLACIER_IR",
];
const ARCHIVE: [&str; 2] = ["GLACIER", "DEEP_ARCHIVE"];
const BODY: &[u8] = b"hello world";

async fn put_with_class(t: &Target, bucket: &str, key: &str, class: &str) {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .storage_class(StorageClass::from(class))
        .body(ByteStream::from_static(BODY))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key} as {class}: {e:?}"));
}

#[tokio::test]
async fn storage_class_round_trips() {
    let t = case("storage_class_round_trips").await;
    let bucket = t.fresh_bucket().await;
    let mut reads = Vec::new();
    for class in CLASSES {
        put_with_class(&t, &bucket, class, class).await;
        let path = format!("/{bucket}/{class}");
        let head = t.raw().request(Method::HEAD, &path).send().await;
        let get = if t.is_aws && ARCHIVE.contains(&class) {
            None
        } else {
            Some(t.raw().request(Method::GET, &path).send().await)
        };
        reads.push((class, head, get));
    }
    let listing = t.client.list_objects_v2().bucket(&bucket).send().await;
    t.destroy_bucket(&bucket).await;

    for (class, head, get) in reads {
        let expected = (class != "STANDARD").then_some(class);
        assert_eq!(head.status, StatusCode::OK, "{class} HEAD");
        assert_eq!(head.header("x-amz-storage-class"), expected, "{class} HEAD");
        if let Some(get) = get {
            assert_eq!(get.status, StatusCode::OK, "{class} GET");
            assert_eq!(get.header("x-amz-storage-class"), expected, "{class} GET");
        }
    }
    let listing = listing.unwrap();
    assert_eq!(listing.contents().len(), CLASSES.len());
    for object in listing.contents() {
        let key = object.key().unwrap();
        assert_eq!(
            object.storage_class(),
            Some(&ObjectStorageClass::from(key)),
            "{key}"
        );
    }
}

#[tokio::test]
async fn invalid_storage_class() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
    let t = case("invalid_storage_class").await;
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for class in ["FOO", "standard", "OUTPOSTS", "EXPRESS_ONEZONE", "SNOW"] {
        let put = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/k"))
            .header("x-amz-storage-class", class)
            .body("x")
            .send()
            .await;
        let head = t
            .raw()
            .request(Method::HEAD, &format!("/{bucket}/k"))
            .send()
            .await;
        results.push((class, put, head));
    }
    t.destroy_bucket(&bucket).await;

    for (class, put, head) in results {
        assert_eq!(put.status, StatusCode::BAD_REQUEST, "{class}");
        assert_eq!(
            put.error_code().as_deref(),
            Some("InvalidStorageClass"),
            "{class}"
        );
        assert_eq!(head.status, StatusCode::NOT_FOUND, "{class}");
    }
}

#[tokio::test]
async fn archive_class_read_is_invalid_object_state() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
    let t = case("archive_class_read_is_invalid_object_state").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for class in ["GLACIER", "DEEP_ARCHIVE", "GLACIER_IR"] {
        put_with_class(&t, &bucket, class, class).await;
        let path = format!("/{bucket}/{class}");
        let get = t.raw().request(Method::GET, &path).send().await;
        let head = t.raw().request(Method::HEAD, &path).send().await;
        results.push((class, get, head));
    }
    t.destroy_bucket(&bucket).await;

    for (class, get, head) in results {
        assert_eq!(head.status, StatusCode::OK, "{class} HEAD");
        assert_eq!(head.header("x-amz-storage-class"), Some(class), "{class}");
        if class == "GLACIER_IR" {
            assert_eq!(get.status, StatusCode::OK, "{class} GET");
        } else {
            assert_eq!(get.status, StatusCode::FORBIDDEN, "{class} GET");
            assert_eq!(
                get.error_code().as_deref(),
                Some("InvalidObjectState"),
                "{class}"
            );
        }
    }
}

#[tokio::test]
async fn archive_class_read_current_behavior() {
    let t = case("archive_class_read_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for class in ARCHIVE {
        put_with_class(&t, &bucket, class, class).await;
        let body = get_body(&t, &bucket, class).await;
        let restore = t
            .raw()
            .request(Method::POST, &format!("/{bucket}/{class}?restore"))
            .send()
            .await;
        results.push((class, body, restore));
    }
    t.destroy_bucket(&bucket).await;

    for (class, body, restore) in results {
        assert_eq!(body, BODY, "{class}");
        assert_eq!(restore.status, StatusCode::NOT_IMPLEMENTED, "{class}");
        assert_eq!(
            restore.error_code().as_deref(),
            Some("NotImplemented"),
            "{class}"
        );
    }
}

/// Puts `class` as an object of that storage class and copies it to `<class>-copy`.
async fn copy_archived(t: &Target, bucket: &str, class: &str) -> RawResponse {
    put_with_class(t, bucket, class, class).await;
    t.raw()
        .request(Method::PUT, &format!("/{bucket}/{class}-copy"))
        .header("x-amz-copy-source", &format!("{bucket}/{class}"))
        .send()
        .await
}

#[tokio::test]
async fn copy_from_archive_class_is_invalid_object_state() {
    // source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
    let t = case("copy_from_archive_class_is_invalid_object_state").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for class in ARCHIVE {
        results.push((class, copy_archived(&t, &bucket, class).await));
    }
    t.destroy_bucket(&bucket).await;

    for (class, copy) in results {
        assert_eq!(copy.status, StatusCode::FORBIDDEN, "{class}");
        assert_eq!(
            copy.error_code().as_deref(),
            Some("InvalidObjectState"),
            "{class}"
        );
    }
}

#[tokio::test]
async fn copy_from_archive_class_current_behavior() {
    let t = case("copy_from_archive_class_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for class in ARCHIVE {
        let copy = copy_archived(&t, &bucket, class).await;
        let body = get_body(&t, &bucket, &format!("{class}-copy")).await;
        let head = t
            .raw()
            .request(Method::HEAD, &format!("/{bucket}/{class}-copy"))
            .send()
            .await;
        results.push((class, copy, body, head));
    }
    t.destroy_bucket(&bucket).await;

    for (class, copy, body, head) in results {
        assert_eq!(copy.status, StatusCode::OK, "{class}");
        assert_eq!(body, BODY, "{class}");
        assert_eq!(head.header("x-amz-storage-class"), None, "{class}");
    }
}
