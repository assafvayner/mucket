use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, MetadataDirective};
use conformance::{Target, case, versioned_bucket};
use http::{Method, StatusCode};

const HEADER: &str = "x-amz-website-redirect-location";

async fn put_with(t: &Target, bucket: &str, key: &str, location: Option<&str>) -> Option<String> {
    t.client
        .put_object()
        .bucket(bucket)
        .key(key)
        .set_website_redirect_location(location.map(str::to_owned))
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .unwrap_or_else(|e| panic!("putting {bucket}/{key}: {e:?}"))
        .version_id()
        .map(str::to_owned)
}

async fn head_location(t: &Target, bucket: &str, key: &str) -> Option<String> {
    t.client
        .head_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap_or_else(|e| panic!("heading {bucket}/{key}: {e:?}"))
        .website_redirect_location()
        .map(str::to_owned)
}

async fn get_version_location(
    t: &Target,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> Option<String> {
    t.client
        .get_object()
        .bucket(bucket)
        .key(key)
        .set_version_id(version_id.map(str::to_owned))
        .send()
        .await
        .unwrap_or_else(|e| panic!("getting {bucket}/{key} {version_id:?}: {e:?}"))
        .website_redirect_location()
        .map(str::to_owned)
}

async fn copy_with(
    t: &Target,
    bucket: &str,
    from: &str,
    to: &str,
    directive: Option<MetadataDirective>,
    location: Option<&str>,
) {
    t.client
        .copy_object()
        .bucket(bucket)
        .key(to)
        .copy_source(format!("{bucket}/{from}"))
        .set_metadata_directive(directive)
        .set_website_redirect_location(location.map(str::to_owned))
        .send()
        .await
        .unwrap_or_else(|e| panic!("copying {from} to {to}: {e:?}"));
}

#[tokio::test]
async fn redirect_location_round_trip() {
    let t = case("redirect_location_round_trip").await;
    let bucket = t.fresh_bucket().await;
    put_with(&t, &bucket, "k", Some("/other.html")).await;
    let get = t.client.get_object().bucket(&bucket).key("k").send().await;
    let head = head_location(&t, &bucket, "k").await;
    let raw_head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    put_with(&t, &bucket, "k2", Some("https://example.com/a?b=c")).await;
    let absolute = get_version_location(&t, &bucket, "k2", None).await;
    put_with(&t, &bucket, "plain", None).await;
    let plain = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/plain"))
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let get = get.unwrap();
    assert_eq!(get.website_redirect_location(), Some("/other.html"));
    assert_eq!(get.body.collect().await.unwrap().to_vec(), b"x");
    assert_eq!(head.as_deref(), Some("/other.html"));
    assert_eq!(raw_head.status, StatusCode::OK);
    assert_eq!(raw_head.header(HEADER), Some("/other.html"));
    assert_eq!(absolute.as_deref(), Some("https://example.com/a?b=c"));
    assert_eq!(plain.status, StatusCode::OK);
    assert_eq!(plain.header(HEADER), None);
    assert_eq!(&plain.body[..], b"x");
}

#[tokio::test]
async fn redirect_location_is_per_version() {
    let t = case("redirect_location_is_per_version").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_with(&t, &bucket, "k", Some("/one")).await.unwrap();
    let v2 = put_with(&t, &bucket, "k", None).await.unwrap();
    let v3 = put_with(&t, &bucket, "k", Some("/three")).await.unwrap();
    let mut seen = Vec::new();
    for v in [&v1, &v2, &v3] {
        seen.push(get_version_location(&t, &bucket, "k", Some(v)).await);
    }
    let latest = get_version_location(&t, &bucket, "k", None).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        seen,
        vec![Some("/one".to_owned()), None, Some("/three".to_owned())]
    );
    assert_eq!(latest.as_deref(), Some("/three"));
}

// source: observed on AWS 2026-11-30 run 2 (400 MetadataTooLarge: a 2,049-byte redirect location, no user metadata)
// unverified: the create and copy rows; whether the location counts toward the 2 KB user-metadata total; the length check precedes the prefix rule (a 2,049-byte value without a valid prefix is MetadataTooLarge)
#[tokio::test]
async fn invalid_redirect_location() {
    let t = case("invalid_redirect_location").await;
    let bucket = t.fresh_bucket().await;
    put_with(&t, &bucket, "src", None).await;
    let too_long = format!("/{}", "a".repeat(2048));
    let mut results = Vec::new();
    for (value, code) in [
        ("other.html", "InvalidRedirectLocation"),
        ("ftp://x", "InvalidRedirectLocation"),
        (too_long.as_str(), "MetadataTooLarge"),
    ] {
        let r = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/k"))
            .header(HEADER, value)
            .body("x")
            .send()
            .await;
        results.push((format!("put {}", &value[..value.len().min(16)]), r, code));
    }
    let create = t
        .raw()
        .request(Method::POST, &format!("/{bucket}/k?uploads"))
        .header(HEADER, "other.html")
        .send()
        .await;
    results.push(("create".to_owned(), create, "InvalidRedirectLocation"));
    let copy = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .header("x-amz-copy-source", &format!("{bucket}/src"))
        .header(HEADER, "other.html")
        .send()
        .await;
    results.push(("copy".to_owned(), copy, "InvalidRedirectLocation"));
    let head = t
        .raw()
        .request(Method::HEAD, &format!("/{bucket}/k"))
        .send()
        .await;
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (what, r, code) in results {
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{what}");
        assert_eq!(r.error_code().as_deref(), Some(code), "{what}");
    }
    assert_eq!(head.status, StatusCode::NOT_FOUND);
    assert!(uploads.unwrap().uploads().is_empty());
}

#[tokio::test]
async fn multipart_redirect_location() {
    let t = case("multipart_redirect_location").await;
    let bucket = t.fresh_bucket().await;
    let id = t
        .client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("k")
        .website_redirect_location("/mp")
        .send()
        .await
        .expect("create upload")
        .upload_id()
        .expect("upload id")
        .to_owned();
    let etag = t
        .client
        .upload_part()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .part_number(1)
        .body(ByteStream::from_static(b"x"))
        .send()
        .await
        .expect("upload part")
        .e_tag()
        .expect("part etag")
        .to_owned();
    t.client
        .complete_multipart_upload()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(CompletedPart::builder().part_number(1).e_tag(etag).build())
                .build(),
        )
        .send()
        .await
        .expect("complete upload");
    let head = head_location(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(head.as_deref(), Some("/mp"));
}

#[tokio::test]
async fn copy_does_not_copy_redirect_location() {
    let t = case("copy_does_not_copy_redirect_location").await;
    let bucket = t.fresh_bucket().await;
    put_with(&t, &bucket, "src", Some("/src")).await;
    copy_with(&t, &bucket, "src", "copy", None, None).await;
    copy_with(&t, &bucket, "src", "copy-dst", None, Some("/dst")).await;
    let replace = Some(MetadataDirective::Replace);
    copy_with(&t, &bucket, "src", "replace", replace.clone(), None).await;
    copy_with(&t, &bucket, "src", "replace-r", replace, Some("/r")).await;
    let mut seen = Vec::new();
    for key in ["copy", "copy-dst", "replace", "replace-r", "src"] {
        seen.push(head_location(&t, &bucket, key).await);
    }
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        seen,
        vec![
            None,
            Some("/dst".to_owned()),
            None,
            Some("/r".to_owned()),
            Some("/src".to_owned()),
        ]
    );
}

#[tokio::test]
async fn self_copy_changing_redirect_location() {
    let t = case("self_copy_changing_redirect_location").await;
    let bucket = t.fresh_bucket().await;
    put_with(&t, &bucket, "k", Some("/old")).await;
    let unchanged = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("k")
        .copy_source(format!("{bucket}/k"))
        .send()
        .await;
    let before = head_location(&t, &bucket, "k").await;
    copy_with(&t, &bucket, "k", "k", None, Some("/new")).await;
    let after = head_location(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    let err = unchanged.unwrap_err();
    assert_eq!(
        aws_sdk_s3::error::ProvideErrorMetadata::code(&err),
        Some("InvalidRequest")
    );
    assert_eq!(before.as_deref(), Some("/old"));
    assert_eq!(after.as_deref(), Some("/new"));
}
