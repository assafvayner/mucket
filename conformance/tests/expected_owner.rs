use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{Tag, Tagging};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{RawResponse, Target, case, put, random_bucket_name};
use http::{HeaderMap, Method, StatusCode};
use mucket_s3::digest_body;

const WRONG_OWNER: &str = "999999999999";
const EXPECTED_OWNER: &str = "x-amz-expected-bucket-owner";
const SOURCE_EXPECTED_OWNER: &str = "x-amz-source-expected-bucket-owner";

/// Operation, method, path, extra headers, body.
type Request = (
    &'static str,
    Method,
    String,
    Vec<(&'static str, String)>,
    &'static str,
);

fn content_md5(body: &str) -> String {
    BASE64.encode(digest_body(&HeaderMap::new(), body.as_bytes()).md5)
}

async fn exists(t: &Target, bucket: &str, key: &str) -> bool {
    t.client
        .head_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .is_ok()
}

async fn create_upload(t: &Target, bucket: &str, key: &str) -> String {
    t.client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned()
}

async fn abort_upload(t: &Target, bucket: &str, key: &str, id: &str) {
    t.client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(id)
        .send()
        .await
        .unwrap();
}

fn assert_denied(resp: &RawResponse, what: &str) {
    assert_eq!(
        resp.status,
        StatusCode::FORBIDDEN,
        "{what}: {:?}",
        resp.body
    );
    if !resp.body.is_empty() {
        assert_eq!(resp.error_code().as_deref(), Some("AccessDenied"), "{what}");
    }
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html
#[tokio::test]
async fn expected_bucket_owner_matches() {
    let t = case("expected_bucket_owner_matches").await;
    let owner = t.account_id.as_str();
    let bucket = t.fresh_bucket().await;
    let c = &t.client;
    let location = c
        .get_bucket_location()
        .bucket(&bucket)
        .expected_bucket_owner(owner)
        .send()
        .await;
    let put = c
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(b"data"))
        .expected_bucket_owner(owner)
        .send()
        .await;
    let get = c
        .get_object()
        .bucket(&bucket)
        .key("k")
        .expected_bucket_owner(owner)
        .send()
        .await;
    let head = c
        .head_object()
        .bucket(&bucket)
        .key("k")
        .expected_bucket_owner(owner)
        .send()
        .await;
    let list = c
        .list_objects_v2()
        .bucket(&bucket)
        .expected_bucket_owner(owner)
        .send()
        .await;
    let tagging = c
        .put_object_tagging()
        .bucket(&bucket)
        .key("k")
        .tagging(
            Tagging::builder()
                .tag_set(Tag::builder().key("a").value("1").build().unwrap())
                .build()
                .unwrap(),
        )
        .expected_bucket_owner(owner)
        .send()
        .await;
    let versioning = c
        .get_bucket_versioning()
        .bucket(&bucket)
        .expected_bucket_owner(owner)
        .send()
        .await;
    let create = c
        .create_multipart_upload()
        .bucket(&bucket)
        .key("mp")
        .expected_bucket_owner(owner)
        .send()
        .await;
    let abort = match &create {
        Ok(out) => Some(
            c.abort_multipart_upload()
                .bucket(&bucket)
                .key("mp")
                .upload_id(out.upload_id().unwrap())
                .expected_bucket_owner(owner)
                .send()
                .await,
        ),
        Err(_) => None,
    };
    let delete = c
        .delete_object()
        .bucket(&bucket)
        .key("k")
        .expected_bucket_owner(owner)
        .send()
        .await;
    let deleted = !exists(&t, &bucket, "k").await;
    t.destroy_bucket(&bucket).await;

    location.expect("GetBucketLocation");
    put.expect("PutObject");
    let body = get
        .expect("GetObject")
        .body
        .collect()
        .await
        .unwrap()
        .into_bytes();
    assert_eq!(&body[..], b"data");
    assert_eq!(head.expect("HeadObject").content_length(), Some(4));
    assert_eq!(list.expect("ListObjectsV2").key_count(), Some(1));
    tagging.expect("PutObjectTagging");
    versioning.expect("GetBucketVersioning");
    create.expect("CreateMultipartUpload");
    abort.unwrap().expect("AbortMultipartUpload");
    delete.expect("DeleteObject");
    assert!(deleted);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html
#[tokio::test]
async fn expected_bucket_owner_mismatch_is_403() {
    let t = case("expected_bucket_owner_mismatch_is_403").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"data").await;
    let upload = create_upload(&t, &bucket, "mp").await;
    let tagging = "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag></TagSet></Tagging>";
    let delete = "<Delete><Object><Key>k</Key></Object></Delete>";
    let requests: Vec<Request> = vec![
        (
            "GetBucketLocation",
            Method::GET,
            format!("/{bucket}?location"),
            vec![],
            "",
        ),
        (
            "PutObject",
            Method::PUT,
            format!("/{bucket}/new"),
            vec![],
            "data",
        ),
        ("GetObject", Method::GET, format!("/{bucket}/k"), vec![], ""),
        (
            "HeadObject",
            Method::HEAD,
            format!("/{bucket}/k"),
            vec![],
            "",
        ),
        (
            "ListObjectsV2",
            Method::GET,
            format!("/{bucket}?list-type=2"),
            vec![],
            "",
        ),
        (
            "DeleteObject",
            Method::DELETE,
            format!("/{bucket}/k"),
            vec![],
            "",
        ),
        (
            "PutObjectTagging",
            Method::PUT,
            format!("/{bucket}/k?tagging"),
            vec![("content-md5", content_md5(tagging))],
            tagging,
        ),
        (
            "GetBucketVersioning",
            Method::GET,
            format!("/{bucket}?versioning"),
            vec![],
            "",
        ),
        (
            "CreateMultipartUpload",
            Method::POST,
            format!("/{bucket}/new?uploads"),
            vec![],
            "",
        ),
        (
            "AbortMultipartUpload",
            Method::DELETE,
            format!("/{bucket}/mp?uploadId={upload}"),
            vec![],
            "",
        ),
        (
            "DeleteObjects",
            Method::POST,
            format!("/{bucket}?delete"),
            vec![("content-md5", content_md5(delete))],
            delete,
        ),
        (
            "ListObjectVersions",
            Method::GET,
            format!("/{bucket}?versions"),
            vec![],
            "",
        ),
        (
            "GetBucketPolicy",
            Method::GET,
            format!("/{bucket}?policy"),
            vec![],
            "",
        ),
    ];
    let mut results = Vec::new();
    for (op, method, path, headers, body) in requests {
        let mut req = t
            .raw()
            .request(method, &path)
            .header(EXPECTED_OWNER, WRONG_OWNER);
        for (name, value) in &headers {
            req = req.header(name, value);
        }
        results.push((op, req.body(body.to_owned()).send().await));
    }
    let created = exists(&t, &bucket, "new").await;
    let kept = exists(&t, &bucket, "k").await;
    let tags = t
        .client
        .get_object_tagging()
        .bucket(&bucket)
        .key("k")
        .send()
        .await
        .map(|out| out.tag_set().len());
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    abort_upload(&t, &bucket, "mp", &upload).await;
    t.destroy_bucket(&bucket).await;

    for (op, resp) in &results {
        assert_denied(resp, op);
    }
    assert!(!created, "the PUT created an object");
    assert!(kept, "a DELETE removed the object");
    assert_eq!(tags.ok(), Some(0), "the PutObjectTagging wrote tags");
    let keys: Vec<&str> = uploads.uploads().iter().filter_map(|u| u.key()).collect();
    assert_eq!(keys, ["mp"], "uploads after the mismatched requests");
}

// unverified: of a repeated header the first value decides, so one led by another account is 403; a missing bucket answers NoSuchBucket before the owner check
// source: observed on AWS 2026-11-30 run 2 (400 InvalidBucketOwnerAWSAccountID: value abc)
// source: observed on AWS 2026-11-30 run 3 (400 InvalidBucketOwnerAWSAccountID: empty value)
// source: observed on AWS 2026-11-30 run 3 (200: the account id, then another account)
#[tokio::test]
async fn expected_bucket_owner_edge_values() {
    let t = case("expected_bucket_owner_edge_values").await;
    let bucket = t.fresh_bucket().await;
    let location = format!("/{bucket}?location");
    let malformed = t
        .raw()
        .request(Method::GET, &location)
        .header(EXPECTED_OWNER, "abc")
        .send()
        .await;
    let empty = t
        .raw()
        .request(Method::GET, &location)
        .header(EXPECTED_OWNER, "")
        .send()
        .await;
    let mut repeated = Vec::new();
    for values in [
        [t.account_id.as_str(), WRONG_OWNER],
        [WRONG_OWNER, t.account_id.as_str()],
    ] {
        let mut req = t.raw().request(Method::GET, &location);
        for value in values {
            req = req.header(EXPECTED_OWNER, value);
        }
        repeated.push((values.join(","), req.send().await));
    }
    t.destroy_bucket(&bucket).await;
    let missing = t
        .raw()
        .request(Method::GET, &format!("/{}?location", random_bucket_name()))
        .header(EXPECTED_OWNER, WRONG_OWNER)
        .send()
        .await;

    assert_eq!(
        malformed.status,
        StatusCode::BAD_REQUEST,
        "{:?}",
        malformed.body
    );
    assert_eq!(
        malformed.error_code().as_deref(),
        Some("InvalidBucketOwnerAWSAccountID")
    );
    assert_eq!(
        malformed.error_field("Message").as_deref(),
        Some("The value of the expected bucket owner parameter must be an AWS Account ID... [abc]")
    );
    assert_eq!(empty.status, StatusCode::BAD_REQUEST, "{:?}", empty.body);
    assert_eq!(
        empty.error_code().as_deref(),
        Some("InvalidBucketOwnerAWSAccountID")
    );
    let (first_matches, first_wrong) = (&repeated[0], &repeated[1]);
    assert_eq!(
        first_matches.1.status,
        StatusCode::OK,
        "{}: {:?}",
        first_matches.0,
        first_matches.1.body
    );
    assert_denied(&first_wrong.1, &first_wrong.0);
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(missing.error_code().as_deref(), Some("NoSuchBucket"));
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html
// source: observed on AWS 2026-11-30 run 2 (404 NoSuchBucket: CreateBucket with another account as expected owner)
// source: observed on AWS 2026-11-30 run 3 (404 NoSuchBucket: ListBuckets with another account as expected owner)
// source: observed on AWS 2026-12-01 run 4 (400 InvalidBucketOwnerAWSAccountID: CreateBucket with an empty expected owner; 404 NoSuchBucket with BucketName: anonymous CreateBucket with another account as expected owner)
// source: observed on AWS 2026-12-02 run 5 (404 NoSuchBucket with BucketName: anonymous CreateBucket naming the account's own id as expected owner)
#[tokio::test]
async fn expected_bucket_owner_on_create_bucket_and_list_buckets() {
    let t = case("expected_bucket_owner_on_create_bucket_and_list_buckets").await;
    let name = random_bucket_name();
    t.track_bucket(&name);
    let body = if t.region == "us-east-1" {
        String::new()
    } else {
        format!(
            "<CreateBucketConfiguration><LocationConstraint>{}</LocationConstraint></CreateBucketConfiguration>",
            t.region
        )
    };
    let create = t
        .raw()
        .request(Method::PUT, &format!("/{name}"))
        .header(EXPECTED_OWNER, WRONG_OWNER)
        .body(body.clone())
        .send()
        .await;
    let list = t
        .raw()
        .request(Method::GET, "/")
        .header(EXPECTED_OWNER, WRONG_OWNER)
        .send()
        .await;
    let empty = t
        .raw()
        .request(Method::PUT, &format!("/{name}"))
        .header(EXPECTED_OWNER, "")
        .body(body.clone())
        .send()
        .await;
    let mut anonymous = Vec::new();
    for owner in [WRONG_OWNER, t.account_id.as_str()] {
        let resp = t
            .raw()
            .request(Method::PUT, &format!("/{name}"))
            .header(EXPECTED_OWNER, owner)
            .body(body.clone())
            .unsigned()
            .send()
            .await;
        anonymous.push((owner.to_owned(), resp));
    }
    let created = t
        .raw()
        .request(Method::HEAD, &format!("/{name}"))
        .send()
        .await;
    if created.status == StatusCode::OK {
        t.destroy_bucket(&name).await;
    } else {
        t.forget_bucket(&name);
    }

    assert_eq!(create.status, StatusCode::NOT_FOUND, "{:?}", create.body);
    assert_eq!(create.error_code().as_deref(), Some("NoSuchBucket"));
    assert_eq!(
        create.error_field("Message").as_deref(),
        Some("The specified bucket does not exist")
    );
    assert_eq!(list.status, StatusCode::NOT_FOUND, "{:?}", list.body);
    assert_eq!(list.error_code().as_deref(), Some("NoSuchBucket"));
    assert_eq!(
        list.error_field("Message").as_deref(),
        Some("The specified bucket does not exist")
    );
    assert_eq!(list.error_field("BucketName"), None);
    assert_eq!(empty.status, StatusCode::BAD_REQUEST, "{:?}", empty.body);
    assert_eq!(
        empty.error_code().as_deref(),
        Some("InvalidBucketOwnerAWSAccountID")
    );
    for (owner, resp) in &anonymous {
        let what = format!("anonymous CreateBucket, expected owner {owner}");
        assert_eq!(
            resp.status,
            StatusCode::NOT_FOUND,
            "{what}: {:?}",
            resp.body
        );
        assert_eq!(resp.error_code().as_deref(), Some("NoSuchBucket"), "{what}");
        assert_eq!(
            resp.error_field("Message").as_deref(),
            Some("The specified bucket does not exist"),
            "{what}"
        );
        assert_eq!(
            resp.error_field("BucketName").as_deref(),
            Some(name.as_str()),
            "{what}"
        );
    }
    assert_ne!(
        created.status,
        StatusCode::OK,
        "a refused CreateBucket created the bucket"
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/userguide/bucket-owner-condition.html
#[tokio::test]
async fn source_expected_bucket_owner() {
    let t = case("source_expected_bucket_owner").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "src", b"data").await;
    let source = format!("/{bucket}/src");
    let copy_source = format!("{bucket}/src");

    let copied = t
        .client
        .copy_object()
        .bucket(&bucket)
        .key("dst")
        .copy_source(&copy_source)
        .expected_source_bucket_owner(&t.account_id)
        .send()
        .await;
    let mut copy_denied = Vec::new();
    for (name, header) in [
        ("source", SOURCE_EXPECTED_OWNER),
        ("destination", EXPECTED_OWNER),
    ] {
        let resp = t
            .raw()
            .request(Method::PUT, &format!("/{bucket}/denied"))
            .header("x-amz-copy-source", &source)
            .header(header, WRONG_OWNER)
            .send()
            .await;
        copy_denied.push((name, resp));
    }
    let denied_absent = !exists(&t, &bucket, "denied").await;

    let upload = create_upload(&t, &bucket, "mp").await;
    let part = t
        .client
        .upload_part_copy()
        .bucket(&bucket)
        .key("mp")
        .upload_id(&upload)
        .part_number(1)
        .copy_source(&copy_source)
        .expected_source_bucket_owner(&t.account_id)
        .send()
        .await;
    let mut part_denied = Vec::new();
    for (n, name, header) in [
        (2, "source", SOURCE_EXPECTED_OWNER),
        (3, "destination", EXPECTED_OWNER),
    ] {
        let resp = t
            .raw()
            .request(
                Method::PUT,
                &format!("/{bucket}/mp?partNumber={n}&uploadId={upload}"),
            )
            .header("x-amz-copy-source", &source)
            .header(header, WRONG_OWNER)
            .send()
            .await;
        part_denied.push((name, resp));
    }
    let parts = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("mp")
        .upload_id(&upload)
        .send()
        .await
        .unwrap();
    abort_upload(&t, &bucket, "mp", &upload).await;
    t.destroy_bucket(&bucket).await;

    copied.expect("CopyObject with the source owner");
    for (name, resp) in &copy_denied {
        assert_denied(resp, &format!("CopyObject, wrong {name} owner"));
    }
    assert!(denied_absent, "a denied copy wrote its destination");
    part.expect("UploadPartCopy with the source owner");
    for (name, resp) in &part_denied {
        assert_denied(resp, &format!("UploadPartCopy, wrong {name} owner"));
    }
    let numbers: Vec<i32> = parts
        .parts()
        .iter()
        .filter_map(|p| p.part_number())
        .collect();
    assert_eq!(numbers, [1]);
}
