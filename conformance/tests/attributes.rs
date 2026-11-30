use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload, CompletedPart, ObjectAttributes,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{
    MIB, RawResponse, Target, case, filled, multipart_put, put, put_version, versioned_bucket,
};
use http::{Method, StatusCode};
use md5::{Digest as _, Md5};

fn crc32_of(bytes: &[u8]) -> String {
    let mut hasher = aws_smithy_checksums::ChecksumAlgorithm::Crc32.into_impl();
    hasher.update(bytes);
    hasher.header_value().to_str().unwrap().to_owned()
}

fn crc64nvme_of(bytes: &[u8]) -> String {
    let mut hasher = aws_smithy_checksums::ChecksumAlgorithm::Crc64Nvme.into_impl();
    hasher.update(bytes);
    hasher.header_value().to_str().unwrap().to_owned()
}

/// Uploads `bodies` as parts 1.. of `key` with `algo` (composite when given) and completes it.
async fn upload_with(
    t: &Target,
    bucket: &str,
    key: &str,
    algo: Option<ChecksumAlgorithm>,
    bodies: &[Vec<u8>],
) {
    let id = t
        .client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .set_checksum_algorithm(algo.clone())
        .set_checksum_type(algo.as_ref().map(|_| ChecksumType::Composite))
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned();
    let mut parts = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        let n = i as i32 + 1;
        let out = t
            .client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&id)
            .part_number(n)
            .set_checksum_algorithm(algo.clone())
            .body(ByteStream::from(body.clone()))
            .send()
            .await
            .unwrap();
        let mut part = CompletedPart::builder()
            .part_number(n)
            .e_tag(out.e_tag().unwrap());
        if let (Some(_), Some(value)) = (&algo, out.checksum_crc32()) {
            part = part.checksum_crc32(value);
        }
        parts.push(part.build());
    }
    t.client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(&id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
        .send()
        .await
        .unwrap();
}

async fn raw_attributes(t: &Target, bucket: &str, key: &str, attributes: &str) -> RawResponse {
    t.raw()
        .request(Method::GET, &format!("/{bucket}/{key}?attributes"))
        .header("x-amz-object-attributes", attributes)
        .send()
        .await
}

fn element_text(resp: &RawResponse, name: &str) -> Option<String> {
    let text = std::str::from_utf8(&resp.body).ok()?;
    let doc = roxmltree::Document::parse(text).ok()?;
    doc.descendants()
        .find(|n| n.tag_name().name() == name)
        .and_then(|n| n.text())
        .map(str::to_owned)
}

#[tokio::test]
async fn attributes_of_single_part_object() {
    let t = case("attributes_of_single_part_object").await;
    let bucket = t.fresh_bucket().await;
    let stored = t
        .raw()
        .request(Method::PUT, &format!("/{bucket}/k"))
        .body("hello world")
        .send()
        .await;
    assert_eq!(stored.status, StatusCode::OK);
    let all = t
        .client
        .get_object_attributes()
        .bucket(&bucket)
        .key("k")
        .object_attributes(ObjectAttributes::ObjectSize)
        .object_attributes(ObjectAttributes::StorageClass)
        .object_attributes(ObjectAttributes::Checksum)
        .send()
        .await;
    let only_size = t
        .client
        .get_object_attributes()
        .bucket(&bucket)
        .key("k")
        .object_attributes(ObjectAttributes::ObjectSize)
        .send()
        .await;
    let raw = raw_attributes(&t, &bucket, "k", "ObjectSize,StorageClass").await;
    t.destroy_bucket(&bucket).await;

    let all = all.unwrap();
    assert_eq!(all.object_size(), Some(11));
    assert_eq!(all.storage_class().map(|s| s.as_str()), Some("STANDARD"));
    let checksum = all.checksum().expect("Checksum was requested");
    assert_eq!(
        checksum.checksum_crc64_nvme(),
        Some(crc64nvme_of(b"hello world").as_str())
    );
    assert_eq!(checksum.checksum_type(), Some(&ChecksumType::FullObject));
    assert!(all.object_parts().is_none());
    assert!(all.e_tag().is_none(), "ETag was not requested");
    assert!(all.last_modified().is_some());

    let only_size = only_size.unwrap();
    assert_eq!(only_size.object_size(), Some(11));
    assert!(only_size.storage_class().is_none());
    assert!(only_size.checksum().is_none());
    assert!(only_size.e_tag().is_none());

    assert_eq!(raw.status, StatusCode::OK);
    assert!(raw.header("last-modified").is_some());
    assert_eq!(element_text(&raw, "ObjectSize").as_deref(), Some("11"));
    assert_eq!(
        element_text(&raw, "StorageClass").as_deref(),
        Some("STANDARD")
    );
    assert_eq!(element_text(&raw, "ETag"), None);
    assert_eq!(element_text(&raw, "Checksum"), None);
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectAttributesParts.html
// source: observed on AWS 2026-11-30 run 2 (200 with ChecksumType COMPOSITE and a ChecksumCRC32 without the -3 suffix)
// unverified: the value is the composite CRC32 of the parts' CRC32s
#[tokio::test]
async fn attributes_object_parts() {
    let t = case("attributes_object_parts").await;
    let bucket = t.fresh_bucket().await;
    let bodies = [filled(5 * MIB, b'a'), filled(5 * MIB, b'b'), b"c".to_vec()];
    upload_with(
        &t,
        &bucket,
        "composite",
        Some(ChecksumAlgorithm::Crc32),
        &bodies,
    )
    .await;
    upload_with(&t, &bucket, "plain", None, &bodies).await;
    let page = |key: &'static str, max: Option<i32>, marker: Option<&str>| {
        t.client
            .get_object_attributes()
            .bucket(&bucket)
            .key(key)
            .object_attributes(ObjectAttributes::ObjectParts)
            .set_max_parts(max)
            .set_part_number_marker(marker.map(str::to_owned))
            .send()
    };
    let all = page("composite", None, None).await.unwrap();
    let first = page("composite", Some(2), None).await.unwrap();
    let second = page("composite", None, Some("2")).await.unwrap();
    let plain = page("plain", None, None).await.unwrap();
    let single = {
        put(&t, &bucket, "single", b"x").await;
        page("single", None, None).await.unwrap()
    };
    let composite_checksum = t
        .client
        .get_object_attributes()
        .bucket(&bucket)
        .key("composite")
        .object_attributes(ObjectAttributes::Checksum)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    let all = all.object_parts().expect("ObjectParts");
    assert_eq!(all.total_parts_count(), Some(3));
    assert_eq!(all.is_truncated(), Some(false));
    let sizes: Vec<_> = all.parts().iter().map(|p| p.size()).collect();
    assert_eq!(sizes, [Some(5 * MIB as i64), Some(5 * MIB as i64), Some(1)]);
    let checksums: Vec<_> = all.parts().iter().map(|p| p.checksum_crc32()).collect();
    let expected: Vec<String> = bodies.iter().map(|b| crc32_of(b)).collect();
    assert_eq!(
        checksums,
        expected
            .iter()
            .map(|c| Some(c.as_str()))
            .collect::<Vec<_>>()
    );
    let numbers: Vec<_> = all.parts().iter().map(|p| p.part_number()).collect();
    assert_eq!(numbers, [Some(1), Some(2), Some(3)]);

    let first = first.object_parts().expect("ObjectParts");
    assert_eq!(first.total_parts_count(), Some(3));
    assert_eq!(first.max_parts(), Some(2));
    assert_eq!(first.is_truncated(), Some(true));
    assert_eq!(first.next_part_number_marker(), Some("2"));
    assert_eq!(first.parts().len(), 2);

    let second = second.object_parts().expect("ObjectParts");
    assert_eq!(second.part_number_marker(), Some("2"));
    assert_eq!(second.is_truncated(), Some(false));
    let numbers: Vec<_> = second.parts().iter().map(|p| p.part_number()).collect();
    assert_eq!(numbers, [Some(3)]);

    let plain = plain.object_parts().expect("ObjectParts");
    assert_eq!(plain.total_parts_count(), Some(3));
    assert!(plain.parts().is_empty());

    assert!(single.object_parts().is_none());

    let checksum = composite_checksum.checksum().expect("Checksum");
    assert_eq!(checksum.checksum_type(), Some(&ChecksumType::Composite));
    let concat: Vec<u8> = expected
        .iter()
        .flat_map(|c| BASE64.decode(c).unwrap())
        .collect();
    assert_eq!(checksum.checksum_crc32(), Some(crc32_of(&concat).as_str()));
}

// unverified: x-amz-max-parts 0 answers an empty, untruncated page, as ListParts does here
#[tokio::test]
async fn attributes_zero_max_parts_and_marker_past_the_end() {
    let t = case("attributes_zero_max_parts_and_marker_past_the_end").await;
    let bucket = t.fresh_bucket().await;
    upload_with(
        &t,
        &bucket,
        "k",
        Some(ChecksumAlgorithm::Crc32),
        &[b"only part".to_vec()],
    )
    .await;
    let page = |max: Option<i32>, marker: Option<&str>| {
        t.client
            .get_object_attributes()
            .bucket(&bucket)
            .key("k")
            .object_attributes(ObjectAttributes::ObjectParts)
            .set_max_parts(max)
            .set_part_number_marker(marker.map(str::to_owned))
            .send()
    };
    let zero = page(Some(0), None).await.unwrap();
    let past_end = page(None, Some("1")).await.unwrap();
    t.destroy_bucket(&bucket).await;

    for (what, out) in [("max-parts 0", &zero), ("marker 1", &past_end)] {
        let parts = out.object_parts().expect("ObjectParts");
        assert_eq!(parts.total_parts_count(), Some(1), "{what}");
        assert_eq!(parts.is_truncated(), Some(false), "{what}");
        assert!(parts.parts().is_empty(), "{what}");
    }
}

// source: https://github.com/ceph/s3-tests/blob/master/s3tests/functional/test_s3.py
#[tokio::test]
async fn attributes_etag_is_unquoted() {
    let t = case("attributes_etag_is_unquoted").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"hello world").await;
    let resp = raw_attributes(&t, &bucket, "k", "ETag").await;
    t.destroy_bucket(&bucket).await;

    let md5 = format!("{:x}", Md5::digest(b"hello world"));
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(element_text(&resp, "ETag").as_deref(), Some(md5.as_str()));
}

#[tokio::test]
async fn attributes_of_multipart_object_etag() {
    let t = case("attributes_of_multipart_object_etag").await;
    let bucket = t.fresh_bucket().await;
    let object_etag =
        multipart_put(&t, &bucket, "k", &[filled(5 * MIB, b'a'), b"tail".to_vec()]).await;
    let out = t
        .client
        .get_object_attributes()
        .bucket(&bucket)
        .key("k")
        .object_attributes(ObjectAttributes::Etag)
        .object_attributes(ObjectAttributes::ObjectSize)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    let out = out.unwrap();
    assert_eq!(
        out.e_tag().map(|e| e.trim_matches('"')),
        Some(object_etag.trim_matches('"'))
    );
    assert_eq!(out.object_size(), Some(5 * MIB as i64 + 4));
}

// source: observed on AWS 2026-11-30 run 2 (200: x-amz-max-parts -1 with ObjectParts)
// unverified: the code for a missing x-amz-object-attributes header; the body of that 200; the rows after it
#[tokio::test]
async fn attributes_errors() {
    let t = case("attributes_errors").await;
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let missing_key = raw_attributes(&t, &bucket, "nope", "ETag").await;
    let unknown = raw_attributes(&t, &bucket, "k", "Foo").await;
    let partly_unknown = raw_attributes(&t, &bucket, "k", "ETag,Foo").await;
    let no_header = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?attributes"))
        .send()
        .await;
    let negative_max = t
        .raw()
        .request(Method::GET, &format!("/{bucket}/k?attributes"))
        .header("x-amz-object-attributes", "ObjectParts")
        .header("x-amz-max-parts", "-1")
        .send()
        .await;
    let no_bucket = raw_attributes(&t, "mucket-no-such-bucket-0000", "k", "ETag").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(missing_key.status, StatusCode::NOT_FOUND);
    assert_eq!(missing_key.error_code().as_deref(), Some("NoSuchKey"));
    for (what, resp) in [("Foo", &unknown), ("ETag,Foo", &partly_unknown)] {
        assert_eq!(resp.status, StatusCode::BAD_REQUEST, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("InvalidArgument"),
            "{what}"
        );
    }
    assert_eq!(no_header.status, StatusCode::BAD_REQUEST);
    assert_eq!(negative_max.status, StatusCode::OK);
    assert_eq!(no_bucket.status, StatusCode::NOT_FOUND);
    assert_eq!(no_bucket.error_code().as_deref(), Some("NoSuchBucket"));
}

#[tokio::test]
async fn attributes_unsupported_inputs_are_501() {
    let t = case("attributes_unsupported_inputs_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    put(&t, &bucket, "k", b"x").await;
    let mut results = Vec::new();
    for (what, query, header) in [
        (
            "SSE-C",
            "",
            Some(("x-amz-server-side-encryption-customer-algorithm", "AES256")),
        ),
        (
            "request payer",
            "",
            Some(("x-amz-request-payer", "requester")),
        ),
    ] {
        let mut req = t
            .raw()
            .request(Method::GET, &format!("/{bucket}/k?attributes{query}"))
            .header("x-amz-object-attributes", "ETag");
        if let Some((name, value)) = header {
            req = req.header(name, value);
        }
        results.push((what, req.send().await));
    }
    t.destroy_bucket(&bucket).await;

    for (what, resp) in results {
        assert_eq!(resp.status, StatusCode::NOT_IMPLEMENTED, "{what}");
        assert_eq!(
            resp.error_code().as_deref(),
            Some("NotImplemented"),
            "{what}"
        );
    }
}

async fn version_attributes(
    t: &Target,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    attributes: &str,
) -> RawResponse {
    let query = version_id
        .map(|id| format!("&versionId={id}"))
        .unwrap_or_default();
    t.raw()
        .request(Method::GET, &format!("/{bucket}/{key}?attributes{query}"))
        .header("x-amz-object-attributes", attributes)
        .send()
        .await
}

// unverified: versionId selects the version whose attributes are returned, as on GetObject
#[tokio::test]
async fn attributes_of_a_version() {
    let t = case("attributes_of_a_version").await;
    let bucket = versioned_bucket(&t).await;
    let v1 = put_version(&t, &bucket, "k", b"one").await;
    let v2 = put_version(&t, &bucket, "k", b"second").await;
    let old = version_attributes(&t, &bucket, "k", Some(&v1), "ObjectSize,ETag").await;
    let latest = version_attributes(&t, &bucket, "k", None, "ObjectSize,ETag").await;
    multipart_put(
        &t,
        &bucket,
        "m",
        &[filled(5 * MIB, b'a'), filled(5 * MIB, b'b'), vec![b'c']],
    )
    .await;
    let multipart_id = t
        .client
        .head_object()
        .bucket(&bucket)
        .key("m")
        .send()
        .await
        .unwrap()
        .version_id()
        .expect("multipart version id")
        .to_owned();
    put_version(&t, &bucket, "m", b"plain").await;
    let plain_id = put_version(&t, &bucket, "r", b"plain").await;
    multipart_put(
        &t,
        &bucket,
        "r",
        &[filled(5 * MIB, b'a'), filled(5 * MIB, b'b'), vec![b'c']],
    )
    .await;
    let parts_of = |key: &'static str, version_id: Option<String>| {
        t.client
            .get_object_attributes()
            .bucket(&bucket)
            .key(key)
            .set_version_id(version_id)
            .object_attributes(ObjectAttributes::ObjectParts)
            .object_attributes(ObjectAttributes::ObjectSize)
            .object_attributes(ObjectAttributes::Etag)
            .send()
    };
    let parts_of_version = parts_of("m", Some(multipart_id.clone())).await;
    let parts_of_latest = parts_of("m", None).await;
    let plain_behind_multipart = parts_of("r", Some(plain_id.clone())).await;
    let multipart_latest = parts_of("r", None).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(old.status, StatusCode::OK);
    assert_eq!(element_text(&old, "ObjectSize").as_deref(), Some("3"));
    assert_eq!(old.header("x-amz-version-id"), Some(v1.as_str()));
    assert_eq!(latest.status, StatusCode::OK);
    assert_eq!(element_text(&latest, "ObjectSize").as_deref(), Some("6"));
    assert_eq!(latest.header("x-amz-version-id"), Some(v2.as_str()));
    assert_ne!(element_text(&old, "ETag"), element_text(&latest, "ETag"));
    let parts_of_version = parts_of_version.expect("attributes of the multipart version");
    assert_eq!(
        parts_of_version
            .object_parts()
            .and_then(|parts| parts.total_parts_count()),
        Some(3)
    );
    assert_eq!(parts_of_version.version_id(), Some(multipart_id.as_str()));
    assert_eq!(
        parts_of_version.object_size(),
        Some(i64::try_from(10 * MIB + 1).unwrap())
    );
    let multipart_etag = parts_of_version.e_tag().expect("multipart etag");
    assert!(multipart_etag.ends_with("-3"), "{multipart_etag}");
    let parts_of_latest = parts_of_latest.expect("attributes of the latest version");
    assert!(parts_of_latest.object_parts().is_none());
    assert_eq!(parts_of_latest.object_size(), Some(5));
    assert_ne!(parts_of_latest.e_tag(), Some(multipart_etag));

    let plain_behind_multipart =
        plain_behind_multipart.expect("attributes of the single-part version");
    assert!(plain_behind_multipart.object_parts().is_none());
    assert_eq!(plain_behind_multipart.object_size(), Some(5));
    assert_eq!(plain_behind_multipart.version_id(), Some(plain_id.as_str()));
    let multipart_latest = multipart_latest.expect("attributes of the multipart latest");
    assert_eq!(
        multipart_latest
            .object_parts()
            .and_then(|parts| parts.total_parts_count()),
        Some(3)
    );
}

// source: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
// source: observed on AWS 2026-11-30 run 2 (405 MethodNotAllowed without Last-Modified on ?versionId=<marker>)
// unverified: x-amz-delete-marker on that 405
#[tokio::test]
async fn attributes_on_delete_marker() {
    let t = case("attributes_on_delete_marker").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let marker = t
        .raw()
        .request(Method::DELETE, &format!("/{bucket}/k"))
        .send()
        .await
        .header("x-amz-version-id")
        .unwrap_or_default()
        .to_owned();
    let latest = version_attributes(&t, &bucket, "k", None, "ETag").await;
    let by_id = version_attributes(&t, &bucket, "k", Some(&marker), "ETag").await;
    t.destroy_bucket(&bucket).await;

    assert!(!marker.is_empty());
    assert_eq!(latest.status, StatusCode::NOT_FOUND);
    assert_eq!(latest.error_code().as_deref(), Some("NoSuchKey"));
    assert_eq!(latest.header("x-amz-delete-marker"), Some("true"));
    assert_eq!(by_id.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(by_id.error_code().as_deref(), Some("MethodNotAllowed"));
    assert_eq!(by_id.header("last-modified"), None);
    assert_eq!(by_id.header("x-amz-delete-marker"), Some("true"));
}

// unverified: a malformed or empty versionId is 400 InvalidArgument; another key's version id is 404 NoSuchVersion
#[tokio::test]
async fn attributes_version_id_errors() {
    let t = case("attributes_version_id_errors").await;
    let bucket = versioned_bucket(&t).await;
    put(&t, &bucket, "k", b"x").await;
    let other_id = put_version(&t, &bucket, "other", b"y").await;
    let malformed = version_attributes(&t, &bucket, "k", Some("abc"), "ETag").await;
    let unknown = version_attributes(&t, &bucket, "k", Some(&other_id), "ETag").await;
    let empty = version_attributes(&t, &bucket, "k", Some(""), "ETag").await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
    assert_eq!(malformed.error_code().as_deref(), Some("InvalidArgument"));
    assert_eq!(empty.status, StatusCode::BAD_REQUEST);
    assert_eq!(empty.error_code().as_deref(), Some("InvalidArgument"));
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(unknown.error_code().as_deref(), Some("NoSuchVersion"));
}
