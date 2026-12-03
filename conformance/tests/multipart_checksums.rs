use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadOutput;
use aws_sdk_s3::operation::complete_multipart_upload::builders::CompleteMultipartUploadFluentBuilder;
use aws_sdk_s3::operation::create_multipart_upload::CreateMultipartUploadOutput;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::operation::head_object::HeadObjectOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, ChecksumType, CompletedMultipartUpload, CompletedPart, Part,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use conformance::{MIB, RawResponse, Target, case, filled};
use http::{Method, StatusCode};

fn smithy(algo: &ChecksumAlgorithm) -> aws_smithy_checksums::ChecksumAlgorithm {
    match algo {
        ChecksumAlgorithm::Crc32 => aws_smithy_checksums::ChecksumAlgorithm::Crc32,
        ChecksumAlgorithm::Crc32C => aws_smithy_checksums::ChecksumAlgorithm::Crc32c,
        ChecksumAlgorithm::Crc64Nvme => aws_smithy_checksums::ChecksumAlgorithm::Crc64Nvme,
        ChecksumAlgorithm::Sha1 => aws_smithy_checksums::ChecksumAlgorithm::Sha1,
        ChecksumAlgorithm::Sha256 => aws_smithy_checksums::ChecksumAlgorithm::Sha256,
        other => panic!("no digest for {other:?}"),
    }
}

fn digest_of(algo: &ChecksumAlgorithm, bytes: &[u8]) -> String {
    let mut hasher = smithy(algo).into_impl();
    hasher.update(bytes);
    hasher.header_value().to_str().unwrap().to_owned()
}

/// `base64(H(concat(binary part checksums)))-N`, computed with the SDK's digests.
fn composite_of(algo: &ChecksumAlgorithm, parts: &[&str]) -> String {
    let mut concat = Vec::new();
    for part in parts {
        concat.extend(BASE64.decode(part).unwrap());
    }
    format!("{}-{}", digest_of(algo, &concat), parts.len())
}

fn failure<T, E: ProvideErrorMetadata>(
    result: &Result<T, SdkError<E>>,
) -> (Option<u16>, Option<String>) {
    match result {
        Ok(_) => (Some(200), None),
        Err(e) => (
            e.raw_response().map(|r| r.status().as_u16()),
            e.code().map(str::to_owned),
        ),
    }
}

fn bad(code: &str) -> (Option<u16>, Option<String>) {
    (Some(400), Some(code.to_owned()))
}

macro_rules! checksum_of {
    ($out:expr, $algo:expr) => {
        match $algo {
            ChecksumAlgorithm::Crc32 => $out.checksum_crc32(),
            ChecksumAlgorithm::Crc32C => $out.checksum_crc32_c(),
            ChecksumAlgorithm::Crc64Nvme => $out.checksum_crc64_nvme(),
            ChecksumAlgorithm::Sha1 => $out.checksum_sha1(),
            ChecksumAlgorithm::Sha256 => $out.checksum_sha256(),
            other => panic!("no checksum field for {other:?}"),
        }
        .map(str::to_owned)
    };
}

async fn create(
    t: &Target,
    bucket: &str,
    algo: Option<ChecksumAlgorithm>,
    kind: Option<ChecksumType>,
) -> Result<CreateMultipartUploadOutput, String> {
    t.client
        .create_multipart_upload()
        .bucket(bucket)
        .key("k")
        .set_checksum_algorithm(algo)
        .set_checksum_type(kind)
        .send()
        .await
        .map_err(|e| format!("{:?}", failure(&Err::<(), _>(e))))
}

async fn create_id(
    t: &Target,
    bucket: &str,
    algo: Option<ChecksumAlgorithm>,
    kind: Option<ChecksumType>,
) -> String {
    create(t, bucket, algo, kind)
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_owned()
}

/// Uploads a part, with `algo`'s checksum when given; (ETag, checksum the response returned).
async fn upload_part(
    t: &Target,
    bucket: &str,
    id: &str,
    n: i32,
    body: Vec<u8>,
    algo: Option<ChecksumAlgorithm>,
) -> (String, Option<String>) {
    let out = t
        .client
        .upload_part()
        .bucket(bucket)
        .key("k")
        .upload_id(id)
        .part_number(n)
        .set_checksum_algorithm(algo.clone())
        .body(ByteStream::from(body))
        .send()
        .await
        .unwrap_or_else(|e| panic!("uploading part {n}: {e:?}"));
    let checksum = algo.and_then(|a| checksum_of!(out, &a));
    (out.e_tag().unwrap().to_owned(), checksum)
}

fn completed(n: i32, etag: &str, checksum: Option<(&ChecksumAlgorithm, &str)>) -> CompletedPart {
    let builder = CompletedPart::builder().part_number(n).e_tag(etag);
    match checksum {
        None => builder,
        Some((ChecksumAlgorithm::Crc32, v)) => builder.checksum_crc32(v),
        Some((ChecksumAlgorithm::Crc32C, v)) => builder.checksum_crc32_c(v),
        Some((ChecksumAlgorithm::Crc64Nvme, v)) => builder.checksum_crc64_nvme(v),
        Some((ChecksumAlgorithm::Sha1, v)) => builder.checksum_sha1(v),
        Some((ChecksumAlgorithm::Sha256, v)) => builder.checksum_sha256(v),
        Some((other, _)) => panic!("no part checksum field for {other:?}"),
    }
    .build()
}

fn complete(
    t: &Target,
    bucket: &str,
    id: &str,
    parts: Vec<CompletedPart>,
) -> CompleteMultipartUploadFluentBuilder {
    t.client
        .complete_multipart_upload()
        .bucket(bucket)
        .key("k")
        .upload_id(id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build(),
        )
}

async fn head_checksummed(t: &Target, bucket: &str) -> HeadObjectOutput {
    t.client
        .head_object()
        .bucket(bucket)
        .key("k")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .unwrap()
}

async fn get_checksummed(t: &Target, bucket: &str) -> (GetObjectOutput, Vec<u8>) {
    let mut out = t
        .client
        .get_object()
        .bucket(bucket)
        .key("k")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .unwrap();
    let body = std::mem::take(&mut out.body)
        .collect()
        .await
        .unwrap()
        .to_vec();
    (out, body)
}

fn part_checksums(parts: &[Part], algo: &ChecksumAlgorithm) -> Vec<Option<String>> {
    parts.iter().map(|p| checksum_of!(p, algo)).collect()
}

// source: observed on AWS 2026-11-30 run 2 (200 without x-amz-checksum-crc32 / x-amz-checksum-sha256 on the retried Complete)
// unverified: the retried Complete has no x-amz-checksum-type either; the rows after it
async fn composite_round_trip(name: &str, algo: ChecksumAlgorithm) {
    let t = case(name).await;
    let bucket = t.fresh_bucket().await;
    let created = create(&t, &bucket, Some(algo.clone()), None).await.unwrap();
    let id = created.upload_id().unwrap().to_owned();
    let bodies = [filled(5 * MIB, b'a'), vec![b'b']];
    let mut uploaded = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        uploaded.push(
            upload_part(
                &t,
                &bucket,
                &id,
                i as i32 + 1,
                body.clone(),
                Some(algo.clone()),
            )
            .await,
        );
    }
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    let parts: Vec<CompletedPart> = uploaded
        .iter()
        .enumerate()
        .map(|(i, (etag, c))| completed(i as i32 + 1, etag, Some((&algo, c.as_deref().unwrap()))))
        .collect();
    let done = complete(&t, &bucket, &id, parts.clone())
        .send()
        .await
        .unwrap();
    let retried = complete(&t, &bucket, &id, parts).send().await.unwrap();
    let head = head_checksummed(&t, &bucket).await;
    let (get, body) = get_checksummed(&t, &bucket).await;
    let list = t
        .client
        .list_objects_v2()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    let part_values: Vec<String> = bodies.iter().map(|b| digest_of(&algo, b)).collect();
    assert_eq!(created.checksum_algorithm(), Some(&algo));
    assert_eq!(created.checksum_type(), Some(&ChecksumType::Composite));
    for ((_, returned), expected) in uploaded.iter().zip(&part_values) {
        assert_eq!(returned.as_deref(), Some(expected.as_str()));
    }
    assert_eq!(listed.checksum_algorithm(), Some(&algo));
    assert_eq!(listed.checksum_type(), Some(&ChecksumType::Composite));
    assert_eq!(
        part_checksums(listed.parts(), &algo),
        part_values.iter().cloned().map(Some).collect::<Vec<_>>()
    );
    let refs: Vec<&str> = part_values.iter().map(String::as_str).collect();
    let expected = composite_of(&algo, &refs);
    assert!(expected.ends_with("-2"), "{expected}");
    assert_eq!(checksum_of!(done, &algo), Some(expected.clone()));
    assert_eq!(done.checksum_type(), Some(&ChecksumType::Composite));
    assert_eq!(checksum_of!(retried, &algo), None);
    assert_eq!(retried.checksum_type(), None);
    assert_eq!(retried.e_tag(), done.e_tag());
    assert_eq!(checksum_of!(head, &algo), Some(expected.clone()));
    assert_eq!(head.checksum_type(), Some(&ChecksumType::Composite));
    assert_eq!(checksum_of!(get, &algo), Some(expected));
    assert_eq!(get.checksum_type(), Some(&ChecksumType::Composite));
    assert!(body == bodies.concat(), "GET body differs from the parts");
    let objects = list.contents();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].checksum_algorithm(), [algo]);
    assert_eq!(objects[0].checksum_type(), Some(&ChecksumType::Composite));
}

#[tokio::test]
async fn composite_crc32() {
    composite_round_trip("composite_crc32", ChecksumAlgorithm::Crc32).await;
}

#[tokio::test]
async fn composite_sha256() {
    composite_round_trip("composite_sha256", ChecksumAlgorithm::Sha256).await;
}

#[tokio::test]
async fn full_object_crc32c() {
    let t = case("full_object_crc32c").await;
    let bucket = t.fresh_bucket().await;
    let algo = ChecksumAlgorithm::Crc32C;
    let created = create(
        &t,
        &bucket,
        Some(algo.clone()),
        Some(ChecksumType::FullObject),
    )
    .await
    .unwrap();
    let id = created.upload_id().unwrap().to_owned();
    let bodies = [filled(5 * MIB, b'c'), b"tail".to_vec()];
    let mut parts = Vec::new();
    for (i, body) in bodies.iter().enumerate() {
        let n = i as i32 + 1;
        let (etag, value) =
            upload_part(&t, &bucket, &id, n, body.clone(), Some(algo.clone())).await;
        parts.push(completed(
            n,
            &etag,
            Some((&algo, value.as_deref().unwrap())),
        ));
    }
    let done = complete(&t, &bucket, &id, parts).send().await.unwrap();
    let head = head_checksummed(&t, &bucket).await;
    let (get, body) = get_checksummed(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let whole = digest_of(&algo, &bodies.concat());
    assert_eq!(created.checksum_algorithm(), Some(&algo));
    assert_eq!(created.checksum_type(), Some(&ChecksumType::FullObject));
    assert_eq!(done.checksum_crc32_c(), Some(whole.as_str()));
    assert_eq!(done.checksum_type(), Some(&ChecksumType::FullObject));
    assert_eq!(head.checksum_crc32_c(), Some(whole.as_str()));
    assert_eq!(head.checksum_type(), Some(&ChecksumType::FullObject));
    assert_eq!(get.checksum_crc32_c(), Some(whole.as_str()));
    assert_eq!(get.checksum_type(), Some(&ChecksumType::FullObject));
    assert!(body == bodies.concat(), "GET body differs from the parts");
}

#[tokio::test]
async fn crc64nvme_defaults_to_full_object() {
    let t = case("crc64nvme_defaults_to_full_object").await;
    let bucket = t.fresh_bucket().await;
    let algo = ChecksumAlgorithm::Crc64Nvme;
    let created = create(&t, &bucket, Some(algo.clone()), None).await.unwrap();
    let id = created.upload_id().unwrap().to_owned();
    let body = b"only part".to_vec();
    let (etag, value) = upload_part(&t, &bucket, &id, 1, body.clone(), Some(algo.clone())).await;
    let done = complete(&t, &bucket, &id, vec![completed(1, &etag, None)])
        .send()
        .await
        .unwrap();
    let head = head_checksummed(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let expected = digest_of(&algo, &body);
    assert_eq!(created.checksum_algorithm(), Some(&algo));
    assert_eq!(created.checksum_type(), Some(&ChecksumType::FullObject));
    assert_eq!(value.as_deref(), Some(expected.as_str()));
    assert_eq!(done.checksum_crc64_nvme(), Some(expected.as_str()));
    assert_eq!(done.checksum_type(), Some(&ChecksumType::FullObject));
    assert_eq!(head.checksum_crc64_nvme(), Some(expected.as_str()));
    assert_eq!(head.checksum_type(), Some(&ChecksumType::FullObject));
}

#[tokio::test]
async fn invalid_algorithm_and_type_combinations() {
    let t = case("invalid_algorithm_and_type_combinations").await;
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for (algo, kind) in [
        (Some(ChecksumAlgorithm::Sha256), ChecksumType::FullObject),
        (Some(ChecksumAlgorithm::Sha1), ChecksumType::FullObject),
        (Some(ChecksumAlgorithm::Crc64Nvme), ChecksumType::Composite),
        (None, ChecksumType::FullObject),
    ] {
        let r = t
            .client
            .create_multipart_upload()
            .bucket(&bucket)
            .key("k")
            .set_checksum_algorithm(algo.clone())
            .checksum_type(kind.clone())
            .send()
            .await;
        results.push((format!("{algo:?} {kind:?}"), failure(&r)));
    }
    let uploads = t
        .client
        .list_multipart_uploads()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    for (what, result) in results {
        assert_eq!(result, bad("InvalidRequest"), "{what}");
    }
    assert!(uploads.uploads().is_empty());
}

// source: observed on AWS 2026-11-30 run 2 (400: a part without a checksum in a SHA256 COMPOSITE upload)
// unverified: the InvalidRequest code of that 400; no part is stored; CRC32/CRC32C COMPOSITE and
// SHA1 uploads (Mucket accepts such a part there and computes its checksum)
#[tokio::test]
async fn part_checksum_algorithm_mismatch() {
    let t = case("part_checksum_algorithm_mismatch").await;
    let bucket = t.fresh_bucket().await;
    let id = create_id(&t, &bucket, Some(ChecksumAlgorithm::Sha256), None).await;
    let path = format!("/{bucket}/k?partNumber=1&uploadId={id}");
    let mismatch = t
        .raw()
        .request(Method::PUT, &path)
        .header(
            "x-amz-checksum-crc32",
            &digest_of(&ChecksumAlgorithm::Crc32, b"x"),
        )
        .body("x")
        .send()
        .await;
    let unclaimed = t.raw().request(Method::PUT, &path).body("x").send().await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    assert_eq!(mismatch.status, StatusCode::BAD_REQUEST);
    assert_eq!(mismatch.error_code().as_deref(), Some("InvalidRequest"));
    assert_eq!(unclaimed.status, StatusCode::BAD_REQUEST);
    assert_eq!(unclaimed.error_code().as_deref(), Some("InvalidRequest"));
    assert!(listed.parts().is_empty());
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidRequest: Complete with x-amz-checksum-type FULL_OBJECT for a COMPOSITE upload)
// source: observed on AWS 2026-11-30 run 3 (400 InvalidRequest: Complete with x-amz-checksum-sha256: bad on a SHA256 COMPOSITE upload; the wrong full-object header before it was 400 BadDigest)
// unverified: the rows after it (a well-formed wrong composite header is BadDigest); a COMPOSITE claim on an upload without an algorithm (Mucket keeps BadDigest); a malformed object claim answers 400 InvalidRequest before the upload lookup, so with an unknown upload id it is 400, not 404
#[tokio::test]
async fn complete_checks_checksums() {
    let t = case("complete_checks_checksums").await;
    let bucket = t.fresh_bucket().await;
    let crc32 = ChecksumAlgorithm::Crc32;
    let crc32c = ChecksumAlgorithm::Crc32C;
    let sha256 = ChecksumAlgorithm::Sha256;

    let composite = create_id(&t, &bucket, Some(crc32.clone()), None).await;
    let (etag, value) = upload_part(
        &t,
        &bucket,
        &composite,
        1,
        b"x".to_vec(),
        Some(crc32.clone()),
    )
    .await;
    let value = value.unwrap();
    let wrong_type = complete(
        &t,
        &bucket,
        &composite,
        vec![completed(1, &etag, Some((&crc32, &value)))],
    )
    .checksum_type(ChecksumType::FullObject)
    .send()
    .await;

    let full = create_id(
        &t,
        &bucket,
        Some(crc32c.clone()),
        Some(ChecksumType::FullObject),
    )
    .await;
    let (full_etag, _) =
        upload_part(&t, &bucket, &full, 1, b"y".to_vec(), Some(crc32c.clone())).await;
    let wrong_full = complete(&t, &bucket, &full, vec![completed(1, &full_etag, None)])
        .checksum_crc32_c(digest_of(&crc32c, b"not y"))
        .send()
        .await;

    let sha = create_id(&t, &bucket, Some(sha256.clone()), None).await;
    let (sha_etag, sha_value) =
        upload_part(&t, &bucket, &sha, 1, b"z".to_vec(), Some(sha256.clone())).await;
    let sha_value = sha_value.unwrap();
    let sha_parts = || vec![completed(1, &sha_etag, Some((&sha256, sha_value.as_str())))];
    let malformed_composite = complete(&t, &bucket, &sha, sha_parts())
        .checksum_sha256("bad")
        .send()
        .await;
    let wrong_composite = complete(&t, &bucket, &sha, sha_parts())
        .checksum_sha256(format!("{}-1", digest_of(&sha256, b"not z")))
        .send()
        .await;
    let expected = composite_of(&sha256, &[&sha_value]);
    let right_composite = complete(&t, &bucket, &sha, sha_parts())
        .checksum_sha256(&expected)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(failure(&wrong_type), bad("InvalidRequest"), "checksum type");
    assert_eq!(failure(&wrong_full), bad("BadDigest"), "full-object header");
    assert_eq!(
        failure(&malformed_composite),
        bad("InvalidRequest"),
        "composite header"
    );
    assert_eq!(
        failure(&wrong_composite),
        bad("BadDigest"),
        "wrong composite header"
    );
    let right = right_composite.unwrap();
    assert!(expected.ends_with("-1"), "{expected}");
    assert_eq!(right.checksum_sha256(), Some(expected.as_str()));
    assert_eq!(right.checksum_type(), Some(&ChecksumType::Composite));
}

// source: observed on AWS 2026-11-30 run 2 (400 InvalidPart for a wrong part checksum; 400 InvalidRequest for a missing one in a COMPOSITE upload; 400 InvalidPart for a part checksum in an upload created without an algorithm)
#[tokio::test]
async fn complete_part_checksum_claims() {
    let t = case("complete_part_checksum_claims").await;
    let bucket = t.fresh_bucket().await;
    let crc32 = ChecksumAlgorithm::Crc32;
    let composite = create_id(&t, &bucket, Some(crc32.clone()), None).await;
    let (etag, _) = upload_part(
        &t,
        &bucket,
        &composite,
        1,
        b"x".to_vec(),
        Some(crc32.clone()),
    )
    .await;
    let wrong_part = complete(
        &t,
        &bucket,
        &composite,
        vec![completed(1, &etag, Some((&crc32, "AAAAAA==")))],
    )
    .send()
    .await;
    let missing_part = complete(&t, &bucket, &composite, vec![completed(1, &etag, None)])
        .send()
        .await;

    let plain = create_id(&t, &bucket, None, None).await;
    let (plain_etag, _) = upload_part(&t, &bucket, &plain, 1, b"w".to_vec(), None).await;
    let plain_with_part_checksum = complete(
        &t,
        &bucket,
        &plain,
        vec![completed(
            1,
            &plain_etag,
            Some((&crc32, &digest_of(&crc32, b"w"))),
        )],
    )
    .send()
    .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        failure(&wrong_part),
        bad("InvalidPart"),
        "wrong part checksum"
    );
    assert_eq!(
        failure(&missing_part),
        bad("InvalidRequest"),
        "composite part without checksum"
    );
    assert_eq!(
        failure(&plain_with_part_checksum),
        bad("InvalidPart"),
        "part checksum without upload algorithm"
    );
}

// source: complete_part_checksum_claims (the CRC32 COMPOSITE variant: 400 InvalidRequest for a <Part> without its checksum), verified on AWS runs 3 to 8
// source: s3-tests test_get_multipart_checksum_object_attributes (SHA256 COMPOSITE, Complete without part checksums; tagged rgw-specific because of the verified CRC32 case)
// unverified: Complete of a SHA256 COMPOSITE upload whose <Part> lacks ChecksumSHA256 is 400 InvalidRequest, as for CRC32; Mucket only: the message "The upload was created using a sha256 checksum. The complete request must include the checksum for each part. It was missing for part 1 in the request."
#[tokio::test]
async fn complete_sha256_part_without_checksum_is_invalid() {
    let t = case("complete_sha256_part_without_checksum_is_invalid").await;
    let bucket = t.fresh_bucket().await;
    let sha256 = ChecksumAlgorithm::Sha256;
    let id = create_id(&t, &bucket, Some(sha256.clone()), None).await;
    let (etag, _) = upload_part(&t, &bucket, &id, 1, b"x".to_vec(), Some(sha256)).await;
    let missing = complete(&t, &bucket, &id, vec![completed(1, &etag, None)])
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(failure(&missing), bad("InvalidRequest"));
    if !t.is_aws {
        assert_eq!(
            missing.unwrap_err().message(),
            Some(
                "The upload was created using a sha256 checksum. The complete request must \
                 include the checksum for each part. It was missing for part 1 in the request."
            )
        );
    }
}

// source: observed on AWS 2026-11-30 run 2 (200 for a retried Complete with a wrong part checksum)
// unverified: 200 for a missing part checksum and for an object checksum in another algorithm;
// no checksum in the answer to the identical retry
#[tokio::test]
async fn complete_retry_skips_checksum_claims() {
    let t = case("complete_retry_skips_checksum_claims").await;
    let bucket = t.fresh_bucket().await;
    let crc32 = ChecksumAlgorithm::Crc32;
    let id = create_id(&t, &bucket, Some(crc32.clone()), None).await;
    let (etag, value) = upload_part(&t, &bucket, &id, 1, b"x".to_vec(), Some(crc32.clone())).await;
    let value = value.unwrap();
    let right = || vec![completed(1, &etag, Some((&crc32, value.as_str())))];
    let first = complete(&t, &bucket, &id, right()).send().await.unwrap();
    let wrong_part = complete(
        &t,
        &bucket,
        &id,
        vec![completed(1, &etag, Some((&crc32, "AAAAAA==")))],
    )
    .send()
    .await;
    let missing_part = complete(&t, &bucket, &id, vec![completed(1, &etag, None)])
        .send()
        .await;
    let foreign_header = complete(&t, &bucket, &id, right())
        .checksum_sha256(digest_of(&ChecksumAlgorithm::Sha256, b"x"))
        .send()
        .await;
    let same = complete(&t, &bucket, &id, right()).send().await;
    t.destroy_bucket(&bucket).await;

    for (what, retry) in [
        ("wrong part checksum", &wrong_part),
        ("composite part without checksum", &missing_part),
        ("object checksum in another algorithm", &foreign_header),
    ] {
        assert_eq!(failure(retry), (Some(200), None), "{what}");
    }
    let same = same.unwrap();
    let expected = composite_of(&crc32, &[&value]);
    assert_eq!(first.checksum_crc32(), Some(expected.as_str()));
    assert_eq!(same.checksum_crc32(), None);
    assert_eq!(same.checksum_type(), None);
    assert_eq!(same.e_tag(), first.e_tag());
}

#[tokio::test]
async fn upload_part_wrong_checksum_is_bad_digest() {
    let t = case("upload_part_wrong_checksum_is_bad_digest").await;
    let bucket = t.fresh_bucket().await;
    let id = create_id(&t, &bucket, Some(ChecksumAlgorithm::Crc32), None).await;
    let wrong = t
        .raw()
        .request(
            Method::PUT,
            &format!("/{bucket}/k?partNumber=1&uploadId={id}"),
        )
        .header(
            "x-amz-checksum-crc32",
            &digest_of(&ChecksumAlgorithm::Crc32, b"not x"),
        )
        .body("x")
        .send()
        .await;
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    assert_eq!(wrong.status, StatusCode::BAD_REQUEST);
    assert_eq!(wrong.error_code().as_deref(), Some("BadDigest"));
    assert!(listed.parts().is_empty());
}

#[tokio::test]
async fn complete_header_checksum_without_algorithm_is_ignored() {
    let t = case("complete_header_checksum_without_algorithm_is_ignored").await;
    let bucket = t.fresh_bucket().await;
    let id = create_id(&t, &bucket, None, None).await;
    let body = b"no algorithm".to_vec();
    let (etag, _) = upload_part(&t, &bucket, &id, 1, body.clone(), None).await;
    let done = complete(&t, &bucket, &id, vec![completed(1, &etag, None)])
        .checksum_sha256(BASE64.encode([0u8; 32]))
        .send()
        .await;
    let head = head_checksummed(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    let done = done.unwrap();
    let crc64 = digest_of(&ChecksumAlgorithm::Crc64Nvme, &body);
    assert_eq!(done.checksum_crc64_nvme(), Some(crc64.as_str()));
    assert_eq!(done.checksum_sha256(), None);
    assert_eq!(head.checksum_crc64_nvme(), Some(crc64.as_str()));
    assert_eq!(head.checksum_type(), Some(&ChecksumType::FullObject));
    assert_eq!(head.checksum_sha256(), None);
}

/// Completes a composite CRC32 upload of parts 1 and 3: (result, part checksums, both bodies).
async fn complete_nonconsecutive(
    t: &Target,
    bucket: &str,
) -> (
    Result<CompleteMultipartUploadOutput, (Option<u16>, Option<String>)>,
    [String; 2],
    Vec<u8>,
) {
    let crc32 = ChecksumAlgorithm::Crc32;
    let id = create_id(t, bucket, Some(crc32.clone()), None).await;
    let (p1, p3) = (filled(5 * MIB, b'1'), b"three".to_vec());
    let (e1, c1) = upload_part(t, bucket, &id, 1, p1.clone(), Some(crc32.clone())).await;
    let (e3, c3) = upload_part(t, bucket, &id, 3, p3.clone(), Some(crc32.clone())).await;
    let (c1, c3) = (c1.unwrap(), c3.unwrap());
    let result = complete(
        t,
        bucket,
        &id,
        vec![
            completed(1, &e1, Some((&crc32, &c1))),
            completed(3, &e3, Some((&crc32, &c3))),
        ],
    )
    .send()
    .await
    .map_err(|e| failure(&Err::<(), _>(e)));
    if result.is_err() {
        t.client
            .abort_multipart_upload()
            .bucket(bucket)
            .key("k")
            .upload_id(&id)
            .send()
            .await
            .unwrap();
    }
    (result, [c1, c3], [p1, p3].concat())
}

#[tokio::test]
async fn composite_nonconsecutive_parts_is_500() {
    let t = case("composite_nonconsecutive_parts_is_500").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let (result, _, _) = complete_nonconsecutive(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    assert_eq!(result.err().and_then(|(status, _)| status), Some(500));
}

#[tokio::test]
async fn composite_nonconsecutive_parts_current_behavior() {
    let t = case("composite_nonconsecutive_parts_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let (result, [c1, c3], body) = complete_nonconsecutive(&t, &bucket).await;
    let read = match &result {
        Ok(_) => Some(get_checksummed(&t, &bucket).await.1),
        Err(_) => None,
    };
    t.destroy_bucket(&bucket).await;

    let done = result.unwrap();
    let expected = composite_of(&ChecksumAlgorithm::Crc32, &[&c1, &c3]);
    assert!(expected.ends_with("-2"), "{expected}");
    assert_eq!(done.checksum_crc32(), Some(expected.as_str()));
    assert_eq!(done.checksum_type(), Some(&ChecksumType::Composite));
    assert!(read == Some(body), "GET body differs from parts 1 and 3");
}

#[tokio::test]
async fn multipart_extra_checksum_algorithms_are_501() {
    let t = case("multipart_extra_checksum_algorithms_are_501").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let mut results = Vec::new();
    for algo in ["MD5", "SHA512", "XXHASH64", "XXHASH3", "XXHASH128"] {
        let r = t
            .raw()
            .request(Method::POST, &format!("/{bucket}/k?uploads"))
            .header("x-amz-checksum-algorithm", algo)
            .send()
            .await;
        results.push((format!("create {algo}"), r));
    }
    let id = create_id(&t, &bucket, None, None).await;
    let (etag, _) = upload_part(&t, &bucket, &id, 1, b"x".to_vec(), None).await;
    let path = format!("/{bucket}/k?uploadId={id}");
    let part = |extra: &str| {
        format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag>\
             {extra}</Part></CompleteMultipartUpload>"
        )
    };
    let in_part = t
        .raw()
        .request(Method::POST, &path)
        .body(part("<ChecksumMD5>AAAAAAAAAAAAAAAAAAAAAA==</ChecksumMD5>"))
        .send()
        .await;
    results.push(("complete part ChecksumMD5".to_owned(), in_part));
    let listed = t
        .client
        .list_parts()
        .bucket(&bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await;
    t.destroy_bucket(&bucket).await;

    for (what, r) in &results {
        assert_eq!(r.status, StatusCode::NOT_IMPLEMENTED, "{what}");
        assert_eq!(r.error_code().as_deref(), Some("NotImplemented"), "{what}");
    }
    assert_eq!(listed.unwrap().parts().len(), 1);
}

/// Completes an upload created without an algorithm once per extra-algorithm checksum header;
/// the responses, by header name.
async fn complete_with_extra_headers(t: &Target, bucket: &str) -> Vec<(String, RawResponse)> {
    let id = create_id(t, bucket, None, None).await;
    let (etag, _) = upload_part(t, bucket, &id, 1, b"x".to_vec(), None).await;
    let xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part>\
         </CompleteMultipartUpload>"
    );
    let mut results = Vec::new();
    for (name, len) in [
        ("x-amz-checksum-md5", 16),
        ("x-amz-checksum-sha512", 64),
        ("x-amz-checksum-xxhash64", 8),
        ("x-amz-checksum-xxhash3", 8),
        ("x-amz-checksum-xxhash128", 16),
    ] {
        let r = t
            .raw()
            .request(Method::POST, &format!("/{bucket}/k?uploadId={id}"))
            .header(name, &BASE64.encode(vec![0u8; len]))
            .body(xml.clone())
            .send()
            .await;
        results.push((name.to_owned(), r));
    }
    let _ = t
        .client
        .abort_multipart_upload()
        .bucket(bucket)
        .key("k")
        .upload_id(&id)
        .send()
        .await;
    results
}

#[tokio::test]
async fn complete_extra_checksum_headers_without_algorithm_are_invalid() {
    let t = case("complete_extra_checksum_headers_without_algorithm_are_invalid").await;
    if !t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let results = complete_with_extra_headers(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (what, r) in &results {
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{what}");
        assert_eq!(r.error_code().as_deref(), Some("InvalidRequest"), "{what}");
    }
}

#[tokio::test]
async fn complete_extra_checksum_headers_without_algorithm_current_behavior() {
    let t = case("complete_extra_checksum_headers_without_algorithm_current_behavior").await;
    if t.is_aws {
        return;
    }
    let bucket = t.fresh_bucket().await;
    let results = complete_with_extra_headers(&t, &bucket).await;
    t.destroy_bucket(&bucket).await;

    for (what, r) in &results {
        assert_eq!(r.status, StatusCode::NOT_IMPLEMENTED, "{what}");
        assert_eq!(r.error_code().as_deref(), Some("NotImplemented"), "{what}");
    }
}

// unverified: AWS returns the part's own checksum for a composite upload and none for a
// full-object one; sources are silent.
#[tokio::test]
async fn part_number_checksum_mode() {
    let t = case("part_number_checksum_mode").await;
    let bucket = t.fresh_bucket().await;
    let algo = ChecksumAlgorithm::Crc32;
    let bodies = [filled(5 * MIB, b'a'), b"tail".to_vec()];
    let mut part_values = Vec::new();
    let mut outputs = Vec::new();
    for (name, kind) in [
        ("composite", ChecksumType::Composite),
        ("full", ChecksumType::FullObject),
    ] {
        let key = format!("{name}-k");
        let id = t
            .client
            .create_multipart_upload()
            .bucket(&bucket)
            .key(&key)
            .checksum_algorithm(algo.clone())
            .checksum_type(kind)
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
                .bucket(&bucket)
                .key(&key)
                .upload_id(&id)
                .part_number(n)
                .checksum_algorithm(algo.clone())
                .body(ByteStream::from(body.clone()))
                .send()
                .await
                .unwrap();
            let value = out.checksum_crc32().unwrap().to_owned();
            parts.push(completed(n, out.e_tag().unwrap(), Some((&algo, &value))));
            part_values.push(value);
        }
        t.client
            .complete_multipart_upload()
            .bucket(&bucket)
            .key(&key)
            .upload_id(&id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .set_parts(Some(parts))
                    .build(),
            )
            .send()
            .await
            .unwrap();
        let get = |n: i32| {
            t.client
                .get_object()
                .bucket(&bucket)
                .key(&key)
                .part_number(n)
                .checksum_mode(ChecksumMode::Enabled)
                .send()
        };
        let head = t
            .client
            .head_object()
            .bucket(&bucket)
            .key(&key)
            .part_number(2)
            .checksum_mode(ChecksumMode::Enabled)
            .send()
            .await
            .unwrap();
        outputs.push((get(1).await.unwrap(), head));
    }
    let single_body = b"single blob".to_vec();
    t.client
        .put_object()
        .bucket(&bucket)
        .key("single")
        .checksum_algorithm(algo.clone())
        .body(ByteStream::from(single_body.clone()))
        .send()
        .await
        .unwrap();
    let single = t
        .client
        .get_object()
        .bucket(&bucket)
        .key("single")
        .part_number(1)
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .unwrap();
    t.destroy_bucket(&bucket).await;

    assert_eq!(
        single.checksum_crc32(),
        Some(digest_of(&algo, &single_body).as_str())
    );
    let (composite_get, composite_head) = &outputs[0];
    assert_eq!(
        composite_get.checksum_crc32(),
        Some(part_values[0].as_str())
    );
    assert_eq!(
        composite_head.checksum_crc32(),
        Some(part_values[1].as_str())
    );
    let (full_get, full_head) = &outputs[1];
    assert_eq!(full_get.checksum_crc32(), None);
    assert_eq!(full_head.checksum_crc32(), None);
}
