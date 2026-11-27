use std::collections::BTreeMap;
use std::io::SeekFrom;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::StreamExt as _;
use http::header::{IF_MATCH, IF_NONE_MATCH};
use mucket_store::{ChecksumKind, ObjectMeta, ObjectVersion, StoredChecksum};
use s3s::dto::{
    DeleteObjectInput, DeleteObjectOutput, DeleteObjectTaggingInput, DeleteObjectTaggingOutput,
    DeleteObjectsInput, DeleteObjectsOutput, DeletedObject, ETag, Error as DeleteError,
    GetObjectInput, GetObjectOutput, GetObjectTaggingInput, GetObjectTaggingOutput,
    HeadObjectInput, HeadObjectOutput, PutObjectInput, PutObjectOutput, PutObjectTaggingInput,
    PutObjectTaggingOutput, StreamingBlob, Timestamp,
};
use s3s::stream::aws_chunked_stream::AwsChunkedStreamError;
use s3s::stream::upload_stream::UploadStreamError;
use s3s::{
    BodySizeLimitExceeded, S3Error, S3ErrorCode, S3Request, S3Response, S3Result, StdError,
    TrailingHeaders, s3_error,
};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
use tokio_util::io::ReaderStream;

use crate::MucketS3;
use crate::checksum::{self, Algo, BodyDigest, Hasher, set_output_checksum, verify_body_digest};
use crate::error::to_s3_error;
use crate::object_headers::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, Conditionals, EXPIRES,
    ObjectHeaders, Precondition, ResponseOverrides, header_list, last_modified, not_modified,
    resolve_range, stored_content_encoding, write_condition,
};
use crate::storage_class::stored_storage_class;
use crate::tagging::{TagSource, parse_tagging_header, tag_set, validate_tags};
use crate::unsupported::{
    check_delete_object, check_delete_object_tagging, check_delete_objects, check_get_object,
    check_get_object_tagging, check_head_object, check_put_object, check_put_object_tagging,
};

const MAX_KEY_LEN: usize = 1024;
const MAX_DELETE_KEYS: usize = 1000;
const READ_CHUNK: usize = 64 * 1024;

/// Maps a failure while reading the request body to the S3 error a client should see.
fn body_error(err: StdError) -> S3Error {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err.as_ref());
    while let Some(e) = cur {
        let code = if let Some(e) = e.downcast_ref::<UploadStreamError>() {
            (!matches!(e, UploadStreamError::Underlying(_))).then(|| e.to_s3_error_code())
        } else if let Some(e) = e.downcast_ref::<AwsChunkedStreamError>() {
            (!matches!(e, AwsChunkedStreamError::Underlying(_))).then(|| e.to_s3_error_code())
        } else if e.is::<BodySizeLimitExceeded>() {
            Some(S3ErrorCode::EntityTooLarge)
        } else {
            None
        };
        if let Some(code) = code {
            return S3Error::with_source(code, err);
        }
        cur = e.source();
    }
    tracing::debug!(error = %err, "request body ended early");
    S3Error::with_source(S3ErrorCode::IncompleteBody, err)
}

fn parse_content_md5(value: &str) -> S3Result<[u8; 16]> {
    BASE64
        .decode(value)
        .ok()
        .and_then(|d| <[u8; 16]>::try_from(d).ok())
        .ok_or_else(|| s3_error!(InvalidDigest))
}

fn object_meta(
    input: &mut PutObjectInput,
    storage_class: Option<String>,
    tags: BTreeMap<String, String>,
) -> ObjectMeta {
    let mut headers = BTreeMap::new();
    let mut keep = |name: &str, value: Option<String>| {
        if let Some(value) = value {
            headers.insert(name.to_owned(), value);
        }
    };
    keep(CACHE_CONTROL, input.cache_control.take());
    keep(CONTENT_DISPOSITION, input.content_disposition.take());
    keep(
        CONTENT_ENCODING,
        input
            .content_encoding
            .take()
            .and_then(|e| stored_content_encoding(&e)),
    );
    keep(CONTENT_LANGUAGE, input.content_language.take());
    keep(EXPIRES, input.expires.take());
    ObjectMeta {
        content_type: input.content_type.take(),
        headers,
        user_meta: input
            .metadata
            .take()
            .unwrap_or_default()
            .into_iter()
            .collect(),
        checksum: None,
        storage_class,
        tags,
    }
}

pub(crate) fn header_tags(value: Option<&str>) -> S3Result<BTreeMap<String, String>> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    let parsed = parse_tagging_header(value)?;
    validate_tags(parsed.into_iter().collect(), TagSource::ObjectHeader)
}

pub(crate) async fn put_object(
    s3: &MucketS3,
    req: S3Request<PutObjectInput>,
) -> S3Result<S3Response<PutObjectOutput>> {
    let mut input = req.input;
    check_put_object(&input)?;
    let condition = write_condition(input.if_match.as_ref(), input.if_none_match.as_ref())?;
    let storage_class = stored_storage_class(input.storage_class.as_ref())?;
    let tags = header_tags(input.tagging.as_deref())?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    if input.key.len() > MAX_KEY_LEN {
        return Err(s3_error!(KeyTooLongError));
    }
    let expected_md5 = input
        .content_md5
        .as_deref()
        .map(parse_content_md5)
        .transpose()?;
    let requested = checksum::requested(&input, &req.headers)?;
    let algo = requested
        .as_ref()
        .map_or(Algo::Crc64Nvme, |(algo, _)| *algo);
    let mut hasher = Hasher::new(algo);

    let mut writer = s3.store.begin_blob().await.map_err(to_s3_error)?;
    if let Some(mut body) = input.body.take() {
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(body_error)?;
            hasher.update(&chunk);
            writer.write(&chunk).await.map_err(to_s3_error)?;
        }
    }
    let blob = writer.finish().await.map_err(to_s3_error)?;

    if input
        .content_length
        .is_some_and(|declared| u64::try_from(declared).ok() != Some(blob.size))
    {
        return Err(s3_error!(IncompleteBody));
    }
    let trailers = req
        .trailing_headers
        .as_ref()
        .and_then(TrailingHeaders::take);
    let claimed = checksum::claimed(requested.as_ref(), trailers.as_ref())?;
    if expected_md5.is_some_and(|md5| md5 != blob.md5) {
        return Err(s3_error!(BadDigest));
    }
    let computed = hasher.finish_base64();
    checksum::verify(algo, claimed.as_deref(), &computed)?;

    let mut meta = object_meta(&mut input, storage_class, tags);
    meta.checksum = Some(StoredChecksum {
        algo: algo.s3_name().to_owned(),
        value: computed.clone(),
        kind: ChecksumKind::FullObject,
    });
    let version = s3
        .store
        .put_object_if(&bucket, &input.key, blob, meta, condition)
        .await
        .map_err(to_s3_error)?;
    let mut output = PutObjectOutput {
        e_tag: Some(ETag::Strong(version.etag)),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        ..Default::default()
    };
    set_output_checksum!(output, algo, computed, ChecksumKind::FullObject);
    Ok(S3Response::new(output))
}

fn check_preconditions<T>(
    req: &S3Request<T>,
    if_modified_since: Option<&Timestamp>,
    if_unmodified_since: Option<&Timestamp>,
    version: &ObjectVersion,
) -> S3Result<()> {
    let if_match = header_list(&req.headers, IF_MATCH);
    let if_none_match = header_list(&req.headers, IF_NONE_MATCH);
    let conditionals = Conditionals {
        if_match: if_match.as_deref(),
        if_none_match: if_none_match.as_deref(),
        if_modified_since,
        if_unmodified_since,
    };
    match conditionals.evaluate(&version.etag, &last_modified(version)) {
        Precondition::Proceed => Ok(()),
        Precondition::NotModified => Err(not_modified(version)?),
        Precondition::Failed => Err(s3_error!(PreconditionFailed)),
    }
}

pub(crate) async fn get_object(
    s3: &MucketS3,
    mut req: S3Request<GetObjectInput>,
) -> S3Result<S3Response<GetObjectOutput>> {
    check_get_object(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let (version, mut file) = s3
        .store
        .get_object(&bucket, &req.input.key)
        .await
        .map_err(to_s3_error)?;
    check_preconditions(
        &req,
        req.input.if_modified_since.as_ref(),
        req.input.if_unmodified_since.as_ref(),
        &version,
    )?;
    let range = resolve_range(req.input.range.as_ref(), version.size)?;

    let (start, len) = range
        .as_ref()
        .map_or((0, version.size), |r| (r.start, r.end - r.start));
    if start > 0 {
        file.seek(SeekFrom::Start(start))
            .await
            .map_err(S3Error::internal_error)?;
    }
    let body = StreamingBlob::wrap(ReaderStream::with_capacity(file.take(len), READ_CHUNK));
    let overrides = ResponseOverrides::take_from_get(&mut req.input);
    let headers = ObjectHeaders::new(
        &version,
        range.as_ref(),
        overrides,
        req.input.checksum_mode.as_ref(),
    )?;
    Ok(S3Response::new(headers.into_get_output(body)))
}

pub(crate) async fn head_object(
    s3: &MucketS3,
    mut req: S3Request<HeadObjectInput>,
) -> S3Result<S3Response<HeadObjectOutput>> {
    check_head_object(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let version = s3
        .store
        .head_object(&bucket, &req.input.key)
        .await
        .map_err(to_s3_error)?;
    check_preconditions(
        &req,
        req.input.if_modified_since.as_ref(),
        req.input.if_unmodified_since.as_ref(),
        &version,
    )?;
    let range = resolve_range(req.input.range.as_ref(), version.size)?;
    let overrides = ResponseOverrides::take_from_head(&mut req.input);
    let headers = ObjectHeaders::new(
        &version,
        range.as_ref(),
        overrides,
        req.input.checksum_mode.as_ref(),
    )?;
    Ok(S3Response::new(headers.into_head_output()))
}

pub(crate) async fn delete_object(
    s3: &MucketS3,
    req: S3Request<DeleteObjectInput>,
) -> S3Result<S3Response<DeleteObjectOutput>> {
    check_delete_object(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .delete_object(&bucket, &req.input.key)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteObjectOutput::default()))
}

pub(crate) async fn delete_objects(
    s3: &MucketS3,
    req: S3Request<DeleteObjectsInput>,
) -> S3Result<S3Response<DeleteObjectsOutput>> {
    check_delete_objects(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, req.extensions.get::<BodyDigest>(), true)?;
    let delete = req.input.delete;
    if delete.objects.is_empty() || delete.objects.len() > MAX_DELETE_KEYS {
        return Err(s3_error!(MalformedXML));
    }
    let quiet = delete.quiet.unwrap_or(false);
    let (keys, positions): (Vec<String>, Vec<usize>) = delete
        .objects
        .iter()
        .enumerate()
        .filter(|(_, object)| object.key.len() <= MAX_KEY_LEN)
        .map(|(i, object)| (object.key.clone(), i))
        .unzip();
    let removed = s3
        .store
        .delete_objects(&bucket, keys)
        .await
        .map_err(to_s3_error)?;
    debug_assert_eq!(removed.len(), positions.len());

    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    let mut valid = positions.into_iter().peekable();
    for (i, object) in delete.objects.into_iter().enumerate() {
        if valid.next_if_eq(&i).is_some() {
            if !quiet {
                deleted.push(DeletedObject {
                    key: Some(object.key),
                    ..Default::default()
                });
            }
        } else {
            errors.push(DeleteError {
                code: Some(S3ErrorCode::KeyTooLongError.as_str().to_owned()),
                key: Some(object.key),
                message: Some("Your key is too long".to_owned()),
                version_id: None,
            });
        }
    }
    Ok(S3Response::new(DeleteObjectsOutput {
        deleted: (!deleted.is_empty()).then_some(deleted),
        errors: (!errors.is_empty()).then_some(errors),
        request_charged: None,
    }))
}

pub(crate) async fn get_object_tagging(
    s3: &MucketS3,
    req: S3Request<GetObjectTaggingInput>,
) -> S3Result<S3Response<GetObjectTaggingOutput>> {
    check_get_object_tagging(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let version = s3
        .store
        .head_object(&bucket, &req.input.key)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(GetObjectTaggingOutput {
        tag_set: tag_set(&version.meta.tags),
        version_id: None,
    }))
}

pub(crate) async fn put_object_tagging(
    s3: &MucketS3,
    req: S3Request<PutObjectTaggingInput>,
) -> S3Result<S3Response<PutObjectTaggingOutput>> {
    check_put_object_tagging(&req.input)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, req.extensions.get::<BodyDigest>(), false)?;
    let tags = validate_tags(
        crate::tagging::pairs(req.input.tagging.tag_set)?,
        TagSource::ObjectBody,
    )?;
    s3.store
        .set_object_tags(&bucket, &req.input.key, tags)
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(PutObjectTaggingOutput::default()))
}

pub(crate) async fn delete_object_tagging(
    s3: &MucketS3,
    req: S3Request<DeleteObjectTaggingInput>,
) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
    check_delete_object_tagging(&req.input, &req.headers)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    s3.store
        .set_object_tags(&bucket, &req.input.key, BTreeMap::new())
        .await
        .map_err(to_s3_error)?;
    Ok(S3Response::new(DeleteObjectTaggingOutput::default()))
}
