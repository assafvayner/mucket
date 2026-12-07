use std::collections::{BTreeMap, HashSet};
use std::time::SystemTime;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::{Stream, StreamExt as _, stream};
use http::header::{IF_MATCH, IF_NONE_MATCH};
use http::{HeaderMap, StatusCode};
use mucket_iam::{Caller, ConditionKey, Decision, Outcome};
use mucket_store::{
    Bucket, ChecksumKind, Deletion, NULL_VERSION_ID, ObjectVersion, PendingBlob, Store, StoreError,
    StoredChecksum, VersionSelector, Written,
};
use s3s::dto::{
    DeleteObjectInput, DeleteObjectOutput, DeleteObjectTaggingInput, DeleteObjectTaggingOutput,
    DeleteObjectsInput, DeleteObjectsOutput, DeletedObject, ETag, Error as DeleteError,
    GetObjectInput, GetObjectOutput, GetObjectTaggingInput, GetObjectTaggingOutput,
    HeadObjectInput, HeadObjectOutput, ObjectIdentifier, PutObjectInput, PutObjectOutput,
    PutObjectTaggingInput, PutObjectTaggingOutput, StreamingBlob, Timestamp,
};
use s3s::stream::aws_chunked_stream::AwsChunkedStreamError;
use s3s::stream::upload_stream::UploadStreamError;
use s3s::{
    BodySizeLimitExceeded, S3Error, S3ErrorCode, S3Request, S3Response, S3Result, StdError,
    TrailingHeaders, s3_error,
};

use crate::MucketS3;
use crate::access::{Authz, authz};
use crate::actions::{object_arn, request_actions, rule};
use crate::checksum::{
    self, Algo, Hasher, HeaderChecksums, body_digest, set_output_checksum, verify_body_digest,
};
use crate::error::to_s3_error;
use crate::http_error::with_elements;
use crate::multipart_ops::valid_part_number;
use crate::object_headers::{
    Conditionals, ObjectHeaders, Precondition, ResponseOverrides, check_renderable, header_list,
    last_modified, not_modified, resolve_range, sent_content_encoding, website_redirect,
    write_condition,
};
use crate::storage_class::stored_storage_class;
use crate::tagging::{TagSource, parse_tagging_header, tag_set, validate_tags};
use crate::unsupported::{
    check_delete_object, check_delete_object_tagging, check_delete_objects, check_get_object,
    check_get_object_tagging, check_head_object, check_put_object, check_put_object_tagging,
};
use crate::versions::{selector, version_header};

pub(crate) const MAX_KEY_LEN: usize = 1024;
const MAX_DELETE_KEYS: usize = 1000;
pub(crate) const READ_CHUNK: usize = 64 * 1024;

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

/// s3s parses an empty `Content-MD5` as absent; S3 refuses it.
pub(crate) fn check_content_md5_not_empty(headers: &HeaderMap) -> S3Result<()> {
    if headers
        .get("content-md5")
        .is_some_and(|v| v.as_bytes().is_empty())
    {
        return Err(s3_error!(InvalidDigest));
    }
    Ok(())
}

/// Builds the stored `ObjectMeta` from the object headers of a `PutObjectInput` or
/// `CreateMultipartUploadInput`, taking them out of the input. `$chunked_body`: s3s decoded an
/// aws-chunked request body (it then hands the request its trailing headers).
macro_rules! object_meta {
    ($input:expr, $storage_class:expr, $tags:expr, $chunked_body:expr) => {{
        let input = &mut $input;
        let mut headers = ::std::collections::BTreeMap::new();
        let mut keep = |name: &str, value: Option<String>| {
            if let Some(value) = value {
                headers.insert(name.to_owned(), value);
            }
        };
        keep(
            $crate::object_headers::CACHE_CONTROL,
            input.cache_control.take(),
        );
        keep(
            $crate::object_headers::CONTENT_DISPOSITION,
            input.content_disposition.take(),
        );
        keep(
            $crate::object_headers::CONTENT_ENCODING,
            input
                .content_encoding
                .take()
                .and_then(|e| $crate::object_headers::stored_content_encoding(&e, $chunked_body)),
        );
        keep(
            $crate::object_headers::CONTENT_LANGUAGE,
            input.content_language.take(),
        );
        keep($crate::object_headers::EXPIRES, input.expires.take());
        keep(
            $crate::object_headers::WEBSITE_REDIRECT_LOCATION,
            input.website_redirect_location.take(),
        );
        ::mucket_store::ObjectMeta {
            content_type: input.content_type.take(),
            headers,
            user_meta: input
                .metadata
                .take()
                .unwrap_or_default()
                .into_iter()
                .collect(),
            checksum: None,
            storage_class: $storage_class,
            tags: $tags,
        }
    }};
}
pub(crate) use object_meta;

/// A request body streamed into a pending blob, its digests verified against the request.
pub(crate) struct Ingested {
    pub blob: PendingBlob,
    /// The algorithm the request claimed (header or trailer), else the `default_algo` given to
    /// [`ingest_body`], and the body's digest in it, which matched the claim.
    pub checksum: Option<(Algo, String)>,
    /// Base64 CRC64NVME of the body, always computed.
    pub crc64nvme: String,
}

/// Streams `body` into a new blob in bounded chunks while computing its size, MD5, CRC64NVME and,
/// given `algo`, its digest in that algorithm. Chunk errors map through `read_error`. The blob is
/// not installed; on any error its tmp file is removed. PutObject and UploadPart reach it through
/// [`ingest_body`]; CopyObject and UploadPartCopy stream an `ObjectReader` into it.
pub(crate) async fn ingest_stream<S, T, E>(
    store: &Store,
    mut body: S,
    algo: Option<Algo>,
    read_error: impl Fn(E) -> S3Error,
) -> S3Result<Ingested>
where
    S: Stream<Item = Result<T, E>> + Unpin,
    T: AsRef<[u8]>,
{
    let mut hasher = algo.filter(|a| *a != Algo::Crc64Nvme).map(Hasher::new);
    let mut crc64nvme = Hasher::new(Algo::Crc64Nvme);
    let mut writer = store.begin_blob().await.map_err(to_s3_error)?;
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(&read_error)?;
        let chunk = chunk.as_ref();
        if let Some(hasher) = &mut hasher {
            hasher.update(chunk);
        }
        crc64nvme.update(chunk);
        writer.write(chunk).await.map_err(to_s3_error)?;
    }
    let blob = writer.finish().await.map_err(to_s3_error)?;
    let crc64nvme = crc64nvme.finish_base64();
    let checksum = algo.map(|algo| {
        let value = hasher.map_or_else(|| crc64nvme.clone(), Hasher::finish_base64);
        (algo, value)
    });
    Ok(Ingested {
        blob,
        checksum,
        crc64nvme,
    })
}

/// Streams a request `body` through [`ingest_stream`] in the `requested` algorithm (or
/// `default_algo` when nothing is requested), then checks the declared `content_length`,
/// `content_md5` and the claimed checksum (from the headers or `trailing_headers`).
pub(crate) async fn ingest_body(
    store: &Store,
    body: Option<StreamingBlob>,
    content_length: Option<i64>,
    content_md5: Option<&str>,
    requested: Option<&(Algo, Option<String>)>,
    default_algo: Option<Algo>,
    trailing_headers: Option<&TrailingHeaders>,
) -> S3Result<Ingested> {
    let expected_md5 = content_md5.map(parse_content_md5).transpose()?;
    let algo = requested.map(|(algo, _)| *algo).or(default_algo);
    let ingested = match body {
        Some(body) => ingest_stream(store, body, algo, body_error).await?,
        None => {
            ingest_stream(
                store,
                stream::empty::<Result<Vec<u8>, StdError>>(),
                algo,
                body_error,
            )
            .await?
        }
    };

    if content_length
        .is_some_and(|declared| u64::try_from(declared).ok() != Some(ingested.blob.size))
    {
        return Err(s3_error!(IncompleteBody));
    }
    let trailers = trailing_headers.and_then(TrailingHeaders::take);
    let claimed = checksum::claimed(requested, trailers.as_ref())?;
    if expected_md5.is_some_and(|md5| md5 != ingested.blob.md5) {
        return Err(s3_error!(BadDigest));
    }
    if let Some((algo, computed)) = &ingested.checksum {
        checksum::verify(*algo, claimed.as_deref(), computed)?;
    }
    Ok(ingested)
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
    check_put_object(&input, &s3.owner_id)?;
    check_content_md5_not_empty(&req.headers)?;
    website_redirect(input.website_redirect_location.as_deref())?;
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
    let requested = checksum::requested(&HeaderChecksums::from(&input), &req.headers)?;
    let chunked_body = req.trailing_headers.is_some();
    input.content_encoding =
        sent_content_encoding(&req.extensions, input.content_encoding.take(), chunked_body);
    let mut meta = object_meta!(input, storage_class, tags, chunked_body);
    check_renderable(&meta)?;
    let Ingested {
        blob,
        checksum,
        crc64nvme,
    } = ingest_body(
        &s3.store,
        input.body.take(),
        input.content_length,
        input.content_md5.as_deref(),
        requested.as_ref(),
        None,
        req.trailing_headers.as_ref(),
    )
    .await?;
    let (algo, computed) = checksum.unwrap_or((Algo::Crc64Nvme, crc64nvme));

    meta.checksum = Some(StoredChecksum {
        algo: algo.s3_name().to_owned(),
        value: computed.clone(),
        kind: ChecksumKind::FullObject,
    });
    let Written {
        version,
        versioning,
    } = s3
        .store
        .put_object_if(&bucket, &input.key, blob, meta, condition)
        .await
        .map_err(to_s3_error)?;
    let mut output = PutObjectOutput {
        e_tag: Some(ETag::Strong(version.etag)),
        server_side_encryption: Some(ObjectHeaders::sse_s3()),
        // A null version written into a Suspended bucket omits x-amz-version-id, unlike
        // CopyObject. Observed for a never-enabled -> Suspended bucket (as the first
        // CompleteMultipartUpload there); Enabled -> Suspended is unverified for PutObject (POST
        // there omits it, observed).
        version_id: version_header(versioning, &version.version_id, false)
            .filter(|id| id != NULL_VERSION_ID),
        ..Default::default()
    };
    set_output_checksum!(output, algo, computed, ChecksumKind::FullObject);
    Ok(S3Response::new(output))
}

/// A 304 carries `version_id`; S3 answers a GET or HEAD 412 without `x-amz-version-id`.
fn check_preconditions<T>(
    req: &S3Request<T>,
    if_modified_since: Option<&Timestamp>,
    if_unmodified_since: Option<&Timestamp>,
    version: &ObjectVersion,
    version_id: Option<&str>,
) -> S3Result<()> {
    let if_match = header_list(&req.headers, IF_MATCH);
    let if_none_match = header_list(&req.headers, IF_NONE_MATCH);
    let conditionals = Conditionals {
        if_match: if_match.as_deref(),
        if_none_match: if_none_match.as_deref(),
        if_modified_since,
        if_unmodified_since,
    };
    let now = Timestamp::from(SystemTime::now());
    match conditionals.evaluate(&version.etag, &last_modified(version), &now) {
        Precondition::Proceed => Ok(()),
        Precondition::NotModified => Err(not_modified(version, version_id)?),
        Precondition::Failed => Err(s3_error!(PreconditionFailed)),
    }
}

/// S3 applies `response-*` overrides to signed requests only.
fn check_anonymous_overrides(authz: &Authz, overrides: &ResponseOverrides) -> S3Result<()> {
    if *authz.caller() == Caller::Anonymous && !overrides.is_empty() {
        return Err(s3_error!(
            InvalidRequest,
            "Request specific response headers cannot be used for anonymous GET requests."
        ));
    }
    Ok(())
}

/// The `partNumber` of a read, validated; it excludes `Range`.
fn requested_part(part_number: Option<i32>, has_range: bool) -> S3Result<Option<u32>> {
    let Some(number) = part_number else {
        return Ok(None);
    };
    let number = valid_part_number(number)?;
    if has_range {
        return Err(s3_error!(
            InvalidRequest,
            "Cannot specify both Range header and partNumber query parameter"
        ));
    }
    Ok(Some(number))
}

fn invalid_part_number() -> S3Error {
    let mut err = S3Error::with_message(
        S3ErrorCode::Custom("InvalidPartNumber".into()),
        "The requested partnumber is not satisfiable",
    );
    err.set_status_code(StatusCode::RANGE_NOT_SATISFIABLE);
    err
}

pub(crate) async fn get_object(
    s3: &MucketS3,
    mut req: S3Request<GetObjectInput>,
) -> S3Result<S3Response<GetObjectOutput>> {
    check_get_object(&req.input)?;
    let part = requested_part(req.input.part_number, req.input.range.is_some())?;
    let sel = selector(&s3.store, req.input.version_id.as_deref())?;
    let authz = authz(&req)?.clone();
    let overrides = ResponseOverrides::take_from_get(&mut req.input);
    check_anonymous_overrides(&authz, &overrides)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let (version, reader) = s3
        .store
        .get_object(&bucket, &req.input.key, &sel)
        .await
        .map_err(|e| authz.hide_missing_key(&bucket, to_s3_error(e)))?;
    // GET ?versionId=null of an unversioned bucket omits x-amz-version-id (observed).
    let version_id = version_header(bucket.versioning, &version.version_id, false);
    check_preconditions(
        &req,
        req.input.if_modified_since.as_ref(),
        req.input.if_unmodified_since.as_ref(),
        &version,
        version_id.as_deref(),
    )?;
    let (range, part_checksum) = match part {
        Some(number) => (
            Some(reader.part_range(number).ok_or_else(invalid_part_number)?),
            reader.part_checksum(number).map(str::to_owned),
        ),
        None => (resolve_range(req.input.range.as_ref(), version.size)?, None),
    };

    let bytes = range.clone().unwrap_or(0..version.size);
    let body = StreamingBlob::wrap(reader.into_stream(bytes, READ_CHUNK));
    let mut headers = ObjectHeaders::new(
        &version,
        range.as_ref(),
        overrides,
        req.input.checksum_mode.as_ref(),
    )?;
    if part.is_some() {
        headers = headers.for_part(
            &version,
            part_checksum.as_deref(),
            req.input.checksum_mode.as_ref(),
        )?;
    }
    if !version.meta.tags.is_empty()
        && !may_read_tags(
            &authz,
            &bucket,
            &req.input.key,
            req.input.version_id.as_deref(),
        )
    {
        headers = headers.without_tag_count();
    }
    let headers = headers.with_version_id(version_id);
    Ok(S3Response::new(headers.into_get_output(body)))
}

/// `x-amz-tagging-count` is returned only to a caller allowed to read the object's tags.
pub(crate) fn may_read_tags(
    authz: &Authz,
    bucket: &Bucket,
    key: &str,
    version_id: Option<&str>,
) -> bool {
    let (action, extra) = match version_id {
        Some(id) => (
            "s3:GetObjectVersionTagging",
            vec![(ConditionKey::S3VersionId, id.to_owned())],
        ),
        None => ("s3:GetObjectTagging", Vec::new()),
    };
    authz.decide(bucket, action, Some(key), &extra) == Decision::Allow
}

/// The version HeadObject reads: `versionId`, delete markers and the 404-versus-403 rule of a
/// missing key.
pub(crate) async fn lookup_for_head(
    s3: &MucketS3,
    authz: &Authz,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> S3Result<ObjectVersion> {
    let sel = selector(&s3.store, version_id)?;
    let bucket = s3.store.get_bucket(bucket).await.map_err(to_s3_error)?;
    head_version(s3, authz, &bucket, key, &sel).await
}

async fn head_version(
    s3: &MucketS3,
    authz: &Authz,
    bucket: &Bucket,
    key: &str,
    sel: &VersionSelector,
) -> S3Result<ObjectVersion> {
    s3.store
        .head_object(bucket, key, sel)
        .await
        .map_err(|e| authz.hide_missing_key(bucket, to_s3_error(e)))
}

pub(crate) async fn head_object(
    s3: &MucketS3,
    mut req: S3Request<HeadObjectInput>,
) -> S3Result<S3Response<HeadObjectOutput>> {
    check_head_object(&req.input)?;
    let part = requested_part(req.input.part_number, req.input.range.is_some())?;
    let sel = selector(&s3.store, req.input.version_id.as_deref())?;
    let authz = authz(&req)?.clone();
    let overrides = ResponseOverrides::take_from_head(&mut req.input);
    check_anonymous_overrides(&authz, &overrides)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let (version, location) = match part {
        Some(number) => {
            let (version, location) = s3
                .store
                .head_part(&bucket, &req.input.key, &sel, number)
                .await
                .map_err(|e| authz.hide_missing_key(&bucket, to_s3_error(e)))?;
            (version, Some(location.ok_or_else(invalid_part_number)?))
        }
        None => (
            head_version(s3, &authz, &bucket, &req.input.key, &sel).await?,
            None,
        ),
    };
    // HEAD ?versionId=null of an unversioned bucket omits x-amz-version-id, as GET (observed).
    let version_id = version_header(bucket.versioning, &version.version_id, false);
    check_preconditions(
        &req,
        req.input.if_modified_since.as_ref(),
        req.input.if_unmodified_since.as_ref(),
        &version,
        version_id.as_deref(),
    )?;
    let range = match &location {
        Some(location) => Some(location.range.clone()),
        None => resolve_range(req.input.range.as_ref(), version.size)?,
    };
    let mut headers = ObjectHeaders::new(
        &version,
        range.as_ref(),
        overrides,
        req.input.checksum_mode.as_ref(),
    )?;
    if let Some(location) = &location {
        headers = headers.for_part(
            &version,
            location.checksum.as_deref(),
            req.input.checksum_mode.as_ref(),
        )?;
    }
    if !version.meta.tags.is_empty()
        && !may_read_tags(
            &authz,
            &bucket,
            &req.input.key,
            req.input.version_id.as_deref(),
        )
    {
        headers = headers.without_tag_count();
    }
    let headers = headers.with_version_id(version_id);
    Ok(S3Response::new(headers.into_head_output()))
}

pub(crate) async fn delete_object(
    s3: &MucketS3,
    req: S3Request<DeleteObjectInput>,
) -> S3Result<S3Response<DeleteObjectOutput>> {
    check_delete_object(&req.input)?;
    let sel = selector(&s3.store, req.input.version_id.as_deref())?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let deletion = s3
        .store
        .delete_object(&bucket, &req.input.key, &sel)
        .await
        .map_err(to_s3_error)?;
    let output = match deletion {
        Deletion::Plain { .. } => DeleteObjectOutput::default(),
        Deletion::MarkerCreated { version_id } => DeleteObjectOutput {
            delete_marker: Some(true),
            version_id: Some(version_id),
            ..Default::default()
        },
        Deletion::VersionRemoved {
            version_id,
            was_marker,
            ..
        } => DeleteObjectOutput {
            delete_marker: was_marker.then_some(true),
            version_id: version_header(bucket.versioning, &version_id, true),
            ..Default::default()
        },
    };
    Ok(S3Response::new(output))
}

pub(crate) async fn delete_objects(
    s3: &MucketS3,
    req: S3Request<DeleteObjectsInput>,
) -> S3Result<S3Response<DeleteObjectsOutput>> {
    check_delete_objects(&req.input)?;
    let authz = authz(&req)?.clone();
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), true)?;
    let delete = req.input.delete;
    if delete.objects.is_empty() || delete.objects.len() > MAX_DELETE_KEYS {
        return Err(s3_error!(MalformedXML));
    }
    if let Some(long) = delete.objects.iter().find(|o| o.key.len() > MAX_KEY_LEN) {
        return Err(with_elements(
            s3_error!(KeyTooLongError, "Your key is too long"),
            &[
                ("Size", &long.key.len().to_string()),
                ("MaxSizeAllowed", &MAX_KEY_LEN.to_string()),
            ],
        ));
    }
    let quiet = delete.quiet.unwrap_or(false);
    let objects = distinct_entries(delete.objects);
    let checked: Vec<Result<VersionSelector, DeleteError>> = objects
        .iter()
        .map(|object| {
            selector(&s3.store, object.version_id.as_deref()).map_err(|_| DeleteError {
                code: Some(S3ErrorCode::NoSuchVersion.as_str().to_owned()),
                key: Some(object.key.clone()),
                message: Some("The specified version does not exist.".to_owned()),
                version_id: object.version_id.clone(),
            })
        })
        .collect();
    let checked = authorize_entries(&authz, &bucket, &objects, checked)?;
    let targets: Vec<(String, VersionSelector)> = objects
        .iter()
        .zip(&checked)
        .filter_map(|(object, check)| Some((object.key.clone(), check.as_ref().ok()?.clone())))
        .collect();
    let removed = s3
        .store
        .delete_objects(&bucket, targets)
        .await
        .map_err(to_s3_error)?;

    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    let mut removed = removed.into_iter();
    for (object, check) in objects.into_iter().zip(checked) {
        if let Err(error) = check {
            errors.push(error);
            continue;
        }
        let deletion = removed.next().ok_or_else(|| s3_error!(InternalError))?;
        if quiet {
            continue;
        }
        let key = Some(object.key);
        deleted.push(match deletion {
            Deletion::Plain { .. } => DeletedObject {
                key,
                ..Default::default()
            },
            Deletion::MarkerCreated { version_id } => DeletedObject {
                key,
                delete_marker: Some(true),
                delete_marker_version_id: Some(version_id),
                ..Default::default()
            },
            Deletion::VersionRemoved {
                version_id,
                was_marker,
                ..
            } => DeletedObject {
                key,
                delete_marker: was_marker.then_some(true),
                delete_marker_version_id: was_marker.then(|| version_id.clone()),
                version_id: Some(version_id),
            },
        });
    }
    Ok(S3Response::new(DeleteObjectsOutput {
        deleted: (!deleted.is_empty()).then_some(deleted),
        errors: (!errors.is_empty()).then_some(errors),
        request_charged: None,
    }))
}

/// The entries of a DeleteObjects request with repeated `(key, VersionId)` pairs dropped, in
/// first-occurrence order, as S3 answers them: one result and one deletion per distinct pair.
fn distinct_entries(objects: Vec<ObjectIdentifier>) -> Vec<ObjectIdentifier> {
    let mut seen = HashSet::new();
    objects
        .into_iter()
        .filter(|o| seen.insert((o.key.clone(), o.version_id.clone())))
        .collect()
}

/// Each entry that passed validation needs `s3:DeleteObject`, or `s3:DeleteObjectVersion` when it
/// names a version, on its own key; a denied entry is reported and not deleted.
fn authorize_entries(
    authz: &Authz,
    bucket: &Bucket,
    objects: &[ObjectIdentifier],
    checked: Vec<Result<VersionSelector, DeleteError>>,
) -> S3Result<Vec<Result<VersionSelector, DeleteError>>> {
    let Some(rule) = rule("DeleteObject") else {
        tracing::error!("DeleteObject has no policy action");
        return Err(s3_error!(InternalError));
    };
    let explain = authz.explainer(bucket);
    Ok(objects
        .iter()
        .zip(checked)
        .map(|(object, check)| {
            let sel = check?;
            let version_id = object.version_id.as_deref();
            let extra: Vec<_> = version_id
                .map(|id| (ConditionKey::S3VersionId, id.to_owned()))
                .into_iter()
                .collect();
            let denied = request_actions(rule, version_id.is_some(), false)
                .into_iter()
                .map(|action| (action, explain(action, Some(&object.key), &extra)))
                .find(|(_, outcome)| *outcome != Some(Outcome::Allow));
            if let Some((action, outcome)) = denied {
                let message = outcome
                    .and_then(|outcome| {
                        authz.denial_message(
                            action,
                            &object_arn(&bucket.name, &object.key),
                            outcome,
                        )
                    })
                    .unwrap_or_else(|| "Access Denied".to_owned());
                return Err(DeleteError {
                    code: Some(S3ErrorCode::AccessDenied.as_str().to_owned()),
                    key: Some(object.key.clone()),
                    message: Some(message),
                    version_id: object.version_id.clone(),
                });
            }
            Ok(sel)
        })
        .collect())
}

/// S3 answers GetObjectTagging and PutObjectTagging on a key whose latest version is a delete
/// marker with 405, as if the marker's version id had been named, but only to a caller who may
/// learn the key is missing: `hide_missing_key` decides on the plain not-found first.
fn tagging_read_error(authz: &Authz, bucket: &Bucket, e: StoreError) -> S3Error {
    match e {
        StoreError::DeleteMarker {
            version_id,
            last_modified,
            explicit: false,
        } => {
            let hidden = authz.hide_missing_key(bucket, s3_error!(NoSuchKey));
            if *hidden.code() != S3ErrorCode::NoSuchKey {
                return hidden;
            }
            to_s3_error(StoreError::DeleteMarker {
                version_id,
                last_modified,
                explicit: true,
            })
        }
        e => authz.hide_missing_key(bucket, to_s3_error(e)),
    }
}

pub(crate) async fn get_object_tagging(
    s3: &MucketS3,
    req: S3Request<GetObjectTaggingInput>,
) -> S3Result<S3Response<GetObjectTaggingOutput>> {
    check_get_object_tagging(&req.input)?;
    let sel = selector(&s3.store, req.input.version_id.as_deref())?;
    let authz = authz(&req)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let version = s3
        .store
        .head_object(&bucket, &req.input.key, &sel)
        .await
        .map_err(|e| tagging_read_error(authz, &bucket, e))?;
    Ok(S3Response::new(GetObjectTaggingOutput {
        tag_set: tag_set(&version.meta.tags),
        // ?versionId=null of an unversioned bucket omits x-amz-version-id, as PUT (observed).
        version_id: version_header(bucket.versioning, &version.version_id, false),
    }))
}

pub(crate) async fn put_object_tagging(
    s3: &MucketS3,
    req: S3Request<PutObjectTaggingInput>,
) -> S3Result<S3Response<PutObjectTaggingOutput>> {
    check_put_object_tagging(&req.input)?;
    let sel = selector(&s3.store, req.input.version_id.as_deref())?;
    let authz = authz(&req)?.clone();
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    verify_body_digest(&req.headers, body_digest(&req.extensions), false)?;
    let tags = validate_tags(
        crate::tagging::pairs(req.input.tagging.tag_set)?,
        TagSource::ObjectBody,
    )?;
    let version = s3
        .store
        .set_object_tags(&bucket, &req.input.key, &sel, tags)
        .await
        .map_err(|e| tagging_read_error(&authz, &bucket, e))?;
    Ok(S3Response::new(PutObjectTaggingOutput {
        // ?versionId=null of an unversioned bucket omits x-amz-version-id (observed).
        version_id: version_header(bucket.versioning, &version.version_id, false),
    }))
}

pub(crate) async fn delete_object_tagging(
    s3: &MucketS3,
    req: S3Request<DeleteObjectTaggingInput>,
) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
    check_delete_object_tagging(&req.headers)?;
    let sel = selector(&s3.store, req.input.version_id.as_deref())?;
    let authz = authz(&req)?;
    let bucket = s3
        .store
        .get_bucket(&req.input.bucket)
        .await
        .map_err(to_s3_error)?;
    let version = s3
        .store
        .set_object_tags(&bucket, &req.input.key, &sel, BTreeMap::new())
        .await
        .map_err(|e| tagging_read_error(authz, &bucket, e))?;
    Ok(S3Response::new(DeleteObjectTaggingOutput {
        // ?versionId=null of an unversioned bucket omits x-amz-version-id (observed).
        version_id: version_header(bucket.versioning, &version.version_id, false),
    }))
}
