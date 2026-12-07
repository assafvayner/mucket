use mucket_store::{ListQuery, ObjectVersion, Store, StoreError, VersionListQuery};
use s3s::dto::{
    ChecksumAlgorithm, ChecksumType, CommonPrefix, DeleteMarkerEntry, ETag, EncodingType,
    ListObjectVersionsInput, ListObjectVersionsOutput, ListObjectsInput, ListObjectsOutput,
    ListObjectsV2Input, ListObjectsV2Output, Object, ObjectVersion as ListedVersion,
    ObjectVersionStorageClass, Owner,
};
use s3s::{S3Request, S3Response, S3Result, s3_error};

use crate::error::to_s3_error;
use crate::http_error::with_elements;
use crate::object_headers::last_modified;
use crate::storage_class::listed_storage_class;
use crate::unsupported::{check_list_object_versions, check_list_objects, check_list_objects_v2};
use crate::versions::selector;
use crate::{MucketS3, OWNER_DISPLAY_NAME};

const MAX_KEYS_LIMIT: i32 = 1000;

/// `encoding-type=url` text as S3 writes it: form encoding, so a space is `+` and a `+` is `%2B`.
pub(crate) fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(char::from(byte));
        } else if byte == b' ' {
            out.push('+');
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn list_object(version: ObjectVersion, owner: Option<&Owner>, encode: bool) -> Object {
    let checksum = version.meta.checksum.as_ref();
    Object {
        checksum_algorithm: checksum.map(|c| vec![ChecksumAlgorithm::from(c.algo.clone())]),
        checksum_type: checksum.map(|c| ChecksumType::from(c.kind.as_str().to_owned())),
        e_tag: Some(ETag::Strong(version.etag.clone())),
        key: Some(if encode {
            url_encode(&version.key)
        } else {
            version.key.clone()
        }),
        last_modified: Some(last_modified(&version)),
        owner: owner.cloned(),
        size: i64::try_from(version.size).ok(),
        storage_class: Some(listed_storage_class(version.meta.storage_class.as_deref())),
        ..Default::default()
    }
}

pub(crate) fn parse_encoding(encoding_type: Option<&EncodingType>) -> S3Result<bool> {
    match encoding_type.map(EncodingType::as_str) {
        None => Ok(false),
        Some(EncodingType::URL) => Ok(true),
        Some(_) => Err(s3_error!(
            InvalidArgument,
            "Invalid Encoding Method specified in Request"
        )),
    }
}

/// The `MaxKeys` S3 echoes: the requested value, even above the 1000 a page holds.
pub(crate) fn parse_max_keys(max_keys: Option<i32>) -> S3Result<i32> {
    match max_keys {
        None => Ok(MAX_KEYS_LIMIT),
        Some(n) if n < 0 => Err(s3_error!(
            InvalidArgument,
            "Argument maxKeys must be an integer between 0 and 2147483647"
        )),
        Some(n) => Ok(n),
    }
}

fn page_size(max_keys: i32) -> u32 {
    u32::try_from(max_keys.min(MAX_KEYS_LIMIT)).unwrap_or_default()
}

pub(crate) fn bucket_owner(s3: &MucketS3) -> Owner {
    Owner {
        display_name: Some(OWNER_DISPLAY_NAME.to_owned()),
        id: Some(s3.owner_id.clone()),
    }
}

pub(crate) async fn list_objects_v2(
    s3: &MucketS3,
    req: S3Request<ListObjectsV2Input>,
) -> S3Result<S3Response<ListObjectsV2Output>> {
    let input = req.input;
    check_list_objects_v2(&input)?;
    let encode = parse_encoding(input.encoding_type.as_ref())?;
    let max_keys = parse_max_keys(input.max_keys)?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;

    let prefix = input.prefix.unwrap_or_default();
    let delimiter = input.delimiter.filter(|d| !d.is_empty());
    let page = s3
        .store
        .list_objects(
            &bucket,
            ListQuery {
                prefix: prefix.clone(),
                delimiter: delimiter.clone(),
                start_after: input.start_after.clone(),
                continuation: input.continuation_token.clone(),
                max_keys: page_size(max_keys),
            },
        )
        .await
        .map_err(|e| match e {
            StoreError::InvalidContinuationToken => {
                with_elements(to_s3_error(e), &[("ArgumentName", "continuation-token")])
            }
            e => to_s3_error(e),
        })?;

    let owner = input.fetch_owner.unwrap_or(false).then(|| bucket_owner(s3));
    let text = |s: String| if encode { url_encode(&s) } else { s };
    let key_count = page.objects.len() + page.common_prefixes.len();
    let contents: Vec<Object> = page
        .objects
        .into_iter()
        .map(|v| list_object(v, owner.as_ref(), encode))
        .collect();
    let common_prefixes: Vec<CommonPrefix> = page
        .common_prefixes
        .into_iter()
        .map(|p| CommonPrefix {
            prefix: Some(text(p)),
        })
        .collect();
    let start_after = input
        .start_after
        .filter(|_| input.continuation_token.is_none())
        .map(text);
    let output = ListObjectsV2Output {
        name: Some(input.bucket),
        prefix: Some(text(prefix)),
        max_keys: Some(max_keys),
        key_count: i32::try_from(key_count).ok(),
        continuation_token: input.continuation_token,
        is_truncated: Some(page.is_truncated),
        next_continuation_token: page.next_continuation,
        contents: Some(contents),
        common_prefixes: Some(common_prefixes),
        delimiter: delimiter.map(text),
        encoding_type: input.encoding_type,
        start_after,
        ..Default::default()
    };
    Ok(S3Response::new(output))
}

pub(crate) async fn list_objects(
    s3: &MucketS3,
    req: S3Request<ListObjectsInput>,
) -> S3Result<S3Response<ListObjectsOutput>> {
    let input = req.input;
    check_list_objects(&input)?;
    let encode = parse_encoding(input.encoding_type.as_ref())?;
    let max_keys = parse_max_keys(input.max_keys)?;
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;

    let prefix = input.prefix.unwrap_or_default();
    let delimiter = input.delimiter.filter(|d| !d.is_empty());
    let marker = input.marker.filter(|m| !m.is_empty());
    let page = s3
        .store
        .list_objects(
            &bucket,
            ListQuery {
                prefix: prefix.clone(),
                delimiter: delimiter.clone(),
                start_after: marker.clone(),
                continuation: None,
                max_keys: page_size(max_keys),
            },
        )
        .await
        .map_err(to_s3_error)?;

    let text = |s: String| if encode { url_encode(&s) } else { s };
    let next_marker = (page.is_truncated && delimiter.is_some())
        .then(|| {
            let last_key = page.objects.last().map(|o| o.key.as_str());
            let last_prefix = page.common_prefixes.last().map(String::as_str);
            last_key
                .into_iter()
                .chain(last_prefix)
                .max_by(|a, b| a.as_bytes().cmp(b.as_bytes()))
                .map(str::to_owned)
        })
        .flatten();
    let owner = bucket_owner(s3);
    let contents: Vec<Object> = page
        .objects
        .into_iter()
        .map(|v| list_object(v, Some(&owner), encode))
        .collect();
    let common_prefixes: Vec<CommonPrefix> = page
        .common_prefixes
        .into_iter()
        .map(|p| CommonPrefix {
            prefix: Some(text(p)),
        })
        .collect();
    let output = ListObjectsOutput {
        name: Some(input.bucket),
        prefix: Some(text(prefix)),
        marker: Some(text(marker.unwrap_or_default())),
        max_keys: Some(max_keys),
        is_truncated: Some(page.is_truncated),
        next_marker: next_marker.map(text),
        contents: Some(contents),
        common_prefixes: Some(common_prefixes),
        delimiter: delimiter.map(text),
        encoding_type: input.encoding_type,
        ..Default::default()
    };
    Ok(S3Response::new(output))
}

fn list_version(version: ObjectVersion, owner: &Owner, encode: bool) -> ListedVersion {
    let checksum = version.meta.checksum.as_ref();
    let storage_class = listed_storage_class(version.meta.storage_class.as_deref());
    let modified = last_modified(&version);
    ListedVersion {
        checksum_algorithm: checksum.map(|c| vec![ChecksumAlgorithm::from(c.algo.clone())]),
        checksum_type: checksum.map(|c| ChecksumType::from(c.kind.as_str().to_owned())),
        e_tag: Some(ETag::Strong(version.etag)),
        is_latest: Some(version.is_latest),
        last_modified: Some(modified),
        owner: Some(owner.clone()),
        size: i64::try_from(version.size).ok(),
        storage_class: Some(ObjectVersionStorageClass::from(
            storage_class.as_str().to_owned(),
        )),
        key: Some(if encode {
            url_encode(&version.key)
        } else {
            version.key
        }),
        version_id: Some(version.version_id),
        ..Default::default()
    }
}

fn list_delete_marker(version: ObjectVersion, owner: &Owner, encode: bool) -> DeleteMarkerEntry {
    DeleteMarkerEntry {
        is_latest: Some(version.is_latest),
        last_modified: Some(last_modified(&version)),
        owner: Some(owner.clone()),
        key: Some(if encode {
            url_encode(&version.key)
        } else {
            version.key
        }),
        version_id: Some(version.version_id),
    }
}

pub(crate) async fn list_object_versions(
    s3: &MucketS3,
    req: S3Request<ListObjectVersionsInput>,
) -> S3Result<S3Response<ListObjectVersionsOutput>> {
    let input = req.input;
    check_list_object_versions(&input)?;
    let encode = parse_encoding(input.encoding_type.as_ref())?;
    let key_marker = input.key_marker.filter(|m| !m.is_empty());
    let version_id_marker = input.version_id_marker.filter(|m| !m.is_empty());
    let bucket = s3
        .store
        .get_bucket(&input.bucket)
        .await
        .map_err(to_s3_error)?;
    check_version_id_marker(
        &s3.store,
        key_marker.as_deref(),
        version_id_marker.as_deref(),
    )?;
    let max_keys = parse_max_keys(input.max_keys)?;

    let prefix = input.prefix.unwrap_or_default();
    let delimiter = input.delimiter.filter(|d| !d.is_empty());
    let page = s3
        .store
        .list_versions(
            &bucket,
            VersionListQuery {
                prefix: prefix.clone(),
                delimiter: delimiter.clone(),
                key_marker: key_marker.clone(),
                version_id_marker: version_id_marker.clone(),
                max_keys: page_size(max_keys),
            },
        )
        .await
        .map_err(to_s3_error)?;

    let text = |s: String| if encode { url_encode(&s) } else { s };
    let owner = bucket_owner(s3);
    let mut versions = Vec::new();
    let mut delete_markers = Vec::new();
    for version in page.versions {
        if version.is_delete_marker {
            delete_markers.push(list_delete_marker(version, &owner, encode));
        } else {
            versions.push(list_version(version, &owner, encode));
        }
    }
    let common_prefixes: Vec<CommonPrefix> = page
        .common_prefixes
        .into_iter()
        .map(|p| CommonPrefix {
            prefix: Some(text(p)),
        })
        .collect();
    let output = ListObjectVersionsOutput {
        name: Some(input.bucket),
        prefix: Some(text(prefix)),
        key_marker: Some(text(key_marker.unwrap_or_default())),
        version_id_marker: Some(version_id_marker.unwrap_or_default()),
        max_keys: Some(max_keys),
        is_truncated: Some(page.is_truncated),
        next_key_marker: page.next_key_marker.map(text),
        next_version_id_marker: page.next_version_id_marker,
        versions: Some(versions),
        delete_markers: Some(delete_markers),
        common_prefixes: Some(common_prefixes),
        delimiter: delimiter.map(text),
        encoding_type: input.encoding_type,
        ..Default::default()
    };
    Ok(S3Response::new(output))
}

/// A `version-id-marker` needs a `key-marker` and must be a version id; empty markers are absent.
pub(crate) fn check_version_id_marker(
    store: &Store,
    key_marker: Option<&str>,
    version_id_marker: Option<&str>,
) -> S3Result<()> {
    let Some(marker) = version_id_marker.filter(|m| !m.is_empty()) else {
        return Ok(());
    };
    if key_marker.is_none_or(str::is_empty) {
        return Err(s3_error!(
            InvalidArgument,
            "A version-id marker cannot be specified without a key marker."
        ));
    }
    selector(store, Some(marker)).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::{page_size, parse_max_keys, url_encode};

    #[test]
    fn encodes_like_s3() {
        assert_eq!(url_encode("sp ace/ü+"), "sp+ace/%C3%BC%2B");
        assert_eq!(url_encode("a-b_c.d~e/f"), "a-b_c.d~e/f");
        assert_eq!(url_encode("%*"), "%25%2A");
    }

    #[test]
    fn max_keys_echo_does_not_widen_the_page() {
        assert_eq!(parse_max_keys(Some(5000)).unwrap(), 5000);
        assert_eq!(page_size(5000), 1000);
        assert_eq!(page_size(i32::MAX), 1000);
        assert_eq!(page_size(7), 7);
        assert_eq!(parse_max_keys(None).unwrap(), 1000);
    }
}
