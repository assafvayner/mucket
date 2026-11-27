use mucket_store::{Bucket, NULL_VERSION_ID, Store, VersionSelector, Versioning};
use s3s::{S3Result, s3_error};

use crate::error::to_s3_error;

pub(crate) fn selector(store: &Store, version_id: Option<&str>) -> S3Result<VersionSelector> {
    if version_id == Some("") {
        return Err(s3_error!(
            InvalidArgument,
            "Version id cannot be the empty string"
        ));
    }
    store.version_selector(version_id).map_err(to_s3_error)
}

pub(crate) fn version_header(bucket: &Bucket, version_id: &str, explicit: bool) -> Option<String> {
    (version_id != NULL_VERSION_ID || bucket.versioning != Versioning::Unversioned || explicit)
        .then(|| version_id.to_owned())
}

#[cfg(test)]
mod tests {
    use std::time::SystemTime;

    use mucket_store::StoreOptions;
    use s3s::S3ErrorCode;

    use super::*;

    fn bucket(versioning: Versioning) -> Bucket {
        Bucket {
            id: 1,
            uuid: String::new(),
            name: "b".to_owned(),
            created: SystemTime::UNIX_EPOCH,
            versioning,
        }
    }

    #[test]
    fn selector_maps_inputs() {
        let d = tempfile::tempdir().unwrap();
        let store = Store::open(d.path(), StoreOptions::default()).unwrap();
        let selector = |id| selector(&store, id);
        assert_eq!(selector(None).unwrap(), VersionSelector::Latest);
        assert_eq!(selector(Some("null")).unwrap(), VersionSelector::Null);
        for bad in ["", "abc"] {
            let err = selector(Some(bad)).unwrap_err();
            assert_eq!(*err.code(), S3ErrorCode::InvalidArgument, "{bad:?}");
        }
        assert_eq!(
            selector(Some("")).unwrap_err().message(),
            Some("Version id cannot be the empty string")
        );
    }

    #[test]
    fn version_header_rule() {
        let unversioned = bucket(Versioning::Unversioned);
        assert_eq!(version_header(&unversioned, "null", false), None);
        assert_eq!(
            version_header(&unversioned, "null", true).as_deref(),
            Some("null")
        );
        let enabled = bucket(Versioning::Enabled);
        assert_eq!(
            version_header(&enabled, "null", false).as_deref(),
            Some("null")
        );
        let id = "AbCdEfGhIjKlMnOpQrStUvWxYz012345";
        for state in [
            Versioning::Unversioned,
            Versioning::Enabled,
            Versioning::Suspended,
        ] {
            for explicit in [false, true] {
                assert_eq!(
                    version_header(&bucket(state), id, explicit).as_deref(),
                    Some(id)
                );
            }
        }
    }
}
