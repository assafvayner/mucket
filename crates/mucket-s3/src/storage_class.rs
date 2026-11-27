use s3s::dto::{ObjectStorageClass, StorageClass};
use s3s::{S3Result, s3_error};

pub(crate) const STORAGE_CLASSES: [&str; 8] = [
    "STANDARD",
    "REDUCED_REDUNDANCY",
    "STANDARD_IA",
    "ONEZONE_IA",
    "INTELLIGENT_TIERING",
    "GLACIER",
    "DEEP_ARCHIVE",
    "GLACIER_IR",
];

pub(crate) fn stored_storage_class(requested: Option<&StorageClass>) -> S3Result<Option<String>> {
    let Some(class) = requested.map(StorageClass::as_str) else {
        return Ok(None);
    };
    if !STORAGE_CLASSES.contains(&class) {
        return Err(s3_error!(InvalidStorageClass));
    }
    Ok((class != StorageClass::STANDARD).then(|| class.to_owned()))
}

pub(crate) fn listed_storage_class(stored: Option<&str>) -> ObjectStorageClass {
    ObjectStorageClass::from(stored.unwrap_or(StorageClass::STANDARD).to_owned())
}

pub(crate) fn reported_storage_class(stored: Option<&str>) -> StorageClass {
    StorageClass::from(stored.unwrap_or(StorageClass::STANDARD).to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_and_absent_are_not_stored() {
        assert_eq!(stored_storage_class(None).unwrap(), None);
        let standard = StorageClass::from_static(StorageClass::STANDARD);
        assert_eq!(stored_storage_class(Some(&standard)).unwrap(), None);
    }

    #[test]
    fn other_known_classes_are_stored_verbatim() {
        for class in &STORAGE_CLASSES[1..] {
            let requested = StorageClass::from(class.to_string());
            assert_eq!(
                stored_storage_class(Some(&requested)).unwrap().as_deref(),
                Some(*class)
            );
        }
    }

    #[test]
    fn unknown_classes_are_invalid() {
        for class in ["FOO", "standard", "OUTPOSTS", "EXPRESS_ONEZONE", "SNOW", ""] {
            let requested = StorageClass::from(class.to_owned());
            let err = stored_storage_class(Some(&requested)).unwrap_err();
            assert_eq!(
                *err.code(),
                s3s::S3ErrorCode::InvalidStorageClass,
                "{class}"
            );
        }
    }

    #[test]
    fn listing_defaults_to_standard() {
        assert_eq!(listed_storage_class(None).as_str(), "STANDARD");
        assert_eq!(listed_storage_class(Some("GLACIER")).as_str(), "GLACIER");
    }
}
