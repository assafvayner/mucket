#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    Implemented,
    Stubbed,
    NotImplemented,
}

pub const OP_TABLE: &[(&str, Support)] = &[
    ("AbortMultipartUpload", Support::Implemented),
    ("CompleteMultipartUpload", Support::Implemented),
    ("CopyObject", Support::Implemented),
    ("CreateBucket", Support::Implemented),
    ("CreateBucketMetadataConfiguration", Support::NotImplemented),
    (
        "CreateBucketMetadataTableConfiguration",
        Support::NotImplemented,
    ),
    ("CreateMultipartUpload", Support::Implemented),
    ("CreateSession", Support::NotImplemented),
    ("DeleteBucket", Support::Implemented),
    (
        "DeleteBucketAnalyticsConfiguration",
        Support::NotImplemented,
    ),
    ("DeleteBucketCors", Support::Implemented),
    ("DeleteBucketEncryption", Support::Implemented),
    (
        "DeleteBucketIntelligentTieringConfiguration",
        Support::NotImplemented,
    ),
    (
        "DeleteBucketInventoryConfiguration",
        Support::NotImplemented,
    ),
    ("DeleteBucketLifecycle", Support::NotImplemented),
    ("DeleteBucketMetadataConfiguration", Support::NotImplemented),
    (
        "DeleteBucketMetadataTableConfiguration",
        Support::NotImplemented,
    ),
    ("DeleteBucketMetricsConfiguration", Support::NotImplemented),
    ("DeleteBucketOwnershipControls", Support::NotImplemented),
    ("DeleteBucketPolicy", Support::Implemented),
    ("DeleteBucketReplication", Support::NotImplemented),
    ("DeleteBucketTagging", Support::Implemented),
    ("DeleteBucketWebsite", Support::Implemented),
    ("DeleteObject", Support::Implemented),
    ("DeleteObjectAnnotation", Support::NotImplemented),
    ("DeleteObjectTagging", Support::Implemented),
    ("DeleteObjects", Support::Implemented),
    ("DeletePublicAccessBlock", Support::Implemented),
    ("GetBucketAbac", Support::NotImplemented),
    ("GetBucketAccelerateConfiguration", Support::Stubbed),
    ("GetBucketAcl", Support::Stubbed),
    ("GetBucketAnalyticsConfiguration", Support::NotImplemented),
    ("GetBucketCors", Support::Implemented),
    ("GetBucketEncryption", Support::Implemented),
    (
        "GetBucketIntelligentTieringConfiguration",
        Support::NotImplemented,
    ),
    ("GetBucketInventoryConfiguration", Support::NotImplemented),
    ("GetBucketLifecycleConfiguration", Support::Stubbed),
    ("GetBucketLocation", Support::Implemented),
    ("GetBucketLogging", Support::Stubbed),
    ("GetBucketMetadataConfiguration", Support::NotImplemented),
    (
        "GetBucketMetadataTableConfiguration",
        Support::NotImplemented,
    ),
    ("GetBucketMetricsConfiguration", Support::NotImplemented),
    ("GetBucketNotificationConfiguration", Support::Stubbed),
    ("GetBucketOwnershipControls", Support::Stubbed),
    ("GetBucketPolicy", Support::Implemented),
    ("GetBucketPolicyStatus", Support::Implemented),
    ("GetBucketReplication", Support::Stubbed),
    ("GetBucketRequestPayment", Support::Stubbed),
    ("GetBucketTagging", Support::Implemented),
    ("GetBucketVersioning", Support::Implemented),
    ("GetBucketWebsite", Support::Implemented),
    ("GetObject", Support::Implemented),
    ("GetObjectAcl", Support::Stubbed),
    ("GetObjectAnnotation", Support::NotImplemented),
    ("GetObjectAttributes", Support::Implemented),
    ("GetObjectLegalHold", Support::NotImplemented),
    ("GetObjectLockConfiguration", Support::Stubbed),
    ("GetObjectRetention", Support::NotImplemented),
    ("GetObjectTagging", Support::Implemented),
    ("GetObjectTorrent", Support::NotImplemented),
    ("GetPublicAccessBlock", Support::Implemented),
    ("HeadBucket", Support::Implemented),
    ("HeadObject", Support::Implemented),
    ("ListBucketAnalyticsConfigurations", Support::NotImplemented),
    (
        "ListBucketIntelligentTieringConfigurations",
        Support::NotImplemented,
    ),
    ("ListBucketInventoryConfigurations", Support::NotImplemented),
    ("ListBucketMetricsConfigurations", Support::NotImplemented),
    ("ListBuckets", Support::Implemented),
    ("ListDirectoryBuckets", Support::NotImplemented),
    ("ListMultipartUploads", Support::Implemented),
    ("ListObjectAnnotations", Support::NotImplemented),
    ("ListObjectVersions", Support::Implemented),
    ("ListObjects", Support::Implemented),
    ("ListObjectsV2", Support::Implemented),
    ("ListParts", Support::Implemented),
    ("ListenBucketNotification", Support::NotImplemented),
    ("PostObject", Support::Implemented),
    ("PutBucketAbac", Support::NotImplemented),
    ("PutBucketAccelerateConfiguration", Support::NotImplemented),
    ("PutBucketAcl", Support::Implemented),
    ("PutBucketAnalyticsConfiguration", Support::NotImplemented),
    ("PutBucketCors", Support::Implemented),
    ("PutBucketEncryption", Support::Implemented),
    (
        "PutBucketIntelligentTieringConfiguration",
        Support::NotImplemented,
    ),
    ("PutBucketInventoryConfiguration", Support::NotImplemented),
    ("PutBucketLifecycleConfiguration", Support::NotImplemented),
    ("PutBucketLogging", Support::NotImplemented),
    ("PutBucketMetricsConfiguration", Support::NotImplemented),
    (
        "PutBucketNotificationConfiguration",
        Support::NotImplemented,
    ),
    ("PutBucketOwnershipControls", Support::NotImplemented),
    ("PutBucketPolicy", Support::Implemented),
    ("PutBucketReplication", Support::NotImplemented),
    ("PutBucketRequestPayment", Support::NotImplemented),
    ("PutBucketTagging", Support::Implemented),
    ("PutBucketVersioning", Support::Implemented),
    ("PutBucketWebsite", Support::Implemented),
    ("PutObject", Support::Implemented),
    ("PutObjectAcl", Support::Implemented),
    ("PutObjectAnnotation", Support::NotImplemented),
    ("PutObjectLegalHold", Support::NotImplemented),
    ("PutObjectLockConfiguration", Support::NotImplemented),
    ("PutObjectRetention", Support::NotImplemented),
    ("PutObjectTagging", Support::Implemented),
    ("PutPublicAccessBlock", Support::Implemented),
    ("RenameObject", Support::NotImplemented),
    ("RestoreObject", Support::NotImplemented),
    ("SelectObjectContent", Support::NotImplemented),
    (
        "UpdateBucketMetadataAnnotationTableConfiguration",
        Support::NotImplemented,
    ),
    (
        "UpdateBucketMetadataInventoryTableConfiguration",
        Support::NotImplemented,
    ),
    (
        "UpdateBucketMetadataJournalTableConfiguration",
        Support::NotImplemented,
    ),
    ("UpdateObjectEncryption", Support::NotImplemented),
    ("UploadPart", Support::Implemented),
    ("UploadPartCopy", Support::Implemented),
    ("WriteGetObjectResponse", Support::NotImplemented),
];

pub fn support(op_name: &str) -> Option<Support> {
    OP_TABLE
        .binary_search_by(|(name, _)| (*name).cmp(op_name))
        .ok()
        .map(|i| OP_TABLE[i].1)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn table_covers_exactly_the_s3s_operations() {
        let listed: BTreeSet<&str> = include_str!("../s3s-ops.txt").lines().collect();
        let table: BTreeSet<&str> = OP_TABLE.iter().map(|(n, _)| *n).collect();
        assert_eq!(listed, table);
    }

    #[test]
    fn table_is_sorted_and_unique() {
        for pair in OP_TABLE.windows(2) {
            assert!(pair[0].0 < pair[1].0, "{} !< {}", pair[0].0, pair[1].0);
        }
    }

    #[test]
    fn plan_one_surface() {
        for op in [
            "CreateBucket",
            "DeleteBucket",
            "HeadBucket",
            "ListBuckets",
            "GetBucketLocation",
            "PutObject",
            "GetObject",
            "HeadObject",
            "DeleteObject",
            "ListObjectsV2",
        ] {
            assert_eq!(support(op), Some(Support::Implemented), "{op}");
        }
        assert_eq!(
            support("PutBucketLifecycleConfiguration"),
            Some(Support::NotImplemented)
        );
    }

    #[test]
    fn plan_two_surface() {
        for op in [
            "GetObjectTagging",
            "PutObjectTagging",
            "DeleteObjectTagging",
            "GetBucketTagging",
            "PutBucketTagging",
            "DeleteBucketTagging",
            "DeleteObjects",
            "ListObjects",
            "CreateMultipartUpload",
            "UploadPart",
            "AbortMultipartUpload",
            "ListParts",
            "ListMultipartUploads",
            "CompleteMultipartUpload",
            "GetObjectAttributes",
            "CopyObject",
            "UploadPartCopy",
        ] {
            assert_eq!(support(op), Some(Support::Implemented), "{op}");
        }
    }

    #[test]
    fn plan_three_surface() {
        for op in [
            "GetBucketVersioning",
            "ListObjectVersions",
            "PutBucketVersioning",
        ] {
            assert_eq!(support(op), Some(Support::Implemented), "{op}");
        }
        for op in [
            "PutObjectLockConfiguration",
            "PutObjectRetention",
            "PutObjectLegalHold",
            "PutBucketLifecycleConfiguration",
        ] {
            assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
        }
    }

    #[test]
    fn plan_four_surface() {
        for op in [
            "DeleteBucketPolicy",
            "DeletePublicAccessBlock",
            "GetBucketPolicy",
            "GetBucketPolicyStatus",
            "GetPublicAccessBlock",
            "PutBucketPolicy",
            "PutPublicAccessBlock",
        ] {
            assert_eq!(support(op), Some(Support::Implemented), "{op}");
        }
        assert_eq!(
            support("PutBucketOwnershipControls"),
            Some(Support::NotImplemented)
        );
    }

    #[test]
    fn plan_five_surface() {
        for op in [
            "DeleteBucketCors",
            "DeleteBucketWebsite",
            "GetBucketCors",
            "GetBucketWebsite",
            "PostObject",
            "PutBucketCors",
            "PutBucketWebsite",
        ] {
            assert_eq!(support(op), Some(Support::Implemented), "{op}");
        }
        for op in [
            "PutBucketLifecycleConfiguration",
            "PutBucketNotificationConfiguration",
            "RestoreObject",
        ] {
            assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
        }
    }

    #[test]
    fn plan_six_surface() {
        for op in [
            "DeleteBucketEncryption",
            "GetBucketEncryption",
            "PutBucketAcl",
            "PutBucketEncryption",
            "PutObjectAcl",
        ] {
            assert_eq!(support(op), Some(Support::Implemented), "{op}");
        }
        for op in [
            "GetBucketAccelerateConfiguration",
            "GetBucketAcl",
            "GetBucketLifecycleConfiguration",
            "GetBucketLogging",
            "GetBucketNotificationConfiguration",
            "GetBucketOwnershipControls",
            "GetBucketReplication",
            "GetBucketRequestPayment",
            "GetObjectAcl",
            "GetObjectLockConfiguration",
        ] {
            assert_eq!(support(op), Some(Support::Stubbed), "{op}");
        }
        for op in [
            "PutBucketOwnershipControls",
            "DeleteBucketOwnershipControls",
            "PutBucketLifecycleConfiguration",
            "DeleteBucketLifecycle",
            "PutBucketReplication",
            "PutObjectLockConfiguration",
            "PutBucketNotificationConfiguration",
            "PutBucketLogging",
            "PutBucketAccelerateConfiguration",
            "PutBucketRequestPayment",
            "RestoreObject",
            "SelectObjectContent",
            "ListBucketInventoryConfigurations",
        ] {
            assert_eq!(support(op), Some(Support::NotImplemented), "{op}");
        }
    }

    #[test]
    fn stubbed_operations_are_exactly_the_spec_list() {
        let stubbed: BTreeSet<&str> = OP_TABLE
            .iter()
            .filter(|(_, s)| *s == Support::Stubbed)
            .map(|(n, _)| *n)
            .collect();
        let spec = BTreeSet::from([
            "GetBucketAccelerateConfiguration",
            "GetBucketAcl",
            "GetBucketLifecycleConfiguration",
            "GetBucketLogging",
            "GetBucketNotificationConfiguration",
            "GetBucketOwnershipControls",
            "GetBucketReplication",
            "GetBucketRequestPayment",
            "GetObjectAcl",
            "GetObjectLockConfiguration",
        ]);
        assert_eq!(stubbed, spec);
    }
}
