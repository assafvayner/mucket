use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mucket_store::{ABORTED_UPLOAD_PURGE_BATCH, Store, StoreError};

/// How long an aborted upload id is remembered, so that a repeated AbortMultipartUpload answers
/// 204 as on AWS; afterwards it answers 404 NoSuchUpload again. AWS's own window is unknown.
pub const ABORTED_UPLOAD_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);

/// Removes every abort tombstone older than `ABORTED_UPLOAD_RETENTION` at `now`, batch by batch;
/// returns how many.
pub async fn purge_aborted_uploads(store: &Store, now: SystemTime) -> Result<u64, StoreError> {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let cutoff = UNIX_EPOCH + since_epoch.saturating_sub(ABORTED_UPLOAD_RETENTION);
    let mut total = 0;
    loop {
        let purged = store.purge_aborted_uploads(cutoff).await?;
        total += purged;
        if purged < u64::from(ABORTED_UPLOAD_PURGE_BATCH) {
            return Ok(total);
        }
    }
}

#[cfg(test)]
mod tests {
    use mucket_store::{ObjectMeta, StoreOptions};

    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 3600);

    #[tokio::test(flavor = "multi_thread")]
    async fn purge_keeps_the_retention_window() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path(),
            StoreOptions {
                fsync: false,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        let bucket = store.create_bucket("b").await.unwrap();
        let id = store
            .create_upload(&bucket, "k", ObjectMeta::default(), None, "root".to_owned())
            .await
            .unwrap()
            .upload_id;
        store.abort_upload(&bucket, "k", &id).await.unwrap();

        let now = SystemTime::now();
        assert_eq!(
            purge_aborted_uploads(&store, now + 6 * DAY).await.unwrap(),
            0
        );
        store.abort_upload(&bucket, "k", &id).await.unwrap();
        assert_eq!(
            purge_aborted_uploads(&store, now + 8 * DAY).await.unwrap(),
            1
        );
        assert!(matches!(
            store.abort_upload(&bucket, "k", &id).await,
            Err(StoreError::NoSuchUpload)
        ));
    }
}
