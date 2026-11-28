use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mucket_store::{Store, StoreError};

/// How long an expired STS session is kept, so that late requests are answered `ExpiredToken`:
/// the longest presigned URL (Decision 6).
pub const SESSION_RETENTION: Duration = Duration::from_secs(7 * 24 * 3600);
/// `Store::purge_expired_sessions` removes at most this many per call.
const PURGE_BATCH: u64 = 1000;

/// Sessions that expired strictly before this instant are purged.
pub fn session_purge_cutoff(now: SystemTime) -> SystemTime {
    let since_epoch = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    UNIX_EPOCH + since_epoch.saturating_sub(SESSION_RETENTION)
}

/// Removes every session that expired more than `SESSION_RETENTION` before `now`, batch by batch;
/// returns how many.
pub async fn purge_expired_sessions(store: &Store, now: SystemTime) -> Result<u64, StoreError> {
    let cutoff = session_purge_cutoff(now);
    let mut total = 0;
    loop {
        let purged = store.purge_expired_sessions(cutoff).await?;
        total += purged;
        if purged < PURGE_BATCH {
            return Ok(total);
        }
    }
}

#[cfg(test)]
mod tests {

    use mucket_store::{NewSession, SessionOwner, StoreOptions};

    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 3600);

    #[test]
    fn session_purge_cutoff_is_seven_days() {
        assert_eq!(session_purge_cutoff(UNIX_EPOCH + 8 * DAY), UNIX_EPOCH + DAY);
        assert_eq!(session_purge_cutoff(UNIX_EPOCH + DAY), UNIX_EPOCH);
    }

    fn session(id: String, expires: SystemTime) -> NewSession {
        NewSession {
            access_key_id: id,
            secret_key: "secret".to_owned(),
            token_sha256: [0; 32],
            expires,
            owner: SessionOwner::User {
                name: "alice".to_owned(),
            },
            session_policy: None,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn purge_loops_over_batches_and_keeps_the_retention_window() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(
            dir.path(),
            StoreOptions {
                fsync: false,
                ..StoreOptions::default()
            },
        )
        .unwrap();
        store.create_user("alice", "AIDAALICE").await.unwrap();
        let now = UNIX_EPOCH + 100 * DAY;
        let cutoff = session_purge_cutoff(now);
        let old = 2 * PURGE_BATCH + 1;
        for i in 0..old {
            store
                .create_session(session(format!("ASIAOLD{i}"), now - 8 * DAY))
                .await
                .unwrap();
        }
        let kept = [
            ("ASIAATCUTOFF", cutoff),
            ("ASIASIXDAYS", now - 6 * DAY),
            ("ASIALIVE", now + DAY),
        ];
        store
            .create_session(session(
                "ASIAJUSTBEFORE".to_owned(),
                cutoff - Duration::from_millis(1),
            ))
            .await
            .unwrap();
        for (id, expires) in kept {
            store
                .create_session(session(id.to_owned(), expires))
                .await
                .unwrap();
        }

        assert_eq!(purge_expired_sessions(&store, now).await.unwrap(), old + 1);
        for i in [0, PURGE_BATCH, old - 1] {
            let id = format!("ASIAOLD{i}");
            assert!(store.credential(&id).await.unwrap().is_none(), "{id}");
        }
        assert!(store.credential("ASIAJUSTBEFORE").await.unwrap().is_none());
        for (id, _) in kept {
            assert!(store.credential(id).await.unwrap().is_some(), "{id}");
        }
        assert_eq!(purge_expired_sessions(&store, now).await.unwrap(), 0);
    }
}
