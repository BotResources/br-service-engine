//! The reaper's step for a pending row uploaded in parts: complete the upload, read the whole
//! object outside any pipeline transaction, and promote the row only when its size and SHA-256
//! match the expectation. A row that never completed is aborted after `orphan_after`.

use sqlx::PgPool;
use uuid::Uuid;

use super::{BlobReaper, ReaperRound};
use crate::blobs::UploadExpectation;
use crate::blobs::assemble::{Assembly, PendingParts, advance};
use crate::blobs::head::{BlobHead, BlobState};
use crate::blobs::promotion::verify_read;
use crate::blobs::store::BlobStore;
use crate::error::EngineError;
use crate::schema::TABLE_BLOB;

/// The columns of a pending row the reaper read.
pub(super) struct PendingRow<'r> {
    pub id: Uuid,
    pub object_key: &'r str,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub expected: Option<UploadExpectation>,
}

impl BlobReaper {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn advance_parts(
        &self,
        pg: &PgPool,
        store: &BlobStore,
        kind: &'static str,
        cutoff: chrono::DateTime<chrono::Utc>,
        row: &PendingRow<'_>,
        parts: &PendingParts,
        round: &mut ReaperRound,
    ) -> Result<(), EngineError> {
        if store.object().head(row.object_key).await?.is_none() {
            match advance(store.object(), row.object_key, parts).await? {
                Assembly::Completed => round.completed += 1,
                Assembly::Waiting => {
                    if row.created_at < cutoff {
                        store
                            .object()
                            .abort_multipart(row.object_key, &parts.upload_id)
                            .await?;
                        self.reap_incomplete(pg, row.id, round).await?;
                    }
                    return Ok(());
                }
                Assembly::Gone => {
                    let landed_meanwhile = store.object().head(row.object_key).await?.is_some();
                    if row.created_at < cutoff && !landed_meanwhile {
                        self.reap_incomplete(pg, row.id, round).await?;
                    }
                    return Ok(());
                }
                Assembly::Broken(reason) => {
                    return self
                        .fail_and_delete(pg, store, row.id, row.object_key, reason, round)
                        .await;
                }
            }
        }
        self.verify_whole(pg, store, kind, row, round).await
    }

    async fn verify_whole(
        &self,
        pg: &PgPool,
        store: &BlobStore,
        kind: &'static str,
        row: &PendingRow<'_>,
        round: &mut ReaperRound,
    ) -> Result<(), EngineError> {
        let Some((size, sha256)) = store.object().read_digest(row.object_key).await? else {
            return Ok(());
        };
        if let Err(reason) = verify_read(size, &sha256, row.expected.as_ref()) {
            return self
                .fail_and_delete(pg, store, row.id, row.object_key, reason, round)
                .await;
        }
        let etag = store
            .object()
            .head(row.object_key)
            .await?
            .map(|object| object.etag)
            .unwrap_or_default();
        let head = BlobHead {
            state: BlobState::Uploaded,
            expected: row.expected,
            size,
            etag,
            sha256: Some(sha256),
        };
        self.promote_one(pg, store, kind, row.id, row.object_key, &head, round)
            .await
    }

    async fn reap_incomplete(
        &self,
        pg: &PgPool,
        id: Uuid,
        round: &mut ReaperRound,
    ) -> Result<(), EngineError> {
        let done = sqlx::query(&format!(
            "DELETE FROM {TABLE_BLOB} WHERE id = $1 AND state = 'pending'"
        ))
        .bind(id)
        .execute(pg)
        .await?;
        round.reaped_incomplete += done.rows_affected();
        Ok(())
    }
}
