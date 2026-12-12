use std::any::TypeId;
use std::sync::Arc;

use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::blobs::Sha256Digest;
use crate::blobs::parts::{self, BlobParts, PartUpload};
use crate::blobs::store::{BlobRowOp, BlobStore, PartsRow, ReferenceRow};
use crate::blobs::{BlobPolicy, BlobRef, Blobs, UploadExpectation, UploadUrl};
use crate::erase::PersonId;
use crate::error::EngineError;
use crate::time::Timestamp;

pub struct Blob {
    reference: BlobRef,
    upload_url: UploadUrl,
}

impl Blob {
    pub fn reference(&self) -> BlobRef {
        self.reference
    }

    pub fn upload_url(&self) -> UploadUrl {
        self.upload_url.clone()
    }
}

pub(crate) type Kinds = Arc<Vec<(TypeId, &'static str, BlobPolicy)>>;

#[derive(Clone)]
pub(crate) struct BlobHandle {
    kinds: Kinds,
    store: Arc<OnceCell<BlobStore>>,
}

impl BlobHandle {
    pub(crate) fn new(kinds: Kinds, store: Arc<OnceCell<BlobStore>>) -> Self {
        Self { kinds, store }
    }

    pub(crate) fn store(&self) -> Result<&BlobStore, EngineError> {
        self.store.get().ok_or_else(|| {
            EngineError::Blob(
                "the object-storage bucket is not bound yet; run() binds it at boot".into(),
            )
        })
    }

    pub(crate) fn kind_named(&self, kind: &str) -> Option<&'static str> {
        self.kinds
            .iter()
            .find(|(_, name, _)| *name == kind)
            .map(|(_, name, _)| *name)
    }

    pub(crate) async fn delete_after_commit(&self, object_keys: &[String]) {
        if object_keys.is_empty() {
            return;
        }
        let store = match self.store() {
            Ok(store) => store,
            Err(error) => {
                tracing::warn!(
                    reason = %crate::chain::describe(&error),
                    "failed blob objects could not be deleted after the mutation committed; \
                     the reaper deletes them with their failed rows after orphan_after"
                );
                return;
            }
        };
        for object_key in object_keys {
            if let Err(error) = store.object().delete_object(object_key).await {
                tracing::warn!(
                    reason = %crate::chain::describe(&error),
                    "a failed blob object could not be deleted after the mutation committed; \
                     the reaper deletes it with its failed row after orphan_after"
                );
            }
        }
    }

    fn policy_of<B: Blobs>(&self) -> Result<BlobPolicy, EngineError> {
        self.kinds
            .iter()
            .find(|(type_id, _, _)| *type_id == TypeId::of::<B>())
            .map(|(_, _, policy)| *policy)
            .ok_or(EngineError::BlobKindUnregistered { kind: B::KIND })
    }

    pub(crate) fn stage<B: Blobs>(
        &self,
        ops: &mut Vec<BlobRowOp>,
        file_name: String,
        content_type: String,
        owner: Option<PersonId>,
        expect: Option<UploadExpectation>,
    ) -> Result<Blob, EngineError> {
        let policy = self.policy_of::<B>()?;
        if let Some(expect) = &expect
            && expect.size > policy.max_bytes
        {
            return Err(EngineError::BlobOverPolicy {
                kind: B::KIND,
                size: expect.size,
                max_bytes: policy.max_bytes,
            });
        }
        let kind = B::KIND;
        let store = self.store()?;
        let id = Uuid::now_v7();
        let object_key = format!("{}/{}/{}", store.service(), kind, id);
        let expect_ref = expect.as_ref().map(|expect| (expect.size, &expect.sha256));
        let upload_url =
            store.presign_upload(&object_key, policy.max_bytes, &content_type, expect_ref)?;
        ops.push(BlobRowOp::Insert(Box::new(ReferenceRow {
            id,
            object_key,
            kind: kind.to_string(),
            service: store.service().to_string(),
            content_type,
            file_name,
            owner: owner.map(|person| person.as_uuid()),
            expected_size: expect.map(|expect| expect.size as i64),
            expected_sha256: expect.map(|expect| *expect.sha256.as_bytes()),
            parts: None,
        })));
        Ok(Blob {
            reference: BlobRef(id),
            upload_url,
        })
    }

    /// Opens a multipart upload in the store and stages the reference row that waits on it.
    /// The upload is opened before the transaction commits: when it rolls back, the store's
    /// own expiry of stale uploads frees the upload no row names.
    pub(crate) async fn stage_parts<B: Blobs>(
        &self,
        ops: &mut Vec<BlobRowOp>,
        file_name: String,
        content_type: String,
        owner: Option<PersonId>,
        expect: UploadExpectation,
        digests: Vec<Sha256Digest>,
    ) -> Result<BlobParts, EngineError> {
        let policy = self.policy_of::<B>()?;
        parts::plan(B::KIND, &policy, &expect, &digests)?;
        let kind = B::KIND;
        let store = self.store()?;
        let id = Uuid::now_v7();
        let object_key = format!("{}/{}/{}", store.service(), kind, id);
        let upload_id = store
            .object()
            .create_multipart(&object_key, &content_type)
            .await?;
        let uploads = digests
            .iter()
            .enumerate()
            .map(|(index, digest)| {
                let number = index as u64 + 1;
                let size = parts::part_size(expect.size, policy.part_bytes, number);
                let url = store.object().presign_part(
                    &object_key,
                    &upload_id,
                    number as u16,
                    size,
                    digest,
                );
                PartUpload::new(number as u16, size, url, *digest)
            })
            .collect();
        ops.push(BlobRowOp::Insert(Box::new(ReferenceRow {
            id,
            object_key,
            kind: kind.to_string(),
            service: store.service().to_string(),
            content_type,
            file_name,
            owner: owner.map(|person| person.as_uuid()),
            expected_size: Some(expect.size as i64),
            expected_sha256: Some(*expect.sha256.as_bytes()),
            parts: Some(PartsRow {
                upload_id,
                part_bytes: policy.part_bytes as i64,
                part_sha256: parts::pack(&digests),
            }),
        })));
        Ok(BlobParts::new(BlobRef(id), policy.part_bytes, uploads))
    }

    pub(crate) fn release(&self, ops: &mut Vec<BlobRowOp>, reference: BlobRef, at: Timestamp) {
        ops.push(BlobRowOp::Orphan(reference, at));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::blobs::Sha256Digest;

    struct TinyKind;

    impl Blobs for TinyKind {
        const KIND: &'static str = "tiny";
    }

    fn handle(max_bytes: u64) -> BlobHandle {
        let kinds: Kinds = Arc::new(vec![(
            TypeId::of::<TinyKind>(),
            TinyKind::KIND,
            BlobPolicy::new(max_bytes, Duration::from_secs(60)),
        )]);
        BlobHandle::new(kinds, Arc::new(OnceCell::new()))
    }

    #[test]
    fn an_expectation_over_the_policy_ceiling_is_refused_at_stage_before_any_presign() {
        let handle = handle(16);
        let mut ops = Vec::new();
        let expect = UploadExpectation::new(64, Sha256Digest::from_bytes([0u8; 32]));
        let error = match handle.stage::<TinyKind>(
            &mut ops,
            "big.bin".into(),
            "application/octet-stream".into(),
            None,
            Some(expect),
        ) {
            Ok(_) => panic!("an over-ceiling expectation must be refused, not staged"),
            Err(error) => error,
        };
        assert!(
            matches!(
                error,
                EngineError::BlobOverPolicy { kind, size, max_bytes }
                    if kind == "tiny" && size == 64 && max_bytes == 16
            ),
            "the stage refuses with BlobOverPolicy carrying the kind, size and ceiling: {error:?}",
        );
        assert!(
            ops.is_empty(),
            "no reference row is staged and no upload URL is minted when the ceiling refuses",
        );
    }
}
