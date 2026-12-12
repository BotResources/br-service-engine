//! Completing an upload in parts, shared by the reaper and `Mutation::promote_blob`.

use crate::blobs::expect::Sha256Digest;
use crate::blobs::object::ObjectStore;
use crate::blobs::object_parts::Completion;
use crate::blobs::parts::{completion_body, ready_to_complete, unpack};
use crate::error::EngineError;

/// The multipart upload a pending row waits on, as the row records it.
#[derive(Debug, Clone)]
pub(crate) struct PendingParts {
    pub upload_id: String,
    pub size: u64,
    pub part_bytes: u64,
    pub digests: Vec<Sha256Digest>,
}

impl PendingParts {
    /// Reads the multipart columns of a row; `None` for a row uploaded in one request.
    pub(crate) fn from_columns(
        upload_id: Option<String>,
        expected_size: Option<i64>,
        part_bytes: Option<i64>,
        part_sha256: Option<Vec<u8>>,
    ) -> Result<Option<Self>, EngineError> {
        let Some(upload_id) = upload_id else {
            return Ok(None);
        };
        match (expected_size, part_bytes, part_sha256) {
            (Some(size), Some(part_bytes), Some(digests)) if size >= 0 && part_bytes > 0 => {
                Ok(Some(Self {
                    upload_id,
                    size: size as u64,
                    part_bytes: part_bytes as u64,
                    digests: unpack(&digests)?,
                }))
            }
            _ => Err(EngineError::Blob(format!(
                "the blob row of multipart upload {upload_id} lacks its expected size, part size \
                 or part digests"
            ))),
        }
    }
}

/// Where an upload in parts stands once the engine tried to complete it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Assembly {
    /// A planned part is not in the store yet.
    Waiting,
    /// This call completed the upload: the object exists.
    Completed,
    /// The store knows no such upload (completed earlier, aborted or expired).
    Gone,
    /// The stored parts cannot complete the plan, or the store refused the completion; the row
    /// fails with this reason.
    Broken(String),
}

/// Completes the upload when the store holds every planned part at its planned size.
pub(crate) async fn advance(
    store: &ObjectStore,
    object_key: &str,
    pending: &PendingParts,
) -> Result<Assembly, EngineError> {
    let Some(stored) = store.list_parts(object_key, &pending.upload_id).await? else {
        return Ok(Assembly::Gone);
    };
    let ready = match ready_to_complete(pending.size, pending.part_bytes, &pending.digests, &stored)
    {
        Ok(Some(ready)) => ready,
        Ok(None) => return Ok(Assembly::Waiting),
        Err(reason) => return Ok(Assembly::Broken(reason)),
    };
    match store
        .complete_multipart(object_key, &pending.upload_id, completion_body(&ready))
        .await?
    {
        Completion::Completed => Ok(Assembly::Completed),
        Completion::UnknownUpload => Ok(Assembly::Gone),
        Completion::Refused(code) => Ok(Assembly::Broken(format!("completion_refused:{code}"))),
    }
}
