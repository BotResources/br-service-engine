use crate::blobs::{Blob, BlobHandle, BlobParts, BlobRef, Blobs, Sha256Digest, UploadExpectation};
use crate::erase::PersonId;
use crate::error::EngineError;
use crate::pipeline::ops::Ops;

impl<'a> Ops<'a> {
    pub fn blob<B: Blobs>(
        &mut self,
        file_name: impl Into<String>,
        content_type: impl Into<String>,
    ) -> Result<Blob, EngineError> {
        self.stage_blob::<B>(file_name.into(), content_type.into(), None, None)
    }

    pub fn blob_owned<B: Blobs>(
        &mut self,
        file_name: impl Into<String>,
        content_type: impl Into<String>,
        owner: PersonId,
    ) -> Result<Blob, EngineError> {
        self.stage_blob::<B>(file_name.into(), content_type.into(), Some(owner), None)
    }

    pub fn blob_verified<B: Blobs>(
        &mut self,
        file_name: impl Into<String>,
        content_type: impl Into<String>,
        expect: UploadExpectation,
    ) -> Result<Blob, EngineError> {
        self.stage_blob::<B>(file_name.into(), content_type.into(), None, Some(expect))
    }

    pub fn blob_owned_verified<B: Blobs>(
        &mut self,
        file_name: impl Into<String>,
        content_type: impl Into<String>,
        owner: PersonId,
        expect: UploadExpectation,
    ) -> Result<Blob, EngineError> {
        self.stage_blob::<B>(
            file_name.into(),
            content_type.into(),
            Some(owner),
            Some(expect),
        )
    }

    /// Opens an upload in parts of an object of `expect.size` bytes, one part per digest in
    /// `parts`, each of the kind's part size but the last. The engine completes the upload
    /// itself once every part is stored, then reads the whole object and promotes the row only
    /// when its size and SHA-256 match `expect`.
    pub async fn blob_parts<B: Blobs>(
        &mut self,
        file_name: impl Into<String>,
        content_type: impl Into<String>,
        expect: UploadExpectation,
        parts: Vec<Sha256Digest>,
    ) -> Result<BlobParts, EngineError> {
        self.stage_parts::<B>(file_name.into(), content_type.into(), None, expect, parts)
            .await
    }

    pub async fn blob_owned_parts<B: Blobs>(
        &mut self,
        file_name: impl Into<String>,
        content_type: impl Into<String>,
        owner: PersonId,
        expect: UploadExpectation,
        parts: Vec<Sha256Digest>,
    ) -> Result<BlobParts, EngineError> {
        self.stage_parts::<B>(
            file_name.into(),
            content_type.into(),
            Some(owner),
            expect,
            parts,
        )
        .await
    }

    async fn stage_parts<B: Blobs>(
        &mut self,
        file_name: String,
        content_type: String,
        owner: Option<PersonId>,
        expect: UploadExpectation,
        parts: Vec<Sha256Digest>,
    ) -> Result<BlobParts, EngineError> {
        let handle = self.blob_handle()?;
        handle
            .stage_parts::<B>(
                &mut self.staged.blob_ops,
                file_name,
                content_type,
                owner,
                expect,
                parts,
            )
            .await
    }

    pub fn release_blob(&mut self, reference: BlobRef) -> Result<(), EngineError> {
        let handle = self.blob_handle()?;
        handle.release(&mut self.staged.blob_ops, reference, self.now);
        Ok(())
    }

    fn stage_blob<B: Blobs>(
        &mut self,
        file_name: String,
        content_type: String,
        owner: Option<PersonId>,
        expect: Option<UploadExpectation>,
    ) -> Result<Blob, EngineError> {
        let handle = self.blob_handle()?;
        handle.stage::<B>(
            &mut self.staged.blob_ops,
            file_name,
            content_type,
            owner,
            expect,
        )
    }

    pub(super) fn blob_handle(&self) -> Result<&'a BlobHandle, EngineError> {
        self.blobs.ok_or_else(|| {
            EngineError::Blob(
                "no object storage is configured; call EngineConfig::with_blob_storage and \
                 register_blobs"
                    .into(),
            )
        })
    }
}
