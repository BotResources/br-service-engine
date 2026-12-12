//! An attachment uploaded in parts: the mutation opens the upload, the client sends the parts,
//! `promote_doc` completes the upload and the reaper reads the object before it promotes it.

use std::time::Duration;

use futures_util::future::BoxFuture;
use serde::Deserialize;
use service_engine::blobs::{Sha256Digest, UploadExpectation};
use service_engine::nats::Nats;
use service_engine::pipeline::{Mutation, MutationInput, OneShot};
use service_engine::{BlobConfig, BlobParts, BlobPolicy, Engine, ReadinessHandle};
use uuid::Uuid;

use crate::infra::TestDb;
use crate::sample::blob::{Attachment, DocRow};
use crate::sample::blob_promote::{PromoteDoc, promote_doc};
use crate::sample::blob_verified::impact_doc_on_upload;
use crate::sample::blob_view::{Doc, DocProjector};
use crate::sample::engine::engine_config;
use crate::sample::pipeline::SampleFault;
use crate::sample::principal::{SamplePrincipal, SamplePrincipalResolver};

#[derive(Debug, Deserialize)]
pub struct AttachDocInParts {
    pub id: Uuid,
    pub tenant: Uuid,
    pub name: String,
    pub size: u64,
    pub sha256_hex: String,
    pub parts_hex: Vec<String>,
}

impl MutationInput for AttachDocInParts {
    type Output = OneShot<BlobParts>;
    type Error = SampleFault;
    const NAME: &'static str = "attach_doc_in_parts";
}

pub fn attach_doc_in_parts<'m>(
    cx: &'m mut Mutation<'m, SamplePrincipal>,
    input: AttachDocInParts,
) -> BoxFuture<'m, Result<OneShot<BlobParts>, SampleFault>> {
    Box::pin(async move {
        let sha256 = Sha256Digest::from_hex(&input.sha256_hex)?;
        let parts = input
            .parts_hex
            .iter()
            .map(|hex| Sha256Digest::from_hex(hex))
            .collect::<Result<Vec<_>, _>>()?;
        let blob = cx
            .blob_parts::<Attachment>(
                input.name.clone(),
                "application/octet-stream",
                UploadExpectation::new(input.size, sha256),
                parts,
            )
            .await?;
        let doc = DocRow {
            id: input.id,
            tenant_id: input.tenant,
            name: input.name,
            blob_ref: Some(blob.reference().as_uuid()),
        };
        cx.create(&doc).await?;
        cx.impact_caused::<Doc, _>(&doc.id, "attached")?;
        Ok(OneShot(blob))
    })
}

pub async fn boot_blob_parts_engine(
    db: &TestDb,
    nats: Nats,
    channel: &str,
    pod: &str,
    blob: BlobConfig,
    policy: BlobPolicy,
    reaper_interval: Duration,
) -> Engine<SamplePrincipal> {
    let mut engine = Engine::boot(
        engine_config(channel, pod)
            .with_blob_storage(blob)
            .with_blob_reaper_interval(reaper_interval),
        db.app_pool().clone(),
        nats,
        ReadinessHandle::ready(),
    )
    .await
    .expect("the blob-parts engine boots under the low-privilege app role");
    engine
        .register_principal_resolver(SamplePrincipalResolver)
        .expect("register the principal resolver");
    engine
        .register_projector(DocProjector)
        .expect("register the doc projector");
    engine
        .register_blobs::<Attachment>(policy)
        .expect("register the attachment blob kind");
    engine
        .register_mutation::<AttachDocInParts, _>(attach_doc_in_parts)
        .expect("register the attach-in-parts mutation");
    engine
        .register_mutation::<PromoteDoc, _>(promote_doc)
        .expect("register the promote mutation");
    engine
        .register_post_upload_policy::<Attachment, _>(impact_doc_on_upload)
        .expect("register the impacting post-upload policy");
    engine
        .require_post_upload_policy::<Attachment>()
        .expect("declare the upload seam");
    engine
}
