//! s286 — a blob uploaded in parts (engine 0.6). The mutation opens a multipart upload and hands
//! out one presigned `PUT` per part with the part's SHA-256 signed in; the store refuses other
//! bytes. `promote_blob` completes the upload, the reaper reads the whole object and promotes
//! the row only when its size and SHA-256 match; an upload that never completes is aborted.

#[allow(dead_code)]
mod engine_twin;

use std::time::Duration;

use conformance_service_engine::infra::{TestDb, TestMinio, TestNats};
use conformance_service_engine::sample::render::member;
use conformance_service_engine::sample::{AttachDocInParts, PromoteDoc, boot_blob_parts_engine};
use engine_twin::await_ready;
use service_engine::blobs::{BlobState, Disposition, MIN_PART_BYTES, Sha256Digest};
use service_engine::pipeline::MutationExecutor;
use service_engine::{
    BlobConfig, BlobParts, BlobPolicy, BlobPromotion, BlobReader, BlobRef, OneShot, PartUpload,
};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

const PART: u64 = MIN_PART_BYTES;

fn digest(bytes: &[u8]) -> Sha256Digest {
    Sha256Digest::from_bytes(Sha256::digest(bytes).into())
}

/// Two whole parts and a short last one.
fn payload() -> Vec<u8> {
    (0..(2 * PART + 1024 * 1024))
        .map(|index| (index % 251) as u8)
        .collect()
}

fn part_digests(bytes: &[u8]) -> Vec<String> {
    bytes
        .chunks(PART as usize)
        .map(|chunk| digest(chunk).to_hex())
        .collect()
}

struct Fixture {
    db: TestDb,
    _nats: TestNats,
    minio: TestMinio,
    bucket: String,
    pool: PgPool,
    tenant: Uuid,
    http: reqwest::Client,
    executor: MutationExecutor<conformance_service_engine::sample::principal::SamplePrincipal>,
    reader: BlobReader,
    shutdown: std::sync::Arc<tokio::sync::Notify>,
    running: tokio::task::JoinHandle<Result<(), service_engine::error::EngineError>>,
}

impl Fixture {
    async fn start(name: &str, configure: impl FnOnce(BlobConfig) -> BlobConfig) -> Self {
        Self::start_with(name, configure, Duration::from_secs(3600)).await
    }

    async fn start_with(
        name: &str,
        configure: impl FnOnce(BlobConfig) -> BlobConfig,
        orphan_after: Duration,
    ) -> Self {
        let db = TestDb::fresh().await;
        let nats = TestNats::spawn().await;
        nats.provision().await;
        let minio = TestMinio::spawn().await;
        let bucket = format!("se-{name}-{}", Uuid::now_v7().simple());
        minio.create_bucket(&bucket).await;
        let pool = db.app_pool().clone();
        let policy = BlobPolicy::new(8 * PART, orphan_after).with_part_bytes(PART);
        let engine = boot_blob_parts_engine(
            &db,
            nats.nats().await,
            &format!("se_{name}"),
            &format!("pod-{name}"),
            configure(minio.config(&bucket)),
            policy,
            Duration::from_millis(200),
        )
        .await;
        let readiness = engine.readiness();
        let shutdown = engine.shutdown_handle();
        let executor = engine.mutation_executor();
        let reader = engine.blob_reader();
        let running = tokio::spawn(engine.run());
        await_ready(&readiness).await;
        Self {
            db,
            _nats: nats,
            minio,
            bucket,
            pool,
            tenant: Uuid::now_v7(),
            http: reqwest::Client::new(),
            executor,
            reader,
            shutdown,
            running,
        }
    }

    async fn attach(
        &self,
        size: u64,
        sha256_hex: String,
        parts_hex: Vec<String>,
    ) -> (Uuid, Uuid, BlobParts) {
        let principal = member(&self.pool, Uuid::now_v7(), self.tenant).await;
        let doc = Uuid::now_v7();
        let parts: OneShot<BlobParts> = self
            .executor
            .run::<AttachDocInParts>(
                principal,
                AttachDocInParts {
                    id: doc,
                    tenant: self.tenant,
                    name: "dossier.zip".to_string(),
                    size,
                    sha256_hex,
                    parts_hex,
                },
            )
            .await
            .expect("the attach-in-parts mutation commits");
        let parts = parts.into_inner();
        (doc, parts.reference().as_uuid(), parts)
    }

    async fn put(
        &self,
        part: &PartUpload,
        bytes: Vec<u8>,
        signed_header: bool,
    ) -> reqwest::StatusCode {
        let mut request = self.http.put(part.url()).body(bytes);
        if signed_header {
            for (name, value) in part.headers() {
                request = request.header(name, value);
            }
        }
        request.send().await.expect("PUT a part").status()
    }

    async fn promote(&self, doc: Uuid) -> BlobPromotion {
        let principal = member(&self.pool, Uuid::now_v7(), self.tenant).await;
        self.executor
            .run::<PromoteDoc>(
                principal,
                PromoteDoc {
                    doc,
                    swallow_error: false,
                },
            )
            .await
            .expect("the promote mutation commits")
    }

    async fn row(&self, reference: Uuid) -> Option<(String, Option<String>, Option<Vec<u8>>)> {
        sqlx::query_as("SELECT state, failed_reason, sha256 FROM service_engine.blob WHERE id = $1")
            .bind(reference)
            .fetch_optional(&self.pool)
            .await
            .expect("read the blob row")
    }

    async fn settle(&self, reference: Uuid, wanted: Option<&str>) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let state = self.row(reference).await.map(|row| row.0);
            if state.as_deref() == wanted {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "blob {reference} never reached {wanted:?}, still {state:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn object_key(&self, reference: Uuid) -> String {
        sqlx::query_scalar("SELECT object_key FROM service_engine.blob WHERE id = $1")
            .bind(reference)
            .fetch_one(&self.pool)
            .await
            .expect("read the object key")
    }

    async fn finish(self) {
        self.shutdown.notify_one();
        self.running.await.expect("join").expect("run returns Ok");
        drop(self.minio);
        self.db.cleanup().await;
    }
}

#[tokio::test]
async fn s286a_parts_land_are_completed_read_whole_and_promoted_once() {
    let fx = Fixture::start("s286a", |config| config).await;
    let bytes = payload();
    let (doc, reference, parts) = fx
        .attach(
            bytes.len() as u64,
            digest(&bytes).to_hex(),
            part_digests(&bytes),
        )
        .await;
    assert_eq!(parts.part_bytes(), PART);
    assert_eq!(parts.parts().len(), 3);
    assert_eq!(
        parts.parts()[2].size(),
        1024 * 1024,
        "only the last part is shorter"
    );

    for (part, chunk) in parts
        .parts()
        .iter()
        .zip(bytes.chunks(PART as usize))
        .take(2)
    {
        let status = fx.put(part, chunk.to_vec(), true).await;
        assert!(
            status.is_success(),
            "part {} lands: {status}",
            part.number()
        );
    }
    assert_eq!(
        fx.promote(doc).await,
        BlobPromotion::NotLanded,
        "a missing part leaves the upload open"
    );
    assert!(
        fx.reader
            .head(BlobRef(reference))
            .await
            .expect("head")
            .is_none(),
        "head reports nothing for a pending upload in parts"
    );
    let last = &parts.parts()[2];
    let status = fx
        .put(last, bytes[(2 * PART) as usize..].to_vec(), true)
        .await;
    assert!(status.is_success(), "the last part lands: {status}");

    assert_eq!(
        fx.promote(doc).await,
        BlobPromotion::NotLanded,
        "promote_blob completes the upload but never promotes before the whole read"
    );
    assert!(
        fx.minio
            .object_exists(&fx.bucket, &fx.object_key(reference).await)
            .await,
        "the mutation completed the upload"
    );
    assert!(
        fx.reader
            .download_url(BlobRef(reference), Disposition::Attachment)
            .await
            .expect("download")
            .is_none(),
        "no download before the read matched"
    );

    fx.settle(reference, Some("uploaded")).await;
    let (_, _, recorded) = fx.row(reference).await.expect("the row stays");
    assert_eq!(
        recorded.as_deref(),
        Some(digest(&bytes).as_bytes().as_slice()),
        "the row records the SHA-256 of the whole object, not the store's composite checksum"
    );
    let head = fx
        .reader
        .head(BlobRef(reference))
        .await
        .expect("head")
        .expect("landed");
    assert_eq!(head.state, BlobState::Uploaded);
    assert_eq!(head.verified(), Some(true));

    let url = fx
        .reader
        .download_url(BlobRef(reference), Disposition::Attachment)
        .await
        .expect("download")
        .expect("an uploaded blob downloads");
    let fetched = fx
        .http
        .get(url.as_str())
        .send()
        .await
        .expect("GET")
        .bytes()
        .await
        .expect("body");
    assert_eq!(
        digest(&fetched),
        digest(&bytes),
        "the bytes come back whole"
    );

    assert_eq!(fx.promote(doc).await, BlobPromotion::AlreadyUploaded);
    fx.finish().await;
}

#[tokio::test]
async fn s286b_the_store_refuses_a_part_with_other_bytes_or_without_its_signed_checksum() {
    let fx = Fixture::start("s286b", |config| config).await;
    let bytes = payload();
    let (_, reference, parts) = fx
        .attach(
            bytes.len() as u64,
            digest(&bytes).to_hex(),
            part_digests(&bytes),
        )
        .await;
    let first = &parts.parts()[0];
    let mut tampered = bytes[..PART as usize].to_vec();
    tampered[0] ^= 0xff;
    let status = fx.put(first, tampered, true).await;
    assert!(
        status.is_client_error(),
        "other bytes are refused: {status}"
    );
    let status = fx.put(first, bytes[..PART as usize].to_vec(), false).await;
    assert!(
        status.is_client_error(),
        "a part without its signed checksum is refused: {status}"
    );
    assert_eq!(
        fx.row(reference).await.map(|row| row.0).as_deref(),
        Some("pending")
    );
    fx.finish().await;
}

#[tokio::test]
async fn s286c_a_whole_object_whose_sha256_differs_from_the_expectation_fails_and_is_deleted() {
    let fx = Fixture::start("s286c", |config| config).await;
    let bytes = payload();
    let wrong = Sha256Digest::from_bytes([0u8; 32]).to_hex();
    let (doc, reference, parts) = fx
        .attach(bytes.len() as u64, wrong, part_digests(&bytes))
        .await;
    for (part, chunk) in parts.parts().iter().zip(bytes.chunks(PART as usize)) {
        assert!(fx.put(part, chunk.to_vec(), true).await.is_success());
    }
    assert_eq!(fx.promote(doc).await, BlobPromotion::NotLanded);
    let key = fx.object_key(reference).await;
    fx.settle(reference, Some("failed")).await;
    let (_, reason, _) = fx.row(reference).await.expect("the failed row stays");
    assert_eq!(reason.as_deref(), Some("sha256_mismatch"));
    assert_eq!(
        fx.reader.head(BlobRef(reference)).await.expect("head"),
        None,
        "a failed row has no object to report"
    );
    assert_eq!(
        fx.reader.state(BlobRef(reference)).await.expect("state"),
        Some(BlobState::Failed),
        "the state tells a failed upload from one still to come"
    );
    assert!(
        !fx.minio.object_exists(&fx.bucket, &key).await,
        "the object is deleted"
    );
    fx.finish().await;
}

#[tokio::test]
async fn s286d_an_upload_that_never_completes_is_aborted_after_orphan_after() {
    let window = Duration::from_secs(2);
    let fx = Fixture::start_with("s286d", |config| config.with_upload_ttl(window), window).await;
    let bytes = payload();
    let (_, reference, parts) = fx
        .attach(
            bytes.len() as u64,
            digest(&bytes).to_hex(),
            part_digests(&bytes),
        )
        .await;
    let first = &parts.parts()[0];
    assert!(
        fx.put(first, bytes[..PART as usize].to_vec(), true)
            .await
            .is_success()
    );
    let key = fx.object_key(reference).await;
    let upload_id: String =
        sqlx::query_scalar("SELECT upload_id FROM service_engine.blob WHERE id = $1")
            .bind(reference)
            .fetch_one(&fx.pool)
            .await
            .expect("read the upload id");
    assert!(
        fx.minio.upload_exists(&fx.bucket, &key, &upload_id).await,
        "the upload is open while its row is pending"
    );
    fx.settle(reference, None).await;
    assert!(
        !fx.minio.upload_exists(&fx.bucket, &key, &upload_id).await,
        "the reaper aborted the upload with its row, freeing its parts"
    );
    fx.finish().await;
}
