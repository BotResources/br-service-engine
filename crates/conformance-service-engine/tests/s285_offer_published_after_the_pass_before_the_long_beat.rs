use std::time::Duration;

use conformance_service_engine::infra::{TestDb, TestNats};
use conformance_service_engine::sample::render::member;
use conformance_service_engine::sample::{MintSecret, boot_offer_engine_beating, published_widget};
use service_engine::Nats;
use uuid::Uuid;

const BEAT: Duration = Duration::from_secs(30);
const PUBLISHED_WITHIN: Duration = Duration::from_secs(8);
const POLL: Duration = Duration::from_millis(25);

#[tokio::test]
async fn s285_an_offer_key_staged_with_an_impact_is_published_after_the_pass_before_the_long_beat()
{
    let db = TestDb::fresh().await;
    let nats = TestNats::spawn().await;
    nats.provision().await;
    let pool = db.app_pool().clone();
    let fabric = nats.nats().await;

    let tenant = Uuid::now_v7();
    let engine =
        boot_offer_engine_beating(&db, nats.nats().await, "se_s285", "pod-s285", BEAT).await;
    let shutdown = engine.shutdown_handle();
    let executor = engine.mutation_executor();
    let principal = member(&pool, Uuid::now_v7(), tenant).await;
    let running = tokio::spawn(engine.run());

    for label in ["alpha", "beta"] {
        let id = Uuid::now_v7();
        executor
            .run::<MintSecret>(
                principal.clone(),
                MintSecret {
                    id,
                    label: label.to_string(),
                    tenant,
                },
            )
            .await
            .expect("the mint commits, staging the offer dirty key and its impact together");
        await_published(&fabric, id, label).await;
    }

    shutdown.notify_one();
    running.await.expect("join").expect("run returns Ok");
    drop(nats);
    db.cleanup().await;
}

async fn await_published(nats: &Nats, id: Uuid, label: &str) {
    let deadline = tokio::time::Instant::now() + PUBLISHED_WITHIN;
    loop {
        let observed = published_widget(nats, id).await;
        if observed.as_ref().map(|w| w.label.as_str()) == Some(label) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the widget {label} was not published; the periodic beat is 30s away, so only the \
             drain that follows the render pass can have published it"
        );
        tokio::time::sleep(POLL).await;
    }
}
