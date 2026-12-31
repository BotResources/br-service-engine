use std::time::Duration;

use conformance_service_engine::infra::listener::{
    engine_config, expect_event, terminate_and_wait,
};
use conformance_service_engine::infra::{BeginGate, TestDb};
use conformance_service_engine::sample::Assignment;
use service_engine::connect_pool;
use service_engine::impact::{Dims, Impact, TransportEvent};
use service_engine::transport::{ImpactTransport, PgListenNotify};
use uuid::Uuid;

const APPLICATION: &str = "se_s290";
const LISTENER: u32 = 1;
const HEARD_WITHIN: Duration = Duration::from_secs(5);

#[tokio::test]
async fn s290_a_listener_that_reconnects_on_a_connection_with_a_cut_begin_hears_the_next_impact() {
    let db = TestDb::fresh().await;
    let gate = BeginGate::before(&db).await;
    let pool = connect_pool(&gate.url(&db, APPLICATION))
        .await
        .expect("the pool the engine gives a service");
    let transport = PgListenNotify::connect(pool.clone(), &engine_config("se_s290", "pod-a"))
        .await
        .expect("the listener is established");
    let mut stream = transport.listen();

    gate.cut_a_begin_on_every_idle_connection(&pool, LISTENER)
        .await;
    terminate_and_wait(&db, APPLICATION).await;
    assert_eq!(
        expect_event(&mut stream, HEARD_WITHIN).await,
        TransportEvent::Reconnected
    );

    let impact = Impact::resource::<Assignment>(&Uuid::now_v7(), Dims::EMPTY).expect("an impact");
    let mut tx = db.app_pool().begin().await.expect("another pod writes");
    transport
        .stage_in(&mut tx, std::slice::from_ref(&impact))
        .await
        .expect("stage the impact");
    tx.commit().await.expect("commit");
    assert_eq!(
        expect_event(&mut stream, HEARD_WITHIN).await,
        TransportEvent::Impacts(vec![impact]),
        "the renewed LISTEN is committed, not left in a transaction nobody ends"
    );

    drop(stream);
    pool.close().await;
    db.cleanup().await;
}
