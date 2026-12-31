mod graphql_support;

use std::time::Duration;

use br_core_auth::PassportHeader;
use conformance_service_engine::infra::begin_gate::{all_returned, left_open};
use conformance_service_engine::infra::{BeginGate, TestDb, TestNats};
use conformance_service_engine::sample::graphql::{boot_reads_and_mints_service, passport_for};
use conformance_service_engine::sample::render::{assignment, member};
use graphql_support::post_json;
use uuid::Uuid;

const NO_SECOND_BEAT: Duration = Duration::from_secs(30);
const LISTENER: u32 = 1;
const APPLICATION: &str = "se_s286";
const READS: [&str; 3] = [
    "query { sampleAssignmentJournal }",
    "query($id: UUID!) { sampleRlsVisibleAssignment(id: $id) { id } }",
    "query($id: UUID!) { sampleAssignmentNotes(id: $id) }",
];

#[tokio::test]
async fn s286_gated_reads_cut_while_their_begin_is_on_the_way_cost_the_next_readers_nothing() {
    let db = TestDb::fresh().await;
    let nats = TestNats::spawn().await;
    nats.provision().await;
    let gate = BeginGate::before(&db).await;
    let pool = service_engine::connect_pool(&gate.url(&db, APPLICATION))
        .await
        .expect("the pool the engine gives a service");
    let db = db.serving_from(pool.clone()).await;
    let (tenant, user) = (Uuid::now_v7(), Uuid::now_v7());
    member(&pool, user, tenant).await;
    let visible = assignment(&pool, tenant, "alpha").await;
    let (service, _) =
        boot_reads_and_mints_service(&db, nats.nats().await, "pod-s286", NO_SECOND_BEAT).await;
    let passport = passport_for(user, tenant).to_header();
    let ask = |query: &'static str| {
        let (base_url, passport) = (service.base_url.clone(), passport.clone());
        let variables = serde_json::json!({ "id": visible });
        async move { post_json(&base_url, Some(&passport), query, variables).await }
    };

    for query in READS {
        all_returned(&pool, LISTENER).await;
        gate.cut(pool.num_idle().max(READS.len()), |_| ask(query))
            .await;
        all_returned(&pool, LISTENER).await;
        assert_eq!(
            left_open(&db, APPLICATION).await,
            0,
            "the engine ends the transaction of a read whose client left: {query}"
        );

        for _ in 0..pool.num_idle() {
            let ordinary: i64 = sqlx::query_scalar("SELECT count(*) FROM sample_note")
                .fetch_one(&pool)
                .await
                .expect("an ordinary read on each pooled connection");
            assert_eq!(ordinary, 0);
        }
        for _ in 0..pool.num_idle() {
            let (status, body) = ask(query).await;
            assert_eq!(status, 200, "{body}");
            assert!(
                body["errors"].is_null(),
                "a gated read never inherits the transaction of a read that was cut: {body}"
            );
        }
    }

    service.shutdown().await;
    drop(nats);
    db.cleanup().await;
}
