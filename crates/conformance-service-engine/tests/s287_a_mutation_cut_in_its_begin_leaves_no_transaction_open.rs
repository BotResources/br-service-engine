mod graphql_support;

use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use br_core_auth::PassportHeader;
use conformance_service_engine::infra::begin_gate::{all_returned, left_open};
use conformance_service_engine::infra::{BeginGate, TestDb, TestNats};
use conformance_service_engine::sample::MintSecret;
use conformance_service_engine::sample::graphql::{boot_reads_and_mints_service, passport_for};
use conformance_service_engine::sample::render::{assignment, member};
use graphql_support::post_json;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

const NO_SECOND_BEAT: Duration = Duration::from_secs(30);
const LISTENER: u32 = 1;
const APPLICATION: &str = "se_s287";
const ROUNDS: usize = 3;
const POOL_OF_THE_CALLER: u32 = 6;

#[tokio::test]
async fn s287_mutations_cut_while_their_begin_is_on_the_way_lose_no_later_read_or_acknowledged_write()
 {
    let db = TestDb::fresh().await;
    let nats = TestNats::spawn().await;
    nats.provision().await;
    let gate = BeginGate::before(&db).await;
    let pool = PgPoolOptions::new()
        .max_connections(POOL_OF_THE_CALLER)
        .connect(&gate.url(&db, APPLICATION))
        .await
        .expect("a pool the engine did not build");
    let db = db.serving_from(pool.clone()).await;
    let (tenant, user) = (Uuid::now_v7(), Uuid::now_v7());
    let principal = member(&pool, user, tenant).await;
    let visible = assignment(&pool, tenant, "alpha").await;
    let (service, executor) =
        boot_reads_and_mints_service(&db, nats.nats().await, "pod-s287", NO_SECOND_BEAT).await;
    let executor = Arc::new(executor);
    let passport = passport_for(user, tenant).to_header();
    let mint = |label: &str| {
        let (executor, principal) = (executor.clone(), principal.clone());
        let input = MintSecret {
            id: Uuid::now_v7(),
            label: label.to_string(),
            tenant,
        };
        async move { (input.id, executor.run::<MintSecret>(principal, input).await) }
    };

    let mut acknowledged = Vec::new();
    for _ in 0..ROUNDS {
        all_returned(&pool, LISTENER).await;
        gate.cut(pool.num_idle().max(3), |_| mint("cut")).await;
        all_returned(&pool, LISTENER).await;
        assert_eq!(
            left_open(&db, APPLICATION).await,
            0,
            "the engine ends the transaction of a mutation whose client left, on any pool"
        );

        for _ in 0..pool.num_idle() {
            let (id, minted) = mint("acknowledged").await;
            minted.expect("a mutation after the cut ones commits");
            acknowledged.push(id);
            let (status, body) = post_json(
                &service.base_url,
                Some(&passport),
                "query { sampleAssignmentJournal }",
                serde_json::json!({}),
            )
            .await;
            assert_eq!(status, 200, "{body}");
            assert_eq!(
                body["data"]["sampleAssignmentJournal"],
                serde_json::json!([visible]),
                "a gated read after the cut mutations is served: {body}"
            );
        }
    }

    let mut kept: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM sample_widget ORDER BY id")
        .fetch_all(db.owner_pool())
        .await
        .expect("read the widgets from another connection");
    kept.sort();
    acknowledged.sort();
    assert_eq!(
        kept, acknowledged,
        "every acknowledged mutation is present, and no cut one is"
    );

    service.shutdown().await;
    drop(nats);
    db.cleanup().await;
}

async fn dropped_after<F: Future>(waits: usize, work: F) -> Option<F::Output> {
    let mut work = std::pin::pin!(work);
    let mut waited = 0;
    std::future::poll_fn(|cx| match work.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending if waited == waits => Poll::Ready(None),
        Poll::Pending => {
            waited += 1;
            Poll::Pending
        }
    })
    .await
}

#[tokio::test]
async fn s287_a_mutation_dropped_at_any_of_its_awaits_leaves_no_transaction_open() {
    let db = TestDb::fresh().await;
    let nats = TestNats::spawn().await;
    nats.provision().await;
    let pool = PgPoolOptions::new()
        .max_connections(POOL_OF_THE_CALLER)
        .connect(&format!(
            "{}?application_name={APPLICATION}",
            db.url_as(db.app_role())
        ))
        .await
        .expect("a pool the engine did not build");
    let db = db.serving_from(pool.clone()).await;
    let tenant = Uuid::now_v7();
    let principal = member(&pool, Uuid::now_v7(), tenant).await;
    let (service, executor) =
        boot_reads_and_mints_service(&db, nats.nats().await, "pod-s287d", NO_SECOND_BEAT).await;

    let mut waits = 0;
    loop {
        all_returned(&pool, LISTENER).await;
        let input = MintSecret {
            id: Uuid::now_v7(),
            label: "dropped".to_string(),
            tenant,
        };
        let run = executor.run::<MintSecret>(principal.clone(), input);
        let finished = dropped_after(waits, run).await;
        all_returned(&pool, LISTENER).await;
        assert_eq!(
            left_open(&db, APPLICATION).await,
            0,
            "a mutation dropped at its await number {waits} left its transaction open"
        );
        if let Some(minted) = finished {
            minted.expect("the mutation nobody dropped commits");
            break;
        }
        waits += 1;
    }
    assert!(
        waits > 3,
        "the mutation waits for its BEGIN, its statements and its COMMIT"
    );

    service.shutdown().await;
    drop(nats);
    db.cleanup().await;
}
