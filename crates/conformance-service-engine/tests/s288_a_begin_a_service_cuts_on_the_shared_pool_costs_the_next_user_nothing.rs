use conformance_service_engine::infra::begin_gate::all_returned;
use conformance_service_engine::infra::{BeginGate, TestDb};
use conformance_service_engine::sample::render::assignment;
use service_engine::connect_pool;
use sqlx::{Executor, PgPool};
use uuid::Uuid;

const APPLICATION: &str = "se_s288";
const NOBODY_LENT: u32 = 0;

async fn titles_seen_elsewhere(db: &TestDb) -> Vec<String> {
    sqlx::query_scalar("SELECT title FROM sample_assignment ORDER BY title")
        .fetch_all(db.owner_pool())
        .await
        .expect("read from a connection of another pool")
}

async fn autocommit_writes_are_kept(db: &TestDb, pool: &PgPool, titles: &[&str]) {
    let tenant = Uuid::now_v7();
    for title in titles {
        assignment(pool, tenant, title).await;
    }
    assert_eq!(
        titles_seen_elsewhere(db).await,
        titles,
        "a write that answers success is committed, not left in a transaction nobody ends"
    );
}

#[tokio::test]
async fn s288_an_autocommit_write_after_a_begin_the_service_cut_is_kept() {
    let db = TestDb::fresh().await;
    let gate = BeginGate::before(&db).await;
    let pool = connect_pool(&gate.url(&db, APPLICATION))
        .await
        .expect("the pool the engine gives a service");

    gate.cut_a_begin_on_every_idle_connection(&pool, NOBODY_LENT)
        .await;

    autocommit_writes_are_kept(&db, &pool, &["alpha", "beta", "gamma"]).await;
    pool.close().await;
    db.cleanup().await;
}

#[tokio::test]
async fn s288_a_connection_a_service_leaves_in_a_failed_transaction_serves_the_next_user() {
    let db = TestDb::fresh().await;
    let pool = connect_pool(&db.url_as(db.app_role()))
        .await
        .expect("the pool the engine gives a service");
    all_returned(&pool, NOBODY_LENT).await;
    let mut lent = Vec::new();
    for _ in 0..pool.num_idle() {
        let mut connection = pool.acquire().await.expect("each idle connection");
        let failed = connection.execute("BEGIN; SELECT 1 / 0").await;
        assert!(failed.is_err(), "the transaction of the service failed");
        lent.push(connection);
    }

    drop(lent);
    all_returned(&pool, NOBODY_LENT).await;

    autocommit_writes_are_kept(&db, &pool, &["alpha", "beta", "gamma"]).await;
    pool.close().await;
    db.cleanup().await;
}
