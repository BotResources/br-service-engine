use conformance_service_engine::infra::TestDb;
use conformance_service_engine::infra::begin_gate::all_returned;
use service_engine::connect_pool;

const APPLICATION: &str = "se_s291";
const NOBODY_LENT: u32 = 0;

#[tokio::test]
async fn s291_reads_after_the_server_closed_every_idle_connection_all_succeed() {
    let db = TestDb::fresh().await;
    let url = format!(
        "{}?application_name={APPLICATION}",
        db.url_as(db.app_role())
    );
    let pool = connect_pool(&url)
        .await
        .expect("the pool the engine gives a service");
    all_returned(&pool, NOBODY_LENT).await;
    let idle = pool.num_idle();

    let terminated = db.terminate_backends(APPLICATION).await;
    assert!(
        !terminated.is_empty() && terminated.len() >= idle,
        "every idle connection of the pool lost its server"
    );

    for read in 0..idle * 3 {
        let served: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&pool)
            .await
            .unwrap_or_else(|error| panic!("read {read} met a dead connection: {error}"));
        assert_eq!(served, 1);
    }
    pool.close().await;
    db.cleanup().await;
}
