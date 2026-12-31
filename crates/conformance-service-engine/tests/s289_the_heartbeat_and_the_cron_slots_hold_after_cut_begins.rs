use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Duration as ChronoDuration;
use conformance_service_engine::infra::listener::engine_config;
use conformance_service_engine::infra::{BeginGate, TestDb};
use futures_util::future::BoxFuture;
use service_engine::connect_pool;
use service_engine::cron::{CronJob, Schedule};
use service_engine::error::CronError;
use service_engine::housekeeping::beat::Beat;
use service_engine::housekeeping::cron::CronRuntime;
use service_engine::name::{JobName, PodId};
use service_engine::schema::ENGINE_SCHEMA_VERSION;
use service_engine::time::{self, Timestamp};
use sqlx::PgPool;

const APPLICATION: &str = "se_s289";
const NOBODY_LENT: u32 = 0;
const HOUR: Duration = Duration::from_secs(3600);
const BEATS: usize = 6;

struct CountedJob {
    runs: Arc<AtomicUsize>,
    fired_half_an_hour_ago: Timestamp,
}

impl CronJob for CountedJob {
    fn name(&self) -> JobName {
        JobName::from_static("counted")
    }

    fn schedule(&self) -> Schedule {
        Schedule::Every {
            period: HOUR,
            anchor: self.fired_half_an_hour_ago,
        }
    }

    fn run<'a>(&'a self, _pg: &'a PgPool) -> BoxFuture<'a, Result<(), CronError>> {
        Box::pin(async move {
            self.runs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

async fn beats_once_and_stops(pod: &str, runs: &Arc<AtomicUsize>, slot: Timestamp, pool: &PgPool) {
    let mut runtime = CronRuntime::new(PodId::new(pod).expect("a valid pod id"))
        .with_lease(HOUR)
        .with_slot_retention(HOUR * 24);
    runtime
        .register(CountedJob {
            runs: runs.clone(),
            fired_half_an_hour_ago: slot,
        })
        .expect("an hourly job registers");
    runtime.beat(pool).await;
    runtime.drain(pool).await;
}

#[tokio::test]
async fn s289_a_cron_slot_claimed_after_cut_begins_runs_once() {
    let db = TestDb::fresh().await;
    let gate = BeginGate::before(&db).await;
    let pool = connect_pool(&gate.url(&db, APPLICATION))
        .await
        .expect("the pool the engine gives a service");
    let runs = Arc::new(AtomicUsize::new(0));
    let slot = time::now() - ChronoDuration::minutes(30);

    gate.cut_a_begin_on_every_idle_connection(&pool, NOBODY_LENT)
        .await;
    beats_once_and_stops("pod-a", &runs, slot, &pool).await;
    pool.close().await;
    beats_once_and_stops("pod-b", &runs, slot, db.app_pool()).await;

    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "the claim that let pod-a run the slot is committed, so pod-b does not run it again"
    );
    db.cleanup().await;
}

#[tokio::test]
async fn s289_every_heartbeat_after_cut_begins_is_seen_by_the_other_pods() {
    let db = TestDb::fresh().await;
    let gate = BeginGate::before(&db).await;
    let pool = connect_pool(&gate.url(&db, APPLICATION))
        .await
        .expect("the pool the engine gives a service");
    sqlx::query(
        "INSERT INTO service_engine.schema_version (engine_version, service_version, pod) \
         VALUES ($1, $1, 'pod-a')",
    )
    .bind(ENGINE_SCHEMA_VERSION)
    .execute(db.owner_pool())
    .await
    .expect("pod-a holds the schema version");
    let mut beat = Beat::from_config(&engine_config("se_s289", "pod-a")).expect("a beat");

    gate.cut_a_begin_on_every_idle_connection(&pool, NOBODY_LENT)
        .await;

    for number in 0..BEATS {
        sqlx::query("UPDATE service_engine.schema_version SET heartbeat = 'epoch'")
            .execute(db.owner_pool())
            .await
            .expect("forget the last heartbeat");
        beat.tick(&pool).await;
        let is_seen: bool = sqlx::query_scalar(
            "SELECT heartbeat > now() - interval '1 minute' FROM service_engine.schema_version",
        )
        .fetch_one(db.owner_pool())
        .await
        .expect("another pod reads the heartbeat");
        assert!(is_seen, "beat {number} wrote no heartbeat another pod sees");
    }
    pool.close().await;
    db.cleanup().await;
}
