use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};

use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};

use crate::inbound::dispatch::{Applied, Dispatch, DispatchError, DispatchOutcome, NoOp};
use crate::inbound::disposition::sqlx_is_terminal;
use crate::inbound::guard::{Claimed, Ordering, advance_sequence, claim};
use crate::inbound::message::Incoming;
use crate::schema::TABLE_MESSAGE_CLAIM;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StubVerdict {
    Commit,
    Retry,
    Park,
    Terminal,
    PgViolation,
    ParkUntilReleased,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StubPayload {
    pub verdict: StubVerdict,
    #[serde(default)]
    pub note: Option<String>,
}

impl StubPayload {
    pub fn commit() -> Self {
        Self {
            verdict: StubVerdict::Commit,
            note: None,
        }
    }

    pub fn of(verdict: StubVerdict) -> Self {
        Self {
            verdict,
            note: None,
        }
    }
}

pub type EffectWriter = dyn for<'c> Fn(&'c mut PgConnection, &'c Incoming) -> BoxFuture<'c, Result<(), sqlx::Error>>
    + Send
    + Sync;

#[derive(Clone, Default)]
pub struct DispatchCounters {
    invocations: Arc<AtomicUsize>,
    noops: Arc<AtomicUsize>,
}

impl DispatchCounters {
    pub fn invocations(&self) -> usize {
        self.invocations.load(AtomicOrdering::SeqCst)
    }

    pub fn noops(&self) -> usize {
        self.noops.load(AtomicOrdering::SeqCst)
    }
}

#[derive(Clone)]
pub struct StubDispatch {
    pool: PgPool,
    crash_remaining: Arc<AtomicUsize>,
    release: Arc<AtomicBool>,
    effect: Option<Arc<EffectWriter>>,
    counters: DispatchCounters,
}

impl StubDispatch {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            crash_remaining: Arc::new(AtomicUsize::new(0)),
            release: Arc::new(AtomicBool::new(false)),
            effect: None,
            counters: DispatchCounters::default(),
        }
    }

    pub fn with_effect(mut self, effect: Arc<EffectWriter>) -> Self {
        self.effect = Some(effect);
        self
    }

    pub fn counters(&self) -> DispatchCounters {
        self.counters.clone()
    }

    pub fn with_counters(mut self, counters: DispatchCounters) -> Self {
        self.counters = counters;
        self
    }

    pub fn crash_before_commit(self, times: usize) -> Self {
        self.crash_remaining.store(times, AtomicOrdering::SeqCst);
        self
    }

    pub fn release_gate(&self) -> Arc<AtomicBool> {
        self.release.clone()
    }

    async fn apply(&self, msg: &Incoming) -> DispatchOutcome {
        self.counters
            .invocations
            .fetch_add(1, AtomicOrdering::SeqCst);
        let outcome = self.apply_inner(msg).await;
        if matches!(outcome, DispatchOutcome::Applied(Applied::NoOp(_))) {
            self.counters.noops.fetch_add(1, AtomicOrdering::SeqCst);
        }
        outcome
    }

    async fn apply_inner(&self, msg: &Incoming) -> DispatchOutcome {
        let payload: StubPayload = match serde_json::from_slice(&msg.body) {
            Ok(payload) => payload,
            Err(error) => {
                return DispatchOutcome::Failed(DispatchError::terminal(crate::chain::describe(
                    &error,
                )));
            }
        };
        match payload.verdict {
            StubVerdict::Retry => {
                return DispatchOutcome::Failed(DispatchError::retry("stub retry"));
            }
            StubVerdict::Terminal => {
                return DispatchOutcome::Failed(DispatchError::terminal("stub terminal"));
            }
            StubVerdict::Park => return DispatchOutcome::Failed(DispatchError::park("stub park")),
            StubVerdict::ParkUntilReleased if !self.release.load(AtomicOrdering::SeqCst) => {
                return DispatchOutcome::Failed(DispatchError::park("waiting for the aggregate"));
            }
            _ => {}
        }
        self.transact(msg, payload.verdict).await
    }

    async fn transact(&self, msg: &Incoming, verdict: StubVerdict) -> DispatchOutcome {
        let mut tx = match crate::transaction::begin(&self.pool).await {
            Ok(tx) => tx,
            Err(error) => {
                return DispatchOutcome::Failed(DispatchError::retry(crate::chain::describe(
                    &error,
                )));
            }
        };
        match claim(&mut tx, msg.message_id, &msg.reaction).await {
            Ok(Claimed::Duplicate) => {
                let _ = tx.rollback().await;
                return DispatchOutcome::Applied(Applied::NoOp(NoOp::Duplicate));
            }
            Ok(Claimed::Fresh) => {}
            Err(error) => return DispatchOutcome::Failed(classify(error)),
        }
        if let Some(sequence) = &msg.sequence {
            match advance_sequence(&mut tx, &msg.reaction, &sequence.key, sequence.seq).await {
                Ok(Ordering::Stale) => {
                    let _ = tx.rollback().await;
                    return DispatchOutcome::Applied(Applied::NoOp(NoOp::Stale));
                }
                Ok(Ordering::Advanced) => {}
                Err(error) => return DispatchOutcome::Failed(classify(error)),
            }
        }
        if verdict == StubVerdict::PgViolation
            && let Some(outcome) = self.provoke_violation(&mut tx, msg).await
        {
            return outcome;
        }
        if let Some(effect) = &self.effect
            && let Err(error) = effect(&mut tx, msg).await
        {
            return DispatchOutcome::Failed(classify(error));
        }
        if take_one(&self.crash_remaining) {
            drop(tx);
            return DispatchOutcome::Failed(DispatchError::retry("simulated crash before commit"));
        }
        match tx.commit().await {
            Ok(()) => DispatchOutcome::Applied(Applied::Committed),
            Err(error) => DispatchOutcome::Failed(classify(error)),
        }
    }

    async fn provoke_violation(
        &self,
        tx: &mut PgConnection,
        msg: &Incoming,
    ) -> Option<DispatchOutcome> {
        let sql =
            format!("INSERT INTO {TABLE_MESSAGE_CLAIM} (message_id, reaction) VALUES ($1, $2)");
        let attempt = sqlx::query(&sql)
            .bind(msg.message_id)
            .bind(&msg.reaction)
            .execute(&mut *tx)
            .await;
        match attempt {
            Ok(_) => None,
            Err(error) if sqlx_is_terminal(&error) => {
                Some(DispatchOutcome::Failed(DispatchError::terminal(format!(
                    "integrity violation classified terminal: {}",
                    crate::chain::describe(&error)
                ))))
            }
            Err(error) => Some(DispatchOutcome::Failed(DispatchError::retry(
                crate::chain::describe(&error),
            ))),
        }
    }
}

fn classify(error: sqlx::Error) -> DispatchError {
    if sqlx_is_terminal(&error) {
        DispatchError::terminal(crate::chain::describe(&error))
    } else {
        DispatchError::retry(crate::chain::describe(&error))
    }
}

impl Dispatch for StubDispatch {
    fn dispatch<'a>(&'a self, msg: &'a Incoming) -> BoxFuture<'a, DispatchOutcome> {
        Box::pin(self.apply(msg))
    }
}

fn take_one(counter: &AtomicUsize) -> bool {
    let mut left = counter.load(AtomicOrdering::SeqCst);
    while left > 0 {
        match counter.compare_exchange(
            left,
            left - 1,
            AtomicOrdering::SeqCst,
            AtomicOrdering::SeqCst,
        ) {
            Ok(_) => return true,
            Err(actual) => left = actual,
        }
    }
    false
}
