use std::hash::Hash;

use sqlx::PgConnection;

use crate::error::EngineError;
use crate::impact::Impact;

use super::super::leader::{advisory_xact_lock, hold_lease, lease_open_to};
use super::super::projection::{Project, Projection};
use super::super::shadow::Shadows;
use super::super::watermark::{self, Mark};
use super::{MirrorRuntime, Revisions};

enum Caught {
    Yes,
    NotYet,
    Replaced,
}

impl<K, Pr> MirrorRuntime<K, Pr>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    Pr: Project<K>,
{
    pub(super) async fn converge_as_leader_or_wait(
        &self,
        touched: Vec<K>,
    ) -> Result<(), EngineError> {
        let mut touched = touched;
        let mut target = self.read_revision.read().await.clone();
        let Some(gate) = &self.leader else {
            self.project_under_lease(touched, &target, Mark::Adopt)
                .await?;
            return Ok(());
        };
        let mut reread = false;
        loop {
            if self
                .project_under_lease(touched.clone(), &target, Mark::Adopt)
                .await?
            {
                return Ok(());
            }
            match self.caught_up(&target).await? {
                Caught::Yes => return Ok(()),
                Caught::Replaced if !reread => {
                    reread = true;
                    touched = self.absorb_full_read().await?;
                    target = self.read_revision.read().await.clone();
                }
                Caught::NotYet | Caught::Replaced => tokio::time::sleep(gate.beat).await,
            }
        }
    }

    pub(super) async fn project_under_lease(
        &self,
        keys: Vec<K>,
        advance: &Revisions,
        mark: Mark,
    ) -> Result<bool, EngineError> {
        if keys.is_empty() && advance.is_empty() {
            return Ok(true);
        }
        let mut tx = crate::transaction::begin(&self.pool).await?;
        if let Some(gate) = &self.leader {
            if !lease_open_to(&mut tx, &gate.slot_name, gate.pod.as_str()).await? {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            advisory_xact_lock(&mut tx, gate.advisory_key).await?;
            if !hold_lease(&mut tx, &gate.slot_name, gate.pod.as_str(), gate.lease).await? {
                let _ = tx.rollback().await;
                tracing::warn!(
                    mirror = %self.name,
                    pod = %gate.pod,
                    keys = keys.len(),
                    "a mirror lost its lease while waiting to project; the new leader projects \
                     the change from its own watch",
                );
                return Ok(false);
            }
        }
        let mut impacts = Vec::new();
        {
            let shadows = self.shadows.read().await;
            self.project_into(&mut tx, &shadows, keys, &mut impacts)
                .await?;
        }
        for (bucket, snapshot) in advance {
            watermark::write(&mut tx, self.name.as_str(), bucket, snapshot, mark).await?;
        }
        let committed = impacts.len();
        if !impacts.is_empty() {
            self.transport.stage_in(&mut tx, &impacts).await?;
        }
        tx.commit().await?;
        crate::observe::record_impacts_committed(committed);
        Ok(true)
    }

    async fn caught_up(&self, target: &Revisions) -> Result<Caught, EngineError> {
        let mut conn = self.pool.acquire().await?;
        for (bucket, target) in target {
            let Some(held) = watermark::read(&mut conn, self.name.as_str(), bucket).await? else {
                return Ok(Caught::NotYet);
            };
            if let Some(created) = held.stream_created_at.as_deref()
                && created != target.created
            {
                return Ok(Caught::Replaced);
            }
            if held.revision() < target.revision {
                return Ok(Caught::NotYet);
            }
        }
        Ok(Caught::Yes)
    }

    pub(super) async fn on_beat(&self, was_leader: &mut bool) -> Result<(), EngineError> {
        let Some(gate) = &self.leader else {
            return Ok(());
        };
        let now_leader = {
            let mut tx = crate::transaction::begin(&self.pool).await?;
            let held = hold_lease(&mut tx, &gate.slot_name, gate.pod.as_str(), gate.lease).await?;
            if held {
                tx.commit().await?;
            } else {
                let _ = tx.rollback().await;
            }
            held
        };
        crate::observe::record_leader(
            crate::observe::LEADER_MIRROR,
            self.name.as_str(),
            now_leader,
        );
        if now_leader && !*was_leader {
            self.reproject_shadow().await?;
        }
        *was_leader = now_leader;
        Ok(())
    }

    async fn reproject_shadow(&self) -> Result<(), EngineError> {
        let touched = {
            let shadows = self.shadows.read().await;
            let mut changes = Vec::new();
            for consumption in self.consumptions.iter() {
                changes.extend((consumption.snapshot)(&shadows));
            }
            self.touched_for(&shadows, &changes).await?
        };
        let advance = self.last_seen.read().await.clone();
        self.project_under_lease(touched, &advance, Mark::Advance)
            .await?;
        Ok(())
    }

    async fn project_into(
        &self,
        conn: &mut PgConnection,
        shadows: &Shadows,
        keys: Vec<K>,
        impacts: &mut Vec<Impact>,
    ) -> Result<(), EngineError> {
        if keys.is_empty() {
            return Ok(());
        }
        self.project
            .project(Projection::new(conn, shadows, impacts), keys)
            .await
            .map_err(|error| EngineError::Service(Box::new(error)))
    }
}
