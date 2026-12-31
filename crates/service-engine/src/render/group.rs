use std::collections::BTreeMap;
use std::sync::Arc;

use sqlx::PgPool;

use crate::accumulator::ChunkReader;
use crate::chain::describe;
use crate::cohort::CohortKey;
use crate::dyn_compat::{ErasedLoadScope, ErasedProjector};
use crate::error::EngineError;
use crate::inbound::DeadLetters;
use crate::principal::{Principal, RlsApplier};
use crate::wire::{KeyBytes, ViewBytes};

pub(crate) type Rendered = BTreeMap<KeyBytes, Option<ViewBytes>>;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RenderCost {
    pub(crate) loads: usize,
    pub(crate) projections: usize,
}

pub(crate) struct Renderer<'a, P: Principal> {
    pub(crate) pg: &'a PgPool,
    pub(crate) chunks: &'a ChunkReader,
    pub(crate) rls: Option<&'a Arc<dyn RlsApplier<P>>>,
    pub(crate) dead_letters: Option<&'a DeadLetters>,
}

impl<P: Principal> Renderer<'_, P> {
    pub(crate) async fn render(
        &self,
        projector: &Arc<dyn ErasedProjector<P>>,
        under_rls: bool,
        cohort: CohortKey,
        principal: &P,
        keys: &[KeyBytes],
    ) -> Result<(Rendered, RenderCost), EngineError> {
        if keys.is_empty() {
            return Ok((Rendered::new(), RenderCost::default()));
        }
        let facts = if under_rls {
            let applier = self.rls.ok_or_else(|| {
                EngineError::Config("an RLS window has no RlsApplier".to_string())
            })?;
            let mut tx = crate::transaction::begin(self.pg).await?;
            applier.apply(&mut tx, principal).await?;
            let facts = projector
                .load(ErasedLoadScope::PerPrincipal {
                    conn: &mut tx,
                    keys,
                    principal,
                    chunks: self.chunks,
                })
                .await?;
            tx.rollback().await?;
            facts
        } else {
            let cohorts = [(cohort, principal)];
            projector
                .load(ErasedLoadScope::Bulk {
                    pg: self.pg,
                    keys,
                    cohorts: &cohorts,
                    chunks: self.chunks,
                })
                .await?
        };
        let mut rendered = Rendered::new();
        for key in keys {
            match projector.project(&facts, key, principal) {
                Ok(view) => {
                    rendered.insert(key.clone(), view);
                }
                Err(error) => {
                    self.dead_letter(&error).await;
                    return Err(error);
                }
            }
        }
        Ok((
            rendered,
            RenderCost {
                loads: 1,
                projections: keys.len(),
            },
        ))
    }

    async fn dead_letter(&self, error: &EngineError) {
        let EngineError::Projection { projector, key, .. } = error else {
            return;
        };
        let Some(dead_letters) = self.dead_letters else {
            return;
        };
        if let Err(recording) = dead_letters
            .record_render(projector.as_str(), key, &describe(error))
            .await
        {
            tracing::error!(
                projector = %projector,
                key = %key,
                reason = %describe(&recording),
                "a projection failure could not be recorded to the dead-letter table"
            );
        }
    }
}
