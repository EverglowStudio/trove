use super::{verify::*, *};
use futures::FutureExt;
use std::sync::Arc;
use trove_management::{
    Error, ManagementStore,
    placement::{MAX_SAVE_NODES, PlacementProcessor, PlacementSnapshot},
};
use weft_core::service::Owner;

/// Processing and serial saves share the original E admission/Execution. This
/// decorator never starts another provider, remux worker, scheduler or runtime.
#[derive(Clone)]
pub struct Replication {
    owner: Arc<Owner>,
    processing: Arc<dyn PlacementProcessor>,
    targets: Vec<Arc<dyn RetentionTarget>>,
}
impl Replication {
    pub(crate) fn release_targets(&self) -> Vec<Arc<dyn RetentionTarget>> {
        self.targets.clone()
    }

    pub fn new(
        owner: Arc<Owner>,
        processing: Arc<dyn PlacementProcessor>,
        targets: Vec<Arc<dyn RetentionTarget>>,
    ) -> Result<Self> {
        if targets.len() > MAX_SAVE_NODES {
            return Err(Error::Capacity);
        }
        let mut nodes = targets.iter().map(|t| t.node_id()).collect::<Vec<_>>();
        nodes.sort_unstable();
        if nodes.windows(2).any(|v| v[0] == v[1]) {
            return Err(Error::Conflict);
        }
        Ok(Self {
            owner,
            processing,
            targets,
        })
    }

    async fn save(
        &self,
        store: ManagementStore,
        mut placement: PlacementSnapshot,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let key = placement.intent.key.clone();
        if key.execution_node_id != self.owner.identity() {
            return Err(Error::Conflict);
        }
        stop(&cancel, &shutdown)?;
        if placement.artifact().is_none() {
            self.processing
                .process(store.clone(), placement, cancel.clone(), shutdown.clone())
                .await?;
            placement = store.placement(&key).await?;
        }
        let artifact = placement
            .artifact()
            .cloned()
            .ok_or(Error::Evidence("fixed artifact required for retention"))?;
        let source = self
            .owner
            .item_state(artifact.output.space().clone())
            .await
            .map_err(rpc)?;
        let base = RetentionRequest {
            artifact,
            save_node_ids: placement.intent.save_node_ids.clone(),
            target_node_id: placement.intent.save_node_ids[0].clone(),
            space_epoch: source.epoch,
        };
        metadata(&self.owner, &base).await?;
        // Recovery bytes stay pinned through every target's join and checkpoint.
        let pin = bytes(&self.owner, &base).await?;
        let mut first = None;
        for node in base.save_node_ids.clone() {
            if let Err(error) = stop(&cancel, &shutdown) {
                if first.is_none() {
                    first = Some(error);
                }
                break;
            }
            let request = RetentionRequest {
                target_node_id: node.clone(),
                ..base.clone()
            };
            let expected = placement
                .saves
                .iter()
                .find(|s| s.node_id == node)
                .cloned()
                .ok_or(Error::Schema)?;
            // Retry advances unfinished targets. A later release gate must
            // explicitly Ensure again; this persisted success is historical.
            if expected.state == SaveState::Retained {
                continue;
            }
            let mut running = expected.clone();
            running.state = SaveState::Ensuring;
            running.request_digest = Some(request.digest()?);
            store
                .record_save(&request, &expected, running.clone())
                .await?;
            let target = self.targets.iter().find(|t| t.node_id() == node);
            let result = match target {
                Some(target) => {
                    target
                        .ensure(request.clone(), cancel.clone(), shutdown.clone())
                        .await
                }
                None => Err(rpc(weft_core::ConnectError::permission_denied(
                    "save node has no authorized control route",
                ))),
            };
            let checked = result.and_then(|record| {
                if record.request != request {
                    return Err(Error::Conflict);
                }
                Ok(record.current_receipt()?.clone())
            });
            let mut next = running.clone();
            match checked {
                Ok(receipt) => {
                    next.state = SaveState::Retained;
                    next.receipt = Some(receipt);
                }
                Err(error) => {
                    // Get can recover the historical commitment from a lost
                    // reply, but it cannot turn this failed Ensure into success.
                    if let Some(target) = target
                        && let Ok(Ok(history)) =
                            tokio::time::timeout(CALL, target.get(request.key())).await
                        && history.request == request
                        && history.validate().is_ok()
                        && let Some(receipt) = history.retained
                        && next
                            .receipt
                            .as_ref()
                            .is_none_or(|old| old.retained_revision <= receipt.retained_revision)
                    {
                        next.receipt = Some(receipt);
                    }
                    let failure = RetentionFailure::from_error(&error);
                    next.state = if failure == RetentionFailure::Cancelled {
                        SaveState::Cancelled
                    } else {
                        SaveState::Failed
                    };
                    if next.first_error.is_none() {
                        next.first_error = Some(failure);
                    }
                    if first.is_none() {
                        first = Some(error);
                    }
                }
            }
            // A target commit returned successfully is retained even when E's
            // cancellation raced that reply. Check stop only after checkpoint.
            placement = store.record_save(&request, &running, next).await?;
        }
        drop(pin);
        match first {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
impl PlacementProcessor for Replication {
    fn process(
        &self,
        store: ManagementStore,
        placement: PlacementSnapshot,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let this = self.clone();
        async move { this.save(store, placement, cancel, shutdown).await }.boxed()
    }
}
