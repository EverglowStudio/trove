//! Observe the existing fixed route and committed local journal. Never run inbox
//! recovery, open a second network stream, or infer origin from a local sequence.
use futures::StreamExt;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;
use weft_core::{
    ConnectError,
    items::{ItemSpaceKey, ItemSpaceState, PageItems, PendingItems},
    peer::{RouteConfig, RouteError, RouteSession},
    service::Owner,
};
use weft_storage::pairings::PairingRecord;

pub(crate) struct MetadataSession {
    session: RouteSession,
    observer: Option<tokio::task::JoinHandle<()>>,
}

impl MetadataSession {
    pub(crate) async fn open(
        owner: &Arc<Owner>,
        route: RouteConfig,
        peer: PairingRecord,
    ) -> Result<Self, RouteError> {
        let space = ItemSpaceKey {
            app_id: route.scope.app_id.clone(),
            workspace_id: route.scope.workspace_id.clone(),
        };
        let started = Instant::now();
        let session = RouteSession::open_fixed_with_item_sync(owner, route, peer)
            .await
            .inspect_err(|error| {
                tracing::warn!(target: "trove::sync",
                operation = "metadata_route", phase = "open_failed", ?error,
                elapsed_ms = started.elapsed().as_millis())
            })?;
        let observer = tracing::enabled!(target: "trove::sync", tracing::Level::INFO).then(|| {
            let owner = owner.clone();
            let mut routes = session.watch();
            tokio::spawn(async move {
                let mut changes = owner.changes();
                let mut journal = Journal::default();
                let mut route_generation = 0;
                let mut last_route = None;
                let mut sample = true;
                let mut next = Instant::now();
                loop {
                    tokio::select! {
                        biased;
                        status = routes.next() => {
                            let Some(status) = status else { break };
                            route_generation = status.generation;
                            let state = (route_generation, status.phase, status.last_error);
                            if last_route == Some(state) && status.phase == weft_core::peer::RoutePhase::Connected {
                                continue;
                            }
                            last_route = Some(state);
                            tracing::info!(target: "trove::sync", operation = "metadata_route",
                                route_generation, phase = ?status.phase, error = ?status.last_error,
                                attempt_in_flight = status.attempt_in_flight,
                                elapsed_ms = started.elapsed().as_millis());
                        }
                        _ = tokio::time::sleep_until(next), if sample => {
                            let wake_ok = changes.borrow_and_update().is_ok();
                            if !wake_ok {
                                tracing::warn!(target: "trove::sync", operation = "metadata_wake", outcome = "gap");
                            }
                            sample = match journal.sample(&owner, &space, route_generation).await {
                                Ok(more) => more,
                                Err(error) => {
                                    tracing::warn!(target: "trove::sync", operation = "metadata_sample",
                                        route_generation, outcome = "gap", code = ?error.code);
                                    false
                                }
                            };
                            next = Instant::now() + Duration::from_millis(250);
                        }
                        change = changes.changed(), if !sample => {
                            if change.is_err() { break; }
                            sample = true;
                        }
                    }
                }
            })
        });
        Ok(Self { session, observer })
    }

    pub(crate) async fn close(self) -> Result<(), RouteError> {
        let result = self.session.close().await;
        // The route stream ends after the worker publishes its terminal status.
        if let Some(observer) = self.observer
            && observer.await.is_err()
        {
            tracing::warn!(target: "trove::sync", operation = "metadata_observer", outcome = "lost");
        }
        result
    }
}

#[derive(Default)]
struct Journal {
    previous: Option<ItemSpaceState>,
    through: u64,
    waiting_since: Option<Instant>,
}

async fn snapshot(owner: &Owner, space: ItemSpaceKey) -> Result<ItemSpaceState, ConnectError> {
    owner
        .storage(move |store| {
            Box::pin(async move {
                let failed = |_| ConnectError::unavailable("metadata observation");
                let tx = store.item_query_snapshot().await.map_err(failed)?;
                let state = weft_storage::Store::item_state_in_transaction(&tx, &space).await;
                tx.rollback()
                    .await
                    .map_err(|_| ConnectError::unavailable("metadata observation"))?;
                state.map_err(failed)
            })
        })
        .await
}

impl Journal {
    async fn sample(
        &mut self,
        owner: &Owner,
        space: &ItemSpaceKey,
        route_generation: u64,
    ) -> Result<bool, ConnectError> {
        let started = Instant::now();
        let current = snapshot(owner, space.clone()).await?;
        let baseline = self
            .previous
            .as_ref()
            .is_none_or(|last| last.epoch != current.epoch);
        if baseline {
            self.through = current.change_head;
            self.waiting_since = None;
        }
        let changed = self.previous.as_ref() != Some(&current);
        if changed {
            let waiting_ms = self.waiting_since.map(|since| since.elapsed().as_millis());
            tracing::info!(target: "trove::sync", operation = "metadata_state",
                route_generation, baseline, epoch = %current.epoch, head = current.head,
                change_head = current.change_head, pending = current.pending,
                pull_paused = owner.is_remote_item_pull_paused(space), waiting_ms,
                elapsed_ms = started.elapsed().as_millis());
            if current.pending > 0 {
                self.waiting_since.get_or_insert(started);
                // Bound diagnostic work independently of the backlog. A missing
                // entry here can also mean it applied between the two reads.
                let pending = owner
                    .item_pending(PendingItems {
                        space: space.clone(),
                        after: String::new(),
                        limit: 4,
                    })
                    .await?;
                for entry in pending.entries {
                    tracing::info!(target: "trove::sync", operation = "metadata_pending",
                        route_generation, epoch = %current.epoch, batch_id = %entry.batch_id,
                        missing_manifest = entry.missing_manifest,
                        missing_dependencies = entry.missing_dependencies.len(),
                        missing_writers = entry.missing_version.len(),
                        missing_fragments = entry.missing_fragments.len(),
                        missing_chunks = entry.missing_fragments.iter().map(|part| part.offsets.len()).sum::<usize>(),
                        has_more = pending.has_more);
                }
            } else {
                self.waiting_since = None;
            }
        }
        let mut more = false;
        if self.through < current.change_head {
            let page = owner
                .item_changes(PageItems {
                    space: space.clone(),
                    epoch: Some(current.epoch.clone()),
                    after: self.through,
                    limit: 64,
                })
                .await?;
            for entry in page.entries {
                tracing::info!(target: "trove::sync", operation = "metadata_applied",
                    route_generation, epoch = %current.epoch, batch_id = %entry.batch_id,
                    change_head = entry.sequence, documents = entry.doc_ids.len());
            }
            self.through = page.through;
            more = page.has_more;
        }
        self.previous = Some(current);
        Ok(more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::instrument::WithSubscriber;
    use weft_core::items::*;
    use weft_host_logging::{ACTIVE_FILE, Logging};

    #[tokio::test]
    async fn journal_observes_pending_then_applied_without_exposing_metadata() {
        let source = Owner::open("sqlite::memory:").await.unwrap();
        let target = Owner::open("sqlite::memory:").await.unwrap();
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "private-space".into(),
        };
        let created = source
            .item_apply(ApplyItems {
                space: space.clone(),
                command_id: "private-command".into(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    types: vec![DIRECTORY_TYPE.into()],
                    temp_id: "folder".into(),
                    kind: ItemContentKind::Metadata,
                    title: "private-title".into(),
                    properties: Default::default(),
                    file: None,
                }],
            })
            .await
            .unwrap();
        let batch_id = created.receipt.batch_id;
        let manifest = source
            .item_manifest(GetItemManifest {
                space: space.clone(),
                batch_id: batch_id.clone(),
            })
            .await
            .unwrap()
            .unwrap();
        let chunk = source
            .item_fragment(GetItemFragment {
                space: space.clone(),
                batch_id: batch_id.clone(),
                doc_id: manifest.parts[0].doc_id.clone(),
                offset: 0,
            })
            .await
            .unwrap()
            .unwrap();
        let pending = target
            .item_receive_manifest(ReceiveItemManifest {
                space: space.clone(),
                manifest,
            })
            .await
            .unwrap()
            .state;
        let temp = tempfile::tempdir().unwrap();
        let log = Logging::open(temp.path(), "info").unwrap();
        let mut journal = Journal::default();
        async {
            assert!(!journal.sample(&target, &space, 2).await.unwrap());
            assert_eq!(snapshot(&target, space.clone()).await.unwrap(), pending);
            assert_eq!(journal.through, 0);
            target
                .item_receive_fragment(ReceiveItemFragment {
                    space: space.clone(),
                    chunk,
                })
                .await
                .unwrap();
            assert!(!journal.sample(&target, &space, 3).await.unwrap());
            assert!(!journal.sample(&target, &space, 3).await.unwrap());
            assert_eq!(journal.through, 1);
        }
        .with_subscriber(log.dispatch())
        .await;
        log.close().await.unwrap();
        let records = std::fs::read_to_string(temp.path().join(ACTIVE_FILE)).unwrap();
        assert!(!records.contains("private-"));
        let events: Vec<_> = records
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|event| event["fields"]["batch_id"] == batch_id)
            .collect();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["fields"]["operation"], "metadata_pending");
        assert_eq!(events[0]["fields"]["missing_chunks"], 1);
        assert_eq!(events[1]["fields"]["operation"], "metadata_applied");
        assert_eq!(events[1]["fields"]["route_generation"], 3);
        assert_eq!(events[1]["fields"]["change_head"], 1);
        target.close().await.unwrap();
        source.close().await.unwrap();
    }
}
