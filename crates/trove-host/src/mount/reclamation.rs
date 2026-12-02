//! A managed mount checks for authority-settled expiry only during locally idle work.
use super::{Config, RemoteVolume, trash::Authority};
use crate::Result;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use trove_management::Management;
use weft_core::files::FileStore;
use weft_file_host::{FileHost, mount::MountHost};

const RETRY: Duration = Duration::from_secs(3);
const SWEEP: Duration = Duration::from_secs(30);
const IDLE: Duration = Duration::from_secs(1);

pub(super) struct Worker {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Worker {
    pub(super) fn start(
        files: &FileHost,
        management: Arc<Management>,
        host: &MountHost,
        config: &Config,
    ) -> Option<Self> {
        let Authority::Remote(authority) =
            config.remote.as_ref().and_then(RemoteVolume::authority)?
        else {
            return None;
        };
        let workspace = config.workspace_id.clone();
        let cache = host.read_cache();
        let managed = files.files();
        let store = managed.store();
        let stop = CancellationToken::new();
        let closed = stop.clone();
        let task = tokio::spawn(async move {
            let mut cursor = String::new();
            let mut delay = IDLE;
            loop {
                tokio::select! { biased;
                    _ = closed.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {},
                }
                delay = RETRY;
                if !idle(&store) || managed.queued_work() != 0 {
                    continue;
                }
                let page = tokio::select! { biased;
                    _ = closed.cancelled() => return,
                    result = authority.reclamation_page(&workspace, cursor.clone()) => result,
                };
                let Ok(page) = page else {
                    // Grant absence or connection loss never commits a local release.
                    continue;
                };
                if !page.next.is_empty() && page.next <= cursor {
                    cursor.clear();
                    delay = SWEEP;
                    continue;
                }
                let mut incomplete = false;
                for grant in page.grants {
                    if closed.is_cancelled() {
                        return;
                    }
                    if !idle(&store) || managed.queued_work() != 0 {
                        incomplete = true;
                        break;
                    }
                    let cancel = weft_core::CancellationToken::new();
                    let generation = store.activity().generation;
                    let operation = management.apply_replica_reclamation(
                        authority.node_id(),
                        &workspace,
                        grant,
                        cache.clone(),
                        cancel.clone(),
                    );
                    tokio::pin!(operation);
                    let result = tokio::select! { biased;
                        _ = closed.cancelled() => { cancel.cancel(); operation.await }
                        _ = store.activity_changed_since(generation) => { cancel.cancel(); operation.await }
                        result = &mut operation => result,
                    };
                    if let Err(error) = result {
                        tracing::warn!(target: "trove::maintenance", category = "replica_reclamation", %error);
                    }
                }
                if !incomplete {
                    cursor = page.next;
                    if cursor.is_empty() {
                        delay = SWEEP;
                    }
                }
            }
        });
        Some(Self { stop, task })
    }

    pub(super) async fn close(self) -> Result<()> {
        self.stop.cancel();
        self.task.await?;
        Ok(())
    }
}

fn idle(files: &FileStore) -> bool {
    let state = files.activity();
    state.active == 0 && state.changed_at.elapsed() >= IDLE
}
