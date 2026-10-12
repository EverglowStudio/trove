//! Real product publication and fresh C Ensure; no manufactured release receipt.
use crate::{placement_support as b, retention_support};
use futures::{FutureExt, future::BoxFuture};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio_util::sync::CancellationToken;
use trove_host::{
    TroveHost,
    execution_placement::{ExecutionPlacement, replication::*},
};
use trove_management::{
    Result,
    placement::{Processing, retention::*},
};
use weft_core::items::GetItem;

#[derive(Default)]
pub struct Tail {
    pub entered: CancellationToken,
    pub release: CancellationToken,
    pub shutdown_seen: CancellationToken,
    pub finished: CancellationToken,
    pub cancel: Mutex<Option<CancellationToken>>,
}

pub struct CountedTarget {
    receiver: RetentionReceiver,
    pub ensures: Arc<AtomicUsize>,
    pub gets: Arc<AtomicUsize>,
    tail: Option<Arc<Tail>>,
}
impl RetentionTarget for CountedTarget {
    fn node_id(&self) -> &str {
        self.receiver.node_id()
    }

    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let receiver = self.receiver.clone();
        let count = self.ensures.clone();
        let tail = self.tail.clone();
        async move {
            count.fetch_add(1, Ordering::SeqCst);
            let result = receiver
                .ensure(request, cancel.clone(), shutdown.clone())
                .await;
            if let Some(tail) = tail {
                // Gate only the return after the original receiver has joined.
                // Host close must still join this accepted adapter's real tail.
                *tail.cancel.lock().unwrap() = Some(cancel);
                tail.entered.cancel();
                tokio::select! {
                    _ = tail.release.cancelled() => {}
                    _ = shutdown.cancelled() => {
                        tail.shutdown_seen.cancel();
                        tail.release.cancelled().await;
                    }
                }
                tail.finished.cancel();
            }
            result
        }
        .boxed()
    }

    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.receiver.get(key)
    }
}

pub struct Fixture {
    pub e: b::Harness,
    pub target: Arc<TroveHost>,
    pub lan: retention_support::Lan,
    pub request: RetentionRequest,
    pub receiver: RetentionReceiver,
    pub route: Arc<CountedTarget>,
    _target_root: tempfile::TempDir,
}
impl Fixture {
    pub async fn new(local_retention: bool, reopen: bool, tail: Option<Arc<Tail>>) -> Self {
        let mut e = b::Harness::open(b::CONTENT).await;
        let target_root = tempfile::tempdir_in("/tmp").unwrap();
        let target = TroveHost::initialize(b::config(&target_root.path().join("target")))
            .await
            .unwrap();
        let mut intent = e.intent("internal-release", Processing::Original).await;
        intent.save_node_ids = vec![target.files().owner().identity().into()];
        if local_retention {
            intent
                .save_node_ids
                .push(e.host.files().owner().identity().into());
            intent.save_node_ids.sort();
        }
        let control = e.host.execution_placement().unwrap();
        control.submit(intent.clone()).await.unwrap();
        tokio::time::timeout(b::WAIT, async {
            control
                .run(&intent.key, b::start(&intent.key))
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
        })
        .await
        .unwrap();
        drop(control);
        if reopen {
            e.host.close().await.unwrap();
            e.host = TroveHost::open(b::config(&e.root.path().join("host")))
                .await
                .unwrap();
        }
        let control = e.host.execution_placement().unwrap();
        let artifact = control
            .snapshot(&intent.key)
            .await
            .unwrap()
            .artifact()
            .unwrap()
            .clone();
        let request = RetentionRequest {
            space_epoch: e
                .host
                .files()
                .owner()
                .item_state(artifact.output.space().clone())
                .await
                .unwrap()
                .epoch,
            artifact,
            save_node_ids: intent.save_node_ids,
            target_node_id: target.files().owner().identity().into(),
        };
        let lan = retention_support::Lan::start(&e.host, false).await;
        let target_owner = target.files().owner();
        let mut changes = target_owner.changes();
        lan.pair(&target_owner, retention_support::TOKEN).await;
        tokio::time::timeout(b::WAIT, async {
            loop {
                changes.borrow_and_update().clone().unwrap();
                if let Ok(state) = target_owner
                    .item_state(request.artifact.output.space().clone())
                    .await
                    && covers(
                        &state.applied_version,
                        &request.artifact.output.required_applied,
                    )
                {
                    break;
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        let receiver = RetentionReceiver::new(
            target.management(),
            target_owner,
            RetentionAccess {
                execution_node_id: request.artifact.key.execution_node_id.clone(),
                space: request.artifact.output.space().clone(),
                reverse_pairing_id: Some("execution".into()),
            },
        )
        .unwrap();
        let route = Arc::new(CountedTarget {
            receiver: receiver.clone(),
            ensures: Arc::new(AtomicUsize::new(0)),
            gets: Arc::new(AtomicUsize::new(0)),
            tail,
        });
        Self {
            e,
            target,
            lan,
            request,
            receiver,
            route,
            _target_root: target_root,
        }
    }

    pub fn control(&self) -> ExecutionPlacement {
        self.e
            .host
            .execution_placement()
            .unwrap()
            .with_retention_targets(vec![self.route.clone()])
            .unwrap()
    }

    pub async fn local_bytes(&self) {
        assert_eq!(
            std::fs::read(
                self.e
                    .host
                    .files()
                    .files()
                    .ready_path(&self.request.artifact.output.file.hash)
                    .await
                    .unwrap()
            )
            .unwrap(),
            b::CONTENT
        );
    }

    pub async fn retained_bytes(&self) {
        let output = &self.request.artifact.output;
        let item = self
            .target
            .files()
            .owner()
            .item_get(GetItem {
                space: output.space().clone(),
                item_id: output.item_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(item.summary.file, Some(output.file.clone()));
        assert_eq!(
            std::fs::read(
                self.target
                    .files()
                    .files()
                    .ready_path(&output.file.hash)
                    .await
                    .unwrap()
            )
            .unwrap(),
            b::CONTENT
        );
    }

    pub async fn close(self, failed: bool) {
        self.target.close().await.unwrap();
        self.lan.close().await;
        assert_eq!(self.e.host.close().await.is_err(), failed);
    }
}
