use super::*;
use futures::{StreamExt, TryStreamExt};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    mpsc,
};
use trove_core::library::catalog::{ARTIFACT_FILE_RELATION, facts::PRESENTATION_FACTS};
use weft_ingest::jobs::PublicationRef;

struct RescanPlugin {
    history: HistoryPlugin,
    other_owner: Arc<AtomicBool>,
    calls: mpsc::Sender<&'static str>,
}

impl Plugin for RescanPlugin {
    fn manifest(&self) -> Manifest {
        self.history.manifest()
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let describe_file = request.describe_only && request.target == FILE;
        let listing = !request.describe_only;
        let initial = listing && request.incremental.start.is_none();
        let mut stream = self.history.discover_stream(call, request).await?;
        let mut frame = stream.next().await.unwrap()?;
        let other = self.other_owner.load(Ordering::SeqCst);
        if describe_file {
            let file = frame.entry.as_option_mut().unwrap();
            if other {
                let mut metadata: Value = serde_json::from_slice(&file.public_metadata).unwrap();
                metadata["work"]["external_id"]["value"] = json!("other-work");
                metadata["media"]["external_id"]["value"] = json!("other-media");
                file.public_metadata = serde_json::to_vec(&metadata).unwrap();
                file.version = "v2".into();
            }
            self.calls
                .send(if other { "describe-v2" } else { "describe-v1" })
                .unwrap();
        } else if listing {
            if initial {
                frame.targets.push(history_file());
            } else {
                // Keep the conflicting placement identical so only ownership can stop Read.
                frame.targets = vec![Target {
                    id: FILE.into(),
                    display_name: if other { "earlier.bin" } else { "earlier.tmp" }.into(),
                    ..Default::default()
                }];
                if other {
                    frame.candidate_checkpoint = b"rejected-head".to_vec();
                }
            }
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        self.calls.send("read").unwrap();
        let other = request.target.version == "v2";
        let stream = self.history.read(call, request).await?;
        Ok(Box::pin(stream.map_ok(move |mut frame| {
            if other {
                frame.data.fill(b'x');
            }
            frame
        })))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolved_rescans_reuse_the_file_and_reject_a_different_owner_before_read() {
    let now = Arc::new(AtomicI64::new(utc_ms("2026-12-15T00:00:00Z")));
    let clock = now.clone();
    let mut host = TestHost::open_with_clock(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(Arc::new(move || clock.load(Ordering::SeqCst))),
        None,
    )
    .await;
    let (listings, requests) = mpsc::channel();
    let (calls, events) = mpsc::channel();
    let other_owner = Arc::new(AtomicBool::new(false));
    host.attach_plugin(RescanPlugin {
        history: HistoryPlugin {
            provider: CAPABLE_PROVIDER,
            listings,
            read_barrier: None,
        },
        other_owner: other_owner.clone(),
        calls,
    })
    .await;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    let m = &host.management;
    let run = async |history: bool, expected: &[&str]| {
        m.check_subscription_mode_for_test(SPACE, &key.item_id, history)
            .await
            .unwrap();
        let state = m
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        assert!(state.active_command_id.is_none(), "{state:?}");
        assert_eq!(events.try_iter().collect::<Vec<_>>(), expected, "{state:?}");
        let request = requests.try_recv().unwrap();
        assert_eq!(request.target, SOURCE);
        assert_eq!(
            matches!(&request.incremental.start, Some(Boundary::Backfill(_))),
            history
        );
        state
    };
    let first = run(false, &["describe-v1", "read"]).await;
    assert_eq!(first.checkpoint, HEAD);
    let reference = PublicationRef {
        namespace: "trove".into(),
        publication_scope: crate::store::jobs::publication_scope(
            &key.item_id,
            CAPABLE_PROVIDER,
            SPACE,
            &m.store.node_id,
        )
        .unwrap(),
        target_key: blake3::hash(FILE.as_bytes()).to_hex().to_string(),
    };
    let publication = async || {
        host._ingest
            .jobs()
            .publication_object(&reference)
            .await
            .unwrap()
            .unwrap()
    };
    let original = publication().await;
    assert_eq!(original.source_version, "v1");
    let library = Library::local(host.owner.clone(), SPACE);
    let unchanged = async || {
        assert_eq!(publication().await, original);
        let file = library.get(original.item_id.clone()).await.unwrap();
        assert_eq!(file.summary.title, "earlier.bin");
        assert_eq!(file.summary.file, original.file);
        let parents = library
            .parents(original.item_id.clone(), String::new(), 2)
            .await
            .unwrap();
        assert_eq!(parents.entries.len(), 1);
        assert_eq!(
            parents.entries[0].edge.as_ref().unwrap().name,
            "earlier.bin"
        );
        let media = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: original.item_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(media.entries.len(), 1);
        let binding = media.entries[0].edge.as_ref().unwrap();
        assert_eq!(binding.name, "earlier.bin");
        let facts = &binding.properties[PRESENTATION_FACTS];
        assert_eq!(facts["provider_work_id"], "earlier-work");
        assert_eq!(facts["provider_file_id"], FILE);
        assert_persisted_file(&host).await;
    };
    unchanged().await;

    let history = run(true, &["describe-v1"]).await;
    assert_eq!(history.checkpoint, HEAD);
    let window = &history.backfills[0];
    assert_eq!(window.history.published, 1);
    assert_eq!(window.history.gaps, 0);
    assert_eq!(
        serde_json::from_slice::<Value>(&window.through).unwrap()["cursor"],
        CURSOR
    );
    unchanged().await;

    now.store(first.next_check_at_ms.unwrap(), Ordering::SeqCst);
    let next = run(false, &["describe-v1"]).await;
    assert_eq!(next.checkpoint, b"new-head");
    unchanged().await;

    other_owner.store(true, Ordering::SeqCst);
    now.store(next.next_check_at_ms.unwrap(), Ordering::SeqCst);
    let rejected = run(false, &["describe-v2"]).await;
    assert_eq!(rejected.checkpoint, next.checkpoint);
    let latest = m
        .store
        .subscription_history(&key, "", 1, true)
        .await
        .unwrap();
    let failed = &latest.runs[0];
    assert_eq!(failed.state, "failed");
    assert_eq!(
        failed.error.and_then(|e| e.as_known()),
        Some(TaskErrorCode::Aborted)
    );
    assert_eq!(failed.published, 0);
    unchanged().await;
    host.close().await;
}
