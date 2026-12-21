use super::*;
use crate::recently_deleted::{SUBSCRIBED_MEMBER_EXCLUSION, TrashScope};
use futures::{StreamExt, TryStreamExt};
use std::sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    mpsc,
};
use trove_core::library::catalog::{ARTIFACT_FILE_RELATION, facts::PRESENTATION_FACTS};
use trove_core::library::views::{DirectoryKey, presets::DATE_TYPE_VIEW};
use weft_ingest::jobs::{
    IncrementalDiscovery, JobError, PublicationObject, PublicationRef, SkipReason, SourceTarget,
    SubmitJob,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rescan {
    Other,
    MissingMedia,
    UnknownSizeMissingMedia,
    DeletedOther,
    DeletedSame,
    WorkOnly,
}

impl Rescan {
    fn target(self) -> Target {
        let mut file = history_file();
        let mut metadata: Value = serde_json::from_slice(&file.public_metadata).unwrap();
        if self != Self::DeletedSame {
            metadata["work"]["external_id"]["value"] = json!("other-work");
            metadata["media"]["external_id"]["value"] = json!("other-media");
        }
        if matches!(
            self,
            Self::MissingMedia | Self::UnknownSizeMissingMedia | Self::WorkOnly
        ) {
            metadata.as_object_mut().unwrap().remove("media");
        }
        if matches!(self, Self::UnknownSizeMissingMedia | Self::WorkOnly) {
            file.size = None;
        }
        file.public_metadata = serde_json::to_vec(&metadata).unwrap();
        file.version = "v2".into();
        file
    }
}

struct RescanPlugin {
    history: HistoryPlugin,
    rescan: Rescan,
    changed: Arc<AtomicBool>,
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
        let changed = self.changed.load(Ordering::SeqCst);
        if self.rescan == Rescan::WorkOnly {
            frame.entry.as_option_mut().unwrap().public_metadata =
                self.rescan.target().public_metadata;
        } else if describe_file {
            if changed {
                *frame.entry.as_option_mut().unwrap() = self.rescan.target();
            }
            self.calls
                .send(if changed {
                    "describe-v2"
                } else {
                    "describe-v1"
                })
                .unwrap();
        } else if listing {
            if initial {
                frame.targets.push(if changed {
                    self.rescan.target()
                } else {
                    history_file()
                });
            } else {
                // Keep the conflicting placement identical so only ownership can stop Read.
                frame.targets = vec![Target {
                    id: FILE.into(),
                    display_name: if changed {
                        "earlier.bin"
                    } else {
                        "earlier.tmp"
                    }
                    .into(),
                    ..Default::default()
                }];
                if changed {
                    frame.candidate_checkpoint = b"rescan-head".to_vec();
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
    check_rescan(Rescan::Other).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolved_file_without_media_cannot_overwrite_a_bound_slot() {
    check_rescan(Rescan::MissingMedia).await;
    check_rescan(Rescan::UnknownSizeMissingMedia).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolved_owner_conflict_precedes_deletion_suppression() {
    check_rescan(Rescan::DeletedOther).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resolved_deleted_owner_stays_suppressed() {
    check_rescan(Rescan::DeletedSame).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_media_directory_projects_a_work_without_reading_a_file() {
    check_rescan(Rescan::WorkOnly).await;
}

async fn check_rescan(rescan: Rescan) {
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
    let changed = Arc::new(AtomicBool::new(false));
    host.attach_plugin(RescanPlugin {
        history: HistoryPlugin {
            provider: CAPABLE_PROVIDER,
            listings,
            read_barrier: None,
        },
        rescan,
        changed: changed.clone(),
        calls,
    })
    .await;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    let m = &host.management;
    let run = async |key: &SubscriptionKey, target: &str, history: bool, expected: &[&str]| {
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
        assert_eq!(request.target, target);
        assert_eq!(
            matches!(&request.incremental.start, Some(Boundary::Backfill(_))),
            history
        );
        state
    };
    let library = Library::local(host.owner.clone(), SPACE);
    if rescan == Rescan::WorkOnly {
        let state = run(&key, SOURCE, false, &[]).await;
        assert_eq!(state.checkpoint, HEAD);
        let catalog = library.catalog();
        let works = catalog
            .works(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: Default::default(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(works.entries.len(), 1);
        let work = &works.entries[0].item;
        assert_eq!(work.title, "Earlier work");
        assert!(catalog.files_for_work(&work.id).await.unwrap().is_empty());
        host.close().await;
        return;
    }
    let first = run(&key, SOURCE, false, &["describe-v1", "read"]).await;
    assert_eq!(first.checkpoint, HEAD);
    let reference_for = |key: &SubscriptionKey| PublicationRef {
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
    let reference = reference_for(&key);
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

    let history = run(&key, SOURCE, true, &["describe-v1"]).await;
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
    let next = run(&key, SOURCE, false, &["describe-v1"]).await;
    assert_eq!(next.checkpoint, b"new-head");
    unchanged().await;

    changed.store(true, Ordering::SeqCst);
    if rescan == Rescan::DeletedOther {
        // Publish B under a different subscription, then delete its actual catalog member.
        let peer = history_subscription(&host, PEER, None, &[]).await;
        let state = run(&peer, PEER, false, &["describe-v2", "read"]).await;
        assert_eq!(state.checkpoint, HEAD);
        let other = host
            ._ingest
            .jobs()
            .publication_object(&reference_for(&peer))
            .await
            .unwrap()
            .unwrap();
        assert_ne!(other.item_id, original.item_id);
        delete_publication(&host, &library, &other).await;
    } else if rescan == Rescan::DeletedSame {
        delete_publication(&host, &library, &original).await;
    }
    now.store(next.next_check_at_ms.unwrap(), Ordering::SeqCst);
    let rescanned = run(&key, SOURCE, false, &["describe-v2"]).await;
    let latest = m
        .store
        .subscription_history(&key, "", 1, true)
        .await
        .unwrap();
    let result = &latest.runs[0];
    assert_eq!(result.published, 0);
    if rescan == Rescan::DeletedSame {
        assert_eq!(rescanned.checkpoint, b"rescan-head");
        assert_eq!(result.skipped, 1);
        let skips = crate::skips::from_wire(result.skipped, &result.skip_counts).unwrap();
        assert!(
            skips
                .iter()
                .any(|(_, reason, count)| reason == SkipReason::Suppressed && count == 1)
        );
        assert_eq!(publication().await, original);
        assert!(
            library
                .catalog()
                .works_for_file(&original.item_id)
                .await
                .unwrap()
                .is_empty()
        );
    } else {
        assert_eq!(rescanned.checkpoint, next.checkpoint);
        assert_eq!(result.state, "failed");
        assert_eq!(
            result.error.and_then(|e| e.as_known()),
            Some(TaskErrorCode::Aborted)
        );
        unchanged().await;
    }
    check_publish_guard(&host, &reference, rescan).await;
    host.close().await;
}

async fn delete_publication(host: &TestHost, library: &Library, object: &PublicationObject) {
    let works = library
        .catalog()
        .works_for_file(&object.item_id)
        .await
        .unwrap();
    assert_eq!(works.len(), 1);
    let media = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: object.item_id.clone(),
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
    let file = object.file.as_ref().unwrap();
    host.management
        .delete_member(
            &TrashScope::library_owner(SPACE).unwrap(),
            TrashMemberRequest {
                workspace_id: SPACE.into(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id: works[0].summary.id.clone(),
                    artifact_id: media.entries[0].item.id.clone(),
                    binding_id: binding.id.clone(),
                    file_id: object.item_id.clone(),
                    file: Some(PublicationFile {
                        hash: file.hash.clone(),
                        size: file.size,
                        media_type: file.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: binding.name.clone(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: library.space(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "fixture".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

// The early guard prevents these targets reaching the final transaction in a normal run.
async fn check_publish_guard(host: &TestHost, reference: &PublicationRef, rescan: Rescan) {
    let target = rescan.target();
    let source = SourceTarget {
        id: target.id,
        name: target.display_name,
        version: target.version,
        size: target.size,
        directory: false,
        public_metadata: target.public_metadata,
    };
    let store = &host.management.store;
    let mut request = SubmitJob {
        key: crate::store::jobs::job_key(&id()).unwrap(),
        publication_scope: reference.publication_scope.clone(),
        target_node: store.node_id.clone(),
        plugin_id: CAPABLE_PROVIDER.into(),
        artifact: "v1".into(),
        space: Library::local(host.owner.clone(), SPACE).space(),
        parent_item_id: None,
        source: SOURCE.into(),
        expected_root: None,
        incremental: Some(IncrementalDiscovery::Initial),
        name: "Creator".into(),
        max_file_bytes: 1024,
    };
    let guard = SUBSCRIBED_MEMBER_EXCLUSION;
    let key = (guard.identity)(&request, &source).unwrap().unwrap();
    let publish = guard.before_publish.unwrap();
    let tx = store.begin().await.unwrap();
    let result = publish(&tx, &request, &source, &key).await;
    if rescan == Rescan::DeletedSame {
        assert_eq!(result.unwrap(), Some(SkipReason::Suppressed));
    } else {
        assert!(matches!(result, Err(JobError::Conflict)));
    }
    if matches!(rescan, Rescan::DeletedSame | Rescan::DeletedOther) {
        request.publication_scope = id();
        let unbound = PublicationRef {
            publication_scope: request.publication_scope.clone(),
            ..reference.clone()
        };
        assert_eq!(
            publish(&tx, &request, &source, &key).await.unwrap(),
            Some(SkipReason::Suppressed)
        );
        ManagementStore::ensure_unparsed_slot_unbound_in_transaction(&tx, &unbound)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_file_before_initial_scan_reuses_bytes_without_consuming_the_subscription() {
    let mut host = TestHost::open_with_time(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-15T00:00:00Z")),
    )
    .await;
    let (listings, requests) = mpsc::channel();
    let (calls, events) = mpsc::channel();
    host.attach_plugin(RescanPlugin {
        history: HistoryPlugin {
            provider: CAPABLE_PROVIDER,
            listings,
            read_barrier: None,
        },
        rescan: Rescan::Other,
        changed: Arc::new(AtomicBool::new(false)),
        calls,
    })
    .await;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    let m = &host.management;
    let source_id = id();
    m.store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: SPACE.into(),
                        provider: CAPABLE_PROVIDER.into(),
                        execution_node_id: m.store.node_id.clone(),
                        remote_id: FILE.into(),
                        label: "Manual attachment".into(),
                        entry_name: "earlier.bin".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let command_id = id();
    m.submit(Submit {
        command_id: command_id.clone(),
        source_id,
        artifact: "v1".into(),
        max_file_bytes: 1024,
        start: Some(false),
        ..Default::default()
    })
    .await
    .unwrap();
    let done = m
        .start(Start {
            command_id,
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(done.state, "completed");
    assert_eq!(done.published_files, 1);
    assert_eq!(
        events.try_iter().filter(|event| *event == "read").count(),
        1
    );
    assert!(requests.try_recv().is_err());
    let state = async || {
        m.get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap()
    };
    assert!(state().await.checkpoint.is_empty());

    m.check_subscription_mode_for_test(SPACE, &key.item_id, false)
        .await
        .unwrap();
    let request = requests.try_recv().unwrap();
    assert!(request.incremental.start.is_none());
    let context: Value = serde_json::from_slice(&request.context).unwrap();
    assert_eq!(context["retry_keys"], json!([FILE]));
    assert!(context.get("completed_target_keys").is_none());
    assert_eq!(state().await.checkpoint, HEAD);
    assert!(!events.try_iter().any(|event| event == "read"));
    let history = m
        .store
        .subscription_history(&key, "", 1, true)
        .await
        .unwrap();
    assert_eq!(history.runs[0].published, 1);
    assert_eq!(history.runs[0].skipped, 0);
    assert_persisted_file(&host).await;
    host.close().await;
}
