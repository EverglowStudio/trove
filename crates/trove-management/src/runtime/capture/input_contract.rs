//! Direct input admission and publication recovery against the real local stores.
use super::*;
use trove_browser_contract::{CapturedMedia, CapturedPage, ScopedHeaders};
use weft_ingest::jobs::SourceTarget;
use weft_storage::Store;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn capture(provider: &str) -> Capture {
    let now = now().unwrap();
    Capture {
        version: 1,
        capture_id: id(),
        provider: provider.into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: "https://capture.invalid/page".into(),
            title: "Input contract".into(),
            source_key: (provider != "browser").then(|| "page-key".into()),
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://capture.invalid/media".into(),
            display_name: "captured.bin".into(),
            source_key: (provider != "browser").then(|| "media-key".into()),
            headers: ScopedHeaders {
                origin: "https://capture.invalid".into(),
                values: vec![],
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    }
}

fn start(capture: &Capture) -> Start {
    Start {
        command_id: id(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        captured_file: Some(CapturedFileInput {
            // Raw transport serialization also permits invalid-envelope cases
            // to reach the production parser, rather than failing in a helper.
            capture_v1_json: serde_json::to_vec(capture).unwrap(),
            media_id: capture
                .media
                .first()
                .map(|media| media_id(capture, media).unwrap())
                .unwrap_or_else(|| "media:missing".into()),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

fn input(capture: &Capture) -> Input {
    Input::take(&mut start(capture)).unwrap().unwrap()
}

fn source(store: &ManagementStore, capture: &Capture) -> Source {
    Source {
        id: id(),
        workspace_id: "capture-input-contract".into(),
        provider: format!("trove.{}", capture.provider),
        remote_id: media_id(capture, &capture.media[0]).unwrap(),
        label: "Capture".into(),
        entry_name: "captured.bin".into(),
        execution_node_id: store.node_id.clone(),
        enabled: true,
        ..Default::default()
    }
}

async fn put_source(store: &ManagementStore, source: &Source, expected_revision: u64) {
    let receipt = store
        .mutate(Mutation {
            command_id: id(),
            expected_revision,
            record: Some(Record {
                value: Some(record::Value::Source(source.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(receipt.record.revision, expected_revision + 1);
    assert!(!receipt.duplicate);
}

async fn bind(store: &ManagementStore, source: &Source) -> Binding {
    let command_id = id();
    let (original, _) = store
        .bind_job(Submit {
            start: Some(false),
            command_id: command_id.clone(),
            source_id: source.id.clone(),
            artifact: "capture-input-contract-v1".into(),
            max_file_bytes: 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let saved = store.binding(&command_id).await.unwrap();
    assert_eq!(saved.source_revision, original.source_revision);
    assert_eq!(
        saved.request.digest().unwrap(),
        original.request.digest().unwrap()
    );
    saved
}

#[test]
fn validated_providers_keep_one_media_and_the_selected_route() {
    for provider in ["browser", "site-variants", "gamma", "Adapter_01.future"] {
        let capture = capture(provider);
        capture.validate(now().unwrap()).unwrap();
        for choice in [
            route_choice::Selection::Direct(true),
            route_choice::Selection::Node("selected-node".into()),
            route_choice::Selection::Pool("selected-pool".into()),
        ] {
            let mut request = start(&capture);
            request.route.as_option_mut().unwrap().selection = Some(choice.clone());
            let input = Input::take(&mut request).unwrap().unwrap();
            assert_eq!(input.capture.provider, provider);
            assert_eq!(
                input.media_id,
                media_id(&capture, &capture.media[0]).unwrap()
            );
            assert!(request.captured_file.as_option().is_none());
            assert!(request.context_json.is_empty());
            match (choice, input.selection) {
                (route_choice::Selection::Direct(true), RouteSelection::Direct) => {}
                (route_choice::Selection::Node(expected), RouteSelection::Node(actual))
                | (route_choice::Selection::Pool(expected), RouteSelection::Pool(actual)) => {
                    assert_eq!(actual, expected);
                }
                _ => panic!("capture admission changed the selected route"),
            }
        }
    }
}

#[test]
fn generic_browser_source_keys_remain_invalid_in_the_original_validator() {
    for page in [false, true] {
        let mut capture = capture("browser");
        if page {
            capture.page.source_key = Some("untrusted-page".into());
        } else {
            capture.media[0].source_key = Some("untrusted-media".into());
        }
        assert_eq!(
            capture.validate(now().unwrap()),
            Err(trove_browser_contract::Error::Invalid)
        );
        assert!(matches!(
            Input::take(&mut start(&capture)),
            Err(Error::Invalid(_))
        ));
    }
}

#[test]
fn capture_version_provider_and_single_media_identity_are_checked() {
    for case in [
        "version",
        "provider",
        "empty-provider",
        "empty",
        "multiple",
        "media-id",
    ] {
        let mut capture = capture("site-variants");
        match case {
            "version" => capture.version = 2,
            "provider" => capture.provider = "invalid/provider".into(),
            "empty-provider" => capture.provider.clear(),
            "empty" => capture.media.clear(),
            "multiple" => {
                let mut second = capture.media[0].clone();
                second.source_key = Some("second-media".into());
                capture.media.push(second);
            }
            "media-id" => {}
            _ => unreachable!(),
        }
        let mut request = start(&capture);
        if case == "media-id" {
            request
                .captured_file
                .as_option_mut()
                .unwrap()
                .media_id
                .push_str("-different");
        }
        assert!(
            matches!(Input::take(&mut request), Err(Error::Invalid(_))),
            "{case}"
        );
    }
}

#[test]
fn captured_input_keeps_anonymous_context_and_route_limits() {
    for case in [
        "account",
        "not-anonymous",
        "context",
        "missing-route",
        "local",
        "false-direct",
    ] {
        let mut request = start(&capture("site-variants"));
        match case {
            "account" => request.account_id = Some(id()),
            "not-anonymous" => request.anonymous = false,
            "context" => request.context_json = b"{}".to_vec(),
            "missing-route" => request.route = None.into(),
            "local" => {
                request.route.as_option_mut().unwrap().selection =
                    Some(route_choice::Selection::Local(true))
            }
            "false-direct" => {
                request.route.as_option_mut().unwrap().selection =
                    Some(route_choice::Selection::Direct(false))
            }
            _ => unreachable!(),
        }
        assert!(
            matches!(Input::take(&mut request), Err(Error::Invalid(_))),
            "{case}"
        );
    }
    let mut capture = capture("site-variants");
    capture.expires_at_ms = capture.captured_at_ms;
    assert!(matches!(
        Input::take(&mut start(&capture)),
        Err(Error::Ingest(weft_ingest::Error::ContextPreparation(error)))
            if error.code == connectrpc::ErrorCode::Unauthenticated
    ));
    let mut request = start(&capture);
    request
        .captured_file
        .as_option_mut()
        .unwrap()
        .capture_v1_json = vec![b' '; store::MAX_CONTEXT_BYTES + 1];
    assert!(matches!(Input::take(&mut request), Err(Error::Capacity)));
}

#[tokio::test]
async fn matching_provider_checks_the_real_source_and_persisted_binding() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    for provider in ["browser", "site-variants", "gamma", "Adapter_01.future"] {
        let capture = capture(provider);
        let source = source(&store, &capture);
        put_source(&store, &source, 0).await;
        let binding = bind(&store, &source).await;
        assert_eq!(binding.source_id, source.id);
        assert_eq!(binding.source_revision, 1);
        assert_eq!(binding.request.plugin_id, format!("trove.{provider}"));
        assert_eq!(
            binding.request.source,
            media_id(&capture, &capture.media[0]).unwrap()
        );
        assert!(binding.request.expected_root.is_none());
        input(&capture)
            .check_binding(&store, &binding)
            .await
            .unwrap();
    }
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn reopen_recovers_each_original_target_when_the_capture_owner_missed_its_handoff() {
    use weft_core::files::FileStore;
    use weft_ingest::jobs::{JobStore, publish_job_target};
    use weft_storage::items::ItemFile;

    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let source = source(&store, &capture("browser"));
    put_source(&store, &source, 0).await;
    let path = temp.path().join("media");
    std::fs::write(&path, b"same media across captures").unwrap();
    let cas = FileStore::open(temp.path().join("cas")).unwrap();
    let manifest = cas.import_file(path).unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let target = SourceTarget {
        public_metadata: Vec::new(),
        id: source.remote_id.clone(),
        name: source.entry_name.clone(),
        version: "v1".into(),
        size: Some(file.size),
        directory: false,
    };
    let jobs = JobStore::new(&platform);
    let mut expected = Vec::new();
    for completed in [true, false] {
        let binding = bind(&store, &source).await;
        let key = &binding.request.key;
        let claim = jobs
            .claim(key, &store.node_id, "capture-fixture", 60_000)
            .await
            .unwrap();
        store.enroll_capture_writeback(&binding).await.unwrap();
        let root = jobs.record_root(&claim, target.clone()).await.unwrap().key;
        jobs.pin_publication(&claim, &root).await.unwrap();
        let stage = format!("{}.part", id());
        jobs.start_staging(&claim, &root, &stage).await.unwrap();
        jobs.progress(&claim, &root, &stage, file.size)
            .await
            .unwrap();
        jobs.prepare(&claim, &root, Some(file.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim, &root, &file.hash, file.size)
            .await
            .unwrap();
        let published = publish_job_target(&platform, &claim, &root).await.unwrap();
        let operation_id = if expected.is_empty() {
            published.item_receipt.unwrap().batch_id
        } else {
            assert!(published.item_receipt.is_none());
            key.command_id.clone()
        };
        expected.push((
            key.command_id.clone(),
            weft_mount_catalog::FileReceipt {
                operation_id,
                canonical_item_id: published.object.item_id,
                catalog_revision: published.object.revision,
                file: file.clone(),
            },
        ));
        if completed {
            jobs.complete(&claim).await.unwrap();
            // The capture owner has not frozen the original proof yet.
            assert!(jobs.compact_completed(key).await.is_err());
            assert!(matches!(jobs.query(key).await.unwrap(), JobRecord::Full(_)));
        } else {
            // A shutdown after publication must still deliver this file.
            jobs.pause(&claim).await.unwrap();
        }
    }
    assert_eq!(
        expected[0].1.canonical_item_id,
        expected[1].1.canonical_item_id
    );
    assert_eq!(
        expected[0].1.catalog_revision,
        expected[1].1.catalog_revision
    );
    drop(jobs);
    drop(store);
    platform.close().await.unwrap();

    // No capture completion callback ran. Recover using only the durable binding and target.
    let platform = Store::open_existing(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let space = weft_storage::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: source.workspace_id,
    };
    let completed = expected[0].0.clone();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    let page = store
        .pending_capture_writebacks(&space, "", 1)
        .await
        .unwrap();
    assert_eq!(page.entries, expected[..1]);
    let next = store
        .pending_capture_writebacks(&space, &page.next.unwrap(), 1)
        .await
        .unwrap();
    assert_eq!(next.entries, expected[1..]);
    let tx = store.begin().await.unwrap();
    assert!(
        store
            .capture_retains_file_in_transaction(&tx, &file.hash)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    let compacted = JobStore::new(&platform)
        .compact_completed(&store::job_key(&completed).unwrap())
        .await
        .unwrap();
    assert_eq!(compacted.root_item_id, expected[0].1.canonical_item_id);
    assert!(matches!(
        store
            .acknowledge_capture_writeback(&space, &expected[0].0, &expected[1].1)
            .await,
        Err(Error::Conflict)
    ));
    store
        .acknowledge_capture_writeback(&space, &expected[0].0, &expected[0].1)
        .await
        .unwrap();
    assert_eq!(
        store
            .pending_capture_writebacks(&space, "", 128)
            .await
            .unwrap()
            .entries,
        expected[1..]
    );
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn zero_file_paused_and_completed_captures_leave_the_pending_index() {
    use weft_ingest::jobs::{JobStore, publish_job_target};

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let source = source(&store, &capture("site-variants"));
    put_source(&store, &source, 0).await;
    let jobs = JobStore::new(&platform);
    for completed in [false, true] {
        let binding = bind(&store, &source).await;
        let key = &binding.request.key;
        let claim = jobs
            .claim(key, &store.node_id, "capture-fixture", 60_000)
            .await
            .unwrap();
        store.enroll_capture_writeback(&binding).await.unwrap();
        if completed {
            let target = SourceTarget {
                id: source.remote_id.clone(),
                name: source.entry_name.clone(),
                version: String::new(),
                public_metadata: Vec::new(),
                size: None,
                directory: true,
            };
            let root = jobs.record_root(&claim, target).await.unwrap().key;
            jobs.pin_publication(&claim, &root).await.unwrap();
            jobs.prepare(&claim, &root, None).await.unwrap();
            publish_job_target(&platform, &claim, &root).await.unwrap();
            jobs.record_page(&claim, &root, &[], Default::default())
                .await
                .unwrap();
            assert_eq!(jobs.complete(&claim).await.unwrap().published_files, 0);
        } else {
            assert_eq!(jobs.pause(&claim).await.unwrap().published_files, 0);
        }
        let sweep = || store.pending_capture_writebacks(&binding.request.space, "", 1);
        assert!(sweep().await.unwrap().entries.is_empty());
        assert!(sweep().await.unwrap().next.is_none());
        let saved = store.binding(&key.command_id).await.unwrap();
        assert!(matches!(
            saved.capture_writeback,
            Some(crate::store::CaptureWriteback::NoPublication)
        ));
        if completed {
            assert_eq!(
                jobs.compact_completed(key).await.unwrap().published_files,
                0
            );
        } else {
            let request = Start {
                command_id: key.command_id.clone(),
                ..Default::default()
            };
            assert!(matches!(
                store.remember_start(&request, false).await,
                Err(Error::Conflict)
            ));
        }
    }
    drop(jobs);
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn stored_provider_and_media_must_match_the_capture_exactly() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let capture = capture("site-variants");
    let input = input(&capture);
    for provider in [
        "trove.browser",
        "trove.gamma",
        "site-variants",
        "trove.Site-Variants",
        "trove.site-variants.extra",
    ] {
        let mut source = source(&store, &capture);
        source.provider = provider.into();
        put_source(&store, &source, 0).await;
        let binding = bind(&store, &source).await;
        // The Source and stored request agree; only the Capture differs.
        assert_eq!(binding.request.plugin_id, source.provider);
        assert!(matches!(
            input.check_binding(&store, &binding).await,
            Err(Error::Conflict)
        ));
    }
    let mut source = source(&store, &capture);
    source.remote_id.push_str("-different");
    put_source(&store, &source, 0).await;
    let binding = bind(&store, &source).await;
    assert_eq!(binding.request.source, source.remote_id);
    assert!(matches!(
        input.check_binding(&store, &binding).await,
        Err(Error::Conflict)
    ));
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn changed_binding_fields_cannot_reinterpret_the_current_source() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let capture = capture("site-variants");
    let input = input(&capture);
    let source = source(&store, &capture);
    put_source(&store, &source, 0).await;
    let binding = bind(&store, &source).await;
    for case in [
        "revision",
        "plugin",
        "remote",
        "node",
        "app",
        "workspace",
        "parent",
        "name",
        "root",
    ] {
        let mut changed = binding.clone();
        match case {
            "revision" => changed.source_revision += 1,
            "plugin" => changed.request.plugin_id = "trove.gamma".into(),
            "remote" => changed.request.source.push_str("-different"),
            "node" => changed.request.target_node.push_str("-different"),
            "app" => changed.request.space.app_id = "other-app".into(),
            "workspace" => changed.request.space.workspace_id.push_str("-different"),
            "parent" => changed.request.parent_item_id = Some(id()),
            "name" => changed.request.name.push_str("-different"),
            "root" => {
                changed.request.expected_root = Some(SourceTarget {
                    public_metadata: Vec::new(),
                    id: source.remote_id.clone(),
                    name: source.entry_name.clone(),
                    version: "pinned-v1".into(),
                    size: Some(1024),
                    directory: false,
                })
            }
            _ => unreachable!(),
        }
        assert!(
            matches!(
                input.check_binding(&store, &changed).await,
                Err(Error::Conflict)
            ),
            "{case}"
        );
    }
    let mut missing = binding.clone();
    missing.source_id = id();
    assert!(matches!(
        input.check_binding(&store, &missing).await,
        Err(Error::NotFound)
    ));
    let mut other = source.clone();
    other.id = id();
    other.remote_id.push_str("-different");
    put_source(&store, &other, 0).await;
    let mut switched = binding.clone();
    switched.source_id = other.id;
    assert!(matches!(
        input.check_binding(&store, &switched).await,
        Err(Error::Conflict)
    ));
    input.check_binding(&store, &binding).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn current_source_revision_and_enabled_state_are_rechecked() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let capture = capture("site-variants");
    let input = input(&capture);
    let mut source = source(&store, &capture);
    put_source(&store, &source, 0).await;
    let original = bind(&store, &source).await;
    input.check_binding(&store, &original).await.unwrap();
    source.label = "Current Source revision changed".into();
    put_source(&store, &source, 1).await;
    assert!(matches!(
        input.check_binding(&store, &original).await,
        Err(Error::Conflict)
    ));
    let current = bind(&store, &source).await;
    assert_eq!(current.source_revision, 2);
    input.check_binding(&store, &current).await.unwrap();
    source.enabled = false;
    put_source(&store, &source, 2).await;
    assert!(matches!(
        input.check_binding(&store, &current).await,
        Err(Error::Disabled)
    ));
    drop(store);
    platform.close().await.unwrap();
}

#[test]
fn whole_snapshot_and_partial_selection_site_captures_admit_cleanly() {
    use trove_browser_contract::{ObservedAsset, ObservedAssetKind, ObservedSnapshot};
    let mut cap = capture("site-variants");
    cap.media.clear();
    cap.selected_asset_ids = vec!["p0".into()];
    cap.observed_snapshot = Some(ObservedSnapshot {
        schema: "work_snapshot_v1".into(),
        work_id: "work-42".into(),
        canonical_url: "https://capture.invalid/work/42".into(),
        author: None,
        title: Some("Multi-page work".into()),
        body: None,
        published_at: None,
        tags: vec!["tag-a".into()],
        assets: vec![
            ObservedAsset {
                asset_id: "p0".into(),
                url: "https://capture.invalid/p0.jpg".into(),
                kind: ObservedAssetKind::Image,
                display_name: Some("p0.jpg".into()),
                mime_type: None,
                width: None,
                height: None,
                duration_ms: None,
                bitrate_bps: None,
                size_bytes: None,
                index: Some(0),
            },
            ObservedAsset {
                asset_id: "p1".into(),
                url: "https://capture.invalid/p1.jpg".into(),
                kind: ObservedAssetKind::Image,
                display_name: Some("p1.jpg".into()),
                mime_type: None,
                width: None,
                height: None,
                duration_ms: None,
                bitrate_bps: None,
                size_bytes: None,
                index: Some(1),
            },
        ],
    });
    let mut req = Start {
        command_id: id(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        captured_file: Some(CapturedFileInput {
            capture_v1_json: serde_json::to_vec(&cap).unwrap(),
            media_id: "site-variants:work:work-42".into(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    let admitted = Input::take(&mut req).unwrap().unwrap();
    assert_eq!(admitted.media_id, "site-variants:work:work-42");
    assert_eq!(admitted.capture.selected_asset_ids, vec!["p0"]);

    // Mismatched identity is still rejected fail-closed.
    let mut bad_req = Start {
        command_id: id(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        captured_file: Some(CapturedFileInput {
            capture_v1_json: serde_json::to_vec(&cap).unwrap(),
            media_id: "site-variants:work:other".into(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert!(matches!(Input::take(&mut bad_req), Err(Error::Invalid(_))));
}
