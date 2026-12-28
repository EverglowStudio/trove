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
fn delayed_dispatch_uses_only_the_committed_public_selector() {
    let mut cap = capture("site-variants");
    cap.selected_asset_ids = vec!["page-3".into(), "page-8".into()];
    let admitted = input(&cap);
    let spec = store::CaptureReplaySpec::from_capture(
        &cap,
        &admitted.media_id,
        &admitted.selection,
        false,
    )
    .unwrap();
    assert!(
        queued_capture(&cap, Some(&spec), cap.captured_at_ms)
            .unwrap()
            .is_none()
    );
    let after_wait = cap.expires_at_ms + 420_000;
    assert!(matches!(
        cap.validate(after_wait),
        Err(trove_browser_contract::Error::Expired)
    ));
    assert!(queued_capture(&cap, None, after_wait).unwrap().is_none());
    let issued = queued_capture(&cap, Some(&spec), after_wait)
        .unwrap()
        .unwrap();
    issued.validate(after_wait).unwrap();
    assert_ne!(cap.capture_id, issued.capture_id);
    assert_eq!(issued.captured_at_ms, after_wait);
    assert_eq!(issued.selected_asset_ids, cap.selected_asset_ids);
    assert_eq!(
        media_id(&issued, &issued.media[0]).unwrap(),
        admitted.media_id
    );
    assert!(matches!(
        cap.validate(after_wait),
        Err(trove_browser_contract::Error::Expired)
    ));

    let generic = capture("browser");
    let admitted = input(&generic);
    let public = store::CaptureReplaySpec::from_capture(
        &generic,
        &admitted.media_id,
        &admitted.selection,
        false,
    )
    .unwrap();
    assert!(
        queued_capture(&generic, Some(&public), after_wait)
            .unwrap()
            .is_none()
    );
}

#[test]
fn media_only_headers_expiring_in_route_queue_require_the_same_bound_account() {
    let mut cap = capture("site-variants");
    cap.media[0]
        .headers
        .values
        .push(trove_browser_contract::CapturedHeader {
            name: "cookie".into(),
            value: "synthetic=1".into(),
        });
    assert!(can_attach_node_account(&cap));
    let mut admitted = input(&cap);
    let spec =
        store::CaptureReplaySpec::from_capture(&cap, &admitted.media_id, &admitted.selection, true)
            .unwrap();
    let revision = |credential_revision| AccountRevision {
        account_id: "origin-account".into(),
        account_revision: 1,
        credential_revision,
    };
    admitted.replay_account = Some(revision(1));
    let before = cap.captured_at_ms + 140_000;
    assert!(queued_capture(&cap, Some(&spec), before).unwrap().is_none());
    let after = before + 161_000;
    assert!(matches!(
        cap.validate(after),
        Err(trove_browser_contract::Error::Expired)
    ));
    for other in [None, Some(revision(2))] {
        assert!(
            admitted
                .after_route(Some(&spec), other.as_ref(), after)
                .unwrap()
                .is_none()
        );
    }
    let issued = admitted
        .after_route(Some(&spec), Some(&revision(1)), after)
        .unwrap()
        .unwrap();
    issued.validate(after).unwrap();
    assert!(issued.media[0].headers.values.is_empty());
    assert_ne!(issued.capture_id, cap.capture_id);
    assert_eq!(issued.media[0].source_key, cap.media[0].source_key);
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
        store
            .enroll_capture_writeback(&binding, false)
            .await
            .unwrap();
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
        store
            .enroll_capture_writeback(&binding, false)
            .await
            .unwrap();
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
                store
                    .remember_start(&request, false, false, None, None)
                    .await,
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
        references: None,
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

async fn put_account(
    store: &ManagementStore,
    provider: &str,
    remote_id: &str,
    enabled: bool,
    credential_json: Option<serde_json::Value>,
) -> Account {
    let account = Account {
        id: id(),
        provider: provider.into(),
        remote_id: remote_id.into(),
        label: format!("Account {remote_id}"),
        enabled,
        ..Default::default()
    };
    store
        .mutate(Mutation {
            command_id: id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    if let Some(json) = credential_json {
        store
            .put_credential(&account.id, 0, serde_json::to_vec(&json).unwrap(), &id())
            .await
            .unwrap();
    }
    account
}

#[tokio::test]
async fn directory_capture_writeback_settles_without_conflict_and_allows_compaction() {
    use weft_core::files::FileStore;
    use weft_ingest::jobs::{DiscoveryPage, JobStore, publish_job_target};
    use weft_storage::items::ItemFile;

    let temp = tempfile::tempdir().unwrap();
    let platform = Store::open(&format!(
        "sqlite:{}",
        temp.path().join("dir-writeback.sqlite").display()
    ))
    .await
    .unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let cap = capture("provider-a");
    let src = source(&store, &cap);
    put_source(&store, &src, 0).await;
    let cas = FileStore::open(temp.path().join("cas")).unwrap();
    let jobs = JobStore::new(&platform);

    let binding = bind(&store, &src).await;
    let key = &binding.request.key;
    let claim = jobs
        .claim(key, &store.node_id, "capture-dir-fixture", 60_000)
        .await
        .unwrap();
    store
        .enroll_capture_writeback(&binding, false)
        .await
        .unwrap();

    let root_target = SourceTarget {
        id: src.remote_id.clone(),
        name: src.entry_name.clone(),
        version: "work-v1".into(),
        public_metadata: Vec::new(),
        size: None,
        directory: true,
    };
    let root = jobs.record_root(&claim, root_target).await.unwrap().key;
    jobs.pin_publication(&claim, &root).await.unwrap();
    jobs.prepare(&claim, &root, None).await.unwrap();
    publish_job_target(&platform, &claim, &root).await.unwrap();

    let children = [
        ("child-1", "page-1.bin", b"first child bytes".as_slice()),
        ("child-2", "page-2.bin", b"second child bytes".as_slice()),
    ];
    let child_targets: Vec<SourceTarget> = children
        .iter()
        .map(|(cid, name, bytes)| SourceTarget {
            id: (*cid).into(),
            name: (*name).into(),
            version: "v1".into(),
            public_metadata: Vec::new(),
            size: Some(bytes.len() as u64),
            directory: false,
        })
        .collect();
    let recorded = jobs
        .record_page(
            &claim,
            &root,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                targets: &child_targets,
                checkpoints: &[],
                candidate_checkpoint: &[],
                confirmed_skips: 0,
                skip_counts: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(recorded.len(), 2);

    // Publish first child while job is still running: freeze must wait without erroring.
    let first_path = temp.path().join("child-1.bin");
    std::fs::write(&first_path, children[0].2).unwrap();
    let m0 = cas.import_file(&first_path).unwrap();
    let f0 = ItemFile {
        hash: m0.hash,
        size: m0.size,
        media_type: "application/octet-stream".into(),
    };
    jobs.pin_publication(&claim, &recorded[0].key)
        .await
        .unwrap();
    let stage0 = format!("{}.part", id());
    jobs.start_staging(&claim, &recorded[0].key, &stage0)
        .await
        .unwrap();
    jobs.progress(&claim, &recorded[0].key, &stage0, f0.size)
        .await
        .unwrap();
    jobs.prepare(&claim, &recorded[0].key, Some(f0.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &recorded[0].key, &f0.hash, f0.size)
        .await
        .unwrap();
    publish_job_target(&platform, &claim, &recorded[0].key)
        .await
        .unwrap();
    assert!(
        store
            .pending_capture_writebacks(&binding.request.space, "", 16)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(matches!(
        store
            .binding(&key.command_id)
            .await
            .unwrap()
            .capture_writeback,
        Some(crate::store::CaptureWriteback::AwaitingPublication)
    ));

    // Publish second child and complete the directory capture job.
    let second_path = temp.path().join("child-2.bin");
    std::fs::write(&second_path, children[1].2).unwrap();
    let m1 = cas.import_file(&second_path).unwrap();
    let f1 = ItemFile {
        hash: m1.hash,
        size: m1.size,
        media_type: "application/octet-stream".into(),
    };
    jobs.pin_publication(&claim, &recorded[1].key)
        .await
        .unwrap();
    let stage1 = format!("{}.part", id());
    jobs.start_staging(&claim, &recorded[1].key, &stage1)
        .await
        .unwrap();
    jobs.progress(&claim, &recorded[1].key, &stage1, f1.size)
        .await
        .unwrap();
    jobs.prepare(&claim, &recorded[1].key, Some(f1.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &recorded[1].key, &f1.hash, f1.size)
        .await
        .unwrap();
    publish_job_target(&platform, &claim, &recorded[1].key)
        .await
        .unwrap();
    let completed = jobs.complete(&claim).await.unwrap();
    assert_eq!((completed.targets, completed.published_files), (3, 2));

    assert!(
        store
            .freeze_capture_writeback(&key.command_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store
            .binding(&key.command_id)
            .await
            .unwrap()
            .capture_writeback,
        Some(crate::store::CaptureWriteback::NoPublication)
    ));
    assert!(
        store
            .pending_capture_writebacks(&binding.request.space, "", 16)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let compacted = jobs.compact_completed(key).await.unwrap();
    assert_eq!(compacted.published_files, 2);
    drop(jobs);
    drop(store);
    platform.close().await.unwrap();
}

fn synthetic_account_policy(
    provider: &str,
    origins: &[&str],
    declare_site: bool,
    declare_web_base: bool,
) -> CaptureAccountPolicy {
    let page_scopes: Vec<serde_json::Value> = origins
        .iter()
        .map(|origin| serde_json::json!({ "origin": origin, "include_subdomains": false }))
        .collect();
    let root_host = origins[0]
        .strip_prefix("https://")
        .expect("https origin in synthetic policy");
    let mut guards = vec![
        serde_json::json!({"kind": "equals", "path": ["version"], "value": 1}),
        serde_json::json!({"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}),
    ];
    let mut replace = vec![serde_json::json!({
        "path": ["credentials"],
        "value": {
            "kind": "object",
            "fields": {
                "kind": {"kind": "constant", "value": "session"},
                "cookie": {"kind": "field", "id": "cookie"}
            }
        },
        "if_absent": false
    })];
    if declare_site {
        guards.push(serde_json::json!({"kind": "origin_matches", "path": ["site"]}));
        replace.push(serde_json::json!({
            "path": ["site"],
            "value": {"kind": "origin"},
            "if_absent": true
        }));
    }
    if declare_web_base {
        guards.push(serde_json::json!({
            "kind": "allowed_origin",
            "path": ["web_base"],
            "origins": origins
        }));
    }
    let declaration = trove_browser_contract::rules::Declaration::parse(
        &serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "provider": provider,
            "collection": {
                "page_scopes": page_scopes,
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": root_host, "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["session_id"],
                            "allowed": null,
                            "token_values": false
                        }
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": guards,
                "replace": replace
            }
        }))
        .unwrap(),
    )
    .unwrap();
    declaration.validate().unwrap();
    CaptureAccountPolicy::from_declaration(&declaration)
}

#[tokio::test]
async fn fallback_node_account_resolution_enforces_origin_ambiguity_snapshot_and_header_guards() {
    use serde_json::json;
    use trove_browser_contract::{
        CapturedHeader, ObservedAsset, ObservedAssetKind, ObservedSnapshot,
    };

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let policy = synthetic_account_policy(
        "trove.provider-a",
        &["https://origin-a.invalid", "https://origin-b.invalid"],
        true,
        true,
    );
    let mut cap = capture("provider-a");
    cap.page.url = "https://origin-a.invalid/works/100".into();

    // 1. No configured accounts -> None.
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );

    // 2. Sole ready account with matching `site` origin -> attached, with undeclared/selector fields stripped.
    let origin_a_acc = put_account(
        &store,
        "trove.provider-a",
        "acct-origin-a",
        true,
        Some(json!({
            "version": 99,
            "site": "https://origin-a.invalid/",
            "credentials": { "kind": "session", "cookie": "vault-a=secret" },
            "capture": "must-not-override",
            "filters": { "min_score": 10 },
            "since_id": "cursor-1",
            "undeclared_extra": true
        })),
    )
    .await;
    // Disabled and unconfigured sibling accounts must not create ambiguity.
    put_account(
        &store,
        "trove.provider-a",
        "acct-disabled",
        false,
        Some(json!({ "version": 1, "credentials": { "cookie": "disabled=1" } })),
    )
    .await;
    put_account(&store, "trove.provider-a", "acct-no-creds", true, None).await;
    // Another provider's account must never match.
    put_account(
        &store,
        "trove.provider-other",
        "acct-other-provider",
        true,
        Some(json!({ "version": 1, "credentials": { "cookie": "other=1" } })),
    )
    .await;

    // 2a. Missing declaration policy (`None`) ALWAYS suppresses fallback.
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap, None)
            .await
            .unwrap()
            .is_none()
    );

    let resolved = resolve_fallback_node_account(&store, "trove.provider-a", &cap, Some(&policy))
        .await
        .unwrap()
        .expect("sole matching origin-bound account should attach");
    assert_eq!(resolved.revision.account_id, origin_a_acc.id);
    assert_eq!(resolved.revision.account_revision, 1);
    assert_eq!(resolved.revision.credential_revision, 1);
    assert_eq!(resolved.context["credentials"]["cookie"], "vault-a=secret");
    assert_eq!(resolved.context["site"], "https://origin-a.invalid/");
    assert!(resolved.context.get("filters").is_none());
    assert!(resolved.context.get("since_id").is_none());
    assert!(resolved.context.get("undeclared_extra").is_none());
    assert!(resolved.context.get("version").is_none());
    assert!(resolved.context.get("capture").is_none());

    // 3. Page header without cookie/authorization (e.g. user-agent only) still attaches.
    let mut ua_only = cap.clone();
    ua_only.page.headers = Some(ScopedHeaders {
        origin: "https://origin-a.invalid".into(),
        values: vec![CapturedHeader {
            name: "user-agent".into(),
            value: "TroveTest/1.0".into(),
        }],
    });
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &ua_only, Some(&policy))
            .await
            .unwrap()
            .is_some()
    );

    // 4. Cross-origin, scheme, subdomain, and port mismatches are rejected fail-closed.
    for mismatched_url in [
        "https://origin-b.invalid/works/100",
        "http://origin-a.invalid/works/100",
        "https://sub.origin-a.invalid/works/100",
        "https://origin-a.invalid:8443/works/100",
    ] {
        let mut wrong = cap.clone();
        wrong.page.url = mismatched_url.into();
        assert!(
            resolve_fallback_node_account(&store, "trove.provider-a", &wrong, Some(&policy))
                .await
                .unwrap()
                .is_none(),
            "must reject origin mismatch for {mismatched_url}"
        );
    }

    // 5. Passive observed_snapshot MUST NEVER attach node account credentials.
    let mut with_snapshot = cap.clone();
    with_snapshot.observed_snapshot = Some(ObservedSnapshot {
        references: None,
        schema: "work_snapshot_v1".into(),
        work_id: "w-1".into(),
        canonical_url: "https://origin-a.invalid/works/100".into(),
        author: None,
        title: Some("Observed".into()),
        body: None,
        published_at: None,
        tags: Vec::new(),
        assets: vec![ObservedAsset {
            asset_id: "p1".into(),
            kind: ObservedAssetKind::Image,
            url: "https://cdn.invalid/p1.png".into(),
            display_name: None,
            mime_type: None,
            width: None,
            height: None,
            duration_ms: None,
            bitrate_bps: None,
            size_bytes: None,
            index: Some(0),
        }],
    });
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &with_snapshot, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );

    // 6. Page `cookie` or `authorization` headers MUST NEVER merge node account credentials.
    for (name, value) in [
        ("cookie", "page=1"),
        ("Cookie", "page=2"),
        ("authorization", "Bearer page-tok"),
        ("Authorization", "Bearer page-tok-2"),
    ] {
        let mut with_header = cap.clone();
        with_header.page.headers = Some(ScopedHeaders {
            origin: "https://origin-a.invalid".into(),
            values: vec![CapturedHeader {
                name: name.into(),
                value: value.into(),
            }],
        });
        assert!(
            resolve_fallback_node_account(&store, "trove.provider-a", &with_header, Some(&policy))
                .await
                .unwrap()
                .is_none(),
            "must omit node credentials when page header {name} is present"
        );
    }

    // 7. Generic `browser` provider NEVER attaches node account credentials.
    let browser_cap = capture("browser");
    assert!(
        resolve_fallback_node_account(&store, "trove.browser", &browser_cap, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );

    // 8. Second account on a DIFFERENT `site` origin does not cause ambiguity for origin-a,
    //    and unambiguously matches origin-b.
    let origin_b_acc = put_account(
        &store,
        "trove.provider-a",
        "acct-origin-b",
        true,
        Some(json!({
            "version": 1,
            "site": "https://origin-b.invalid",
            "credentials": { "kind": "session", "cookie": "vault-b=secret" }
        })),
    )
    .await;
    assert_eq!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap, Some(&policy))
            .await
            .unwrap()
            .unwrap()
            .revision
            .account_id,
        origin_a_acc.id
    );
    let mut cap_b = cap.clone();
    cap_b.page.url = "https://origin-b.invalid/works/200".into();
    assert_eq!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap_b, Some(&policy))
            .await
            .unwrap()
            .unwrap()
            .revision
            .account_id,
        origin_b_acc.id
    );

    // 9. Adding a site-less account whose provider page_scopes cover both origin-a and origin-b
    //    makes BOTH origins ambiguous -> fail closed.
    put_account(
        &store,
        "trove.provider-a",
        "acct-siteless",
        true,
        Some(json!({
            "version": 1,
            "credentials": { "kind": "session", "cookie": "vault-scoped=secret" }
        })),
    )
    .await;
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap_b, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );
    // On an untrusted origin NOT in `policy.collection.page_scopes`, even a site-less account fails closed!
    let mut cap_untrusted = cap.clone();
    cap_untrusted.page.url = "https://untrusted.invalid/works/300".into();
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-a", &cap_untrusted, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );

    // 10. Context merging preserves authoritative version/capture/route while merging allowlisted account keys.
    let lease = RouteLease {
        lease_id: id(),
        plugin_id: "trove.provider-a".into(),
        request_id: id(),
        attempt: 1,
        node_id: "direct".into(),
        node_revision: "direct-v1".into(),
        engine_generation: 1,
        endpoint: weft_route::RouteEndpoint::Direct,
    };
    let merged_bytes =
        encode_capture_context(&cap, &lease, now().unwrap(), Some(&resolved.context)).unwrap();
    let merged: serde_json::Value = serde_json::from_slice(&merged_bytes).unwrap();
    assert_eq!(merged["version"], 1);
    assert_eq!(merged["capture"]["capture_id"], cap.capture_id);
    assert_eq!(merged["route"]["lease_id"], lease.lease_id);
    assert_eq!(merged["site"], "https://origin-a.invalid/");
    assert_eq!(merged["credentials"]["cookie"], "vault-a=secret");
    assert!(merged.get("filters").is_none());
    assert!(merged.get("since_id").is_none());

    // 11. Origin validation enforces exact origins (no fragments/queries/paths/userinfo) and trusted scopes when `site` is omitted.
    for invalid in [
        "https://origin-a.invalid/#section",
        "https://origin-a.invalid#section",
        "https://origin-a.invalid/#",
        "https://origin-a.invalid/?q=1",
        "https://origin-a.invalid/sub",
        "https://user@origin-a.invalid/",
        "https://user:pass@origin-a.invalid/",
        " https://origin-a.invalid",
    ] {
        let bad_site = serde_json::from_value(json!({"site": invalid})).unwrap();
        assert!(
            !credential_matches_origin(&bad_site, "https://origin-a.invalid", &policy),
            "must reject invalid site origin: {invalid}"
        );
        let bad_web_base = serde_json::from_value(json!({"web_base": invalid})).unwrap();
        assert!(
            !credential_matches_origin(&bad_web_base, "https://origin-a.invalid", &policy),
            "must reject invalid web_base origin: {invalid}"
        );
    }
    let bad_type = serde_json::from_value(json!({"site": 42})).unwrap();
    assert!(!credential_matches_origin(
        &bad_type,
        "https://origin-a.invalid",
        &policy
    ));
    let web_base_match = serde_json::from_value(json!({
        "web_base": "https://origin-a.invalid/",
        "credentials": {"cookie": "a=1"}
    }))
    .unwrap();
    assert!(credential_matches_origin(
        &web_base_match,
        "https://origin-a.invalid",
        &policy
    ));
    assert!(!credential_matches_origin(
        &web_base_match,
        "https://origin-b.invalid",
        &policy
    ));
    let no_site = serde_json::from_value(json!({"credentials": {"cookie": "a=1"}})).unwrap();
    assert!(credential_matches_origin(
        &no_site,
        "https://origin-a.invalid",
        &policy
    ));
    assert!(!credential_matches_origin(
        &no_site,
        "https://untrusted.invalid",
        &policy
    ));

    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn fallback_node_account_enforces_64_account_cutoff_before_reading_credentials() {
    use serde_json::json;

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let policy = synthetic_account_policy(
        "trove.provider-limit",
        &["https://origin-a.invalid"],
        true,
        false,
    );
    let mut cap = capture("provider-limit");
    cap.page.url = "https://origin-a.invalid/works/1".into();

    let ready = put_account(
        &store,
        "trove.provider-limit",
        "acct-00",
        true,
        Some(json!({
            "version": 1,
            "site": "https://origin-a.invalid",
            "credentials": { "kind": "session", "cookie": "limit-secret=1" }
        })),
    )
    .await;
    for idx in 1..64 {
        put_account(
            &store,
            "trove.provider-limit",
            &format!("acct-{idx:02}"),
            false,
            None,
        )
        .await;
    }

    // Exactly 64 provider accounts -> still resolves the unique matching ready account.
    let at_limit =
        resolve_fallback_node_account(&store, "trove.provider-limit", &cap, Some(&policy))
            .await
            .unwrap()
            .expect("64 accounts must remain within cutoff");
    assert_eq!(at_limit.revision.account_id, ready.id);

    // 65th account for the same provider (even disabled without credentials) -> suppresses fallback immediately.
    put_account(&store, "trove.provider-limit", "acct-64", false, None).await;
    assert!(
        resolve_fallback_node_account(&store, "trove.provider-limit", &cap, Some(&policy))
            .await
            .unwrap()
            .is_none()
    );

    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn capture_replay_spec_strictly_rejects_secret_headers_and_round_trips_binding() {
    use trove_browser_contract::CapturedHeader;

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();

    // 1. Generic browser capture with cookie or authorization MUST return None.
    for secret_header in [
        ("cookie", "sid=super-secret-cookie-123"),
        ("Authorization", "Bearer super-secret-token-456"),
        ("x-custom-session", "opaque-secret-789"),
    ] {
        let mut cap = capture("browser");
        cap.media[0].headers.values.push(CapturedHeader {
            name: secret_header.0.into(),
            value: secret_header.1.into(),
        });
        let mid = media_id(&cap, &cap.media[0]).unwrap();
        assert!(
            store::CaptureReplaySpec::from_capture(&cap, &mid, &RouteSelection::Direct, false)
                .is_none(),
            "generic browser capture carrying {} must never produce a replay spec",
            secret_header.0
        );
        assert!(
            store::CaptureReplaySpec::from_capture(&cap, &mid, &RouteSelection::Direct, true)
                .is_none(),
            "generic browser capture must never strip secrets even with account flag"
        );
    }

    // 2. Cookie-free generic browser capture with only allowlisted headers succeeds and round-trips through SQL Binding.
    let mut public_cap = capture("browser");
    public_cap.page.headers = Some(ScopedHeaders {
        origin: "https://capture.invalid".into(),
        values: vec![
            CapturedHeader {
                name: "user-agent".into(),
                value: "SyntheticAgent/1.0".into(),
            },
            CapturedHeader {
                name: "accept-language".into(),
                value: "en-US".into(),
            },
        ],
    });
    public_cap.media[0].headers.values.push(CapturedHeader {
        name: "referer".into(),
        value: "https://capture.invalid/page".into(),
    });
    let public_mid = media_id(&public_cap, &public_cap.media[0]).unwrap();
    let public_spec = store::CaptureReplaySpec::from_capture(
        &public_cap,
        &public_mid,
        &RouteSelection::Direct,
        false,
    )
    .expect("cookie-free generic browser capture must produce a replay spec");
    let src = source(&store, &public_cap);
    put_source(&store, &src, 0).await;
    let binding = bind(&store, &src).await;
    let req = Start {
        command_id: binding.request.key.command_id.clone(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    store
        .remember_start(&req, true, false, Some(&public_spec), None)
        .await
        .unwrap();
    let reloaded = store
        .binding(&binding.request.key.command_id)
        .await
        .unwrap();
    let saved_spec = reloaded
        .capture_replay
        .expect("capture_replay persisted on Binding");
    assert_eq!(saved_spec.provider, "browser");
    assert_eq!(saved_spec.media_id, public_mid);
    assert_eq!(saved_spec.route, store::ReplayRouteSelection::Direct);

    // 3. Named provider capture carrying ephemeral cookies: rejected unless node account is ready,
    // and when allowed strips ALL non-allowlisted headers so zero secrets exist in serialized JSON.
    let mut named_cap = capture("alpha");
    named_cap.page.headers = Some(ScopedHeaders {
        origin: "https://capture.invalid".into(),
        values: vec![
            CapturedHeader {
                name: "cookie".into(),
                value: "session=MUST_NEVER_PERSIST_999".into(),
            },
            CapturedHeader {
                name: "user-agent".into(),
                value: "SyntheticAgent/1.0".into(),
            },
        ],
    });
    named_cap.media[0].headers.values.push(CapturedHeader {
        name: "cookie".into(),
        value: "session=MUST_NEVER_PERSIST_999".into(),
    });
    let named_mid = media_id(&named_cap, &named_cap.media[0]).unwrap();
    assert!(
        store::CaptureReplaySpec::from_capture(
            &named_cap,
            &named_mid,
            &RouteSelection::Direct,
            false
        )
        .is_none()
    );
    let mut stripped = store::CaptureReplaySpec::from_capture(
        &named_cap,
        &named_mid,
        &RouteSelection::Direct,
        true,
    )
    .expect("named provider with ready node account strips ephemeral cookies");
    let serialized = serde_json::to_string(&stripped).unwrap();
    assert!(!serialized.contains("MUST_NEVER_PERSIST_999"));
    assert!(!serialized.contains("cookie"));
    assert_eq!(stripped.page.headers.as_ref().unwrap().values.len(), 1);
    assert!(stripped.media[0].headers.values.is_empty());

    // 4. Tampering a CaptureReplaySpec with a secret header fails validate_non_secret with Error::Schema.
    stripped.media[0].headers.values.push(CapturedHeader {
        name: "authorization".into(),
        value: "Bearer tampered".into(),
    });
    assert!(matches!(
        stripped.validate_non_secret("trove.alpha", &named_mid),
        Err(Error::Schema)
    ));

    // 5. Private tokens in media URL, signed referer URL, or URL fragment MUST return None (P0 #1).
    let mut tokenized_media = capture("browser");
    tokenized_media.media[0].url = "https://capture.invalid/file?access_token=PRIVATE_TOKEN".into();
    let tok_mid = media_id(&tokenized_media, &tokenized_media.media[0]).unwrap();
    assert!(
        store::CaptureReplaySpec::from_capture(
            &tokenized_media,
            &tok_mid,
            &RouteSelection::Direct,
            false
        )
        .is_none()
    );

    let mut signed_referer = capture("browser");
    signed_referer.media[0].headers.values.push(CapturedHeader {
        name: "referer".into(),
        value: "https://capture.invalid/page?Signature=SECRET_SIG".into(),
    });
    let ref_mid = media_id(&signed_referer, &signed_referer.media[0]).unwrap();
    assert!(
        store::CaptureReplaySpec::from_capture(
            &signed_referer,
            &ref_mid,
            &RouteSelection::Direct,
            false
        )
        .is_none()
    );

    // 6. External Start on an already-Failed capture cannot attach or replace capture_replay (P1 #3).
    let jobs = weft_ingest::jobs::JobStore::new(&platform);
    let failed_binding = bind(&store, &src).await;
    let claim = jobs
        .claim(
            &failed_binding.request.key,
            &store.node_id,
            "worker-1",
            60_000,
        )
        .await
        .unwrap();
    jobs.fail(
        &claim,
        weft_ingest::jobs::JobFailure {
            kind: weft_ingest::jobs::FailureKind::Provider,
            operation: "read".into(),
            detail: "synthetic failure".into(),
        },
    )
    .await
    .unwrap();
    let external_req = Start {
        command_id: failed_binding.request.key.command_id.clone(),
        anonymous: true,
        route: Some(RouteChoice {
            selection: Some(route_choice::Selection::Direct(true)),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert!(matches!(
        store
            .remember_start(&external_req, true, false, Some(&public_spec), None)
            .await,
        Err(Error::Conflict)
    ));
    let untouched = store
        .binding(&failed_binding.request.key.command_id)
        .await
        .unwrap();
    assert!(untouched.capture_replay.is_none());

    // 7. Comprehensive P0-1 matrix: case, separator, percent-encoding, and nested URL/JSON
    //    token variants in page URL, media URL, Referer, Origin, and ObservedSnapshot MUST
    //    all fail closed (`from_capture == None`), while clean public inputs succeed.
    let token_variants = [
        "https://capture.invalid/item?accessToken=SECRET_MARKER",
        "https://capture.invalid/item?access-token=SECRET_MARKER",
        "https://capture.invalid/item?access.token=SECRET_MARKER",
        "https://capture.invalid/item?access%5Ftoken=SECRET_MARKER",
        "https://capture.invalid/item?%61ccess%54oken=SECRET_MARKER",
        "https://capture.invalid/item?next=https%3A%2F%2Fcdn.invalid%2Fv%3FaccessToken%3DSECRET_MARKER",
        "https://capture.invalid/item?next=%2Fv%3FaccessToken%3DSECRET_MARKER",
        "https://capture.invalid/item?meta=%7B%22accessToken%22%3A%22SECRET_MARKER%22%7D",
        "https://capture.invalid/proxy/v.mp4%3FaccessToken%3DSECRET_MARKER",
    ];
    for variant in token_variants {
        let mut bad_media = capture("browser");
        bad_media.media[0].url = variant.into();
        let mid = media_id(&bad_media, &bad_media.media[0]).unwrap();
        assert!(
            store::CaptureReplaySpec::from_capture(
                &bad_media,
                &mid,
                &RouteSelection::Direct,
                false
            )
            .is_none(),
            "media url variant {variant} must not build replay spec"
        );

        let mut bad_page = capture("browser");
        bad_page.page.url = variant.into();
        let mid = media_id(&bad_page, &bad_page.media[0]).unwrap();
        assert!(
            store::CaptureReplaySpec::from_capture(&bad_page, &mid, &RouteSelection::Direct, false)
                .is_none(),
            "page url variant {variant} must not build replay spec"
        );

        let mut bad_ref = capture("browser");
        bad_ref.media[0]
            .headers
            .values
            .push(trove_browser_contract::CapturedHeader {
                name: "referer".into(),
                value: variant.into(),
            });
        let mid = media_id(&bad_ref, &bad_ref.media[0]).unwrap();
        assert!(
            store::CaptureReplaySpec::from_capture(&bad_ref, &mid, &RouteSelection::Direct, false)
                .is_none(),
            "referer variant {variant} must not build replay spec"
        );

        let mut bad_snap = capture("alpha");
        bad_snap.observed_snapshot = Some(trove_browser_contract::ObservedSnapshot {
            references: None,
            schema: "work_snapshot_v1".into(),
            work_id: "w-1".into(),
            canonical_url: "https://capture.invalid/work/1".into(),
            author: Some(trove_browser_contract::ObservedAuthor {
                id: "a-1".into(),
                display_name: Some("Author".into()),
                handle: None,
                profile_url: Some("https://capture.invalid/author/1".into()),
            }),
            title: Some("[Artist] Clean Title [English]".into()),
            body: None,
            published_at: None,
            tags: vec![],
            assets: vec![trove_browser_contract::ObservedAsset {
                asset_id: "asset-1".into(),
                kind: trove_browser_contract::ObservedAssetKind::Image,
                url: variant.into(),
                display_name: None,
                mime_type: None,
                width: None,
                height: None,
                duration_ms: None,
                bitrate_bps: None,
                size_bytes: None,
                index: None,
            }],
        });
        let mid = media_id(&bad_snap, &bad_snap.media[0]).unwrap();
        assert!(
            store::CaptureReplaySpec::from_capture(&bad_snap, &mid, &RouteSelection::Direct, true)
                .is_none(),
            "snapshot asset variant {variant} must not build replay spec"
        );
    }

    // Positive secret-free case with bracketed gallery title still succeeds.
    let mut clean_gallery = capture("browser");
    clean_gallery.page.title = "[Circle (Author)] Clean Gallery Vol. 4 [English]".into();
    clean_gallery.page.url = "https://capture.invalid/g/123456/abcdef0123/?p=2".into();
    let clean_mid = media_id(&clean_gallery, &clean_gallery.media[0]).unwrap();
    assert!(
        store::CaptureReplaySpec::from_capture(
            &clean_gallery,
            &clean_mid,
            &RouteSelection::Direct,
            false
        )
        .is_some()
    );

    drop(jobs);
    drop(store);
    platform.close().await.unwrap();
}
