use super::Management;
use crate::{
    Error, ManagementStore,
    api::*,
    store::{
        binding_projection,
        entities::{binding, subscription_run as runs},
        jobs::{Binding, CaptureReplaySpec, publication_scope},
    },
};
use sea_orm::{EntityTrait, Set};
use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};
use trove_browser_contract::{
    CapturedMedia, CapturedPage, CapturedPageMetadata, ScopedHeaders, media_id,
};
use trove_core::library::{
    Library,
    catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
        SubscriptionRoute,
    },
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{
    Config, IngestRuntime,
    jobs::{IncrementalDiscovery, JobKey, JobStore, SubmitJob},
};

fn ordered_uuids(count: usize) -> Vec<String> {
    let mut ids = Vec::with_capacity(count);
    let mut prev = String::new();
    while ids.len() < count {
        let next = uuid::Uuid::now_v7().to_string();
        if next > prev {
            prev = next.clone();
            ids.push(next);
        }
    }
    ids
}

#[allow(clippy::too_many_arguments)]
async fn insert_job_binding(
    store: &ManagementStore,
    jobs: &JobStore,
    workspace: &str,
    command_id: &str,
    source_id: &str,
    provider_id: &str,
    incremental: Option<IncrementalDiscovery>,
    capture_replay: Option<CaptureReplaySpec>,
    sub_item_id: Option<&str>,
    browser_capture: bool,
) {
    if incremental.is_none() {
        let mut bound = store
            .bind_file_job(
                Submit {
                    command_id: command_id.to_owned(),
                    source_id: source_id.to_owned(),
                    artifact: "fixture-v1".into(),
                    max_file_bytes: 1024 * 1024,
                    start: Some(false),
                    browser_capture: browser_capture || capture_replay.is_some(),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        if let Some(replay) = capture_replay {
            bound.capture_replay = Some(replay);
            let existing = binding::Entity::find_by_id(command_id.to_owned())
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap();
            let mut active: binding::ActiveModel = existing.into();
            binding_projection::set(&mut active, &bound).unwrap();
            binding::Entity::update(active)
                .exec(&store.connection)
                .await
                .unwrap();
        }
        return;
    }
    let scope = publication_scope(source_id, provider_id, workspace, &store.node_id).unwrap();
    let request = SubmitJob {
        key: JobKey {
            namespace: "trove".into(),
            command_id: command_id.to_owned(),
        },
        publication_scope: scope,
        plugin_id: provider_id.to_owned(),
        artifact: "fixture-v1".into(),
        target_node: store.node_id.clone(),
        space: weft_storage::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace.to_owned(),
        },
        source: source_id.to_owned(),
        parent_item_id: None,
        name: "entry".into(),
        max_file_bytes: 1024 * 1024,
        expected_root: None,
        incremental,
    };
    let binding_val = Binding {
        executor: store.node_id.clone(),
        start_on_submit: false,
        recovery_start: None,
        source_id: source_id.to_owned(),
        source_revision: 0,
        request: request.clone(),
        placement: None,
        capture_writeback: None,
        capture_replay: None,
        view: None,
        view_frozen: false,
        replaced_by_command_id: None,
        replaces_command_id: None,
        browser_capture: false,
    };
    let digest = request.digest().unwrap();
    let mut binding_row = binding::ActiveModel {
        command_id: Set(command_id.to_owned()),
        digest: Set(digest),
        source_id: Set(source_id.to_owned()),
        ..Default::default()
    };
    binding_projection::set(&mut binding_row, &binding_val).unwrap();
    binding::Entity::insert(binding_row)
        .exec(&store.connection)
        .await
        .unwrap();
    jobs.submit(request).await.unwrap();
    if let Some(sub_id) = sub_item_id {
        runs::Entity::insert(runs::ActiveModel {
            command_id: Set(command_id.to_owned()),
            subscription_item_id: Set(sub_id.to_owned()),
            execution_node_id: Set(store.node_id.clone()),
            state: Set("pending".into()),
            started_at_ms: Set(1_700_000_000_000),
            finished_at_ms: Set(None),
            discovered: Set(0),
            skipped: Set(0),
            published: Set(0),
            error: Set(None),
            diagnostic_label: Set(None),
            failed: Set(0),
            compact_pending: Set(false),
            start_selectors: Set(Vec::new()),
            previous_checkpoint: Set(Vec::new()),
            committed_checkpoint: Set(Vec::new()),
            dry_request: Set(None),
            window_id: Set(None),
        })
        .exec(&store.connection)
        .await
        .unwrap();
    }
}

async fn run_list_jobs_matrix(db_url: &str, cas_dir: &Path) {
    let tag = uuid::Uuid::now_v7().to_string();
    let workspace = format!("ws-list-jobs-{tag}");
    let owner = Owner::open(db_url).await.unwrap();
    let platform = Arc::new(weft_storage::Store::open(db_url).await.unwrap());
    let mut store = ManagementStore::open(&platform).await.unwrap();
    store.attach_owner(&owner);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(cas_dir.join(format!("cas-{tag}"))).unwrap(),
    ));
    let jobs = JobStore::new(&platform);
    let library = Library::local(owner.clone(), &workspace);
    library.catalog().initialize().await.unwrap();

    // 1. Create one real Catalog subscription item with a human-readable title.
    let sub_draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Creator Alpha Studio".into(),
        external_id: ExternalId {
            namespace: "trove.alpha:creator".into(),
            value: format!("creator-{tag}"),
        },
        source_provider: "alpha".into(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            account_ref: None,
            execution_node_id: store.node_id.clone(),
            route_policy: SubscriptionRoute::Direct,
            parent_item_id: None,
            initial_window: None,
            filters: SubscriptionFilters::default(),
        },
    };
    let sub_item = library
        .catalog()
        .ensure_subscription(uuid::Uuid::now_v7().to_string(), sub_draft)
        .await
        .unwrap();

    // 2. Create three Sources: replay capture, plain capture, sensitive-URL capture, and manual source.
    let make_source = |provider: &str, remote_id: &str, label: &str, entry_name: &str| {
        let id = uuid::Uuid::now_v7().to_string();
        Source {
            id,
            workspace_id: workspace.clone(),
            provider: provider.into(),
            remote_id: remote_id.into(),
            label: label.into(),
            entry_name: entry_name.into(),
            enabled: true,
            execution_node_id: store.node_id.clone(),
            ..Default::default()
        }
    };
    let replay_page = CapturedPage {
        url: "https://fixture.example/gallery/42".into(),
        title: "Fallback Page Title".into(),
        source_key: None,
        headers: None,
    };
    let replay_media = CapturedMedia {
        url: "https://fixture.example/media/42.mp4".into(),
        display_name: "clip-42.mp4".into(),
        source_key: None,
        headers: ScopedHeaders {
            origin: "https://fixture.example".into(),
            values: Vec::new(),
        },
    };
    let replay_capture_sample = trove_browser_contract::Capture {
        version: trove_browser_contract::VERSION,
        capture_id: uuid::Uuid::now_v7().to_string(),
        provider: "browser".into(),
        captured_at_ms: 1_700_000_000_000,
        expires_at_ms: 1_700_000_060_000,
        page: replay_page.clone(),
        media: vec![replay_media.clone()],
        page_metadata: Some(CapturedPageMetadata {
            title: Some("Captured Gallery Vol. 1".into()),
            author: None,
            summary: None,
            published_at: None,
            tags: Vec::new(),
            canonical_url: None,
        }),
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    };
    let replay_media_id = media_id(&replay_capture_sample, &replay_media).unwrap();
    let replay_spec = CaptureReplaySpec::from_capture(
        &replay_capture_sample,
        &replay_media_id,
        &weft_route::RouteSelection::Direct,
        false,
    )
    .expect("valid replay spec");

    let src_capture_replay = make_source(
        "trove.browser",
        &replay_media_id,
        "Browser capture",
        "Fallback Entry",
    );
    let src_capture_plain = make_source(
        "trove.browser",
        &format!("media:plain-{tag}"),
        "Browser capture",
        "Direct Page Title",
    );
    let src_capture_sensitive = make_source(
        "trove.browser",
        &format!("media:sensitive-{tag}"),
        "Browser capture",
        "https:__fixture.example_item?sig=secret_token",
    );
    let src_capture_bearer = make_source(
        "trove.browser",
        &format!("media:bearer-{tag}"),
        "Browser capture",
        "Authorization: Bearer SYNTHETIC_SECRET_12345",
    );
    let src_capture_pct = make_source(
        "trove.browser",
        &format!("media:pct-{tag}"),
        "Browser capture",
        "clip%3Fsig%3Dsecret_token",
    );
    let src_manual = make_source(
        "trove.beta",
        &format!("manual:{tag}"),
        "Manual Archive",
        "archive.zip",
    );
    // Manual source deliberately labeled "Browser capture" to verify origin never trusts mutable label.
    let src_manual_spoofed_label = make_source(
        "trove.beta",
        &format!("manual-spoof:{tag}"),
        "Browser capture",
        "spoofed.zip",
    );
    for src in [
        &src_capture_replay,
        &src_capture_plain,
        &src_capture_sensitive,
        &src_capture_bearer,
        &src_capture_pct,
        &src_manual,
        &src_manual_spoofed_label,
    ] {
        store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                record: Some(Record {
                    value: Some(record::Value::Source(Box::new(src.clone()))),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }

    // 3. Insert 43 strictly ordered UUIDv7 jobs spanning multiple internal scan batches:
    //    - index 0: subscription run #1 (oldest)
    //    - index 1: capture #1 (replay spec -> "Captured Gallery Vol. 1")
    //    - indices 2..=18: 17 manual source jobs (index 2 uses spoofed "Browser capture" label)
    //    - index 19: capture #2 (plain source entry_name -> "Direct Page Title")
    //    - indices 20..=37: 18 manual source jobs (35 manual total)
    //    - index 38: capture #3 (sensitive URL entry_name)
    //    - index 39: capture #4 (Authorization: Bearer secret entry_name)
    //    - index 40: capture #5 (percent-encoded %3Fsig%3D secret entry_name)
    //    - index 41: subscription run #2 (newest)
    let ids = ordered_uuids(42);
    let sub_1 = &ids[0];
    let cap_1 = &ids[1];
    let manual_spoof = &ids[2];
    let cap_2 = &ids[19];
    let cap_3 = &ids[38];
    let cap_4 = &ids[39];
    let cap_5 = &ids[40];
    let sub_2 = &ids[41];
    let manual_ids: Vec<String> = ids
        .iter()
        .enumerate()
        .filter(|(i, _)| (2..=18).contains(i) || (20..=37).contains(i))
        .map(|(_, id)| id.clone())
        .collect();
    assert_eq!(manual_ids.len(), 35);

    for (idx, id) in ids.iter().enumerate() {
        if idx == 0 || idx == 41 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &sub_item.item_id,
                "trove.alpha",
                Some(IncrementalDiscovery::Initial),
                None,
                Some(&sub_item.item_id),
                false,
            )
            .await;
        } else if idx == 1 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_capture_replay.id,
                "trove.browser",
                None,
                Some(replay_spec.clone()),
                None,
                true,
            )
            .await;
        } else if idx == 19 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_capture_plain.id,
                "trove.browser",
                None,
                None,
                None,
                true,
            )
            .await;
        } else if idx == 38 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_capture_sensitive.id,
                "trove.browser",
                None,
                None,
                None,
                true,
            )
            .await;
        } else if idx == 39 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_capture_bearer.id,
                "trove.browser",
                None,
                None,
                None,
                true,
            )
            .await;
        } else if idx == 40 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_capture_pct.id,
                "trove.browser",
                None,
                None,
                None,
                true,
            )
            .await;
        } else if idx == 2 {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_manual_spoofed_label.id,
                "trove.beta",
                None,
                None,
                None,
                false,
            )
            .await;
        } else {
            insert_job_binding(
                &store,
                &jobs,
                &workspace,
                id,
                &src_manual.id,
                "trove.beta",
                None,
                None,
                None,
                false,
            )
            .await;
        }
    }

    // Rename `src_capture_plain`'s label after submission: immutable `browser_capture` MUST keep
    // `cap_2` classified as `capture`!
    let existing_plain = store
        .get(Key {
            kind: "source".into(),
            id: src_capture_plain.id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut renamed_plain = src_capture_plain.clone();
    renamed_plain.label = "User Renamed Capture Source".into();
    store
        .mutate(Mutation {
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_revision: existing_plain.revision,
            record: Some(Record {
                value: Some(record::Value::Source(Box::new(renamed_plain))),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();

    let host = Arc::new(weft_plugin_host::Host::new());
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            cas_dir.join(format!("staging-{tag}")),
            Config {
                provider_capacity: host.capacity(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let logging = Arc::new(Logging::open(cas_dir.join(format!("logs-{tag}")), "info").unwrap());
    let management = Management::new(store, platform.clone(), ingest, host, None, logging);

    // Helper to paginate all matching jobs across arbitrary page sizes without gaps or duplicates.
    let paginate_all = |newest_first: bool, origin: Option<&str>, limit: u32| {
        let mgmt = management.clone();
        let ws = workspace.clone();
        let origin = origin.map(str::to_owned);
        async move {
            let mut after = String::new();
            let mut all = Vec::new();
            let mut seen = BTreeSet::new();
            for _ in 0..32 {
                let page = mgmt
                    .jobs_in_workspace(
                        JobPage {
                            after: after.clone(),
                            limit,
                            workspace_id: Some(ws.clone()),
                            newest_first,
                            origin: origin.clone(),
                            ..Default::default()
                        },
                        Some(&ws),
                    )
                    .await
                    .unwrap();
                assert!(page.jobs.len() <= limit as usize);
                for job in page.jobs {
                    assert!(
                        seen.insert(job.command_id.clone()),
                        "duplicate job in pagination: {}",
                        job.command_id
                    );
                    all.push(job);
                }
                if page.next.is_empty() {
                    break;
                }
                assert_ne!(page.next, after, "cursor must advance strictly");
                after = page.next;
            }
            assert!(
                after.is_empty() || !all.is_empty(),
                "pagination must terminate cleanly"
            );
            all
        }
    };

    // A. ASC vs DESC full pagination across exact-multiple page boundary (40 / 5 = 8 pages).
    let asc_all = paginate_all(false, None, 5).await;
    let desc_all = paginate_all(true, None, 5).await;
    let asc_ids: Vec<String> = asc_all.iter().map(|j| j.command_id.clone()).collect();
    let desc_ids: Vec<String> = desc_all.iter().map(|j| j.command_id.clone()).collect();
    assert_eq!(asc_ids, ids);
    let mut expected_desc = ids.clone();
    expected_desc.reverse();
    assert_eq!(desc_ids, expected_desc);

    // B. Subscription origin filter + Catalog title resolution (ASC & DESC).
    let subs_desc = paginate_all(true, Some("subscription"), 1).await;
    assert_eq!(subs_desc.len(), 2);
    assert_eq!(subs_desc[0].command_id, *sub_2);
    assert_eq!(subs_desc[1].command_id, *sub_1);
    for sub in &subs_desc {
        assert_eq!(sub.origin.as_deref(), Some("subscription"));
        assert_eq!(sub.title.as_deref(), Some("Creator Alpha Studio"));
    }

    // C. Capture origin filter across 35 intervening manual jobs (tests multi-batch bounded scan,
    //    immutable capture provenance after source rename, and strict secret rejection).
    let caps_desc = paginate_all(true, Some("capture"), 2).await;
    assert_eq!(caps_desc.len(), 5);
    assert_eq!(caps_desc[0].command_id, *cap_5);
    assert_eq!(caps_desc[0].origin.as_deref(), Some("capture"));
    assert_eq!(
        caps_desc[0].title.as_deref(),
        Some("Browser capture"),
        "percent-encoded secret query entry_name must be rejected"
    );
    assert_eq!(caps_desc[1].command_id, *cap_4);
    assert_eq!(caps_desc[1].origin.as_deref(), Some("capture"));
    assert_eq!(
        caps_desc[1].title.as_deref(),
        Some("Browser capture"),
        "Authorization: Bearer entry_name must be rejected"
    );
    assert_eq!(caps_desc[2].command_id, *cap_3);
    assert_eq!(caps_desc[2].origin.as_deref(), Some("capture"));
    assert_eq!(
        caps_desc[2].title.as_deref(),
        Some("Browser capture"),
        "sensitive URL entry_name must be rejected and fall back safely to non-secret label"
    );
    assert_eq!(caps_desc[3].command_id, *cap_2);
    assert_eq!(caps_desc[3].origin.as_deref(), Some("capture"));
    assert_eq!(caps_desc[3].title.as_deref(), Some("Direct Page Title"));
    assert_eq!(caps_desc[4].command_id, *cap_1);
    assert_eq!(caps_desc[4].origin.as_deref(), Some("capture"));
    assert_eq!(
        caps_desc[4].title.as_deref(),
        Some("Captured Gallery Vol. 1")
    );

    let caps_asc = paginate_all(false, Some("capture"), 2).await;
    let caps_asc_ids: Vec<String> = caps_asc.iter().map(|j| j.command_id.clone()).collect();
    assert_eq!(
        caps_asc_ids,
        vec![
            cap_1.clone(),
            cap_2.clone(),
            cap_3.clone(),
            cap_4.clone(),
            cap_5.clone(),
        ]
    );

    // D. Source origin filter (35 manual jobs, including the one labeled "Browser capture")
    //    & non_subscription filter (40 jobs).
    let sources_desc = paginate_all(true, Some("source"), 10).await;
    assert_eq!(sources_desc.len(), 35);
    let mut expected_manual_desc = manual_ids.clone();
    expected_manual_desc.reverse();
    let got_manual_desc: Vec<String> = sources_desc.iter().map(|j| j.command_id.clone()).collect();
    assert_eq!(got_manual_desc, expected_manual_desc);
    assert!(
        sources_desc
            .iter()
            .all(|j| j.origin.as_deref() == Some("source"))
    );
    let spoofed_manual = sources_desc
        .iter()
        .find(|j| j.command_id == *manual_spoof)
        .expect("manual source labeled 'Browser capture' must remain origin=source");
    assert_eq!(spoofed_manual.origin.as_deref(), Some("source"));

    let non_sub_desc = paginate_all(true, Some("non_subscription"), 12).await;
    assert_eq!(non_sub_desc.len(), 40);
    assert!(
        non_sub_desc
            .iter()
            .all(|j| j.origin.as_deref() != Some("subscription"))
    );

    // E. Invalid origin filter rejected.
    let err = management
        .jobs_in_workspace(
            JobPage {
                limit: 10,
                origin: Some("bogus".into()),
                ..Default::default()
            },
            Some(&workspace),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));

    // F. Single GetJob returns identical title and origin, and never leaks credentials.
    let got_sub = management.job(sub_2).await.unwrap();
    assert_eq!(got_sub.title.as_deref(), Some("Creator Alpha Studio"));
    assert_eq!(got_sub.origin.as_deref(), Some("subscription"));
    let got_cap = management.job(cap_1).await.unwrap();
    assert_eq!(got_cap.title.as_deref(), Some("Captured Gallery Vol. 1"));
    assert_eq!(got_cap.origin.as_deref(), Some("capture"));
    for secret_cmd in [cap_3, cap_4, cap_5] {
        let got_secret = management.job(secret_cmd).await.unwrap();
        let title = got_secret.title.as_deref().unwrap_or("");
        assert!(!title.contains("secret_token"));
        assert!(!title.contains("SYNTHETIC_SECRET_12345"));
        assert!(!title.to_ascii_lowercase().contains("bearer"));
    }

    // G. Cancelling a job retains readable title and origin on the cancel receipt itself.
    let cancelled = management.cancel(cap_1).await.unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(cancelled.title.as_deref(), Some("Captured Gallery Vol. 1"));
    assert_eq!(cancelled.origin.as_deref(), Some("capture"));

    drop(management);
    let _ = owner.close().await;
    let _ = Arc::try_unwrap(platform).ok().unwrap().close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_list_jobs_newest_first_origin_filters_and_titles() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("list-jobs.sqlite");
    let db_url = format!("sqlite://{}?mode=rwc", db_path.display());
    Owner::migrate(&db_url).await.unwrap();
    run_list_jobs_matrix(&db_url, dir.path()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_TEST_DATABASE_URL pointing to PostgreSQL 18"]
async fn pg_list_jobs_newest_first_origin_filters_and_titles() {
    let db_url = std::env::var("TROVE_TEST_DATABASE_URL")
        .expect("TROVE_TEST_DATABASE_URL must be set for PostgreSQL tests");
    let dir = tempfile::tempdir().unwrap();
    Owner::migrate(&db_url).await.unwrap();
    run_list_jobs_matrix(&db_url, dir.path()).await;
}
