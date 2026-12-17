use super::*;
use crate::support::partial::{FIRST, HEAD, LAST, MIDDLE, MIDDLE_CONTENT, PREFIX, ROOT};
use trove_core::library::{
    ItemEdge, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, AUTHORED_RELATION, WORK_ARTIFACT_RELATION,
        facts::{SOURCE_PROVIDER, TimeField},
    },
};
use weft_core::items::{ItemQuery, ItemQueryScope};
use weft_ingest::jobs::{JobKey as DurableKey, JobState};

async fn graph(h: &Harness, file: &str) -> (String, String, String, ItemEdge, i64) {
    let library = Library::local(h.route_owner.clone(), SPACE);
    let parent = async |child: String, relation: &str| {
        let parents = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child,
                        relation: relation.into(),
                    },
                    predicate: Default::default(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(parents.entries.len(), 1);
        parents.entries.into_iter().next().unwrap()
    };
    let binding = parent(file.into(), ARTIFACT_FILE_RELATION).await;
    let artifact = binding.item.id;
    let edge = binding.edge.unwrap();
    let work = parent(artifact.clone(), WORK_ARTIFACT_RELATION)
        .await
        .item
        .id;
    let author = parent(work.clone(), AUTHORED_RELATION).await.item.id;
    let works_via_catalog = library.catalog().works_for_file(file).await.unwrap();
    assert_eq!(works_via_catalog.len(), 1);
    assert_eq!(works_via_catalog[0].summary.id, work);
    let files_via_catalog = library.catalog().files_for_work(&work).await.unwrap();
    assert!(files_via_catalog.iter().any(|item| item.summary.id == file));
    let member = library.catalog().get(artifact.clone()).await.unwrap();
    assert_eq!(member.properties[SOURCE_PROVIDER], "synthetic");
    let imported = member.properties[TimeField::FirstImport.property()]
        .as_i64()
        .unwrap();
    assert_eq!(
        member.properties[TimeField::LatestImport.property()],
        imported
    );
    assert_eq!(
        edge.properties[TimeField::BindingImported.property()],
        imported
    );
    (author, work, artifact, edge, imported)
}

async fn read_gate(h: &Harness) -> (u8, tokio::net::UnixStream) {
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(12), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    (stream.read_u8().await.unwrap(), stream)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn ordinary_partial_batch_projects_before_completion_and_recovers_its_prefix() {
    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("library").display());
    ordinary_batch(url, b'?').await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn revoked_post_keeps_its_account_running_and_siblings_projected() {
    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("library").display());
    ordinary_batch(url, b'x').await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_ordinary_partial_batch() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    weft_core::service::Owner::migrate(&url).await.unwrap();
    ordinary_batch(url, b'?').await;
}

async fn start_subscription(h: &Harness) -> (SubscriptionKey, SubscriptionDraft) {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    let (account, _) = fixture_account(h, "valid").await;
    draft.config.account_ref = Some(account);
    draft.external_id.value = ROOT.into();
    let entry = h
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let rev = entry.revision;
    let key = entry.key.into_option().unwrap();
    h.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"previous".into(),
            retry_keys: [FIRST, LAST, "unseen"].map(String::from).into(),
            skip_keys: vec!["skipped".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    draft.config.enabled = true;
    h.management
        .update_subscription(update(&key, rev, &draft.config))
        .await
        .unwrap();
    (key, draft)
}

async fn running_job(h: &Harness, key: &SubscriptionKey) -> DurableKey {
    DurableKey {
        namespace: "trove".into(),
        command_id: h
            .management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .active_command_id
            .clone()
            .unwrap(),
    }
}

async fn prior_member(h: &Harness, source: &str, media: &str) -> TrashMemberRequest {
    use trove_core::library::{
        ItemContentKind, ItemFile, ItemMutation,
        catalog::projection::{PublicationMetadata, PublishedFile},
        views::{DirectoryKey, presets::DATE_TYPE_VIEW},
    };
    let library = Library::local(h.route_owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let mut target = crate::support::partial::file(source).unwrap();
    let mut public: serde_json::Value = serde_json::from_slice(&target.public_metadata).unwrap();
    public["media"]["external_id"]["value"] = media.into();
    target.public_metadata = serde_json::to_vec(&public).unwrap();
    let path = h.root.path().join(media);
    tokio::fs::write(&path, media.as_bytes()).await.unwrap();
    let manifest = h.files.import_file(path).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let created = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: target.display_name.clone(),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = &created.created_items["file"];
    let views = h.management.provider_views().await;
    catalog
        .project_metadata(
            "management-fixture",
            PublishedFile {
                item_id: file_id,
                file: Some(&file),
                first_published_at_ms: Some(1_780_450_000_000),
                view: Some(views.iter().find(|v| v.id == "synthetic").unwrap()),
                ..Default::default()
            },
            &PublicationMetadata::parse(&target.public_metadata).unwrap(),
        )
        .await
        .unwrap();
    let (_, work_id, artifact_id, binding, _) = graph(h, file_id).await;
    TrashMemberRequest {
        workspace_id: SPACE.into(),
        command_id: id(),
        member: Some(TrashMember {
            work_id,
            artifact_id,
            binding_id: binding.id,
            file_id: file_id.clone(),
            file: Some(PublicationFile {
                hash: file.hash,
                size: file.size,
                media_type: file.media_type,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .into(),
        origin: Some(TrashOrigin {
            view_version: 1,
            name: target.display_name,
            parent_json: serde_json::to_vec(&DirectoryKey {
                library: library.space(),
                view: DATE_TYPE_VIEW.into(),
                node: "media".into(),
                groups: vec![],
            })
            .unwrap(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn deleted_members_skip_reads_and_in_flight_publication_while_a_new_file_advances_the_checkpoint()
 {
    deleted_member_batch(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_deleted_member_batch() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    weft_core::service::Owner::migrate(&url).await.unwrap();
    deleted_member_batch(Some(url)).await;
}

async fn deleted_member_batch(database: Option<String>) {
    use trove_management::recently_deleted::TrashScope;
    // Hold completion until the per-target evidence is read. After compaction the
    // durable public contract exposes only the whole-job receipt.
    let release = tokio_util::sync::CancellationToken::new();
    let completing = release.clone();
    let observer: weft_ingest::CompletionObserver = std::sync::Arc::new(move || {
        let completing = completing.clone();
        Box::pin(async move {
            completing.cancelled().await;
            Ok(())
        })
    });
    let h = Harness::database_with_completion(database, Some(observer)).await;
    let scope = TrashScope::library_owner(SPACE).unwrap();
    let before = prior_member(&h, MIDDLE, MIDDLE).await;
    let in_flight = prior_member(&h, LAST, LAST).await;
    // Remove the only page of the Work that will receive the first new target.
    let old_page = prior_member(&h, FIRST, "older-page").await;
    let original_work = old_page.member.work_id.clone();
    h.management.delete_member(&scope, old_page).await.unwrap();
    let deleted = h.management.delete_member(&scope, before).await.unwrap();
    let (key, _) = start_subscription(&h).await;
    let (marker, mut last) = read_gate(&h).await;
    assert_eq!(
        marker, b'l',
        "the previously deleted target must not open a provider Read"
    );
    let job_key = running_job(&h, &key).await;
    h.management.delete_member(&scope, in_flight).await.unwrap();
    last.write_u8(b'+').await.unwrap();
    let jobs = h.ingest.jobs();
    let targets = until(async || {
        let page = jobs.targets(&job_key, "", 8).await.unwrap();
        page.iter()
            .any(|t| t.source.id == LAST && t.excluded)
            .then_some(page)
    })
    .await;
    let target = |source: &str| targets.iter().find(|t| t.source.id == source).unwrap();
    assert!(target(FIRST).publication.is_some());
    for source in [MIDDLE, LAST] {
        assert!(
            target(source).excluded
                && target(source).publication.is_none()
                && target(source).intent.is_none()
        );
    }
    assert_eq!(target(MIDDLE).high_water_bytes, 0);
    assert_eq!(target(LAST).high_water_bytes, CONTENT.len() as u64);
    release.cancel();
    let run = until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|run| run.state == "completed")
    })
    .await;
    assert_eq!(run.published, 1);
    assert_eq!(run.discovered, 4);
    assert_eq!(run.skipped, 3); // Two library decisions and one provider-confirmed skip.
    assert_eq!(run.skip_counts.len(), 2);
    assert_eq!(run.skip_counts[0].reason, Some(SkipReason::NoMedia.into()));
    assert_eq!(run.skip_counts[0].unit, Some(SkipUnit::Record.into()));
    assert_eq!(
        run.skip_counts[1].reason,
        Some(SkipReason::Suppressed.into())
    );
    assert_eq!(run.skip_counts[1].unit, Some(SkipUnit::Attachment.into()));
    assert_eq!(run.skip_counts[1].count, 2);
    assert_eq!(run.committed_checkpoint, HEAD);
    let receipt = until(async || match jobs.query(&job_key).await.unwrap() {
        JobRecord::Compacted(receipt) => Some(receipt),
        _ => None,
    })
    .await;
    assert_eq!((receipt.published_files, receipt.confirmed_skips), (1, 3));
    assert_eq!(receipt.candidate_checkpoint.as_deref(), Some(HEAD));
    let results = h
        .management
        .job_results(MappingPage {
            command_id: run.command_id.clone(),
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(results.confirmed_skips, 3);
    assert_eq!(results.skip_counts, run.skip_counts);
    let fresh_file = &target(FIRST).publication.as_ref().unwrap().object.item_id;
    let (_, fresh_work, fresh_artifact, _, _) = graph(&h, fresh_file).await;
    assert_eq!(
        fresh_work, original_work,
        "a new page must reopen the original Work"
    );
    let library = Library::local(h.route_owner.clone(), SPACE);
    let visible = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: fresh_work,
                    relation: WORK_ARTIFACT_RELATION.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(visible.entries.len(), 1);
    assert_eq!(visible.entries[0].item.id, fresh_artifact);
    h.management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                key: deleted.key,
                command_id: id(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn two_members_project_while_a_third_target_is_still_reading() {
    let h = Harness::database(None).await;
    let (key, _) = start_subscription(&h).await;
    let mut gates = std::collections::BTreeMap::new();
    for _ in 0..2 {
        let (marker, stream) = read_gate(&h).await;
        assert!(gates.insert(marker, stream).is_none());
    }
    let job = running_job(&h, &key).await;
    let jobs = h.ingest.jobs();
    let library = Library::local(h.route_owner.clone(), SPACE);
    let verify = async |source: &str, expected: &[u8], unpublished: &[&str]| {
        let receipt = until(async || {
            jobs.targets(&job, "", 8)
                .await
                .unwrap()
                .into_iter()
                .find(|t| t.source.id == source && t.projected)
                .and_then(|t| t.publication)
        })
        .await;
        let (_, _, member, edge, imported) = graph(&h, &receipt.object.item_id).await;
        assert_eq!(Some(imported), receipt.first_published_at_ms);
        assert_eq!(edge.name, format!("{source}.bin"));
        let file = h
            .route_owner
            .item_get_file_meta(weft_core::items::GetItem {
                space: library.space(),
                item_id: receipt.object.item_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(receipt.object.file.as_ref(), Some(&file));
        assert_eq!(file.hash, blake3::hash(expected).to_hex().as_str());
        assert_eq!(
            tokio::fs::read(h.files.ready_path(&file.hash).await.unwrap())
                .await
                .unwrap(),
            expected
        );
        let targets = jobs.targets(&job, "", 8).await.unwrap();
        for source in unpublished {
            let target = targets
                .iter()
                .find(|target| target.source.id == *source)
                .unwrap();
            assert!(target.publication.is_none() && !target.projected);
        }
        assert_eq!(jobs.query(&job).await.unwrap().state(), JobState::Running);
        (member, receipt.object.item_id, file.hash)
    };
    let (first_member, first_file, first_hash) = verify(FIRST, CONTENT, &[MIDDLE, LAST]).await;
    gates.remove(&b'm').unwrap().write_u8(b'+').await.unwrap();
    let (second_member, second_file, second_hash) = verify(MIDDLE, MIDDLE_CONTENT, &[LAST]).await;
    assert_ne!(first_member, second_member);
    assert_ne!(first_file, second_file);
    assert_ne!(first_hash, second_hash);
    gates.remove(&b'l').unwrap().write_u8(b'+').await.unwrap();
    until(async || {
        h.management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|run| {
                run.command_id == job.command_id && run.state == "completed" && run.published == 3
            })
    })
    .await;
    assert!(h.finish().await.is_none());
}

async fn ordinary_batch(url: String, middle_reply: u8) {
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };

    let h = Harness::database(Some(url.clone())).await;
    let (key, mut draft) = start_subscription(&h).await;

    let mut last = None;
    for _ in 0..2 {
        let (marker, mut stream) = read_gate(&h).await;
        match marker {
            b'm' => stream.write_u8(middle_reply).await.unwrap(),
            b'l' => {
                assert!(last.replace(stream).is_none());
            }
            _ => panic!("unexpected file"),
        }
    }
    let job = running_job(&h, &key).await;
    let jobs = h.ingest.jobs();
    let first = until(async || {
        let targets = jobs.targets(&job, "", 8).await.unwrap();
        if !targets
            .iter()
            .any(|t| t.source.id == MIDDLE && t.failure.is_some())
        {
            return None;
        }
        targets
            .into_iter()
            .find(|t| t.source.id == FIRST && t.projected)
            .and_then(|t| t.publication)
    })
    .await;
    assert_eq!(jobs.query(&job).await.unwrap().state(), JobState::Running);
    let live = h
        .management
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: SPACE.into(),
            include_summary: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .entries
        .remove(0)
        .last_run
        .into_option()
        .unwrap();
    assert_eq!(live.command_id, job.command_id);
    assert_eq!(
        h.management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .checkpoint,
        b"previous"
    );
    let first_graph = graph(&h, &first.object.item_id).await;
    assert_eq!(first_graph.3.name, format!("{FIRST}.bin"));
    assert_eq!(Some(first_graph.4), first.first_published_at_ms);
    last.as_mut().unwrap().write_u8(b'+').await.unwrap();
    let history = || SubscriptionHistoryRequest {
        key: Some(key.clone()).into(),
        ..Default::default()
    };
    let run = until(async || {
        h.management
            .list_subscription_runs(history())
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(
        (
            run.state.as_str(),
            run.discovered,
            run.skipped,
            run.published,
            run.failed
        ),
        ("failed", 4, 1, 2, 1)
    );
    assert_eq!(run.previous_checkpoint, b"previous");
    assert_eq!(run.committed_checkpoint, PREFIX);
    assert_eq!(run.skip_counts.len(), 1);
    assert_eq!(run.skip_counts[0].reason, Some(SkipReason::NoMedia.into()));
    assert_eq!(run.skip_counts[0].count, 1);
    assert_eq!(live.skipped, run.skipped);
    assert_eq!(live.skip_counts, run.skip_counts);
    let targets = jobs.targets(&job, "", 8).await.unwrap();
    let middle = targets.iter().find(|t| t.source.id == MIDDLE).unwrap();
    assert_eq!(
        middle.failure.as_ref().unwrap().kind,
        weft_ingest::jobs::FailureKind::Provider
    );
    assert!(middle.publication.is_none() && !middle.projected);
    let last = targets.iter().find(|t| t.source.id == LAST).unwrap();
    assert!(last.projected);
    let last_id = last.item_id.clone().unwrap();
    let last_graph = graph(&h, &last_id).await;
    assert_eq!(first_graph.0, last_graph.0);
    assert_ne!(first_graph.1, last_graph.1);
    assert!(h.finish().await.is_some());

    // Reopening creates a new SDK instance with no local request history.
    // Keep the original time until the durable prefix has been checked.
    let closed = run.finished_at_ms.unwrap();
    let now = Arc::new(AtomicI64::new(closed));
    let clock = now.clone();
    let h = Harness::database_with_clock(
        Some(url),
        None,
        JobBudget::default(),
        None,
        Some(Arc::new(move || clock.load(Ordering::SeqCst))),
    )
    .await;
    let state = h
        .management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(state.checkpoint, PREFIX);
    assert_eq!(state.retry_keys, [MIDDLE, "unseen"]);
    assert!(state.paused_reason.is_none());
    assert_eq!(state.skip_keys, ["skipped"]);
    assert_eq!(graph(&h, &first.object.item_id).await, first_graph);
    assert_eq!(graph(&h, &last_id).await, last_graph);
    assert!(
        h.ingest
            .jobs()
            .pending_projections(&job, "", 8)
            .await
            .unwrap()
            .is_empty()
    );

    // The reopened harness has a fresh CAS directory. Restore the known fixture bytes.
    let path = h.root.path().join("known-content");
    tokio::fs::write(&path, CONTENT).await.unwrap();
    h.files.import_file(path).await.unwrap();
    h.management.start_scheduler(SPACE);
    let mut rev = h
        .management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .revision;
    for enabled in [false, true] {
        draft.config.enabled = enabled;
        rev = h
            .management
            .update_subscription(update(&key, rev, &draft.config))
            .await
            .unwrap()
            .revision;
    }
    now.store(closed + 300_000, Ordering::SeqCst);
    h.management.wake_subscription_scheduler();
    let (marker, mut middle) = read_gate(&h).await;
    assert_eq!(marker, b'm');
    middle.write_u8(b'+').await.unwrap();
    let completed = until(async || {
        h.management
            .list_subscription_runs(history())
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.state == "completed")
    })
    .await;
    let runs = h
        .management
        .list_subscription_runs(history())
        .await
        .unwrap()
        .runs;
    assert_eq!(runs[0].skip_counts, run.skip_counts);
    assert_eq!(completed.skip_counts[0], run.skip_counts[0]);
    assert_eq!(completed.previous_checkpoint, PREFIX);
    assert_eq!(completed.committed_checkpoint, HEAD);
    let recovered = DurableKey {
        namespace: "trove".into(),
        command_id: completed.command_id,
    };
    until(async || {
        matches!(
            h.ingest.jobs().query(&recovered).await.unwrap(),
            JobRecord::Compacted(_)
        )
        .then_some(())
    })
    .await;
    let state = h
        .management
        .get_subscription(key)
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(state.retry_keys, ["unseen"]);
    assert_eq!(state.skip_keys, ["skipped"]);
    assert_eq!(state.checkpoint, HEAD);
    assert_eq!(graph(&h, &last_id).await, last_graph);
    assert!(h.finish().await.is_none());
}
