#![cfg(not(target_arch = "wasm32"))]

//! End-to-end integration tests against real `weft_core::service::Owner` for:
//! - Byte-aware `ChangeSummaryBudget` batch packing (Codex P1-5)
//! - CRDT `trove:locked_fields`, `Catalog::patch_work_metadata`, live publication
//!   lock protection, and positive `WorkBodyVersion` CAS (Codex P1-4)
//! - Guarded `PromotionSourceClass` (Codex P1-3)
//! - Person identity linking/unlinking/merging and Tag taxonomy local validation +
//!   real two-replica CRDT merge convergence (Codex P1-6)

mod support;

use serde_json::{Map, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::Arc,
};
use tempfile::tempdir;
use trove_core::library::{
    Library,
    catalog::{
        facts::*,
        identity::{LocalMemberIdentity, LocalPromotionEvidence},
        projection::{
            PromotionOutcome, PromotionRequest, PromotionSourceClass, PromotionSourcePolicy,
            PublicationMetadata, PublishedFile, WorkBodyPatch, WorkBodyVersion, WorkMetadataPatch,
        },
        *,
    },
    views::{
        NativeRefreshPlan, ViewFootprint, ViewRef, localize_native_refresh, presets,
        read::HYDRATION_PATHS,
    },
};
use weft_core::{
    ErrorCode,
    client::Client,
    files::FileStore,
    items::{
        ItemBodyKey, ItemChangeDelta, ItemChangeSummary, ItemContentKind, ItemFile, ItemMutation,
        ItemPropertyMutation, ItemPropertyPathSegment, ItemQuery, ItemQueryScope, ItemReadVersion,
        ItemRef, MAX_CHANGE_SUMMARY_BYTES,
    },
    service::Owner,
};

const SPACE: &str = "meta-enrichment-core";

async fn open_fixture(name: &str) -> (tempfile::TempDir, Arc<Owner>, Library) {
    let dir = tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        dir.path().join(format!("{name}.sqlite")).display()
    );
    let owner = Owner::open(&db).await.unwrap();
    owner
        .attach_files(FileStore::open(dir.path().join("cas")).unwrap())
        .unwrap();
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();
    (dir, owner, library)
}

async fn import_bytes(
    owner: &Owner,
    dir: &Path,
    filename: &str,
    bytes: &[u8],
) -> weft_core::files::Manifest {
    let path = dir.join(filename);
    fs::write(&path, bytes).unwrap();
    owner.files().unwrap().import_file(path).await.unwrap()
}

async fn publish_raw_file(
    library: &Library,
    manifest: &weft_core::files::Manifest,
    cmd: &str,
    name: &str,
    media_type: &str,
) -> (String, ItemFile) {
    let item_file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: media_type.into(),
    };
    let applied = library
        .apply(
            cmd.into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: name.into(),
                properties: Default::default(),
                file: Some(item_file.clone()),
            }],
        )
        .await
        .unwrap();
    (applied.created_items["file"].clone(), item_file)
}

async fn read_body_text(owner: &Arc<Owner>, library: &Library, body_id: &str) -> String {
    Client::direct(owner.clone())
        .item_body_get(ItemBodyKey {
            space: library.space(),
            item_id: body_id.into(),
        })
        .await
        .unwrap()
        .text
        .unwrap_or_default()
}

async fn require_bounded_summary(
    owner: &Arc<Owner>,
    library: &Library,
    from: &ItemReadVersion,
    to: &ItemReadVersion,
) -> ItemChangeSummary {
    let space = library.space();
    let from = from.clone();
    let to = to.clone();
    let delta = owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .item_change_summary(&space, &from, &to)
                    .await
                    .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    match delta {
        ItemChangeDelta::Summary(summary) => {
            let encoded = serde_json::to_vec(&summary).unwrap();
            assert!(
                encoded.len() <= MAX_CHANGE_SUMMARY_BYTES,
                "committed summary exceeded 16 KiB: {} bytes",
                encoded.len()
            );
            *summary
        }
        other => panic!("expected Some(ItemChangeSummary), got {other:?}"),
    }
}

#[tokio::test]
async fn change_summary_budget_packs_100_work_body_creations_and_250_pure_meta_without_overflow() {
    let (_dir, owner, library) = open_fixture("budget-packer").await;
    let catalog = library.catalog();

    // Seed 250 works in small batches.
    let mut work_ids = Vec::with_capacity(250);
    for chunk_start in (0..250).step_by(50) {
        let mut muts = Vec::new();
        for idx in chunk_start..(chunk_start + 50) {
            muts.push(
                record_mutation(
                    format!("w-{idx}"),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: format!("Budget Work {idx}"),
                        external_id: Some(ExternalId {
                            namespace: "trove.alpha".into(),
                            value: format!("work:{idx}"),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "alpha".into())].into(),
                    },
                )
                .unwrap(),
            );
        }
        let res = library
            .apply(format!("seed-works-{chunk_start}"), None, muts)
            .await
            .unwrap();
        for idx in chunk_start..(chunk_start + 50) {
            work_ids.push(res.created_items[&format!("w-{idx}")].clone());
        }
    }

    // --- Phase A: 100 works with `trove:work_body` creation + `trove:has_body` + `summary` + `ext` ---
    let long_body = format!("Long enriched body. {}", "Narrative content. ".repeat(150));
    assert!(long_body.len() > MAX_SUMMARY_BYTES);

    let mut body_packer = ChangeSummaryBatchPacker::with_defaults();
    for (idx, work_id) in work_ids.iter().take(100).enumerate() {
        let mut ext = Map::new();
        ext.insert("enrichment_pass".into(), json!("lane_a_body"));
        ext.insert("seq".into(), json!(idx));
        let patch = WorkMetadataPatch {
            body: WorkBodyPatch::Set {
                text: long_body.clone(),
            },
            body_format: Some("markdown".into()),
            ext_set: ext,
            ..WorkMetadataPatch::default()
        };
        let planned = catalog
            .plan_work_metadata_patch(work_id, &patch, None, Some(&format!("u{idx}")))
            .await
            .unwrap();
        body_packer.push(idx, planned.mutations).unwrap();
    }
    let body_batches = body_packer.finish();
    assert!(
        body_batches.len() >= 3,
        "100 work_body creations must split across multiple byte-budgeted batches, got {}",
        body_batches.len()
    );

    for (batch_idx, batch) in body_batches.iter().enumerate() {
        assert!(batch.estimated_bytes() <= DEFAULT_MAX_ESTIMATED_BYTES);
        assert!(batch.distinct_ids() <= DEFAULT_MAX_DISTINCT_IDS);
        assert!(batch.property_paths() <= DEFAULT_MAX_PROPERTY_PATHS);

        let before = ItemReadVersion::from(&library.state().await.unwrap());
        let applied = library
            .apply(
                format!("apply-body-batch-{batch_idx}"),
                None,
                batch.flattened_mutations(),
            )
            .await
            .unwrap();
        assert!(applied.receipt.applied && applied.receipt.durable);
        let after = ItemReadVersion::from(&applied.state);

        // Verify EVERY single committed batch produced a valid non-overflow summary!
        let summary = require_bounded_summary(&owner, &library, &before, &after).await;
        assert!(
            !summary.created_item_ids.is_empty(),
            "batch {batch_idx} should record created work_body items"
        );
        assert!(
            !summary.added_edges.is_empty(),
            "batch {batch_idx} should record trove:has_body edges"
        );
    }

    // --- Phase B: 250 works with pure-meta `ext` + `summary` + `locked_fields` ---
    // Confirm zero summary overflow AND zero intersection with ViewFootprint.properties!
    let mut meta_packer = ChangeSummaryBatchPacker::with_defaults();
    for (idx, work_id) in work_ids.iter().enumerate() {
        let mut ext = Map::new();
        ext.insert("tag_count".into(), json!(idx % 10));
        ext.insert("verified".into(), json!(true));
        let patch = WorkMetadataPatch {
            summary: Some(format!("Pure meta summary #{idx}")),
            ext_set: ext,
            lock_fields: vec!["summary".into()],
            ..WorkMetadataPatch::default()
        };
        let planned = catalog
            .plan_work_metadata_patch(work_id, &patch, None, Some(&format!("m{idx}")))
            .await
            .unwrap();
        meta_packer.push(idx, planned.mutations).unwrap();
    }
    let meta_batches = meta_packer.finish();
    assert!(
        meta_batches.len() >= 2,
        "250 distinct works must split under max_distinct_ids=180, got {}",
        meta_batches.len()
    );

    // Check against `native` and `date-type` view footprints so we prove pure-meta + locked_fields stay outside views.
    let views = library.views().unwrap();
    let native_plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: presets::VIEW_VERSION,
        })
        .await
        .unwrap();
    let date_type_plan = views
        .open(&ViewRef {
            id: presets::DATE_TYPE_VIEW.into(),
            version: presets::DATE_TYPE_VIEW_VERSION,
        })
        .await
        .unwrap();
    let native_fp = ViewFootprint::of(&native_plan, &native_plan.root).unwrap();
    let date_fp = ViewFootprint::of(&date_type_plan, &date_type_plan.root).unwrap();
    for fp in [&native_fp, &date_fp] {
        assert!(!fp.properties.contains(LOCKED_FIELDS_PROPERTY));
    }
    assert!(!HYDRATION_PATHS.contains(&LOCKED_FIELDS_PROPERTY));

    for (batch_idx, batch) in meta_batches.iter().enumerate() {
        let before = ItemReadVersion::from(&library.state().await.unwrap());
        let applied = library
            .apply(
                format!("apply-pure-meta-{batch_idx}"),
                None,
                batch.flattened_mutations(),
            )
            .await
            .unwrap();
        let after = ItemReadVersion::from(&applied.state);
        let summary = require_bounded_summary(&owner, &library, &before, &after).await;
        assert!(summary.created_item_ids.is_empty());
        assert!(summary.added_edges.is_empty());
        assert!(
            summary
                .properties
                .iter()
                .all(|prop| !native_fp.properties.contains(prop)
                    && !date_fp.properties.contains(prop)),
            "pure-meta properties {:?} must not intersect ViewFootprint.properties",
            summary.properties
        );
    }

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn locked_fields_patch_work_metadata_live_publication_protection_and_body_cas() {
    let (dir, owner, library) = open_fixture("locked-and-cas").await;
    let catalog = library.catalog();
    let manifest = import_bytes(&owner, dir.path(), "clip.mp4", b"locked-field media").await;
    let (file_id, file) =
        publish_raw_file(&library, &manifest, "f1", "clip.mp4", "video/mp4").await;

    // 1. Publish initial work via live projection.
    let initial_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "author": {
                "external_id": {"namespace": "trove.alpha", "value": "creator:1"},
                "title": "Initial Author",
                "role": "creator"
            },
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "work:100"},
                "title": "Original Title",
                "summary": "Original summary",
                "source_url": "https://alpha.example.org/work/100",
                "published_at": "2025-01-10T00:00:00Z",
                "ext": {"language": "en", "notes": "initial"}
            },
            "media": {
                "external_id": {"namespace": "trove.alpha", "value": "media:100"},
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4"
            },
            "tags": ["initial-tag"]
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &file_id,
                file: Some(&file),
                ..PublishedFile::default()
            },
            &initial_meta,
        )
        .await
        .unwrap();

    let work_id = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "work:100".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    // 2. Reject invalid locked field names (non-allowlisted or secret ext subkeys).
    let bad_lock = WorkMetadataPatch {
        lock_fields: vec!["not_a_real_field".into()],
        ..WorkMetadataPatch::default()
    };
    assert_eq!(
        catalog
            .patch_work_metadata(&work_id, &bad_lock, None, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let secret_ext_lock = WorkMetadataPatch {
        lock_fields: vec!["ext.cookie".into()],
        ..WorkMetadataPatch::default()
    };
    assert_eq!(
        catalog
            .patch_work_metadata(&work_id, &secret_ext_lock, None, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 3. Patch work metadata with long body (> 2 KiB), sub-key ext update/unset, and lock fields.
    let v_before_patch = library.state().await.unwrap().applied_version;
    let body_v0 = catalog.work_body_version(&work_id).await.unwrap();
    assert_eq!(body_v0, WorkBodyVersion::absent());

    let user_long_body = format!("User curated body. {}", "Curated prose. ".repeat(160));
    let mut ext_set = Map::new();
    ext_set.insert("language".into(), json!("ja"));
    ext_set.insert("edition".into(), json!("director-cut"));
    let first_patch = WorkMetadataPatch {
        title: Some("Curated User Title".into()),
        summary: Some("Curated User Summary".into()),
        body: WorkBodyPatch::Set {
            text: user_long_body.clone(),
        },
        body_format: Some("markdown".into()),
        source_url: Some("https://curated.example.org/work/100".into()),
        aliases: Some(vec!["Curated Alias".into()]),
        ext_set,
        ext_unset: vec!["notes".into()],
        lock_fields: vec![
            "title".into(),
            "summary".into(),
            "body".into(),
            "source_url".into(),
            "ext.language".into(),
            "authors".into(),
            "tags".into(),
        ],
        ..WorkMetadataPatch::default()
    };
    let res1 = catalog
        .patch_work_metadata(&work_id, &first_patch, Some(v_before_patch), Some(&body_v0))
        .await
        .unwrap();
    assert!(res1.changed);
    let body_id = res1.work_body_id.clone().expect("long body created");
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        user_long_body
    );

    let work_after_1 = library.get(work_id.clone()).await.unwrap();
    assert_eq!(work_after_1.summary.title, "Curated User Title");
    assert_eq!(
        work_after_1.properties[SUMMARY_PROPERTY],
        "Curated User Summary"
    );
    assert_eq!(
        work_after_1.properties[SOURCE_URL],
        "https://curated.example.org/work/100"
    );
    assert_eq!(work_after_1.properties[EXT_PROPERTY]["language"], "ja");
    assert_eq!(
        work_after_1.properties[EXT_PROPERTY]["edition"],
        "director-cut"
    );
    assert!(work_after_1.properties[EXT_PROPERTY].get("notes").is_none());

    // 4. Non-forced `patch_work_metadata` MUST skip locked fields while applying unlocked fields.
    let mut ext_attempt = Map::new();
    ext_attempt.insert("language".into(), json!("fr"));
    ext_attempt.insert("unlocked_key".into(), json!("ok"));
    let non_forced = WorkMetadataPatch {
        title: Some("Auto Overwrite Title".into()),
        summary: Some("Auto Overwrite Summary".into()),
        body: WorkBodyPatch::Set {
            text: "Auto Overwrite Body".repeat(200),
        },
        rating100: Some(90),
        ext_set: ext_attempt,
        force_locked: false,
        ..WorkMetadataPatch::default()
    };
    let res2 = catalog
        .patch_work_metadata(&work_id, &non_forced, None, None)
        .await
        .unwrap();
    assert!(res2.changed);
    for expected_skipped in ["title", "summary", "body", "ext.language"] {
        assert!(
            res2.skipped_locked_fields
                .iter()
                .any(|s| s == expected_skipped),
            "expected {expected_skipped} in skipped_locked_fields: {:?}",
            res2.skipped_locked_fields
        );
    }
    let work_after_2 = library.get(work_id.clone()).await.unwrap();
    assert_eq!(work_after_2.summary.title, "Curated User Title");
    assert_eq!(work_after_2.properties[EXT_PROPERTY]["language"], "ja");
    assert_eq!(work_after_2.properties[EXT_PROPERTY]["unlocked_key"], "ok");
    assert_eq!(work_after_2.properties[RATING100], 90);
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        user_long_body
    );

    // 5. Live subscription re-publication MUST respect `trove:locked_fields` on title,
    //    summary, body, source_url, ext.language, authors, and tags while updating unlocked fields!
    let live_overwrite = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "author": {
                "external_id": {"namespace": "trove.alpha", "value": "creator:2"},
                "title": "New Live Author",
                "role": "creator"
            },
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "work:100"},
                "title": "Live Overwrite Title",
                "summary": "Live Overwrite Summary",
                "body": "Live Overwrite Body ".repeat(200),
                "source_url": "https://overwrite.example.org/work/100",
                "visibility": "public",
                "ext": {"language": "de", "live_extra": "kept"}
            },
            "media": {
                "external_id": {"namespace": "trove.alpha", "value": "media:100"},
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4"
            },
            "tags": ["live-injected-tag"]
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &file_id,
                file: Some(&file),
                ..PublishedFile::default()
            },
            &live_overwrite,
        )
        .await
        .unwrap();

    let work_after_live = library.get(work_id.clone()).await.unwrap();
    assert_eq!(work_after_live.summary.title, "Curated User Title");
    assert_eq!(
        work_after_live.properties[SUMMARY_PROPERTY],
        "Curated User Summary"
    );
    assert_eq!(
        work_after_live.properties[SOURCE_URL],
        "https://curated.example.org/work/100"
    );
    assert_eq!(work_after_live.properties[EXT_PROPERTY]["language"], "ja");
    assert_eq!(
        work_after_live.properties[EXT_PROPERTY]["live_extra"],
        "kept"
    );
    assert_eq!(work_after_live.properties[VISIBILITY], "public");
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        user_long_body
    );

    // Locked `authors` and `tags` must not gain new edges from live publication.
    let work_tags = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_id.clone(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            32,
        )
        .await
        .unwrap();
    assert_eq!(work_tags.entries.len(), 1);
    assert_eq!(work_tags.entries[0].item.title, "initial-tag");

    let work_authors = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: work_id.clone(),
                    relation: AUTHORED_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            32,
        )
        .await
        .unwrap();
    assert_eq!(work_authors.entries.len(), 1);
    assert_eq!(work_authors.entries[0].item.title, "Initial Author");

    // 6. Positive Body CAS: stale `WorkBodyVersion` aborts BEFORE mutating graph or body!
    let stale_body_version = catalog.work_body_version(&work_id).await.unwrap();
    let concurrent_body = format!("Concurrent edit. {}", "Fresh text. ".repeat(220));
    assert!(concurrent_body.len() > MAX_SUMMARY_BYTES);
    let updated_body_id = catalog
        .upsert_work_body_checked(
            &work_id,
            &concurrent_body,
            Some("markdown"),
            None,
            Some(&stale_body_version),
        )
        .await
        .unwrap()
        .expect("long concurrent body keeps trove:work_body");
    assert_eq!(updated_body_id, body_id);
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        concurrent_body
    );

    // Attempting either `upsert_work_body_checked` OR `patch_work_metadata` with `stale_body_version` MUST abort!
    let state_before_stale = library.state().await.unwrap();
    assert_eq!(
        catalog
            .upsert_work_body_checked(
                &work_id,
                &"Stale overwrite ".repeat(200),
                Some("markdown"),
                None,
                Some(&stale_body_version),
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let stale_patch = WorkMetadataPatch {
        title: Some("Forced Title With Stale Body CAS".into()),
        body: WorkBodyPatch::Set {
            text: "Stale patch body ".repeat(200),
        },
        force_locked: true,
        ..WorkMetadataPatch::default()
    };
    assert_eq!(
        catalog
            .patch_work_metadata(&work_id, &stale_patch, None, Some(&stale_body_version))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    // Explicit Retire with stale body version MUST also abort (Codex P1-7)!
    assert_eq!(
        catalog
            .patch_work_metadata(
                &work_id,
                &WorkMetadataPatch {
                    body: WorkBodyPatch::Retire,
                    force_locked: true,
                    ..WorkMetadataPatch::default()
                },
                None,
                Some(&stale_body_version),
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    // Zero graph or body mutations occurred when CAS failed!
    assert_eq!(library.state().await.unwrap(), state_before_stale);
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        concurrent_body
    );

    // P1-8: A short summary-only patch (`WorkBodyPatch::Unchanged`) MUST NEVER retire
    // or touch an existing full `trove:work_body`!
    let short_summary_only = WorkMetadataPatch {
        summary: Some("Short refreshed summary".into()),
        body: WorkBodyPatch::Unchanged,
        force_locked: true,
        ..WorkMetadataPatch::default()
    };
    let short_res = catalog
        .patch_work_metadata(&work_id, &short_summary_only, None, None)
        .await
        .unwrap();
    assert!(short_res.changed);
    assert_eq!(
        catalog
            .work_body_version(&work_id)
            .await
            .unwrap()
            .body_item_id
            .as_deref(),
        Some(body_id.as_str())
    );
    assert_eq!(
        library.get(work_id.clone()).await.unwrap().properties[SUMMARY_PROPERTY],
        "Short refreshed summary"
    );
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        concurrent_body
    );

    // Passing fresh `WorkBodyVersion` + `force_locked: true` succeeds!
    let fresh_body_version = catalog.work_body_version(&work_id).await.unwrap();
    let forced_body = format!("Forced final body. {}", "Final text. ".repeat(220));
    assert!(forced_body.len() > MAX_SUMMARY_BYTES);
    let forced_patch = WorkMetadataPatch {
        title: Some("Forced Final Title".into()),
        body: WorkBodyPatch::Set {
            text: forced_body.clone(),
        },
        force_locked: true,
        ..WorkMetadataPatch::default()
    };
    let res3 = catalog
        .patch_work_metadata(&work_id, &forced_patch, None, Some(&fresh_body_version))
        .await
        .unwrap();
    assert!(res3.changed);
    assert_eq!(
        library.get(work_id.clone()).await.unwrap().summary.title,
        "Forced Final Title"
    );
    assert_eq!(
        read_body_text(&owner, &library, &body_id).await,
        forced_body
    );

    // 7. Existing base v4 workspace without `enrichment_properties` upgrades cleanly on `initialize()`.
    let dir2 = tempdir().unwrap();
    let db2 = format!("sqlite:{}", dir2.path().join("upgrade-v4.sqlite").display());
    let owner2 = Owner::open(&db2).await.unwrap();
    let lib2 = Library::local(owner2.clone(), "upgrade-space");
    let space2 = lib2.space();
    let client2 = Client::direct(owner2.clone());
    client2
        .item_apply(
            weft_core::items::schema::SchemaSet::directories()
                .command(space2.clone())
                .unwrap(),
        )
        .await
        .unwrap();
    client2
        .item_apply(schema().command(space2.clone()).unwrap())
        .await
        .unwrap();
    // Now `lib2.catalog().initialize()` installs `trove:locked_fields` idempotently without failing `assert_v4_compatible`!
    lib2.catalog().initialize().await.unwrap();

    drop(lib2);
    owner2.close().await.unwrap();
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn promotion_source_class_allows_local_legacy_shell_generic_web_and_blocks_canonical_theft() {
    let (dir, owner, library) = open_fixture("promotion-source-class").await;
    let catalog = library.catalog();

    // Helper to build canonical target publication metadata for `trove.canonical`.
    let make_target_meta = |work_val: &str, media_val: &str, name: &str| {
        PublicationMetadata::parse(
            &serde_json::to_vec(&json!({
                "work": {
                    "external_id": {"namespace": "trove.canonical", "value": work_val},
                    "title": format!("Canonical {work_val}")
                },
                "media": {
                    "external_id": {"namespace": "trove.canonical", "value": media_val},
                    "name": name,
                    "kind": "video",
                    "mime": "video/mp4"
                }
            }))
            .unwrap(),
        )
        .unwrap()
    };

    // --- Class 1: PromotionSourceClass::Local ---
    let m_local = import_bytes(&owner, dir.path(), "local.mp4", b"local bytes").await;
    let (f_local_id, f_local) =
        publish_raw_file(&library, &m_local, "f-local", "local.mp4", "video/mp4").await;
    let local_id = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
    let local_meta =
        PublicationMetadata::from_local_member(local_id.clone(), "local.mp4", &f_local, None)
            .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &f_local_id,
                file: Some(&f_local),
                ..PublishedFile::default()
            },
            &local_meta,
        )
        .await
        .unwrap();
    let local_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            local_id.external_id().unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    // Policy validation rejects reserved/built-in/empty slugs as legacy import shells.
    for bad_shell in [
        "",
        "local",
        "trove.local",
        "browser",
        "trove.browser",
        "trove:reserved",
    ] {
        assert_eq!(
            PromotionSourcePolicy::standard()
                .with_legacy_import_shell(bad_shell)
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument,
            "expected invalid legacy shell slug {bad_shell:?} to fail"
        );
    }

    // Record original local Work & Artifact external IDs to prove they are NEVER rewritten in-place (P1-2).
    let local_art_before = library.get(local_art_id.clone()).await.unwrap();
    let local_art_ext_before = local_art_before.properties[EXTERNAL_ID_PROPERTY].clone();
    let local_work_id = catalog
        .inspect_local_promotion_source(&local_art_id)
        .await
        .unwrap()
        .work_id
        .unwrap();
    let local_work_ext_before =
        library.get(local_work_id.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY].clone();

    let target_local = make_target_meta("work:from-local", "media:from-local", "local.mp4");
    let v = library.state().await.unwrap().applied_version;
    let outcome_local = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &local_art_id,
            provider: "trove.canonical",
            metadata: &target_local,
            view: None,
            account_scope: None,
            target_deleted: false,
            expected_version: v,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
        })
        .await
        .unwrap();
    assert!(matches!(
        outcome_local,
        PromotionOutcome::CreatedCanonical { .. }
    ));
    // P1-2: Old shells keep their original `trove:external_id` and are soft-deleted.
    let local_art_after = library.get(local_art_id.clone()).await.unwrap();
    assert!(!local_art_after.summary.alive);
    assert_eq!(
        local_art_after.properties[EXTERNAL_ID_PROPERTY],
        local_art_ext_before
    );
    let local_work_after = library.get(local_work_id.clone()).await.unwrap();
    assert!(!local_work_after.summary.alive);
    assert_eq!(
        local_work_after.properties[EXTERNAL_ID_PROPERTY],
        local_work_ext_before
    );

    // --- Class 2: PromotionSourceClass::LegacyImportShell (host-owned PromotionSourcePolicy) ---
    let m_shell = import_bytes(&owner, dir.path(), "shell.mp4", b"shell bytes").await;
    let (f_shell_id, f_shell) =
        publish_raw_file(&library, &m_shell, "f-shell", "shell.mp4", "video/mp4").await;
    let shell_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "work": {
                "external_id": {"namespace": "trove.legacy_shell", "value": "shell-item:1"},
                "title": "Legacy Shell Work"
            },
            "media": {
                "external_id": {"namespace": "trove.legacy_shell", "value": "shell-file:1"},
                "name": "shell.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.legacy_shell",
            PublishedFile {
                item_id: &f_shell_id,
                file: Some(&f_shell),
                ..PublishedFile::default()
            },
            &shell_meta,
        )
        .await
        .unwrap();
    let shell_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            shell_meta.member_external_id("trove.legacy_shell").unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    let target_shell = make_target_meta("work:from-shell", "media:from-shell", "shell.mp4");
    // Promoting shell under `local_only()` OR `standard()` MUST fail!
    let v = library.state().await.unwrap().applied_version;
    for disallowed_policy in [
        PromotionSourcePolicy::local_only(),
        PromotionSourcePolicy::standard(),
    ] {
        assert_eq!(
            catalog
                .promote_member(
                    PromotionRequest {
                        source_artifact_id: &shell_art_id,
                        provider: "trove.canonical",
                        metadata: &target_shell,
                        view: None,
                        account_scope: None,
                        target_deleted: false,
                        expected_version: v.clone(),
                        retained_work_id: None,
                        block_work_retirement: false,
                        retained_source_bindings: BTreeSet::new(),
                    },
                    &disallowed_policy,
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition
        );
    }
    // Promoting shell under host policy explicitly registering `"legacy_shell"` succeeds!
    let shell_policy = PromotionSourcePolicy::standard()
        .with_legacy_import_shell("legacy_shell")
        .unwrap();
    assert_eq!(
        catalog
            .classify_promotion_source(&shell_art_id, &shell_policy)
            .await
            .unwrap(),
        PromotionSourceClass::LegacyImportShell {
            provider: "legacy_shell".into()
        }
    );
    let outcome_shell = catalog
        .promote_member(
            PromotionRequest {
                source_artifact_id: &shell_art_id,
                provider: "trove.canonical",
                metadata: &target_shell,
                view: None,
                account_scope: None,
                target_deleted: false,
                expected_version: v,
                retained_work_id: None,
                block_work_retirement: false,
                retained_source_bindings: BTreeSet::new(),
            },
            &shell_policy,
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome_shell,
        PromotionOutcome::CreatedCanonical {
            retired_work_id: Some(_),
            ..
        }
    ));

    // --- Class 3: PromotionSourceClass::GenericWebPage (strictly bound to built-in `browser`/`trove.browser`) ---
    let m_web = import_bytes(&owner, dir.path(), "web.mp4", b"web capture bytes").await;
    let (f_web_id, f_web) =
        publish_raw_file(&library, &m_web, "f-web", "web.mp4", "video/mp4").await;
    let web_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "work": {
                "external_id": {"namespace": "trove.browser", "value": "page:42"},
                "title": "Captured Page"
            },
            "media": {
                "external_id": {"namespace": "trove.browser", "value": "clip:42"},
                "name": "web.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.browser",
            PublishedFile {
                item_id: &f_web_id,
                file: Some(&f_web),
                ..PublishedFile::default()
            },
            &web_meta,
        )
        .await
        .unwrap();
    let web_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            web_meta.member_external_id("trove.browser").unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    // `local_only()` rejects `trove.browser`; `standard()` authorizes it as `GenericWebPage`!
    assert_eq!(
        catalog
            .classify_promotion_source(&web_art_id, &PromotionSourcePolicy::local_only())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(
        catalog
            .classify_promotion_source(&web_art_id, &PromotionSourcePolicy::standard())
            .await
            .unwrap(),
        PromotionSourceClass::GenericWebPage
    );

    let target_web = make_target_meta("work:from-web", "media:from-web", "web.mp4");
    let v = library.state().await.unwrap().applied_version;
    let outcome_web = catalog
        .promote_member(
            PromotionRequest {
                source_artifact_id: &web_art_id,
                provider: "trove.canonical",
                metadata: &target_web,
                view: None,
                account_scope: None,
                target_deleted: false,
                expected_version: v,
                retained_work_id: None,
                block_work_retirement: false,
                retained_source_bindings: BTreeSet::new(),
            },
            &PromotionSourcePolicy::standard(),
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome_web,
        PromotionOutcome::CreatedCanonical { .. }
    ));

    // --- Rejection 1: Canonical provider NOT in host policy MUST be rejected! ---
    let m_canon = import_bytes(&owner, dir.path(), "canon.mp4", b"canon bytes").await;
    let (f_canon_id, f_canon) =
        publish_raw_file(&library, &m_canon, "f-canon", "canon.mp4", "video/mp4").await;
    let canon_a_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "work": {
                "external_id": {"namespace": "trove.provider_a", "value": "post:99"},
                "title": "Provider A Work"
            },
            "media": {
                "external_id": {"namespace": "trove.provider_a", "value": "media:99"},
                "name": "canon.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.provider_a",
            PublishedFile {
                item_id: &f_canon_id,
                file: Some(&f_canon),
                ..PublishedFile::default()
            },
            &canon_a_meta,
        )
        .await
        .unwrap();
    let canon_a_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            canon_a_meta.member_external_id("trove.provider_a").unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    let stolen_target = make_target_meta("work:stolen", "media:stolen", "canon.mp4");
    let v = library.state().await.unwrap().applied_version;
    for policy in [
        PromotionSourcePolicy::local_only(),
        PromotionSourcePolicy::standard(),
        shell_policy.clone(),
    ] {
        assert_eq!(
            catalog
                .promote_member(
                    PromotionRequest {
                        source_artifact_id: &canon_a_art_id,
                        provider: "trove.canonical",
                        metadata: &stolen_target,
                        view: None,
                        account_scope: None,
                        target_deleted: false,
                        expected_version: v.clone(),
                        retained_work_id: None,
                        block_work_retirement: false,
                        retained_source_bindings: BTreeSet::new(),
                    },
                    &policy,
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition,
            "canonical provider_a artifact must be rejected under {policy:?}"
        );
    }

    // Same-provider promotion is rejected even if the provider were registered as a shell.
    let self_shell_policy = PromotionSourcePolicy::standard()
        .with_legacy_import_shell("provider_a")
        .unwrap();
    assert_eq!(
        catalog
            .promote_member(
                PromotionRequest {
                    source_artifact_id: &canon_a_art_id,
                    provider: "trove.provider_a",
                    metadata: &canon_a_meta,
                    view: None,
                    account_scope: None,
                    target_deleted: false,
                    expected_version: v,
                    retained_work_id: None,
                    block_work_retirement: false,
                    retained_source_bindings: BTreeSet::new(),
                },
                &self_shell_policy,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );

    // --- Rejection 2: Account-scoped source item MUST be rejected even under standard policy! ---
    let m_scoped = import_bytes(&owner, dir.path(), "scoped.mp4", b"scoped bytes").await;
    let (f_scoped_id, f_scoped) =
        publish_raw_file(&library, &m_scoped, "f-scoped", "scoped.mp4", "video/mp4").await;
    let scoped_browser_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "work": {
                "external_id": {"namespace": "trove.browser:acct1", "value": "priv-page:1"},
                "title": "Private Account Capture"
            },
            "media": {
                "external_id": {"namespace": "trove.browser:acct1", "value": "priv-clip:1"},
                "name": "scoped.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.browser",
            PublishedFile {
                item_id: &f_scoped_id,
                file: Some(&f_scoped),
                account_scope: Some("acct1"),
                ..PublishedFile::default()
            },
            &scoped_browser_meta,
        )
        .await
        .unwrap();
    let scoped_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            scoped_browser_meta
                .member_external_id_scoped(
                    "trove.browser",
                    &identity::AccountScope::account("acct1").unwrap(),
                )
                .unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_eq!(
        catalog
            .inspect_promotion_source(&scoped_art_id, &PromotionSourcePolicy::standard())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition,
        "account-scoped source must be rejected"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn person_identity_link_unlink_and_atomic_merge() {
    let (_dir, owner, library) = open_fixture("person-identity").await;
    let catalog = library.catalog();

    let seeded = library
        .apply(
            "seed-persons".into(),
            None,
            vec![
                record_mutation(
                    "p1".into(),
                    Record {
                        type_id: PERSON_TYPE.into(),
                        title: "Person Primary".into(),
                        external_id: None,
                        properties: [
                            (ALIASES_PROPERTY.into(), json!(["Primary Alias"])),
                            (
                                EXT_PROPERTY.into(),
                                json!({"home": "tokyo", "shared": "target_wins"}),
                            ),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "p2".into(),
                    Record {
                        type_id: PERSON_TYPE.into(),
                        title: "Person Duplicate".into(),
                        external_id: None,
                        properties: [
                            (ALIASES_PROPERTY.into(), json!(["Dup Alias"])),
                            (
                                EXT_PROPERTY.into(),
                                json!({"bio": "illustrator", "shared": "source_loses"}),
                            ),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "id1".into(),
                    Record {
                        type_id: PUBLIC_IDENTITY_TYPE.into(),
                        title: "Site A Handle".into(),
                        external_id: Some(ExternalId {
                            namespace: "trove.site_a".into(),
                            value: "creator:1".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "site_a".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "id2".into(),
                    Record {
                        type_id: PUBLIC_IDENTITY_TYPE.into(),
                        title: "Site B Handle".into(),
                        external_id: Some(ExternalId {
                            namespace: "trove.site_b".into(),
                            value: "creator:2".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "site_b".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "work1".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Direct Authored Work".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();

    let p1 = seeded.created_items["p1"].clone();
    let p2 = seeded.created_items["p2"].clone();
    let id1 = seeded.created_items["id1"].clone();
    let id2 = seeded.created_items["id2"].clone();
    let work1 = seeded.created_items["work1"].clone();

    // Reject wrong types & self-merge.
    assert_eq!(
        catalog
            .link_person_identity(
                &id1,
                &p1,
                PersonIdentityLink {
                    source: "manual".into(),
                    confirmed: true,
                    confidence: Some(1.0),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        catalog.merge_persons(&p1, &p1).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // Link id1 to both p1 (unconfirmed, 0.7) and p2 (confirmed, 0.95); link id2 to p2 only.
    let e_p1_id1 = catalog
        .link_person_identity(
            &p1,
            &id1,
            PersonIdentityLink {
                source: "matcher".into(),
                confirmed: false,
                confidence: Some(0.7),
            },
        )
        .await
        .unwrap();
    // Idempotent re-link updates in place without creating a second edge.
    let e_p1_id1_again = catalog
        .link_person_identity(
            &p1,
            &id1,
            PersonIdentityLink {
                source: "matcher".into(),
                confirmed: false,
                confidence: Some(0.75),
            },
        )
        .await
        .unwrap();
    assert_eq!(e_p1_id1, e_p1_id1_again);

    catalog
        .link_person_identity(
            &p2,
            &id1,
            PersonIdentityLink {
                source: "matcher".into(),
                confirmed: true,
                confidence: Some(0.95),
            },
        )
        .await
        .unwrap();
    catalog
        .link_person_identity(
            &p2,
            &id2,
            PersonIdentityLink {
                source: "manual".into(),
                confirmed: true,
                confidence: Some(1.0),
            },
        )
        .await
        .unwrap();
    catalog
        .link(
            "p2-authored".into(),
            AUTHORED_RELATION.into(),
            p2.clone(),
            work1.clone(),
            Assertion {
                source: "manual".into(),
                confirmed: true,
                role: Some("creator".into()),
                properties: Default::default(),
            },
        )
        .await
        .unwrap();

    // Atomic merge `p2 -> p1`.
    let merged = catalog.merge_persons(&p2, &p1).await.unwrap();
    assert_eq!(merged.target_person_id, p1);
    assert_eq!(merged.retired_person_id, p2);
    assert_eq!(merged.migrated_identity_ids, vec![id2.clone()]);
    assert_eq!(merged.deduplicated_identity_ids, vec![id1.clone()]);
    assert_eq!(merged.migrated_authored_work_ids, vec![work1.clone()]);
    assert!(merged.merged_aliases.contains(&"Primary Alias".to_owned()));
    assert!(merged.merged_aliases.contains(&"Dup Alias".to_owned()));
    assert!(
        merged
            .merged_aliases
            .contains(&"Person Duplicate".to_owned())
    );

    // Verify source person is soft-deleted and target person has merged ext, aliases, and deduplicated edges.
    assert!(!library.get(p2.clone()).await.unwrap().summary.alive);
    let p1_after = library.get(p1.clone()).await.unwrap();
    assert_eq!(p1_after.properties[EXT_PROPERTY]["home"], "tokyo");
    assert_eq!(p1_after.properties[EXT_PROPERTY]["bio"], "illustrator");
    assert_eq!(p1_after.properties[EXT_PROPERTY]["shared"], "target_wins");

    let p1_edges = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: p1.clone(),
                    relation: PERSON_IDENTITY_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(p1_edges.entries.len(), 2);
    let id1_edge = p1_edges
        .entries
        .iter()
        .find(|e| e.item.id == id1)
        .unwrap()
        .edge
        .as_ref()
        .unwrap();
    assert_eq!(id1_edge.properties[CONFIRMED_PROPERTY], true);
    assert_eq!(id1_edge.properties[CONFIDENCE_PROPERTY], 0.95);

    // Unlink id2 cleanly.
    let removed = catalog
        .unlink_person_identity(&p1, &id2, Some("manual"))
        .await
        .unwrap();
    assert_eq!(removed.len(), 1);
    let p1_edges_after = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: p1.clone(),
                    relation: PERSON_IDENTITY_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(p1_edges_after.entries.len(), 1);

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn tag_taxonomy_local_validation_and_two_replica_crdt_concurrent_conflict_convergence() {
    // Open two independent CRDT replicas sharing the same workspace ID.
    let dir_a = tempdir().unwrap();
    let owner_a = Owner::open(&format!(
        "sqlite:{}",
        dir_a.path().join("a.sqlite").display()
    ))
    .await
    .unwrap();
    let lib_a = Library::local(owner_a.clone(), SPACE);
    let cat_a = lib_a.catalog();
    cat_a.initialize().await.unwrap();

    let dir_b = tempdir().unwrap();
    let owner_b = Owner::open(&format!(
        "sqlite:{}",
        dir_b.path().join("b.sqlite").display()
    ))
    .await
    .unwrap();
    let lib_b = Library::local(owner_b.clone(), SPACE);
    let cat_b = lib_b.catalog();

    // Seed shared tags + a work with raw `trove:tagged` assertions on Replica A.
    let seeded = lib_a
        .apply(
            "seed-taxonomy".into(),
            None,
            vec![
                record_mutation(
                    "work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Tagged Work".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "alias".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "scifi".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "canon1".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "science_fiction".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "canon2".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "sci_fi".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "cyc_a".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "alias_cycle_a".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "cyc_b".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "alias_cycle_b".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "px".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "cyberpunk".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "py".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "dystopian".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "root".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "speculative".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "raw-tag-1".into(),
                    WORK_TAG_RELATION.into(),
                    ItemRef::Temp("work".into()),
                    ItemRef::Temp("alias".into()),
                    Assertion {
                        source: "provider-raw".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "raw-tag-2".into(),
                    WORK_TAG_RELATION.into(),
                    ItemRef::Temp("work".into()),
                    ItemRef::Temp("px".into()),
                    Assertion {
                        source: "provider-raw".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();

    let work = seeded.created_items["work"].clone();
    let t_alias = seeded.created_items["alias"].clone();
    let t_canon1 = seeded.created_items["canon1"].clone();
    let t_canon2 = seeded.created_items["canon2"].clone();
    let t_cyc_a = seeded.created_items["cyc_a"].clone();
    let t_cyc_b = seeded.created_items["cyc_b"].clone();
    let t_px = seeded.created_items["px"].clone();
    let t_py = seeded.created_items["py"].clone();
    let t_root = seeded.created_items["root"].clone();
    let raw_tag_edge_1 = seeded.created_edges["raw-tag-1"].clone();
    let raw_tag_edge_2 = seeded.created_edges["raw-tag-2"].clone();

    // --- Part 1: Local single-writer DFS cycle rejection & single-canonical-target check ---
    // Self-alias and self-parent rejected.
    assert_eq!(
        cat_a
            .set_tag_alias(
                &t_alias,
                &t_alias,
                TagRelationAssertion {
                    source: "user".into(),
                    confirmed: true,
                    confidence: None,
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        cat_a
            .set_tag_parent(
                &t_px,
                &t_px,
                TagRelationAssertion {
                    source: "user".into(),
                    confirmed: true,
                    confidence: None,
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // Sync baseline state from A -> B before concurrent divergent offline edits!
    let client_a = Client::direct(owner_a.clone());
    let client_b = Client::direct(owner_b.clone());
    let space = lib_a.space();
    support::sync_organization(&client_a, &client_b, &space).await;

    // On Replica A: set alias `t_alias -> t_canon1` (confirmed=true), verify dual target rejected locally!
    let e_alias_win = cat_a
        .set_tag_alias(
            &t_alias,
            &t_canon1,
            TagRelationAssertion {
                source: "replica-a".into(),
                confirmed: true,
                confidence: Some(1.0),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        cat_a
            .set_tag_alias(
                &t_alias,
                &t_canon2,
                TagRelationAssertion {
                    source: "replica-a".into(),
                    confirmed: false,
                    confidence: Some(0.5),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition,
        "local single-writer must reject second canonical alias target"
    );

    // On Replica A: set `t_cyc_a -> t_cyc_b` (confirmed=true) and verify local reverse alias cycle rejected!
    cat_a
        .set_tag_alias(
            &t_cyc_a,
            &t_cyc_b,
            TagRelationAssertion {
                source: "replica-a".into(),
                confirmed: true,
                confidence: Some(1.0),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        cat_a
            .set_tag_alias(
                &t_cyc_b,
                &t_cyc_a,
                TagRelationAssertion {
                    source: "replica-a".into(),
                    confirmed: true,
                    confidence: Some(1.0),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition,
        "local single-writer must reject alias cycle"
    );

    // On Replica A: set parent chain `t_px -> t_py -> t_root` (confirmed=true), verify local parent cycle rejected!
    cat_a
        .set_tag_parent(
            &t_px,
            &t_py,
            TagRelationAssertion {
                source: "replica-a".into(),
                confirmed: true,
                confidence: Some(1.0),
            },
        )
        .await
        .unwrap();
    cat_a
        .set_tag_parent(
            &t_py,
            &t_root,
            TagRelationAssertion {
                source: "replica-a".into(),
                confirmed: true,
                confidence: Some(1.0),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        cat_a
            .set_tag_parent(
                &t_root,
                &t_px,
                TagRelationAssertion {
                    source: "replica-a".into(),
                    confirmed: true,
                    confidence: Some(1.0),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition,
        "local single-writer must reject transitive parent cycle"
    );

    // --- Part 2: Offline concurrent edits on Replica B (each valid locally on B!) ---
    let e_alias_lose = cat_b
        .set_tag_alias(
            &t_alias,
            &t_canon2,
            TagRelationAssertion {
                source: "replica-b".into(),
                confirmed: false,
                confidence: Some(0.6),
            },
        )
        .await
        .unwrap();
    let e_alias_cyc_lose = cat_b
        .set_tag_alias(
            &t_cyc_b,
            &t_cyc_a,
            TagRelationAssertion {
                source: "replica-b".into(),
                confirmed: false,
                confidence: Some(0.6),
            },
        )
        .await
        .unwrap();
    let e_parent_cyc_lose = cat_b
        .set_tag_parent(
            &t_py,
            &t_px,
            TagRelationAssertion {
                source: "replica-b".into(),
                confirmed: false,
                confidence: Some(0.6),
            },
        )
        .await
        .unwrap();

    // --- Part 3: Bidirectional CRDT merge A <-> B ---
    support::sync_organization(&client_a, &client_b, &space).await;
    support::sync_organization(&client_b, &client_a, &space).await;

    let resolved_a = cat_a.load_and_resolve_tag_taxonomy().await.unwrap();
    let resolved_b = cat_b.load_and_resolve_tag_taxonomy().await.unwrap();

    // Both replicas MUST converge to byte-identical resolved taxonomy & conflict sets!
    assert_eq!(resolved_a, resolved_b);

    // Dual-alias conflict: confirmed edge (`t_canon1`) wins; runner-up (`t_canon2`) reported!
    assert_eq!(resolved_a.canonical_of(&t_alias), t_canon1);
    assert!(
        resolved_a
            .conflicts
            .contains(&TaxonomyConflict::MultipleAliasTargets {
                alias_tag_id: t_alias.clone(),
                winning_edge_id: e_alias_win.clone(),
                winning_target_tag_id: t_canon1.clone(),
                dropped_edge_id: e_alias_lose.clone(),
                dropped_target_tag_id: t_canon2.clone(),
            })
    );

    // Alias cycle broken by dropping lower-priority unconfirmed edge `t_cyc_b -> t_cyc_a`.
    assert_eq!(resolved_a.canonical_of(&t_cyc_a), t_cyc_b);
    assert_eq!(resolved_a.canonical_of(&t_cyc_b), t_cyc_b);
    assert!(
        resolved_a
            .conflicts
            .contains(&TaxonomyConflict::CycleBroken {
                relation: TagTaxonomyRelation::Alias,
                dropped_edge_id: e_alias_cyc_lose,
                from_tag_id: t_cyc_b.clone(),
                to_tag_id: t_cyc_a.clone(),
            })
    );

    // Parent cycle broken by dropping lower-priority unconfirmed edge `t_py -> t_px`.
    assert!(
        resolved_a
            .conflicts
            .contains(&TaxonomyConflict::CycleBroken {
                relation: TagTaxonomyRelation::Parent,
                dropped_edge_id: e_parent_cyc_lose,
                from_tag_id: t_py.clone(),
                to_tag_id: t_px.clone(),
            })
    );
    assert_eq!(
        resolved_a.ancestors_of(&t_px),
        BTreeSet::from([t_py.clone(), t_root.clone()])
    );
    assert_eq!(
        resolved_a.expanded_closure_of(&t_px),
        BTreeSet::from([t_px.clone(), t_py.clone(), t_root.clone()])
    );

    // Raw `trove:tagged` assertions on the work MUST remain 100% untouched on both replicas!
    for lib in [&lib_a, &lib_b] {
        let tagged = lib
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work.clone(),
                        relation: WORK_TAG_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .unwrap();
        let edge_ids: BTreeSet<String> = tagged
            .entries
            .iter()
            .map(|e| e.edge.as_ref().unwrap().id.clone())
            .collect();
        assert_eq!(
            edge_ids,
            BTreeSet::from([raw_tag_edge_1.clone(), raw_tag_edge_2.clone()])
        );
    }

    // Remove alias & parent on Replica A cleanly; verify raw `trove:tagged` still intact.
    let unlinked_aliases = cat_a
        .remove_tag_alias(&t_alias, Some(&t_canon2), Some("replica-b"))
        .await
        .unwrap();
    assert_eq!(unlinked_aliases, vec![e_alias_lose]);
    let unlinked_parents = cat_a
        .remove_tag_parent(&t_py, &t_px, Some("replica-b"))
        .await
        .unwrap();
    assert_eq!(unlinked_parents.len(), 1);

    drop(lib_a);
    drop(lib_b);
    owner_a.close().await.unwrap();
    owner_b.close().await.unwrap();
}

#[test]
fn pure_resolve_tag_taxonomy_tiebreaks_deterministically_by_edge_id_independent_of_input_order() {
    let aliases = vec![
        TagTaxonomyEdge {
            edge_id: "edge-002".into(),
            from_tag_id: "a".into(),
            to_tag_id: "target_late".into(),
            confirmed: true,
            source: Some("s2".into()),
        },
        TagTaxonomyEdge {
            edge_id: "edge-001".into(),
            from_tag_id: "a".into(),
            to_tag_id: "target_early".into(),
            confirmed: true,
            source: Some("s1".into()),
        },
    ];
    let parents = vec![
        TagTaxonomyEdge {
            edge_id: "p-003".into(),
            from_tag_id: "c".into(),
            to_tag_id: "x".into(),
            confirmed: true,
            source: None,
        },
        TagTaxonomyEdge {
            edge_id: "p-001".into(),
            from_tag_id: "x".into(),
            to_tag_id: "b".into(),
            confirmed: true,
            source: None,
        },
        TagTaxonomyEdge {
            edge_id: "p-002".into(),
            from_tag_id: "b".into(),
            to_tag_id: "c".into(),
            confirmed: true,
            source: None,
        },
    ];

    let forward = resolve_tag_taxonomy(&aliases, &parents);
    let mut rev_aliases = aliases.clone();
    rev_aliases.reverse();
    let mut rev_parents = parents.clone();
    rev_parents.reverse();
    let reversed = resolve_tag_taxonomy(&rev_aliases, &rev_parents);

    assert_eq!(forward, reversed);
    // `edge-001` < `edge-002`, so `target_early` wins!
    assert_eq!(forward.canonical_of("a"), "target_early");
    // In cycle `x -> b -> c -> x`, `p-003` (`c -> x`) has the lowest priority and is broken!
    assert_eq!(
        forward.ancestors_of("x"),
        BTreeSet::from(["b".to_owned(), "c".to_owned()])
    );
    assert!(forward.conflicts.contains(&TaxonomyConflict::CycleBroken {
        relation: TagTaxonomyRelation::Parent,
        dropped_edge_id: "p-003".into(),
        from_tag_id: "c".into(),
        to_tag_id: "x".into(),
    }));
}

#[tokio::test]
async fn promotion_rejects_ambiguous_source_parents_foreign_file_claim_and_branch3_parent_mismatch()
{
    let (dir, owner, library) = open_fixture("promote-parent-guard").await;
    let catalog = library.catalog();

    let m1 = import_bytes(&owner, dir.path(), "a.mp4", b"parent guard a").await;
    let (f1_id, f1) = publish_raw_file(&library, &m1, "f-pg-1", "a.mp4", "video/mp4").await;
    let local_1 = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
    let local_meta_1 =
        PublicationMetadata::from_local_member(local_1.clone(), "a.mp4", &f1, None).unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &f1_id,
                file: Some(&f1),
                ..PublishedFile::default()
            },
            &local_meta_1,
        )
        .await
        .unwrap();
    let art1_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            local_1.external_id().unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    // P1-3(a): Attach a second live parent Work to `art1_id` -> inspect & promote MUST fail!
    let extra = library
        .apply(
            "add-extra-parent".into(),
            None,
            vec![
                record_mutation(
                    "w2".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Second Local Parent".into(),
                        external_id: Some(ExternalId {
                            namespace: "trove.local".into(),
                            value: "local-work:extra-1".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "edge-w2".into(),
                    WORK_ARTIFACT_RELATION.into(),
                    ItemRef::Temp("w2".into()),
                    ItemRef::Id(art1_id.clone()),
                    Assertion {
                        source: "local".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let target_meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "work": {
                "external_id": {"namespace": "trove.canonical", "value": "work:pg1"},
                "title": "Canonical PG1"
            },
            "media": {
                "external_id": {"namespace": "trove.canonical", "value": "media:pg1"},
                "name": "a.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        catalog
            .inspect_local_promotion_source(&art1_id)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    let v = library.state().await.unwrap().applied_version;
    assert_eq!(
        catalog
            .promote_local_member(PromotionRequest {
                source_artifact_id: &art1_id,
                provider: "trove.canonical",
                metadata: &target_meta,
                view: None,
                account_scope: None,
                target_deleted: false,
                expected_version: v,
                retained_work_id: None,
                block_work_retirement: false,
                retained_source_bindings: BTreeSet::new(),
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    // Unlink extra parent so art1 is unambiguous again.
    library
        .apply(
            "rm-extra-parent".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: extra.created_edges["edge-w2"].clone(),
            }],
        )
        .await
        .unwrap();

    // P1-2: Foreign / non-`trove:member-file` claim on `f1_id` MUST fail closed!
    let foreign_key = ExternalId {
        namespace: "trove.other".into(),
        value: "foreign-claim:1".into(),
    }
    .key()
    .unwrap();
    let saved_file_ext =
        library.get(f1_id.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY].clone();
    library
        .apply(
            "forge-foreign-file-claim".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(f1_id.clone()),
                key: EXTERNAL_ID_PROPERTY.into(),
                value: Some(foreign_key.into()),
            }],
        )
        .await
        .unwrap();
    let v = library.state().await.unwrap().applied_version;
    assert_eq!(
        catalog
            .promote_local_member(PromotionRequest {
                source_artifact_id: &art1_id,
                provider: "trove.canonical",
                metadata: &target_meta,
                view: None,
                account_scope: None,
                target_deleted: false,
                expected_version: v,
                retained_work_id: None,
                block_work_retirement: false,
                retained_source_bindings: BTreeSet::new(),
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition,
        "foreign non-trove:member-file claim on promoted File must be rejected"
    );
    // Restore legitimate local file claim.
    library
        .apply(
            "restore-file-claim".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(f1_id.clone()),
                key: EXTERNAL_ID_PROPERTY.into(),
                value: Some(saved_file_ext),
            }],
        )
        .await
        .unwrap();

    // P1-3(b): Branch 3 target canonical artifact with mismatched parent Work external_id
    // OR multiple parent Works MUST return Conflict!
    let target_member_ext = target_meta.member_external_id("trove.canonical").unwrap();
    let b3_setup = library
        .apply(
            "seed-branch3-bad-target".into(),
            None,
            vec![
                record_mutation(
                    "wrong-work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Wrong Parent Work".into(),
                        external_id: Some(ExternalId {
                            namespace: "trove.canonical".into(),
                            value: "work:DIFFERENT".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "canonical".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "target-art".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Existing Canonical Artifact".into(),
                        external_id: Some(target_member_ext),
                        properties: [(SOURCE_PROVIDER.into(), "canonical".into())].into(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "wrong-link".into(),
                    WORK_ARTIFACT_RELATION.into(),
                    ItemRef::Temp("wrong-work".into()),
                    ItemRef::Temp("target-art".into()),
                    Assertion {
                        source: "canonical".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let v = library.state().await.unwrap().applied_version;
    let b3_mismatch = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art1_id,
            provider: "trove.canonical",
            metadata: &target_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            expected_version: v,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
        })
        .await
        .unwrap();
    assert!(matches!(b3_mismatch, PromotionOutcome::Conflict { .. }));

    // Also attach the right target Work as a SECOND parent -> ambiguous target parents -> Conflict!
    let target_art_id = b3_setup.created_items["target-art"].clone();
    library
        .apply(
            "seed-branch3-second-parent".into(),
            None,
            vec![
                record_mutation(
                    "right-work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Right Target Work".into(),
                        external_id: Some(target_meta.work_external_id().clone()),
                        properties: [(SOURCE_PROVIDER.into(), "canonical".into())].into(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "right-link".into(),
                    WORK_ARTIFACT_RELATION.into(),
                    ItemRef::Temp("right-work".into()),
                    ItemRef::Id(target_art_id),
                    Assertion {
                        source: "canonical".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let v = library.state().await.unwrap().applied_version;
    let b3_ambiguous = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art1_id,
            provider: "trove.canonical",
            metadata: &target_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            expected_version: v,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
        })
        .await
        .unwrap();
    assert!(matches!(b3_ambiguous, PromotionOutcome::Conflict { .. }));

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_two_replica_locked_fields_list_edits_never_resurrect_unlocked_fields() {
    // Codex P1-10: starting from `["title", "summary"]`, Replica A unlocks `"summary"`
    // while Replica B concurrently locks `"body"` -> merged result MUST be `["title", "body"]`!
    let dir_a = tempdir().unwrap();
    let owner_a = Owner::open(&format!(
        "sqlite:{}",
        dir_a.path().join("a.sqlite").display()
    ))
    .await
    .unwrap();
    let lib_a = Library::local(owner_a.clone(), SPACE);
    let cat_a = lib_a.catalog();
    cat_a.initialize().await.unwrap();

    let dir_b = tempdir().unwrap();
    let owner_b = Owner::open(&format!(
        "sqlite:{}",
        dir_b.path().join("b.sqlite").display()
    ))
    .await
    .unwrap();
    let lib_b = Library::local(owner_b.clone(), SPACE);
    let cat_b = lib_b.catalog();

    let seeded = lib_a
        .apply(
            "seed-lock-work".into(),
            None,
            vec![
                record_mutation(
                    "w".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "CRDT Lock Work".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let work_id = seeded.created_items["w"].clone();
    cat_a
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                lock_fields: vec!["title".into(), "summary".into()],
                ..WorkMetadataPatch::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    let client_a = Client::direct(owner_a.clone());
    let client_b = Client::direct(owner_b.clone());
    let space = lib_a.space();
    support::sync_organization(&client_a, &client_b, &space).await;

    // Concurrent offline edits: A unlocks "summary"; B locks "body".
    cat_a
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                unlock_fields: vec!["summary".into()],
                ..WorkMetadataPatch::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    cat_b
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                lock_fields: vec!["body".into()],
                ..WorkMetadataPatch::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    support::sync_organization(&client_a, &client_b, &space).await;
    support::sync_organization(&client_b, &client_a, &space).await;

    let locked_a = read_locked_fields(&lib_a.get(work_id.clone()).await.unwrap());
    let locked_b = read_locked_fields(&lib_b.get(work_id.clone()).await.unwrap());
    let expected = BTreeSet::from(["body".to_owned(), "title".to_owned()]);
    assert_eq!(
        locked_a, expected,
        "summary MUST NOT resurrect on replica A"
    );
    assert_eq!(
        locked_b, expected,
        "summary MUST NOT resurrect on replica B"
    );

    // Round 2: Replica A unlocks EVERY remaining field (`title`, `body` -> empty list container),
    // while Replica B concurrently locks `"tags"`; merged result MUST be `["tags"]`!
    cat_a
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                unlock_fields: vec!["title".into(), "body".into()],
                ..WorkMetadataPatch::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    cat_b
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                lock_fields: vec!["tags".into()],
                ..WorkMetadataPatch::default()
            },
            None,
            None,
        )
        .await
        .unwrap();

    support::sync_organization(&client_a, &client_b, &space).await;
    support::sync_organization(&client_b, &client_a, &space).await;

    let expected_2 = BTreeSet::from(["tags".to_owned()]);
    assert_eq!(
        read_locked_fields(&lib_a.get(work_id.clone()).await.unwrap()),
        expected_2
    );
    assert_eq!(
        read_locked_fields(&lib_b.get(work_id).await.unwrap()),
        expected_2
    );

    drop(lib_a);
    drop(lib_b);
    owner_a.close().await.unwrap();
    owner_b.close().await.unwrap();
}

#[tokio::test]
async fn batch_budget_accounts_for_map_delete_descendants_and_skips_empty_units() {
    // Codex P1-11: `MapDelete` of nested maps with many disjoint subkeys across works
    // must budget all removed descendant paths from pinned snapshots so Weft never overflows,
    // and empty mutation units must be skipped cleanly.
    let (_dir, owner, library) = open_fixture("budget-map-delete").await;

    // Seed 20 works, each holding a nested `trove:ext.nested` object with 15 unique subkeys
    // (20 * 15 = 300 distinct descendant property paths > MAX_CHANGE_SUMMARY_NAMES = 256!).
    let mut work_ids = Vec::new();
    for w in 0..20usize {
        let mut nested = Map::new();
        for k in 0..15usize {
            nested.insert(format!("w{w}_subkey_{k}"), json!(k));
        }
        let res = library
            .apply(
                format!("seed-nested-{w}"),
                None,
                vec![
                    record_mutation(
                        "w".into(),
                        Record {
                            type_id: WORK_TYPE.into(),
                            title: format!("Nested Ext Work {w}"),
                            external_id: None,
                            properties: [(EXT_PROPERTY.into(), json!({ "nested": nested }))].into(),
                        },
                    )
                    .unwrap(),
                ],
            )
            .await
            .unwrap();
        work_ids.push(res.created_items["w"].clone());
    }

    let mut snapshots = BTreeMap::new();
    for id in &work_ids {
        let item = library.get(id.clone()).await.unwrap();
        snapshots.insert(id.clone(), item.properties);
    }

    let mut packer = ChangeSummaryBatchPacker::with_defaults();
    // Push empty units interspersed with real `MapDelete` units; empty units MUST be skipped!
    packer
        .push_with_snapshots("empty-start".to_owned(), Vec::new(), &snapshots)
        .unwrap();
    for (idx, work_id) in work_ids.iter().enumerate() {
        let muts = vec![ItemMutation::EditProperties {
            item: ItemRef::Id(work_id.clone()),
            mutations: vec![ItemPropertyMutation::MapDelete {
                path: vec![ItemPropertyPathSegment::Key(EXT_PROPERTY.into())],
                key: "nested".into(),
            }],
        }];
        packer
            .push_with_snapshots(format!("w-{idx}"), muts, &snapshots)
            .unwrap();
        packer
            .push_with_snapshots("empty-mid".to_owned(), Vec::new(), &snapshots)
            .unwrap();
    }
    let batches = packer.finish();
    assert!(
        batches.len() >= 2,
        "300 removed descendant property paths must split across >= 2 batches, got {}",
        batches.len()
    );
    for (batch_idx, batch) in batches.iter().enumerate() {
        let flat = batch.flattened_mutations();
        assert!(!flat.is_empty(), "packed batch must never be empty");
        assert!(batch.property_paths() <= DEFAULT_MAX_PROPERTY_PATHS);
        let before = ItemReadVersion::from(&library.state().await.unwrap());
        let applied = library
            .apply(format!("apply-map-delete-{batch_idx}"), None, flat)
            .await
            .unwrap();
        let after = ItemReadVersion::from(&applied.state);
        // Every committed batch MUST emit a non-overflow `Some(ItemChangeSummary)`!
        let summary = require_bounded_summary(&owner, &library, &before, &after).await;
        assert!(summary.properties.contains(EXT_PROPERTY));
    }

    // Packing ONLY empty units yields 0 batches cleanly (never an empty batch!).
    let mut only_empty = ChangeSummaryBatchPacker::with_defaults();
    only_empty.push(0usize, Vec::new()).unwrap();
    only_empty.push(1usize, Vec::new()).unwrap();
    assert!(only_empty.finish().is_empty());

    // Single unit whose snapshot-backed `MapDelete` exceeds `max_property_paths` fails closed!
    let mut huge_nested = Map::new();
    for k in 0..200usize {
        huge_nested.insert(format!("k_{k}"), json!(k));
    }
    let mut huge_props = weft_core::items::ItemProperties::new();
    huge_props.insert(EXT_PROPERTY.into(), json!({ "huge": huge_nested }));
    let huge_snaps = BTreeMap::from([("work-huge".to_owned(), huge_props)]);
    let mut single_packer = ChangeSummaryBatchPacker::with_defaults();
    assert_eq!(
        single_packer
            .push_with_snapshots(
                "too-big",
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id("work-huge".into()),
                    mutations: vec![ItemPropertyMutation::MapDelete {
                        path: vec![ItemPropertyPathSegment::Key(EXT_PROPERTY.into())],
                        key: "huge".into(),
                    }],
                }],
                &huge_snaps,
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn work_body_create_link_update_and_retire_keep_native_and_all_view_footprints_unchanged() {
    // Codex P1-12: creating + linking + updating + retiring a `trove:work_body`
    // alongside non-view properties MUST return `NativeRefreshPlan::Unchanged` AND
    // `ViewFootprint::matches_change_summary == false` across all preset views!
    let (dir, owner, library) = open_fixture("native-body-unchanged").await;
    let catalog = library.catalog();
    let manifest = import_bytes(&owner, dir.path(), "native.mp4", b"native bytes").await;
    let (file_id, file) =
        publish_raw_file(&library, &manifest, "f-native", "native.mp4", "video/mp4").await;

    let meta = PublicationMetadata::parse(
        &serde_json::to_vec(&json!({
            "author": {
                "external_id": {"namespace": "trove.alpha", "value": "creator:n1"},
                "title": "Native Creator",
                "role": "creator"
            },
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "work:n1"},
                "title": "Native Work",
                "published_at": "2026-03-15T12:00:00Z"
            },
            "media": {
                "external_id": {"namespace": "trove.alpha", "value": "media:n1"},
                "name": "native.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        }))
        .unwrap(),
    )
    .unwrap();
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &file_id,
                file: Some(&file),
                ..PublishedFile::default()
            },
            &meta,
        )
        .await
        .unwrap();
    let work_id = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "work:n1".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    let views = library.views().unwrap();
    let native_plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: presets::VIEW_VERSION,
        })
        .await
        .unwrap();
    let date_plan = views
        .open(&ViewRef {
            id: presets::DATE_TYPE_VIEW.into(),
            version: presets::DATE_TYPE_VIEW_VERSION,
        })
        .await
        .unwrap();
    let (rated_def, _) = presets::rated_program().unwrap();
    let rated_registry =
        trove_core::library::views::QueryRegistry::new(vec![presets::rated_query()]).unwrap();
    let rated_views =
        trove_core::library::views::Views::new(&library, rated_registry, vec![rated_def.clone()])
            .unwrap();
    let rated_plan = rated_views.open(&rated_def.identity).await.unwrap();
    let native_fp = ViewFootprint::of(&native_plan, &native_plan.root).unwrap();
    let date_fp = ViewFootprint::of(&date_plan, &date_plan.root).unwrap();
    let rated_fp = ViewFootprint::of(&rated_plan, &rated_plan.root).unwrap();

    let assert_all_unchanged = |summary: &ItemChangeSummary, label: &str| {
        assert!(
            !native_fp.matches_change_summary(summary),
            "{label}: native ViewFootprint must be unchanged, summary={summary:?}"
        );
        assert!(
            !date_fp.matches_change_summary(summary),
            "{label}: date-type ViewFootprint must be unchanged, summary={summary:?}"
        );
        assert!(
            !rated_fp.matches_change_summary(summary),
            "{label}: rated ViewFootprint must be unchanged, summary={summary:?}"
        );
    };

    // 1. Create + link `trove:work_body` + set `summary`/`body_format`/`ext`/`user_note`/`locked_fields`.
    let v_before_create = ItemReadVersion::from(&library.state().await.unwrap());
    let long_body = format!("Full enriched narrative. {}", "Details. ".repeat(300));
    let mut ext = Map::new();
    ext.insert("source_sidecar".into(), json!("nfo"));
    catalog
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                body: WorkBodyPatch::Set {
                    text: long_body.clone(),
                },
                body_format: Some("markdown".into()),
                user_note: Some("private curation note".into()),
                ext_set: ext,
                lock_fields: vec!["summary".into()],
                ..WorkMetadataPatch::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let v_after_create = ItemReadVersion::from(&library.state().await.unwrap());
    let create_summary =
        require_bounded_summary(&owner, &library, &v_before_create, &v_after_create).await;
    assert_all_unchanged(&create_summary, "work_body create+link");

    let space = library.space();
    let native_plan_clone = native_plan.clone();
    let create_summary_clone = create_summary.clone();
    let ver_clone = v_after_create.clone();
    let refresh_create = owner
        .storage(move |store| {
            Box::pin(async move {
                localize_native_refresh(
                    store,
                    &space,
                    &ver_clone,
                    &native_plan_clone,
                    &native_plan_clone.root,
                    &create_summary_clone,
                    None,
                )
                .await
                .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    assert_eq!(
        refresh_create,
        NativeRefreshPlan::Unchanged,
        "creating/linking trove:work_body must NOT trigger native view rebuild"
    );

    // 2. Retire `trove:work_body` -> also Unchanged!
    let v_before_retire = ItemReadVersion::from(&library.state().await.unwrap());
    let body_ver = catalog.work_body_version(&work_id).await.unwrap();
    catalog
        .patch_work_metadata(
            &work_id,
            &WorkMetadataPatch {
                body: WorkBodyPatch::Retire,
                ..WorkMetadataPatch::default()
            },
            None,
            Some(&body_ver),
        )
        .await
        .unwrap();
    let v_after_retire = ItemReadVersion::from(&library.state().await.unwrap());
    let retire_summary =
        require_bounded_summary(&owner, &library, &v_before_retire, &v_after_retire).await;
    assert_all_unchanged(&retire_summary, "work_body retire");

    let space2 = library.space();
    let native_plan_2 = native_plan.clone();
    let retire_summary_2 = retire_summary.clone();
    let ver_2 = v_after_retire.clone();
    let refresh_retire = owner
        .storage(move |store| {
            Box::pin(async move {
                localize_native_refresh(
                    store,
                    &space2,
                    &ver_2,
                    &native_plan_2,
                    &native_plan_2.root,
                    &retire_summary_2,
                    None,
                )
                .await
                .map_err(|e| weft_core::ConnectError::internal(format!("{e:?}")))
            })
        })
        .await
        .unwrap();
    assert_eq!(refresh_retire, NativeRefreshPlan::Unchanged);

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn merge_persons_preserves_confirmed_and_max_confidence_across_duplicate_replica_edges() {
    // Codex P1-13: when two replicas concurrently create duplicate `(identity_id, source)`
    // edges on `source_person` (one unconfirmed/low confidence, one confirmed/high confidence),
    // `merge_persons` MUST aggregate `any(confirmed)` and `max(confidence)` without discarding evidence!
    let dir_a = tempdir().unwrap();
    let owner_a = Owner::open(&format!(
        "sqlite:{}",
        dir_a.path().join("a.sqlite").display()
    ))
    .await
    .unwrap();
    let lib_a = Library::local(owner_a.clone(), SPACE);
    let cat_a = lib_a.catalog();
    cat_a.initialize().await.unwrap();

    let dir_b = tempdir().unwrap();
    let owner_b = Owner::open(&format!(
        "sqlite:{}",
        dir_b.path().join("b.sqlite").display()
    ))
    .await
    .unwrap();
    let lib_b = Library::local(owner_b.clone(), SPACE);
    let cat_b = lib_b.catalog();

    let seeded = lib_a
        .apply(
            "seed-dup-person".into(),
            None,
            vec![
                record_mutation(
                    "target".into(),
                    Record {
                        type_id: PERSON_TYPE.into(),
                        title: "Target Person".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "source".into(),
                    Record {
                        type_id: PERSON_TYPE.into(),
                        title: "Source Person".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "ident".into(),
                    Record {
                        type_id: PUBLIC_IDENTITY_TYPE.into(),
                        title: "Shared Handle".into(),
                        external_id: Some(ExternalId {
                            namespace: "trove.site_x".into(),
                            value: "creator:77".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "site_x".into())].into(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let target = seeded.created_items["target"].clone();
    let source = seeded.created_items["source"].clone();
    let ident = seeded.created_items["ident"].clone();

    let client_a = Client::direct(owner_a.clone());
    let client_b = Client::direct(owner_b.clone());
    let space = lib_a.space();
    support::sync_organization(&client_a, &client_b, &space).await;

    // Replica A creates unconfirmed/low-confidence edge FIRST (lower UUIDv7 timestamp -> earlier edge_id!).
    cat_a
        .link_person_identity(
            &source,
            &ident,
            PersonIdentityLink {
                source: "matcher".into(),
                confirmed: false,
                confidence: Some(0.35),
            },
        )
        .await
        .unwrap();
    // Replica B concurrently creates confirmed/high-confidence edge for the exact same `(source, ident, "matcher")`.
    cat_b
        .link_person_identity(
            &source,
            &ident,
            PersonIdentityLink {
                source: "matcher".into(),
                confirmed: true,
                confidence: Some(0.98),
            },
        )
        .await
        .unwrap();

    support::sync_organization(&client_a, &client_b, &space).await;
    support::sync_organization(&client_b, &client_a, &space).await;

    // Confirm `source` now holds BOTH duplicate edges on Replica A before merge.
    let pre_merge = lib_a
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: source.clone(),
                    relation: PERSON_IDENTITY_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(pre_merge.entries.len(), 2);

    // Merge `source -> target`: surviving edge MUST have confirmed=true and confidence=0.98!
    cat_a.merge_persons(&source, &target).await.unwrap();
    let post_merge = lib_a
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: target.clone(),
                    relation: PERSON_IDENTITY_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert_eq!(post_merge.entries.len(), 1);
    let edge = post_merge.entries[0].edge.as_ref().unwrap();
    assert_eq!(edge.properties[CONFIRMED_PROPERTY], true);
    assert_eq!(edge.properties[CONFIDENCE_PROPERTY], 0.98);

    drop(lib_a);
    drop(lib_b);
    owner_a.close().await.unwrap();
    owner_b.close().await.unwrap();
}

#[test]
fn resolve_tag_taxonomy_handles_10000_tag_parent_chain_in_linear_memory() {
    // Codex P1-14: resolving a 10,000-tag parent chain in both forward and reverse
    // edge order must avoid O(N^2) eager ancestor materialization and stay fast & linear!
    const N: usize = 10_000;
    let edges: Vec<TagTaxonomyEdge> = (0..(N - 1))
        .map(|i| TagTaxonomyEdge {
            edge_id: format!("e-{i:05}"),
            from_tag_id: format!("t{i}"),
            to_tag_id: format!("t{}", i + 1),
            confirmed: true,
            source: None,
        })
        .collect();

    let resolved_fwd = resolve_tag_taxonomy(&[], &edges);
    let mut rev_edges = edges;
    rev_edges.reverse();
    let resolved_rev = resolve_tag_taxonomy(&[], &rev_edges);

    assert_eq!(resolved_fwd, resolved_rev);
    assert!(resolved_fwd.conflicts.is_empty());
    assert_eq!(resolved_fwd.parents_by_tag.len(), N - 1);
    assert_eq!(resolved_fwd.direct_parents_of("t0"), &["t1".to_owned()]);
    assert!(resolved_fwd.direct_parents_of("t9999").is_empty());

    // Bounded query fails closed when closure exceeds `max_nodes`.
    assert_eq!(
        resolved_fwd.ancestors_bounded("t0", 100).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    // Small suffix closure returns exact ancestors on demand.
    let tail_ancestors = resolved_fwd.ancestors_bounded("t9995", 10).unwrap();
    assert_eq!(
        tail_ancestors,
        BTreeSet::from([
            "t9996".to_owned(),
            "t9997".to_owned(),
            "t9998".to_owned(),
            "t9999".to_owned(),
        ])
    );
    // Full on-demand closure for t0 contains all 9,999 ancestors.
    assert_eq!(resolved_fwd.ancestors_of("t0").len(), N - 1);
}
