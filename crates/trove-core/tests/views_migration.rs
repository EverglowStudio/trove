#![cfg(not(target_arch = "wasm32"))]

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        LOCATED_AT_RELATION, SIMILARITY_CLUSTER_TYPE, SIMILARITY_MEMBER_RELATION,
        SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_BITRATE_BPS, MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE,
            MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS,
            PresentationFacts, RATING100, SIM_ALGO_VERSION, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE,
            SIM_CLUSTER_KEY, SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION, SIM_MEDIA_KIND, SIM_RANK,
            SIM_RECLAIMABLE_BYTES, SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_BAND, SIM_SORT_ORDINAL,
            SIM_TIER, SIM_TIER_EXACT, SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH,
            TimeField, VARIANT_KEY,
        },
    },
    views::{
        AppViewQuery, CREATED_VIEW, CompiledQuery, DirectoryKey, FieldFormat, MountPresetKind,
        NativeViewLayout, OrderDirection, OrderKind, ProviderViewSpec, ScopedOrder,
        VIEW_DEFINITION_PROPERTY, VIEW_ENABLED_PROPERTY, ViewActionSpec, ViewDefinition,
        ViewFieldDisplay, ViewLayout, ViewLookupRequest, ViewPageRequest, ViewPlan,
        ViewPresentation, ViewSource, ViewSpec, ViewTarget,
        engine::{ViewQueryRequest, ViewRowPayload},
        migration_tool::{
            LegacyProgramKind, LegacyViewEntry, LegacyViewSnapshot, MigrationFaultInjection,
            WorkspaceRecoveryRecord, dry_run_migration, execute_migration,
            execute_migration_with_fault, inventory_legacy_snapshot, plan_migration,
            reconcile_migration, validate_migration_subroots, verify_mount_equivalence,
            verify_mount_equivalence_with_limit,
        },
        presets::{self, AppBuiltinMountRefs},
        read::ViewReadState,
    },
};
use weft_core::{ErrorCode, client::Client, items::MAX_ITEM_PROPERTIES_BYTES, service::Owner};

const OBJECTS_DIR_NAME: &str = "_objects";

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn open_library(dir: &tempfile::TempDir, name: &str) -> (Arc<Owner>, Library) {
    let url = format!("sqlite:{}", dir.path().join(format!("{name}.db")).display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), name);
    library.catalog().initialize().await.unwrap();
    library.view_store().initialize().await.unwrap();
    (owner, library)
}

fn provider_spec(id: &str, label: &str, layout: NativeViewLayout) -> ProviderViewSpec {
    ProviderViewSpec {
        id: id.into(),
        label: label.into(),
        short_code: None,
        layout,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    }
}

fn sample_providers(count: usize) -> Vec<ProviderViewSpec> {
    (0..count)
        .map(|i| {
            let layout = match i % 5 {
                0 => NativeViewLayout::CreatorMediaHybrid,
                1 => NativeViewLayout::YearFlat,
                2 => NativeViewLayout::CreatorFlat,
                3 => NativeViewLayout::SourceTree,
                _ => NativeViewLayout::ChannelDateFlat,
            };
            provider_spec(
                &format!("provider-{i:02}"),
                &format!("Provider {i:02}"),
                layout,
            )
        })
        .collect()
}

fn legacy_preset_program(preset: MountPresetKind, providers: &[ProviderViewSpec]) -> Value {
    let (version, def) = match preset {
        MountPresetKind::Native => (
            presets::VIEW_VERSION,
            presets::native_with_providers(providers),
        ),
        MountPresetKind::DateType => (
            presets::DATE_TYPE_VIEW_VERSION,
            presets::date_type_with_providers(providers),
        ),
    };
    let matching = presets::registry().unwrap().compile(&def.query).unwrap();
    json!({
        "preset": preset,
        "version": version,
        "providers": providers,
        "matching": matching,
    })
}

fn legacy_inline_program(def: &ViewDefinition, matching: &CompiledQuery) -> Value {
    json!({
        "definition": def,
        "matching": matching,
    })
}

#[allow(clippy::too_many_arguments)]
async fn seed_work_with_file(
    library: &Library,
    title: &str,
    provider: &str,
    import_ms: i64,
    rating100: Option<i64>,
    file_name: &str,
    hash_seed: &[u8],
    size: u64,
    source_rel_path: Option<(&str, &str)>, // (parent_dir, rel_path)
) -> (String, String, String) {
    let hash = blake3::hash(hash_seed).to_hex().to_string();
    let mut work_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), provider.into()),
        (TimeField::Published.property().into(), import_ms.into()),
    ]
    .into();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some(file_name.into()),
        ..Default::default()
    })
    .unwrap();
    let art_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), provider.into()),
        (MEDIA_KIND.into(), "image".into()),
        (MEDIA_MIME.into(), "image/jpeg".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (TimeField::LatestImport.property().into(), import_ms.into()),
        (PRESENTATION_FACTS.into(), pres.clone()),
    ]
    .into();

    let mut muts = vec![
        ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: title.into(),
            properties: work_props,
            file: None,
        },
        ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: file_name.into(),
            properties: art_props,
            file: None,
        },
        ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: file_name.into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size,
                media_type: "image/jpeg".into(),
            }),
        },
        ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp("a".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            temp_id: "af".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("f".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (VARIANT_KEY.into(), "original".into()),
                (IS_PREFERRED.into(), true.into()),
                (PRESENTATION_FACTS.into(), pres),
            ]
            .into(),
            order: ItemOrderTarget::End,
        },
    ];

    if let Some((parent_dir, rel_path)) = source_rel_path {
        muts.push(ItemMutation::Create {
            temp_id: "loc".into(),
            kind: ItemContentKind::Metadata,
            types: vec![SOURCE_LOCATION_TYPE.into()],
            title: file_name.into(),
            properties: [
                (SOURCE_PROVIDER.into(), provider.into()),
                (SOURCE_PARENT_DIR.into(), parent_dir.into()),
                (SOURCE_REL_PATH.into(), rel_path.into()),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Link {
            temp_id: "aloc".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("loc".into()),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }

    let created = library.apply(new_id(), None, muts).await.unwrap();
    (
        created.created_items["w"].clone(),
        created.created_items["a"].clone(),
        created.created_items["f"].clone(),
    )
}

// ============================================================================
// M01: Inventory, conversion, 16 KiB enforcement, reference/cycle/privilege blocking
// ============================================================================

#[tokio::test]
async fn m01_inventory_conversion_id_map_and_reconciliation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, target) = open_library(&dir, "m01").await;

    let providers_25 = sample_providers(25);
    let mut subroot_providers = providers_25[..2].to_vec();
    subroot_providers.push(provider_spec(
        "stash",
        "Stash %2F",
        NativeViewLayout::SourceTree,
    ));
    let _ = seed_work_with_file(
        &target,
        "M01 Stash Archive",
        "stash",
        1_741_564_800_000,
        None,
        "archive.jpg",
        b"m01-stash",
        2_048,
        Some(("data", "data/archive.jpg")),
    )
    .await;
    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let legacy_native_id = "11111111-1111-7111-8111-111111111111".to_owned();
    let legacy_date_id = "22222222-2222-7222-8222-222222222222".to_owned();
    let legacy_rated_id = "33333333-3333-7333-8333-333333333333".to_owned();
    let legacy_subroot_ref_id = "44444444-4444-7444-8444-444444444444".to_owned();

    let snapshot = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: legacy_native_id.clone(),
                title: "Native 25".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers_25),
                enabled: true,
                extra_properties: [("user:note".into(), "kept".into())].into(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: legacy_date_id.clone(),
                title: "Date Type".into(),
                program: legacy_preset_program(MountPresetKind::DateType, &providers_25[..3]),
                enabled: false,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: false,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: legacy_rated_id.clone(),
                title: "Rated Mount".into(),
                program: legacy_inline_program(&rated_def, &rated_match),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: legacy_subroot_ref_id.clone(),
                title: "Stash Subroot".into(),
                program: legacy_preset_program(MountPresetKind::Native, &subroot_providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: vec!["Stash %2F".into(), "data".into()],
                publish: true,
                references_view_id: Some(legacy_native_id.clone()),
                read_only_scope: false,
            },
        ],
    };

    let inv = inventory_legacy_snapshot(&snapshot);
    assert!(!inv.is_blocking());
    assert_eq!(inv.total_entries, 4);
    assert_eq!(inv.supported_entries.len(), 4);
    assert!(inv.unsupported_entries.is_empty());
    assert!(matches!(
        inv.supported_entries[0].program_kind,
        LegacyProgramKind::PresetNative {
            provider_count: 25,
            ..
        }
    ));
    assert!(matches!(
        inv.supported_entries[1].program_kind,
        LegacyProgramKind::PresetDateType {
            provider_count: 3,
            ..
        }
    ));
    assert!(matches!(
        inv.supported_entries[2].program_kind,
        LegacyProgramKind::Inline { .. }
    ));

    let recovery = WorkspaceRecoveryRecord {
        pinned_view_ids: vec![legacy_native_id.clone(), legacy_subroot_ref_id.clone()],
        active_view_id: Some(legacy_rated_id.clone()),
        tab_view_ids: vec![legacy_date_id.clone()],
    };

    let dry_run = dry_run_migration(&target, &snapshot, Some(&recovery))
        .await
        .unwrap();
    assert_eq!(dry_run.checked_mounts.len(), 4);
    assert!(dry_run.checked_mounts.iter().all(|c| c.resolved));
    assert!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "dry-run must perform zero writes"
    );

    let receipt = execute_migration(&target, &snapshot, Some(&recovery))
        .await
        .unwrap();
    assert!(!receipt.idempotent_replay);
    assert_eq!(receipt.id_map.len(), 4);

    // Verify 1:1 rewritten workspace recovery record.
    let rewritten = receipt.rewritten_recovery.as_ref().unwrap();
    assert_eq!(
        rewritten.pinned_view_ids,
        vec![
            receipt.id_map[&legacy_native_id].clone(),
            receipt.id_map[&legacy_subroot_ref_id].clone()
        ]
    );
    assert_eq!(
        rewritten.active_view_id.as_deref(),
        Some(receipt.id_map[&legacy_rated_id].as_str())
    );
    assert_eq!(
        rewritten.tab_view_ids,
        vec![receipt.id_map[&legacy_date_id].clone()]
    );

    // Verify rewritten internal reference + preserved extra property + 16 KiB cap.
    let migrated_native_id = &receipt.id_map[&legacy_native_id];
    let raw_native = target.get(migrated_native_id.clone()).await.unwrap();
    assert_eq!(raw_native.properties.get("user:note"), Some(&json!("kept")));
    assert!(raw_native.properties.contains_key(VIEW_DEFINITION_PROPERTY));
    assert_eq!(
        raw_native.properties.get(VIEW_ENABLED_PROPERTY),
        Some(&json!(true))
    );
    let raw_bytes = serde_json::to_vec(&raw_native.properties).unwrap().len();
    assert!(raw_bytes <= MAX_ITEM_PROPERTIES_BYTES);

    let migrated_subroot = target
        .view_store()
        .get(receipt.id_map[&legacy_subroot_ref_id].clone())
        .await
        .unwrap();
    assert_eq!(
        migrated_subroot.spec.source,
        ViewSource::Directory {
            view_id: Some(migrated_native_id.clone()),
            subroot: vec!["Stash %2F".into(), "data".into()],
        }
    );

    // Add one built-in App preset separately and verify reconciliation cleanly accounts for it.
    let preset_spec = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "recent_imports")
        .unwrap()
        .spec;
    let preset_id = target
        .view_store()
        .create(new_id(), None, preset_spec, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let report = reconcile_migration(&target, &snapshot, &receipt, &[preset_id])
        .await
        .unwrap();
    assert!(report.is_clean(), "mismatches: {:?}", report.mismatches);
    assert_eq!(report.source_count, 4);
    assert_eq!(report.migrated_count, 4);
    assert_eq!(report.app_presets_added_count, 1);
    assert!(
        report
            .entries
            .iter()
            .all(|e| e.mount_open_ok && e.property_bytes <= MAX_ITEM_PROPERTIES_BYTES)
    );
}

#[tokio::test]
async fn m01_blocks_unsupported_oversized_dangling_cycles_and_privilege_escalation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, target) = open_library(&dir, "m01-blocks").await;

    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let valid_prog = legacy_inline_program(&rated_def, &rated_match);

    // 1. Unknown/unsupported program fails inventory + plan before writing anything.
    let unknown_snap = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "a1".into(),
            title: "Corrupt".into(),
            program: json!({"preset": "unknown_future_preset", "version": 1}),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: false,
            references_view_id: None,
            read_only_scope: false,
        }],
    };
    let inv = inventory_legacy_snapshot(&unknown_snap);
    assert!(inv.is_blocking());
    assert_eq!(inv.unsupported_entries.len(), 1);
    assert_eq!(
        execute_migration(&target, &unknown_snap, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 2. Duplicate legacy IDs blocked.
    let dup_snap = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "same-id".into(),
                title: "A".into(),
                program: valid_prog.clone(),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: false,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "same-id".into(),
                title: "B".into(),
                program: valid_prog.clone(),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: false,
                references_view_id: None,
                read_only_scope: false,
            },
        ],
    };
    assert_eq!(
        plan_migration(&dup_snap).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 3. Dangling reference blocked.
    let dangling_snap = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "a1".into(),
            title: "Dangling".into(),
            program: valid_prog.clone(),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: false,
            references_view_id: Some("missing-id".into()),
            read_only_scope: false,
        }],
    };
    assert_eq!(
        plan_migration(&dangling_snap).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 4. Self-cycle and 2-hop cycle blocked.
    let self_cycle = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "a1".into(),
            title: "Self".into(),
            program: valid_prog.clone(),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: false,
            references_view_id: Some("a1".into()),
            read_only_scope: false,
        }],
    };
    assert_eq!(
        plan_migration(&self_cycle).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    let two_hop_cycle = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "a1".into(),
                title: "A".into(),
                program: valid_prog.clone(),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: false,
                references_view_id: Some("a2".into()),
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "a2".into(),
                title: "B".into(),
                program: valid_prog.clone(),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: false,
                references_view_id: Some("a1".into()),
                read_only_scope: false,
            },
        ],
    };
    assert_eq!(
        plan_migration(&two_hop_cycle).unwrap_err().code,
        ErrorCode::InvalidArgument
    );

    // 5. Privilege escalation (read-only view attempting publish) blocked with PermissionDenied.
    let priv_snap = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "a1".into(),
            title: "ReadOnlyPublish".into(),
            program: valid_prog.clone(),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: true,
            references_view_id: None,
            read_only_scope: true,
        }],
    };
    assert_eq!(
        plan_migration(&priv_snap).unwrap_err().code,
        ErrorCode::PermissionDenied
    );

    // 6. Exact 16 KiB full property budget enforcement (extra_properties pushes over 16 KiB).
    let oversized_snap = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "big".into(),
            title: "Too Big".into(),
            program: valid_prog.clone(),
            enabled: true,
            extra_properties: [("blob".into(), "x".repeat(15_500).into())].into(),
            subroot: Vec::new(),
            publish: false,
            references_view_id: None,
            read_only_scope: false,
        }],
    };
    let err = plan_migration(&oversized_snap).unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted);
    assert!(
        err.message
            .as_deref()
            .unwrap_or("")
            .contains(&MAX_ITEM_PROPERTIES_BYTES.to_string()),
        "error should cite 16 KiB limit: {err:?}"
    );

    // 7. Unknown workspace recovery view ID blocked BEFORE any writes.
    let valid_snap = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "ok-1".into(),
            title: "OK".into(),
            program: valid_prog,
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: false,
            references_view_id: None,
            read_only_scope: false,
        }],
    };
    let bad_recovery = WorkspaceRecoveryRecord {
        pinned_view_ids: vec!["ghost-id".into()],
        active_view_id: None,
        tab_view_ids: Vec::new(),
    };
    assert_eq!(
        execute_migration(&target, &valid_snap, Some(&bad_recovery))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // Confirm ZERO items were written after all 7 blocked attempts.
    let listed = target.view_store().list(String::new(), 64).await.unwrap();
    assert!(listed.entries.is_empty());
}

// ============================================================================
// M02: Mount equivalence for native, imported-file, rated, stash (`Stash %2F/data`),
//      date-type, similar_media + Work-merged recent_imports hiding _objects
// ============================================================================

#[tokio::test]
async fn m02_mount_equivalence_and_app_builtin_views_parity() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "m02").await;

    let providers = vec![
        provider_spec("alpha", "Alpha", NativeViewLayout::YearFlat),
        provider_spec("stash", "Stash %2F", NativeViewLayout::SourceTree),
    ];

    let ts_day1 = 1_741_564_800_000i64; // 2025-03-10T00:00:00Z
    // Rated + unrated alpha works (and similarity cluster members).
    let (_w1, _a1, f1) = seed_work_with_file(
        &library,
        "Work One",
        "alpha",
        ts_day1,
        Some(100),
        "one.jpg",
        b"m02-f1",
        5_000,
        None,
    )
    .await;
    let (_w2, _a2, f2) = seed_work_with_file(
        &library,
        "Work Two",
        "alpha",
        ts_day1 + 3_600_000,
        None,
        "two.jpg",
        b"m02-f2",
        4_000,
        None,
    )
    .await;

    // Local SourceTree work under `imported-files/2025/clip.jpg` (mounted at `["local", "imported-files"]`).
    let _ = seed_work_with_file(
        &library,
        "Imported Clip",
        "local",
        ts_day1 + 7_200_000,
        None,
        "clip.jpg",
        b"m02-imp",
        3_200,
        Some(("imported-files/2025", "imported-files/2025/clip.jpg")),
    )
    .await;

    // Stash SourceTree work under `Stash %2F/data/archive.jpg` (escaped component preserved!).
    let _ = seed_work_with_file(
        &library,
        "Stash Archive",
        "stash",
        ts_day1 + 10_800_000,
        None,
        "archive.jpg",
        b"m02-stash",
        6_400,
        Some(("data", "data/archive.jpg")),
    )
    .await;

    // Seed raw `_objects` file to verify Work-merged `recent_imports` hides `_objects`.
    library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "obj".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: OBJECTS_DIR_NAME.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: blake3::hash(b"m02-obj").to_hex().to_string(),
                    size: 111,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .unwrap();

    // Seed similarity cluster over f1 & f2 for `similar_media` equivalence.
    library
        .apply(
            new_id(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "c".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    title: "G00001".into(),
                    properties: [
                        (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                        (SIM_SAVINGS_BAND.into(), SIM_SAVINGS_2GB_PLUS.into()),
                        (
                            SIM_RECLAIMABLE_BYTES.into(),
                            (3i64 * 1024 * 1024 * 1024).into(),
                        ),
                        (SIM_CLUSTER_KEY.into(), "G00001".into()),
                        (SIM_CLUSTER_NUM.into(), 1.into()),
                        (SIM_ALGO_VERSION.into(), 1.into()),
                        (SIM_MEDIA_KIND.into(), "image".into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "m1".into(),
                    parent: ItemRef::Temp("c".into()),
                    child: ItemRef::Id(f1.clone()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SIM_RANK.into(), 1.into()),
                        (SIM_SORT_ORDINAL.into(), 1.into()),
                        (SIM_CLARITY_SCORE.into(), 95.into()),
                        (SIM_CLARITY_GRADE.into(), "A".into()),
                        (SIM_EFFECTIVE_RESOLUTION.into(), 2160.into()),
                        (MEDIA_BITRATE_BPS.into(), 9_000_000.into()),
                        (MEDIA_CLARITY_SCORE.into(), 95.into()),
                        (MEDIA_CLARITY_GRADE.into(), "A".into()),
                        (MEDIA_EFFECTIVE_RESOLUTION.into(), 2160.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "m2".into(),
                    parent: ItemRef::Temp("c".into()),
                    child: ItemRef::Id(f2.clone()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SIM_RANK.into(), 2.into()),
                        (SIM_SORT_ORDINAL.into(), 2.into()),
                        (SIM_CLARITY_SCORE.into(), 80.into()),
                        (SIM_CLARITY_GRADE.into(), "B".into()),
                        (SIM_EFFECTIVE_RESOLUTION.into(), 1080.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let native_def = presets::native_with_providers(&providers);
    let native_match = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();
    let date_type_def = presets::date_type_with_providers(&providers);
    let date_type_match = presets::registry()
        .unwrap()
        .compile(&date_type_def.query)
        .unwrap();
    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let (similar_def, similar_match) = presets::similar_media_program().unwrap();

    let snapshot = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "leg-native".into(),
                title: "Native".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "leg-imported".into(),
                title: "Imported Files".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: vec!["local".into(), "imported-files".into()],
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "leg-rated".into(),
                title: "Rated".into(),
                program: legacy_inline_program(&rated_def, &rated_match),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "leg-stash".into(),
                title: "Stash".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: vec!["Stash %2F".into(), "data".into()],
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "leg-date-type".into(),
                title: "Date Type".into(),
                program: legacy_preset_program(MountPresetKind::DateType, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "leg-similar".into(),
                title: "Similar Media".into(),
                program: legacy_inline_program(&similar_def, &similar_match),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
        ],
    };

    let receipt = execute_migration(&library, &snapshot, None).await.unwrap();
    let state = library.state().await.unwrap();
    let read_state = ViewReadState {
        space: state.key.clone(),
        version: (&state).into(),
    };

    let cases: Vec<(&str, &ViewDefinition, &CompiledQuery, Vec<String>)> = vec![
        ("leg-native", &native_def, &native_match, Vec::new()),
        (
            "leg-imported",
            &native_def,
            &native_match,
            vec!["local".into(), "imported-files".into()],
        ),
        ("leg-rated", &rated_def, &rated_match, Vec::new()),
        (
            "leg-stash",
            &native_def,
            &native_match,
            vec!["Stash %2F".into(), "data".into()],
        ),
        (
            "leg-date-type",
            &date_type_def,
            &date_type_match,
            Vec::new(),
        ),
        ("leg-similar", &similar_def, &similar_match, Vec::new()),
    ];

    for (leg_id, def, matching, subroot) in cases {
        let ref_plan = ViewPlan::from_compiled(def.clone(), matching.clone(), &read_state).unwrap();
        let migrated_id = &receipt.id_map[leg_id];
        let eq = verify_mount_equivalence(&library, &ref_plan, &library, migrated_id, &subroot)
            .await
            .unwrap();
        assert!(
            eq.is_equivalent(),
            "mount equivalence failed for {leg_id}: {:?}",
            eq.mismatches
        );
        assert!(eq.entry_count > 0, "expected non-empty tree for {leg_id}");
        assert!(eq.lookup_checks > 0);
    }

    // Fail-closed subroot check: missing subroot returns NotFound instead of falling back to root.
    let stash_plan = library
        .view_store()
        .open_mount(receipt.id_map["leg-stash"].clone())
        .await
        .unwrap();
    let err = library
        .view_store()
        .resolve_subroot(&stash_plan, &["nonexistent-subroot".into()])
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);

    // Verify all 7 built-in App presets validate cleanly and `recent_imports` hides `_objects`.
    let builtins = presets::app_builtin_views_with_refs(
        &AppBuiltinMountRefs {
            native_view_id: Some(receipt.id_map["leg-native"].clone()),
            imported_file_view_id: Some(receipt.id_map["leg-imported"].clone()),
            stash_view_id: Some(receipt.id_map["leg-stash"].clone()),
        },
        "m02-similar-seed".into(),
    );
    assert_eq!(builtins.len(), 7);
    for b in &builtins {
        b.spec
            .validate()
            .unwrap_or_else(|e| panic!("builtin {} failed validate: {e:?}", b.id));
    }
    let imported_builtin = builtins.iter().find(|b| b.id == "imported_file").unwrap();
    assert_eq!(
        imported_builtin.spec.presentation.layout,
        ViewLayout::Column
    );
    assert_eq!(
        imported_builtin.spec.source,
        ViewSource::Directory {
            view_id: Some(receipt.id_map["leg-imported"].clone()),
            subroot: vec!["imported-files".into()],
        }
    );

    let recent_builtin = builtins.iter().find(|b| b.id == "recent_imports").unwrap();
    let page = library
        .view_engine()
        .query_spec(&recent_builtin.spec, ViewQueryRequest::default())
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 4);
    for row in &page.rows {
        let ViewRowPayload::Work(work) = &row.payload else {
            panic!("expected Work row");
        };
        assert_ne!(work.title, OBJECTS_DIR_NAME);
    }
}

// ============================================================================
// M03: Fault-injection rollback, idempotent replay, mount_plan_digest isolation
// ============================================================================

#[tokio::test]
async fn m03_fault_rollback_idempotent_replay_and_mount_digest_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, target) = open_library(&dir, "m03").await;

    let providers = sample_providers(2);
    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let snapshot = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "root-mount".into(),
                title: "Root Native".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "child-mount".into(),
                title: "Child Ref".into(),
                program: legacy_inline_program(&rated_def, &rated_match),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: Some("root-mount".into()),
                read_only_scope: false,
            },
        ],
    };

    // Fault 1: AbortBeforeCommit leaves 0 items.
    let err1 = execute_migration_with_fault(
        &target,
        &snapshot,
        None,
        MigrationFaultInjection::AbortBeforeCommit,
    )
    .await
    .unwrap_err();
    assert_eq!(err1.code, ErrorCode::Unavailable);
    assert!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    // Fault 2: AbortMidStaging on cross-referenced snapshot rolls back cleanly -> 0 items!
    let err2 = execute_migration_with_fault(
        &target,
        &snapshot,
        None,
        MigrationFaultInjection::AbortMidStaging,
    )
    .await
    .unwrap_err();
    assert_eq!(err2.code, ErrorCode::Unavailable);
    assert!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "mid-staging abort must leave zero partial or published items"
    );

    // Clean run + idempotent replay on an isolated target produces 0 duplicates and identical id_map.
    let dir2 = tempfile::tempdir().unwrap();
    let (_owner2, clean_target) = open_library(&dir2, "m03-clean").await;
    let first = execute_migration(&clean_target, &snapshot, None)
        .await
        .unwrap();
    assert!(!first.idempotent_replay);
    assert_eq!(first.id_map.len(), 2);

    let second = execute_migration(&clean_target, &snapshot, None)
        .await
        .unwrap();
    assert!(second.idempotent_replay);
    assert_eq!(second.id_map, first.id_map);
    let listed = clean_target
        .view_store()
        .list(String::new(), 64)
        .await
        .unwrap();
    assert_eq!(listed.entries.len(), 2);

    // Presentation/actions/name/app-order edits keep `mount_plan_digest()` identical
    // and `preview_mount_diff()` reports `mount_changed: false, requires_confirmation: false`.
    let root_id = first.id_map["root-mount"].clone();
    let original = clean_target
        .view_store()
        .get(root_id.clone())
        .await
        .unwrap();
    let orig_digest = original.spec.mount_plan_digest().unwrap();
    assert!(orig_digest.is_some());

    let mut cosmetic = original.spec.clone();
    cosmetic.name = "Renamed Cosmetic View".into();
    cosmetic.presentation = ViewPresentation {
        layout: ViewLayout::Column,
        fields: vec![ViewFieldDisplay {
            key: "dir.name".into(),
            format: FieldFormat::Text,
        }],
        inspector: vec!["dir.kind".into()],
    };
    cosmetic.actions = vec![ViewActionSpec {
        key: "item.open".into(),
        scope: trove_core::library::views::ActionScope::Row,
        input: None,
        params: BTreeMap::new(),
    }];
    cosmetic.query = AppViewQuery {
        groups: Vec::new(),
        group_tz: None,
        predicate: None,
        orders: vec![ScopedOrder {
            scope: Vec::new(),
            kind: OrderKind::Random {
                seed: "cosmetic-seed-1".into(),
            },
        }],
    };
    assert_eq!(cosmetic.mount_plan_digest().unwrap(), orig_digest);

    let cosmetic_diff = clean_target
        .view_store()
        .preview_mount_diff(root_id.clone(), &cosmetic, None)
        .await
        .unwrap();
    assert!(!cosmetic_diff.mount_changed);
    assert!(!cosmetic_diff.requires_confirmation);
    assert_eq!(cosmetic_diff.current_digest, cosmetic_diff.proposed_digest);

    // Mount rule edit (publish toggle) DOES change mount_plan_digest and requires confirmation.
    let mut structural = original.spec.clone();
    structural.mount.as_mut().unwrap().publish = false;
    assert_ne!(structural.mount_plan_digest().unwrap(), orig_digest);
    let structural_diff = clean_target
        .view_store()
        .preview_mount_diff(root_id, &structural, None)
        .await
        .unwrap();
    assert!(structural_diff.mount_changed);
    assert!(structural_diff.publish_changed);
    assert!(structural_diff.requires_confirmation);
}

// ============================================================================
// F01: Save-As two views from one mounted directory view; edits stay isolated
//      across reopen and never alter sibling copy or original mount
// ============================================================================

#[tokio::test]
async fn f01_save_as_views_remain_isolated_across_edits_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("f01.db");
    let url = format!("sqlite:{}", db_path.display());

    let (mount_id, mount_digest_before, mount_entries_before, copy1_id, copy2_id) = {
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::new(Client::direct(owner.clone()), "f01");
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        let ts = 1_741_564_800_000i64;
        let _ = seed_work_with_file(
            &library,
            "Gal A",
            "local",
            ts,
            None,
            "a.jpg",
            b"f01-a",
            123,
            Some(("Gallery", "Gallery/a.jpg")),
        )
        .await;
        let _ = seed_work_with_file(
            &library,
            "Gal B",
            "local",
            ts + 1000,
            None,
            "b.jpg",
            b"f01-b",
            456,
            Some(("Gallery", "Gallery/b.jpg")),
        )
        .await;

        let def = presets::native_with_providers(&[]);
        let matching = presets::registry().unwrap().compile(&def.query).unwrap();
        let mount_spec = ViewSpec::for_mount(
            "Mounted Source Tree",
            def,
            matching,
            vec!["local".into(), "Gallery".into()],
            true,
        );
        let store = library.view_store();
        let mount_id = store
            .create(new_id(), None, mount_spec, true)
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();

        let mount_rec = store.get(mount_id.clone()).await.unwrap();
        let mount_digest_before = mount_rec.spec.mount_plan_digest().unwrap();
        let plan = store.open_mount(mount_id.clone()).await.unwrap();
        let subroot_key: DirectoryKey = store
            .resolve_subroot(&plan, &["local".into(), "Gallery".into()])
            .await
            .unwrap();
        let page = store
            .page_mount(
                mount_id.clone(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: subroot_key,
                    generation: Some(plan.generation.clone()),
                    after: String::new(),
                    limit: 64,
                },
            )
            .await
            .unwrap();
        let entries_before: Vec<String> = page.entries.iter().map(|e| e.name.clone()).collect();
        assert_eq!(entries_before, vec!["a.jpg", "b.jpg"]);

        // Save-As copy 1 and copy 2 from the same mounted view.
        let copy1 = store
            .save_as(mount_id.clone(), "Copy One".into(), None, true)
            .await
            .unwrap();
        let copy2 = store
            .save_as(mount_id.clone(), "Copy Two".into(), None, true)
            .await
            .unwrap();

        assert_ne!(copy1.item_id, mount_id);
        assert_ne!(copy2.item_id, mount_id);
        assert_ne!(copy1.item_id, copy2.item_id);
        assert!(copy1.record.spec.mount.is_none());
        assert!(copy2.record.spec.mount.is_none());
        assert_eq!(
            copy1.record.spec.source,
            ViewSource::Directory {
                view_id: Some(mount_id.clone()),
                subroot: vec!["local".into(), "Gallery".into()],
            }
        );

        // Edit copy 1 presentation and app-level sort order.
        let mut edited_rec = copy1.record.clone();
        edited_rec.spec.name = "Copy One Edited".into();
        edited_rec.spec.presentation.layout = ViewLayout::List;
        edited_rec.spec.query.orders = vec![ScopedOrder {
            scope: Vec::new(),
            kind: OrderKind::Field {
                field: "dir.name".into(),
                direction: OrderDirection::Desc,
            },
        }];
        let ver = Some(library.state().await.unwrap().applied_version);
        store.replace(new_id(), ver, edited_rec).await.unwrap();

        (
            mount_id,
            mount_digest_before,
            entries_before,
            copy1.item_id,
            copy2.item_id,
        )
    };

    // Reopen SQLite from disk and verify full persistence + isolation.
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner), "f01");
    let store = library.view_store();

    let copy1_after = store.get(copy1_id).await.unwrap();
    let copy2_after = store.get(copy2_id).await.unwrap();
    let mount_after = store.get(mount_id.clone()).await.unwrap();

    assert_eq!(copy1_after.spec.name, "Copy One Edited");
    assert_eq!(copy1_after.spec.presentation.layout, ViewLayout::List);
    assert_eq!(copy1_after.spec.mount, None);

    // Copy 2 untouched.
    assert_eq!(copy2_after.spec.name, "Copy Two");
    assert_eq!(copy2_after.spec.presentation.layout, ViewLayout::Column);
    assert!(copy2_after.spec.query.orders.is_empty());
    assert_eq!(copy2_after.spec.mount, None);

    // Original mount untouched (digest, publish, entries, order, lookup).
    assert_eq!(
        mount_after.spec.mount_plan_digest().unwrap(),
        mount_digest_before
    );
    assert!(mount_after.spec.mount.as_ref().unwrap().publish);
    let plan_after = store.open_mount(mount_id.clone()).await.unwrap();
    let subroot_key = store
        .resolve_subroot(&plan_after, &["local".into(), "Gallery".into()])
        .await
        .unwrap();
    let page_after = store
        .page_mount(
            mount_id.clone(),
            ViewPageRequest {
                view: plan_after.definition.identity.clone(),
                directory: subroot_key.clone(),
                generation: Some(plan_after.generation.clone()),
                after: String::new(),
                limit: 64,
            },
        )
        .await
        .unwrap();
    let entries_after: Vec<String> = page_after.entries.iter().map(|e| e.name.clone()).collect();
    assert_eq!(entries_after, mount_entries_before);

    let lookup = store
        .lookup_mount(
            mount_id,
            ViewLookupRequest {
                view: plan_after.definition.identity.clone(),
                directory: subroot_key,
                generation: plan_after.generation.clone(),
                name: "a.jpg".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        lookup.entry.map(|e| e.target),
        Some(ViewTarget::File { .. })
    ));
}

// ============================================================================
// P1-07: Migration equivalence traverses paginated root directories (>128 entries),
//        never silently truncates on safety cap, and detects binding identity mismatches
// ============================================================================

#[tokio::test]
async fn p1_07_equivalence_traverses_paginated_root_beyond_128_enforces_limit_and_checks_binding_identity()
 {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, library) = open_library(&dir, "p1_07_main").await;

    // Seed 140 distinct rated Works in one batch so the `rated` mount root spans 2 pages (> 128).
    let ts = 1_741_564_800_000i64;
    let mut muts = Vec::with_capacity(140 * 5);
    for i in 0..140u32 {
        let fname = format!("pic-{i:03}.jpg");
        let hash = blake3::hash(format!("p1-07-file-{i}").as_bytes())
            .to_hex()
            .to_string();
        let pres = serde_json::to_value(PresentationFacts {
            original_name: Some(fname.clone()),
            ..Default::default()
        })
        .unwrap();
        muts.push(ItemMutation::Create {
            temp_id: format!("w{i}"),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: format!("Rated-{i:03}"),
            properties: [
                (SOURCE_PROVIDER.into(), "local".into()),
                (RATING100.into(), 80.into()),
                (
                    TimeField::Published.property().into(),
                    (ts + i64::from(i)).into(),
                ),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: format!("a{i}"),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: fname.clone(),
            properties: [
                (SOURCE_PROVIDER.into(), "local".into()),
                (MEDIA_KIND.into(), "image".into()),
                (MEDIA_MIME.into(), "image/jpeg".into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (
                    TimeField::LatestImport.property().into(),
                    (ts + i64::from(i)).into(),
                ),
                (PRESENTATION_FACTS.into(), pres.clone()),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: format!("f{i}"),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: fname.clone(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size: 2048,
                media_type: "image/jpeg".into(),
            }),
        });
        muts.push(ItemMutation::Link {
            temp_id: format!("wa{i}"),
            parent: ItemRef::Temp(format!("w{i}")),
            child: ItemRef::Temp(format!("a{i}")),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        muts.push(ItemMutation::Link {
            temp_id: format!("af{i}"),
            parent: ItemRef::Temp(format!("a{i}")),
            child: ItemRef::Temp(format!("f{i}")),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (VARIANT_KEY.into(), "original".into()),
                (IS_PREFERRED.into(), true.into()),
                (PRESENTATION_FACTS.into(), pres),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }
    // Commit in chunks of 40 works so we stay well inside Weft's per-batch budget.
    for chunk in muts.chunks(200) {
        library.apply(new_id(), None, chunk.to_vec()).await.unwrap();
    }

    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let snapshot = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "leg-rated-140".into(),
            title: "Rated 140".into(),
            program: legacy_inline_program(&rated_def, &rated_match),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: true,
            references_view_id: None,
            read_only_scope: false,
        }],
    };
    let receipt = execute_migration(&library, &snapshot, None).await.unwrap();
    let migrated_id = &receipt.id_map["leg-rated-140"];
    let state = library.state().await.unwrap();
    let ref_plan = ViewPlan::from_compiled(
        rated_def.clone(),
        rated_match.clone(),
        &ViewReadState {
            space: state.key.clone(),
            version: (&state).into(),
        },
    )
    .unwrap();

    // 1. Full equivalence MUST traverse ALL 140 root entries (>128) AND verify exact-name lookup
    //    parity for ALL 140 root entries!
    let report = verify_mount_equivalence(&library, &ref_plan, &library, migrated_id, &[])
        .await
        .unwrap();
    assert!(
        report.is_equivalent(),
        "mismatches: {:?}",
        report.mismatches
    );
    assert!(
        report.entry_count >= 140,
        "expected >= 140 entries, got {}",
        report.entry_count
    );
    assert_eq!(
        report.lookup_checks, 140,
        "must verify exact-name lookup parity across ALL paginated root entries beyond 128"
    );

    // 2. Explicit safety cap MUST return ResourceExhausted instead of silently truncating!
    let limit_err = verify_mount_equivalence_with_limit(
        &library,
        &ref_plan,
        &library,
        migrated_id,
        &[],
        Some(50),
    )
    .await
    .unwrap_err();
    assert_eq!(limit_err.code, ErrorCode::ResourceExhausted);

    // 3. Mismatched binding/item identity detection:
    //    Two libraries with the EXACT same path, filename, content hash, and file size,
    //    but independently created Item/binding UUIDs -> MUST report entry signature mismatch!
    let (_owner_a, lib_ref) = open_library(&dir, "p1_07_bind_a").await;
    let (_owner_b, lib_tgt) = open_library(&dir, "p1_07_bind_b").await;
    let _ = seed_work_with_file(
        &lib_ref,
        "Same Work",
        "local",
        ts,
        Some(100),
        "same.jpg",
        b"identical-bytes",
        4096,
        Some(("Album", "Album/same.jpg")),
    )
    .await;
    let _ = seed_work_with_file(
        &lib_tgt,
        "Same Work",
        "local",
        ts,
        Some(100),
        "same.jpg",
        b"identical-bytes",
        4096,
        Some(("Album", "Album/same.jpg")),
    )
    .await;

    let native_def = presets::native_with_providers(&[]);
    let native_match = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();
    let snap_b = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "leg-bind".into(),
            title: "Native".into(),
            program: legacy_preset_program(MountPresetKind::Native, &[]),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: true,
            references_view_id: None,
            read_only_scope: false,
        }],
    };
    let receipt_b = execute_migration(&lib_tgt, &snap_b, None).await.unwrap();
    let state_a = lib_ref.state().await.unwrap();
    let plan_a = ViewPlan::from_compiled(
        native_def,
        native_match,
        &ViewReadState {
            space: state_a.key.clone(),
            version: (&state_a).into(),
        },
    )
    .unwrap();

    let mismatch_report = verify_mount_equivalence(
        &lib_ref,
        &plan_a,
        &lib_tgt,
        &receipt_b.id_map["leg-bind"],
        &["local".into(), "Album".into()],
    )
    .await
    .unwrap();
    assert!(
        !mismatch_report.is_equivalent(),
        "identical hash/size with different binding/item identity must NOT report equivalent"
    );
    assert!(
        mismatch_report
            .mismatches
            .iter()
            .any(|m| m.contains("entry signature mismatch")),
        "expected entry signature mismatch, got: {:?}",
        mismatch_report.mismatches
    );
}

// ============================================================================
// P1-08: Interrupted migration rollback + replay on SAME target recreates LIVE Items
// ============================================================================

#[tokio::test]
async fn p1_08_interrupted_migration_replay_after_rollback_recreates_live_items() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, target) = open_library(&dir, "p1_08").await;

    let providers = sample_providers(2);
    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let snapshot = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "root-mount".into(),
                title: "Root Native".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "child-mount".into(),
                title: "Child Ref".into(),
                program: legacy_inline_program(&rated_def, &rated_match),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: Some("root-mount".into()),
                read_only_scope: false,
            },
        ],
    };
    let recovery = WorkspaceRecoveryRecord {
        pinned_view_ids: vec!["root-mount".into()],
        active_view_id: Some("child-mount".into()),
        tab_view_ids: vec!["root-mount".into(), "child-mount".into()],
    };

    // 1. Simulate two consecutive mid-staging failures + rollbacks on the SAME target!
    for _ in 0..2 {
        let err = execute_migration_with_fault(
            &target,
            &snapshot,
            Some(&recovery),
            MigrationFaultInjection::AbortMidStaging,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert!(
            target
                .view_store()
                .list(String::new(), 64)
                .await
                .unwrap()
                .entries
                .is_empty(),
            "rollback must leave zero live view items"
        );
    }

    // 2. Replay migration on the EXACT SAME target -> MUST recreate LIVE Items (not deleted IDs!).
    let replayed = execute_migration(&target, &snapshot, Some(&recovery))
        .await
        .unwrap();
    assert!(!replayed.idempotent_replay);
    assert_eq!(replayed.id_map.len(), 2);

    for (legacy_id, new_id) in &replayed.id_map {
        let raw = target.get(new_id.clone()).await.unwrap();
        assert!(
            raw.summary.alive,
            "migrated item for {legacy_id} ({new_id}) must be ALIVE after replay"
        );
        let decoded = target.view_store().get(new_id.clone()).await.unwrap();
        assert!(decoded.enabled);
    }
    // Verify rewritten internal reference points to the new LIVE root item!
    let child_rec = target
        .view_store()
        .get(replayed.id_map["child-mount"].clone())
        .await
        .unwrap();
    assert_eq!(
        child_rec.spec.source,
        ViewSource::Directory {
            view_id: Some(replayed.id_map["root-mount"].clone()),
            subroot: Vec::new(),
        }
    );

    let reconciliation = reconcile_migration(&target, &snapshot, &replayed, &[])
        .await
        .unwrap();
    assert!(
        reconciliation.is_clean(),
        "reconciliation mismatches: {:?}",
        reconciliation.mismatches
    );

    // 3. Subsequent replay after successful recovery MUST be idempotent with identical live IDs!
    let idempotent = execute_migration(&target, &snapshot, Some(&recovery))
        .await
        .unwrap();
    assert!(idempotent.idempotent_replay);
    assert_eq!(idempotent.id_map, replayed.id_map);
    assert_eq!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );

    // 4. Also verify single-stage (no-references) snapshot rollback + replay recreates live Items!
    let (_owner_single, single_target) = open_library(&dir, "p1_08_single").await;
    let single_snap = LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "solo-mount".into(),
            title: "Solo".into(),
            program: legacy_inline_program(&rated_def, &rated_match),
            enabled: true,
            extra_properties: Default::default(),
            subroot: Vec::new(),
            publish: true,
            references_view_id: None,
            read_only_scope: false,
        }],
    };
    assert_eq!(
        execute_migration_with_fault(
            &single_target,
            &single_snap,
            None,
            MigrationFaultInjection::AbortMidStaging,
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::Unavailable
    );
    let single_ok = execute_migration(&single_target, &single_snap, None)
        .await
        .unwrap();
    assert!(!single_ok.idempotent_replay);
    let solo_id = &single_ok.id_map["solo-mount"];
    assert!(
        single_target
            .get(solo_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(
        single_target
            .view_store()
            .get(solo_id.clone())
            .await
            .is_ok()
    );
}

// ============================================================================
// M02: Migration dry-run & reconciliation reject syntactically valid nonexistent
//      or file-targeted subroots before any write or publish
// ============================================================================

#[tokio::test]
async fn m02_dry_run_and_reconcile_reject_nonexistent_and_file_subroots() {
    let dir = tempfile::tempdir().unwrap();
    let (_owner, target) = open_library(&dir, "m02-subroot-dry-run").await;

    let providers = vec![provider_spec(
        "stash",
        "Stash %2F",
        NativeViewLayout::SourceTree,
    )];

    let ts = 1_741_564_800_000i64;
    let (_w_stash, _a_stash, f_stash) = seed_work_with_file(
        &target,
        "Stash Archive",
        "stash",
        ts,
        None,
        "archive.jpg",
        b"m02-dry-run-stash",
        4_096,
        Some(("data", "data/archive.jpg")),
    )
    .await;
    let _ = seed_work_with_file(
        &target,
        "Local Imported",
        "local",
        ts + 1_000,
        None,
        "clip.jpg",
        b"m02-dry-run-local",
        2_048,
        Some(("imported-files/2025", "imported-files/2025/clip.jpg")),
    )
    .await;

    let make_snapshot = |subroot: Vec<String>| LegacyViewSnapshot {
        entries: vec![LegacyViewEntry {
            item_id: "subroot-view".into(),
            title: "Subroot View".into(),
            program: legacy_preset_program(MountPresetKind::Native, &providers),
            enabled: true,
            extra_properties: Default::default(),
            subroot,
            publish: true,
            references_view_id: None,
            read_only_scope: false,
        }],
    };

    // 1. Syntactically valid but nonexistent nested subroot -> dry-run AND execute reject with
    //    NotFound before any write or publish!
    let missing_nested = make_snapshot(vec!["Stash %2F".into(), "does-not-exist".into()]);
    let plan = plan_migration(&missing_nested).unwrap();
    let err = dry_run_migration(&target, &missing_nested, None)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::NotFound);
    let msg = err.message.as_deref().unwrap_or("");
    assert!(
        msg.contains("dry-run") && msg.contains("does-not-exist"),
        "expected descriptive subroot error, got: {msg}"
    );
    assert_eq!(
        validate_migration_subroots(&target, &plan)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        execute_migration(&target, &missing_nested, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "rejected dry-run / execute must leave zero view items written"
    );

    // 2. Syntactically valid nonexistent top-level subroot -> NotFound, zero writes.
    let missing_top = make_snapshot(vec!["local".into(), "no-such-folder".into()]);
    assert_eq!(
        dry_run_migration(&target, &missing_top, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );

    // 3. Subroot pointing to a file instead of a directory -> FailedPrecondition, zero writes.
    let file_subroot = make_snapshot(vec![
        "Stash %2F".into(),
        "data".into(),
        "archive.jpg".into(),
    ]);
    let file_err = dry_run_migration(&target, &file_subroot, None)
        .await
        .unwrap_err();
    assert_eq!(file_err.code, ErrorCode::FailedPrecondition);
    assert!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "file-targeted subroot rejection must leave zero view items written"
    );

    // 4. Valid existing subroots succeed in dry-run (with zero writes), execute, and reconcile.
    let valid_snapshot = LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "stash-data".into(),
                title: "Stash Data".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: vec!["Stash %2F".into(), "data".into()],
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "local-imported".into(),
                title: "Local Imported".into(),
                program: legacy_preset_program(MountPresetKind::Native, &providers),
                enabled: true,
                extra_properties: Default::default(),
                subroot: vec!["local".into(), "imported-files".into()],
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
        ],
    };

    let dry_report = dry_run_migration(&target, &valid_snapshot, None)
        .await
        .unwrap();
    assert_eq!(dry_report.checked_mounts.len(), 2);
    assert!(
        dry_report
            .checked_mounts
            .iter()
            .all(|e| e.resolved && e.subroot_depth == 2)
    );
    assert!(
        target
            .view_store()
            .list(String::new(), 64)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "successful dry-run must still perform zero writes"
    );

    let receipt = execute_migration(&target, &valid_snapshot, None)
        .await
        .unwrap();
    let clean = reconcile_migration(&target, &valid_snapshot, &receipt, &[])
        .await
        .unwrap();
    assert!(clean.is_clean(), "mismatches: {:?}", clean.mismatches);

    // 5. Deleting the only file under `Stash %2F/data` invalidates that subroot ->
    //    `reconcile_migration` MUST surface the failure instead of only opening root!
    target
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(f_stash),
            }],
        )
        .await
        .unwrap();
    let broken = reconcile_migration(&target, &valid_snapshot, &receipt, &[])
        .await
        .unwrap();
    assert!(!broken.is_clean());
    assert!(
        broken.entries.iter().any(|e| !e.mount_open_ok),
        "expected broken subroot entry to report mount_open_ok == false"
    );
    assert!(
        broken.mismatches.iter().any(|m| m.contains("subroot")),
        "expected reconciliation mismatch to cite subroot failure, got: {:?}",
        broken.mismatches
    );
}
