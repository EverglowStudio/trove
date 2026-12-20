use super::*;

#[cfg(target_os = "macos")]
const FIRST: &str = "aaaaaaaa-aaaa-7aaa-8aaa-aaaaaaaaaaaa";
#[cfg(target_os = "macos")]
const SECOND: &str = "bbbbbbbb-bbbb-7bbb-8bbb-bbbbbbbbbbbb";
#[cfg(target_os = "macos")]
const MOUNT: &str = "11111111-1111-7111-8111-111111111111";

#[cfg(target_os = "macos")]
#[test]
fn selections_accept_multiple_unicode_components_and_normalize_before_deduplication() {
    let values = [
        format!("{FIRST}=评分影片"),
        format!("{SECOND}=Cafe\u{301}=精选"),
    ];
    let selected = parse(&values, true).unwrap();
    assert_eq!(selected[0].name, "评分影片");
    assert_eq!(selected[1].name, "Café=精选");
    let selected = parse(&[format!("{FIRST}/source/data=stash")], true).unwrap();
    assert_eq!(selected[0].path, ["source", "data"]);
    assert_eq!(selected[0].name, "stash");
    assert!(parse(&[], true).unwrap().is_empty());
    assert!(
        parse(
            &[format!("{FIRST}=Café"), format!("{SECOND}=Cafe\u{301}")],
            true
        )
        .is_err()
    );
    assert!(
        parse(
            &[
                format!("{FIRST}=first"),
                format!("{}=second", FIRST.to_uppercase())
            ],
            true
        )
        .is_err()
    );
}

#[cfg(target_os = "macos")]
#[test]
fn selections_reject_invalid_pairs_and_components_without_echoing_input() {
    for value in [
        "private-invalid-input".into(),
        "private-invalid-input=name".into(),
        "=private-name".into(),
        format!("{FIRST}="),
        format!("{FIRST}= \t"),
        format!("{FIRST}=."),
        format!("{FIRST}=.."),
        format!("{FIRST}=/private-path"),
        format!("{FIRST}=private/path"),
        format!("{FIRST}=private\\path"),
        format!("{FIRST}=private\0name"),
        format!("{FIRST}=private\nname"),
        format!("{FIRST}=.weft-publish-private"),
        format!("{FIRST}//data=stash"),
        format!("{FIRST}/../data=stash"),
        format!("{FIRST}/data/=stash"),
        format!("{FIRST}={}", "片".repeat(86)),
    ] {
        let error = parse(std::slice::from_ref(&value), true).unwrap_err();
        assert!(matches!(error, Error::Invalid(_)));
        let diagnostic = error.to_string();
        assert!(!diagnostic.contains("private"));
        assert!(!diagnostic.contains(FIRST));
        assert!(!diagnostic.contains(&"片".repeat(86)));
    }
    assert!(parse(&[format!("{FIRST}=评分"), format!("{SECOND}=评分")], true).is_err());
}

#[cfg(target_os = "macos")]
#[test]
fn managed_volumes_reserve_one_directory_for_recovery() {
    let recent = [format!(
        "{FIRST}={}",
        trove_host::mount::RECENTLY_DELETED_NAME
    )];
    assert!(parse(&recent, true).is_err());
    assert!(parse(&recent, false).is_ok());
    let values: Vec<_> = (0..33)
        .map(|index| format!("{}=view-{index}", uuid::Uuid::now_v7()))
        .collect();
    assert!(parse(&values[..31], true).is_ok());
    assert!(parse(&values[..32], true).is_err());
    assert!(parse(&values[..32], false).is_ok());
    assert!(parse(&values, false).is_err());
}

#[cfg(target_os = "macos")]
#[test]
fn publication_identity_is_stable_and_scoped_to_the_actual_mount_root_and_view() {
    let parent = OccurrenceId(17);
    let boundary = identity_key(b"boundary", MOUNT, parent, FIRST);
    let operation = identity_key(b"publication", MOUNT, parent, FIRST);
    // These natural keys address the persisted UUID reservations across restarts.
    assert_eq!(boundary, identity_key(b"boundary", MOUNT, parent, FIRST));
    assert_eq!(
        operation,
        identity_key(b"publication", MOUNT, parent, FIRST)
    );
    assert_ne!(boundary, operation);
    assert_ne!(boundary, identity_key(b"boundary", MOUNT, parent, SECOND));
    assert_ne!(boundary, identity_key(b"boundary", SECOND, parent, FIRST));
    assert_ne!(
        boundary,
        identity_key(b"boundary", MOUNT, OccurrenceId(18), FIRST)
    );
}

#[cfg(target_os = "macos")]
fn fixture_plan(format: u32, digest_char: char, root: &[u8]) -> DerivedPlan {
    DerivedPlan {
        format,
        bytes: b"{}".to_vec(),
        digest: digest_char.to_string().repeat(64),
        root: weft_mount_catalog::DerivedDirectory { key: root.to_vec() },
    }
}

#[cfg(target_os = "macos")]
fn fixture_generation(
    boundary_id: &str,
    generation_id: &str,
    parent: OccurrenceId,
    name: &str,
    plan: DerivedPlan,
    phase: DerivedPhase,
) -> DerivedGeneration {
    DerivedGeneration {
        boundary_id: boundary_id.into(),
        parent,
        name: name.into(),
        binding: weft_mount_catalog::DerivedBinding {
            generation_id: generation_id.into(),
            input: weft_mount_catalog::DerivedInputVersion {
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "ws".into(),
                },
                version: weft_storage::items::ItemReadVersion {
                    epoch: "epoch-1".into(),
                    change_head: 1,
                },
            },
            plan,
        },
        phase,
        dirty: weft_mount_catalog::CatalogCursor {
            epoch: "epoch-1".into(),
            through: 1,
        },
    }
}

#[cfg(target_os = "macos")]
#[test]
fn classify_boundary_hot_swaps_plan_digest_and_rejects_structural_mismatches() {
    let parent = OccurrenceId(17);
    let plan_v1 = fixture_plan(derived::FORMAT, 'a', b"root-a");
    let plan_v2 = fixture_plan(derived::FORMAT, 'b', b"root-a");
    let current = fixture_generation(
        FIRST,
        "gen-1",
        parent,
        "native",
        plan_v1.clone(),
        DerivedPhase::Current,
    );
    let retiring = fixture_generation(
        FIRST,
        "gen-0",
        parent,
        "native",
        fixture_plan(derived::FORMAT, '0', b"root-a"),
        DerivedPhase::Retiring,
    );

    assert_eq!(
        classify_boundary(&[], FIRST, parent, "native", &plan_v1).unwrap(),
        BoundaryAction::InitialPublish
    );
    assert_eq!(
        classify_boundary(
            std::slice::from_ref(&current),
            FIRST,
            parent,
            "native",
            &plan_v1
        )
        .unwrap(),
        BoundaryAction::KeepCurrent
    );
    // Changing only the compiled plan digest (rule/preset hot-swap) succeeds
    // even while an older generation is still retiring.
    assert_eq!(
        classify_boundary(
            &[retiring, current.clone()],
            FIRST,
            parent,
            "native",
            &plan_v2
        )
        .unwrap(),
        BoundaryAction::HotSwap {
            current_generation_id: "gen-1".into(),
        }
    );

    // Structural mismatches remain hard rejections.
    assert!(
        classify_boundary(
            std::slice::from_ref(&current),
            FIRST,
            OccurrenceId(18),
            "native",
            &plan_v2,
        )
        .is_err()
    );
    assert!(
        classify_boundary(
            std::slice::from_ref(&current),
            FIRST,
            parent,
            "renamed",
            &plan_v2,
        )
        .is_err()
    );
    assert!(
        classify_boundary(
            std::slice::from_ref(&current),
            FIRST,
            parent,
            "native",
            &fixture_plan(derived::FORMAT + 1, 'b', b"root-a"),
        )
        .is_err()
    );
    assert!(
        classify_boundary(
            std::slice::from_ref(&current),
            FIRST,
            parent,
            "native",
            &fixture_plan(derived::FORMAT, 'b', b"root-b"),
        )
        .is_err()
    );

    // An unsettled boundary with no Current generation is rejected.
    let preparing = fixture_generation(
        FIRST,
        "gen-pending",
        parent,
        "native",
        plan_v1.clone(),
        DerivedPhase::Preparing,
    );
    assert!(classify_boundary(&[preparing], FIRST, parent, "native", &plan_v1).is_err());
}

#[cfg(target_os = "macos")]
#[test]
fn swap_operation_key_is_deterministic_and_supports_round_trip_rule_changes() {
    let parent = OccurrenceId(17);
    let d1 = "a".repeat(64);
    let d2 = "b".repeat(64);
    let swap_1_to_2 = swap_operation_key(MOUNT, parent, FIRST, "gen-1", &d2);
    assert_eq!(
        swap_1_to_2,
        swap_operation_key(MOUNT, parent, FIRST, "gen-1", &d2)
    );
    // Reverting D2 -> D1 -> D2 uses the new current generation ID so replay
    // never collides with an earlier swap's expected stamp.
    let swap_2_to_1 = swap_operation_key(MOUNT, parent, FIRST, "gen-2", &d1);
    let swap_3_to_2 = swap_operation_key(MOUNT, parent, FIRST, "gen-3", &d2);
    assert_ne!(swap_1_to_2, swap_2_to_1);
    assert_ne!(swap_1_to_2, swap_3_to_2);
    assert_ne!(
        swap_1_to_2,
        swap_operation_key(MOUNT, OccurrenceId(18), FIRST, "gen-1", &d2)
    );
}

#[cfg(target_os = "macos")]
#[test]
fn publication_ordering_places_rated_first_and_objects_last_while_preserving_middle_order() {
    let inputs = [
        format!("{}=_objects", "11111111-1111-7111-8111-111111111111"),
        format!("{}=date-type", "22222222-2222-7222-8222-222222222222"),
        format!("{}=native", "33333333-3333-7333-8333-333333333333"),
        format!("{}=imported-file", "44444444-4444-7444-8444-444444444444"),
        format!("{}=rated", "55555555-5555-7555-8555-555555555555"),
    ];
    let selections = parse(&inputs, true).unwrap();
    let view_ids = vec![
        Some("trove:objects".into()),
        Some("trove:date_type".into()),
        Some("trove:native".into()),
        Some("trove:imported_file".into()),
        Some("trove:rated".into()),
    ];
    let ordered: Vec<&str> = order_for_publication(&selections, &view_ids)
        .into_iter()
        .map(|selection| selection.name.as_str())
        .collect();
    assert_eq!(
        ordered,
        ["rated", "date-type", "native", "imported-file", "_objects"]
    );
}

#[cfg(target_os = "macos")]
#[test]
fn publication_ordering_recognizes_rated_and_objects_by_view_id_even_with_localized_names() {
    let inputs = [
        format!("{}=全部文件", "11111111-1111-7111-8111-111111111111"),
        format!("{}=按日期", "22222222-2222-7222-8222-222222222222"),
        format!("{}=对象池", "33333333-3333-7333-8333-333333333333"),
        format!("{}=评分影片", "44444444-4444-7444-8444-444444444444"),
    ];
    let selections = parse(&inputs, true).unwrap();
    let view_ids = vec![
        Some("trove:native".into()),
        Some("trove:date_type".into()),
        Some("trove:objects".into()),
        Some("trove:rated".into()),
    ];
    let ordered: Vec<&str> = order_for_publication(&selections, &view_ids)
        .into_iter()
        .map(|selection| selection.name.as_str())
        .collect();
    assert_eq!(ordered, ["评分影片", "全部文件", "按日期", "对象池"]);

    // Also recognizes namespaced `:rated:` identities and plain `rated` directory name without view_id.
    let by_name = parse(
        &[format!("{FIRST}=date-type"), format!("{SECOND}=rated")],
        true,
    )
    .unwrap();
    let ordered_by_name: Vec<&str> = order_for_publication(&by_name, &[None, None])
        .into_iter()
        .map(|selection| selection.name.as_str())
        .collect();
    assert_eq!(ordered_by_name, ["rated", "date-type"]);
    assert_eq!(publication_priority("custom", Some("custom:rated:v2")), 0);
    assert_eq!(publication_priority("custom", Some("trove:native")), 1);
    assert_eq!(publication_priority("custom", Some("trove:date_type")), 1);
    assert_eq!(
        publication_priority("custom", Some("trove:similar_media")),
        1
    );
    assert_eq!(publication_priority("similar-media", None), 1);
    assert_eq!(
        publication_priority("imported-file", Some("trove:imported_file")),
        2
    );
    assert_eq!(publication_priority("_objects", None), 3);

    // Heavy `imported-file` and `_objects` always sort behind `rated`, `date-type`,
    // and `native` even when listed first on the command line.
    let reversed = parse(
        &[
            format!("{}=imported-file", "11111111-1111-7111-8111-111111111111"),
            format!("{}=_objects", "22222222-2222-7222-8222-222222222222"),
            format!("{}=native", "33333333-3333-7333-8333-333333333333"),
            format!("{}=date-type", "44444444-4444-7444-8444-444444444444"),
            format!("{}=rated", "55555555-5555-7555-8555-555555555555"),
        ],
        true,
    )
    .unwrap();
    let ordered_reversed: Vec<&str> = order_for_publication(
        &reversed,
        &[
            Some("trove:imported_file".into()),
            Some("trove:objects".into()),
            Some("trove:native".into()),
            Some("trove:date_type".into()),
            Some("trove:rated".into()),
        ],
    )
    .into_iter()
    .map(|selection| selection.name.as_str())
    .collect();
    assert_eq!(
        ordered_reversed,
        ["rated", "native", "date-type", "imported-file", "_objects"]
    );
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn retry_stale_view_recovers_from_transient_aborted_and_stops_on_permanent_errors() {
    let mut attempts = 0usize;
    let value = retry_stale_view(4, Duration::from_millis(1), || {
        attempts += 1;
        async move {
            if attempts < 3 {
                Err(StaleViewError::Connect(ConnectError::aborted(
                    "stale view generation; restart directory",
                )))
            } else {
                Ok("opened")
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(value, "opened");
    assert_eq!(attempts, 3);

    let mut non_retry_attempts = 0usize;
    let err = retry_stale_view::<(), _, _>(4, Duration::from_millis(1), || {
        non_retry_attempts += 1;
        async move { Err(StaleViewError::Invalid("--view path does not exist")) }
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Invalid("--view path does not exist")));
    assert_eq!(non_retry_attempts, 1);

    let mut exhausted = 0usize;
    let err = retry_stale_view::<(), _, _>(3, Duration::from_millis(1), || {
        exhausted += 1;
        async move {
            Err(StaleViewError::Connect(ConnectError::aborted(
                "stale view generation; restart directory",
            )))
        }
    })
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        Error::Core(inner) if inner.code == ErrorCode::Aborted
    ));
    assert_eq!(exhausted, 3);
}

fn sample_legacy_snapshot() -> LegacyViewSnapshot {
    use trove_core::library::views::{MountPresetKind, migration_tool::LegacyViewEntry, presets};
    let registry = presets::registry().unwrap();
    let date_def = presets::date_type();
    let date_matching = registry.compile(&date_def.query).unwrap();
    let (rated_def, rated_matching) = presets::rated_program().unwrap();
    LegacyViewSnapshot {
        entries: vec![
            LegacyViewEntry {
                item_id: "11111111-1111-7111-8111-111111111111".into(),
                title: "date-type".into(),
                program: serde_json::json!({
                    "preset": MountPresetKind::DateType,
                    "version": presets::DATE_TYPE_VIEW_VERSION,
                    "providers": [],
                    "matching": date_matching,
                }),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            },
            LegacyViewEntry {
                item_id: "22222222-2222-7222-8222-222222222222".into(),
                title: "rated".into(),
                program: serde_json::json!({
                    "definition": rated_def,
                    "matching": rated_matching,
                }),
                enabled: true,
                extra_properties: Default::default(),
                subroot: Vec::new(),
                publish: true,
                references_view_id: Some("11111111-1111-7111-8111-111111111111".into()),
                read_only_scope: false,
            },
        ],
    }
}

#[tokio::test]
async fn migrate_rehearsal_converts_reconciles_and_refuses_non_empty_or_live_roots() {
    let temp = tempfile::tempdir().unwrap();
    let snapshot = sample_legacy_snapshot();
    let snapshot_path = temp.path().join("legacy-snapshot.json");
    fs::write(&snapshot_path, serde_json::to_vec(&snapshot).unwrap()).unwrap();

    let recovery = WorkspaceRecoveryRecord {
        pinned_view_ids: vec!["11111111-1111-7111-8111-111111111111".into()],
        active_view_id: Some("22222222-2222-7222-8222-222222222222".into()),
        tab_view_ids: vec![
            "11111111-1111-7111-8111-111111111111".into(),
            "22222222-2222-7222-8222-222222222222".into(),
        ],
    };
    let recovery_path = temp.path().join("recovery.json");
    fs::write(&recovery_path, serde_json::to_vec(&recovery).unwrap()).unwrap();

    // 1. Fresh empty directory succeeds cleanly, verifies idempotency and reconciliation.
    let empty_target = temp.path().join("empty-target");
    fs::create_dir(&empty_target).unwrap();
    let report = execute_migrate_rehearsal(&MigrateRehearsalArgs {
        snapshot: snapshot_path.clone(),
        recovery: Some(recovery_path.clone()),
        target_root: empty_target.clone(),
        workspace: "rehearsal-ws".into(),
        dry_run: false,
    })
    .await
    .unwrap();
    assert!(!report.inventory.is_blocking());
    assert_eq!(report.inventory.total_entries, 2);
    assert_eq!(report.checked_mounts.len(), 2);
    assert!(report.checked_mounts.iter().all(|entry| entry.resolved));
    assert!(report.idempotent_replay_verified);
    assert!(report.reconciliation.is_clean());
    assert_eq!(report.receipt.id_map.len(), 2);
    let rewritten = report.receipt.rewritten_recovery.as_ref().unwrap();
    assert_eq!(
        rewritten.active_view_id.as_deref(),
        Some(report.receipt.id_map["22222222-2222-7222-8222-222222222222"].as_str())
    );

    // 2. Re-running against the now-populated target directory MUST strictly refuse.
    let err = execute_migrate_rehearsal(&MigrateRehearsalArgs {
        snapshot: snapshot_path.clone(),
        recovery: None,
        target_root: empty_target.clone(),
        workspace: "rehearsal-ws".into(),
        dry_run: false,
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));

    // 3. Refuses a target directory inside an existing/live library root without modifying it.
    let live_root = temp.path().join("live-library");
    fs::create_dir(&live_root).unwrap();
    fs::write(live_root.join("library.sqlite"), b"sentinel").unwrap();
    let nested_child = live_root.join("sub-rehearsal");
    let err = execute_migrate_rehearsal(&MigrateRehearsalArgs {
        snapshot: snapshot_path.clone(),
        recovery: None,
        target_root: nested_child.clone(),
        workspace: "rehearsal-ws".into(),
        dry_run: false,
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)));
    assert!(!nested_child.exists());
    assert_eq!(
        fs::read(live_root.join("library.sqlite")).unwrap(),
        b"sentinel"
    );

    // 4. Unsupported legacy snapshot fails pre-flight BEFORE creating target_root on disk.
    let bad_snapshot_path = temp.path().join("bad-snapshot.json");
    fs::write(
        &bad_snapshot_path,
        serde_json::to_vec(&serde_json::json!({
            "entries": [{
                "item_id": "33333333-3333-7333-8333-333333333333",
                "title": "unknown",
                "program": {"unknown_v99": true},
                "enabled": true
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    let untouched_target = temp.path().join("untouched-target");
    assert!(
        execute_migrate_rehearsal(&MigrateRehearsalArgs {
            snapshot: bad_snapshot_path,
            recovery: None,
            target_root: untouched_target.clone(),
            workspace: "rehearsal-ws".into(),
            dry_run: false,
        })
        .await
        .is_err()
    );
    assert!(!untouched_target.exists());
}

#[tokio::test]
async fn m02_cli_dry_run_rejects_nonexistent_subroot_and_accepts_existing_subroot() {
    use trove_core::library::{
        ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef,
        catalog::{
            self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
            LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, WORK_ARTIFACT_RELATION,
            WORK_TYPE,
            facts::{
                IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS,
                PresentationFacts, SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH, TimeField,
                VARIANT_KEY,
            },
        },
        views::{
            MountPresetKind, NativeViewLayout, ProviderViewSpec, migration_tool::LegacyViewEntry,
            presets,
        },
    };

    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let root = temp.path().canonicalize().unwrap();
    let workspace = "m02-cli-dry-run";
    let lib_root = root.join("populated-library");
    let host = TroveHost::initialize(rehearsal_host_config(lib_root.clone()))
        .await
        .unwrap();

    // Seed one work + artifact + file located under `Stash %2F/data/archive.jpg`.
    let library = Library::local(host.files().owner(), workspace);
    library.catalog().initialize().await.unwrap();
    let ts = 1_741_564_800_000i64;
    let file_name = "archive.jpg";
    let hash = blake3::hash(b"m02-cli-dry-run-payload")
        .to_hex()
        .to_string();
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some(file_name.into()),
        ..Default::default()
    })
    .unwrap();
    let work_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), "stash".into()),
        (TimeField::Published.property().into(), ts.into()),
    ]
    .into();
    let art_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), "stash".into()),
        (MEDIA_KIND.into(), "image".into()),
        (MEDIA_MIME.into(), "image/jpeg".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (TimeField::LatestImport.property().into(), ts.into()),
        (PRESENTATION_FACTS.into(), pres.clone()),
    ]
    .into();
    library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Stash Archive".into(),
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
                        size: 4096,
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
                ItemMutation::Create {
                    temp_id: "loc".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![SOURCE_LOCATION_TYPE.into()],
                    title: file_name.into(),
                    properties: [
                        (SOURCE_PROVIDER.into(), "stash".into()),
                        (SOURCE_PARENT_DIR.into(), "data".into()),
                        (SOURCE_REL_PATH.into(), "data/archive.jpg".into()),
                    ]
                    .into(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "aloc".into(),
                    parent: ItemRef::Temp("a".into()),
                    child: ItemRef::Temp("loc".into()),
                    relation: LOCATED_AT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();

    let providers = vec![ProviderViewSpec {
        id: "stash".into(),
        label: "Stash %2F".into(),
        short_code: None,
        layout: NativeViewLayout::SourceTree,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    }];
    let native_def = presets::native_with_providers(&providers);
    let native_matching = presets::registry()
        .unwrap()
        .compile(&native_def.query)
        .unwrap();
    let write_snapshot = |file_name: &str, subroot: Vec<String>| {
        let snapshot = LegacyViewSnapshot {
            entries: vec![LegacyViewEntry {
                item_id: "aaaaaaaa-aaaa-7aaa-8aaa-aaaaaaaaaaaa".into(),
                title: "Stash Subroot".into(),
                program: serde_json::json!({
                    "preset": MountPresetKind::Native,
                    "version": presets::VIEW_VERSION,
                    "providers": providers,
                    "matching": native_matching,
                }),
                enabled: true,
                extra_properties: Default::default(),
                subroot,
                publish: true,
                references_view_id: None,
                read_only_scope: false,
            }],
        };
        let path = root.join(file_name);
        fs::write(&path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
        path
    };

    let missing_snap = write_snapshot(
        "missing-subroot.json",
        vec!["Stash %2F".into(), "does-not-exist".into()],
    );
    let file_snap = write_snapshot(
        "file-subroot.json",
        vec!["Stash %2F".into(), "data".into(), "archive.jpg".into()],
    );
    let valid_snap = write_snapshot(
        "existing-subroot.json",
        vec!["Stash %2F".into(), "data".into()],
    );

    let endpoints = host.listen().unwrap();

    // 1. Live daemon dry-run via `--platform-socket`: syntactically valid nonexistent subroot
    //    MUST be rejected with NotFound + structured diagnostics and ZERO writes.
    let (missing_report, missing_err) = execute_migrate_dry_run(&MigrateDryRunArgs {
        snapshot: missing_snap.clone(),
        recovery: None,
        platform_socket: Some(endpoints.platform.clone()),
        library_root: None,
        workspace: workspace.into(),
    })
    .await
    .unwrap();
    assert!(!missing_report.ok);
    assert_eq!(missing_report.checked_mounts.len(), 1);
    assert!(!missing_report.checked_mounts[0].resolved);
    assert_eq!(missing_report.diagnostics.len(), 1);
    assert_eq!(
        missing_report.diagnostics[0].subroot,
        vec!["Stash %2F".to_owned(), "does-not-exist".to_owned()]
    );
    assert_eq!(missing_report.diagnostics[0].code, "notfound");
    let err = missing_err.expect("nonexistent subroot must fail dry-run");
    assert!(matches!(
        err,
        Error::Core(ref inner) if inner.code == weft_core::ErrorCode::NotFound
    ));
    assert!(
        library
            .view_store()
            .list(String::new(), 16)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "rejected dry-run must leave zero views written"
    );

    // 2. Subroot pointing to a file instead of a directory MUST be rejected with FailedPrecondition.
    let (file_report, file_err) = execute_migrate_dry_run(&MigrateDryRunArgs {
        snapshot: file_snap,
        recovery: None,
        platform_socket: Some(endpoints.platform.clone()),
        library_root: None,
        workspace: workspace.into(),
    })
    .await
    .unwrap();
    assert!(!file_report.ok);
    assert_eq!(file_report.diagnostics.len(), 1);
    assert!(matches!(
        file_err.expect("file subroot must fail dry-run"),
        Error::Core(ref inner) if inner.code == weft_core::ErrorCode::FailedPrecondition
    ));

    // 3. Existing subroot (`Stash %2F/data`) MUST be accepted with zero writes.
    let (valid_report, valid_err) = execute_migrate_dry_run(&MigrateDryRunArgs {
        snapshot: valid_snap.clone(),
        recovery: None,
        platform_socket: Some(endpoints.platform.clone()),
        library_root: None,
        workspace: workspace.into(),
    })
    .await
    .unwrap();
    assert!(
        valid_report.ok,
        "diagnostics: {:?}",
        valid_report.diagnostics
    );
    assert!(valid_err.is_none());
    assert!(valid_report.diagnostics.is_empty());
    assert_eq!(valid_report.checked_mounts.len(), 1);
    assert!(valid_report.checked_mounts[0].resolved);
    assert_eq!(valid_report.checked_mounts[0].subroot_depth, 2);
    assert!(
        library
            .view_store()
            .list(String::new(), 16)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "successful dry-run must perform zero writes"
    );

    host.close().await.unwrap();

    // 4. Offline `--library-root` dry-run enforces identical rejection & acceptance semantics
    //    AND opens read-only directly without mutating library.sqlite, advancing state, or
    //    spawning TroveHost recovery/warmup writes.
    let db_path = lib_root.join("library.sqlite");
    let wal_path = lib_root.join("library.sqlite-wal");
    let shm_path = lib_root.join("library.sqlite-shm");
    let db_hash_before = blake3::hash(&fs::read(&db_path).unwrap());
    let wal_before = fs::read(&wal_path).ok();
    let shm_before = fs::symlink_metadata(&shm_path).is_ok();
    let owner_before = weft_core::service::Owner::open_existing(&format!(
        "sqlite://{}?mode=ro&immutable=1",
        url::Url::from_file_path(fs::canonicalize(&db_path).unwrap())
            .unwrap()
            .path()
    ))
    .await
    .unwrap();
    let state_before = Library::local(owner_before.clone(), workspace)
        .state()
        .await
        .unwrap();
    owner_before.close().await.unwrap();

    let (offline_missing, offline_missing_err) = execute_migrate_dry_run(&MigrateDryRunArgs {
        snapshot: missing_snap.clone(),
        recovery: None,
        platform_socket: None,
        library_root: Some(lib_root.clone()),
        workspace: workspace.into(),
    })
    .await
    .unwrap();
    assert!(!offline_missing.ok);
    assert!(matches!(
        offline_missing_err.expect("offline dry-run must reject nonexistent subroot"),
        Error::Core(ref inner) if inner.code == weft_core::ErrorCode::NotFound
    ));
    let (offline_ok, offline_ok_err) = execute_migrate_dry_run(&MigrateDryRunArgs {
        snapshot: valid_snap,
        recovery: None,
        platform_socket: None,
        library_root: Some(lib_root.clone()),
        workspace: workspace.into(),
    })
    .await
    .unwrap();
    assert!(offline_ok.ok);
    assert!(offline_ok_err.is_none());

    let db_hash_after = blake3::hash(&fs::read(&db_path).unwrap());
    let wal_after = fs::read(&wal_path).ok();
    let shm_after = fs::symlink_metadata(&shm_path).is_ok();
    assert_eq!(
        db_hash_after, db_hash_before,
        "offline migrate-dry-run must not write a single byte to library.sqlite"
    );
    assert_eq!(
        wal_after, wal_before,
        "offline migrate-dry-run must not create or mutate library.sqlite-wal"
    );
    assert_eq!(
        shm_after, shm_before,
        "offline migrate-dry-run must not create library.sqlite-shm"
    );
    let owner_after = weft_core::service::Owner::open_existing(&format!(
        "sqlite://{}?mode=ro&immutable=1",
        url::Url::from_file_path(fs::canonicalize(&db_path).unwrap())
            .unwrap()
            .path()
    ))
    .await
    .unwrap();
    let state_after = Library::local(owner_after.clone(), workspace)
        .state()
        .await
        .unwrap();
    assert_eq!(state_after, state_before);
    owner_after.close().await.unwrap();

    // 5. `migrate-rehearsal --dry-run` on an empty root rejects nonexistent subroots and accepts
    //    existing root subroots (`[]`) before any write or publish.
    let empty_reject_root = root.join("rehearsal-dry-reject");
    let (rehearsal_missing, rehearsal_missing_err) =
        execute_migrate_rehearsal_dry_run(&MigrateRehearsalArgs {
            snapshot: missing_snap,
            recovery: None,
            target_root: empty_reject_root,
            workspace: workspace.into(),
            dry_run: true,
        })
        .await
        .unwrap();
    assert!(!rehearsal_missing.ok);
    assert_eq!(rehearsal_missing.checked_mounts.len(), 1);
    assert!(!rehearsal_missing.checked_mounts[0].resolved);
    assert_eq!(rehearsal_missing.diagnostics.len(), 1);
    assert_eq!(
        rehearsal_missing.diagnostics[0].subroot,
        vec!["Stash %2F".to_owned(), "does-not-exist".to_owned()]
    );
    let rehearsal_err =
        rehearsal_missing_err.expect("rehearsal dry-run must reject nonexistent subroot");
    assert!(
        matches!(
            rehearsal_err,
            Error::Core(ref inner)
                if matches!(
                    inner.code,
                    weft_core::ErrorCode::NotFound | weft_core::ErrorCode::FailedPrecondition
                )
        ),
        "unexpected rehearsal dry-run error: {rehearsal_err:?}, report={rehearsal_missing:?}"
    );

    let root_only_snap = write_snapshot("root-only.json", Vec::new());
    let empty_ok_root = root.join("rehearsal-dry-ok");
    let (rehearsal_ok, rehearsal_ok_err) =
        execute_migrate_rehearsal_dry_run(&MigrateRehearsalArgs {
            snapshot: root_only_snap,
            recovery: None,
            target_root: empty_ok_root,
            workspace: workspace.into(),
            dry_run: true,
        })
        .await
        .unwrap();
    assert!(rehearsal_ok.ok);
    assert!(rehearsal_ok_err.is_none());
    assert_eq!(rehearsal_ok.checked_mounts.len(), 1);
    assert!(rehearsal_ok.checked_mounts[0].resolved);
}
