use super::*;

const FIRST: &str = "aaaaaaaa-aaaa-7aaa-8aaa-aaaaaaaaaaaa";
const SECOND: &str = "bbbbbbbb-bbbb-7bbb-8bbb-bbbbbbbbbbbb";
const MOUNT: &str = "11111111-1111-7111-8111-111111111111";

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

#[test]
fn publication_identity_is_stable_and_scoped_to_the_actual_mount_root_and_view() {
    let parent = OccurrenceId(17);
    let boundary = identity_key(b"boundary", MOUNT, parent, FIRST);
    let operation = identity_key(b"publication", MOUNT, parent, FIRST);
    // These natural keys address the persisted UUID reservations across restarts.
    let hex = |key: [u8; 32]| format!("{:x}", sha2::digest::Output::<Sha256>::from(key));
    assert_eq!(
        hex(boundary),
        "73fe2f378ad7cb6f48f73b5000c320ee7d4e4598a5a1b48090746d2da084da86"
    );
    assert_eq!(
        hex(operation),
        "8738c82a8154aa86911187b8439b6ffdd31415f994cfc395aebfb8fc89cf943d"
    );
    assert_ne!(boundary, identity_key(b"boundary", MOUNT, parent, SECOND));
    assert_ne!(boundary, identity_key(b"boundary", SECOND, parent, FIRST));
    assert_ne!(
        boundary,
        identity_key(b"boundary", MOUNT, OccurrenceId(18), FIRST)
    );
}

fn fixture_plan(format: u32, digest_char: char, root: &[u8]) -> DerivedPlan {
    DerivedPlan {
        format,
        bytes: b"{}".to_vec(),
        digest: digest_char.to_string().repeat(64),
        root: weft_mount_catalog::DerivedDirectory { key: root.to_vec() },
    }
}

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
