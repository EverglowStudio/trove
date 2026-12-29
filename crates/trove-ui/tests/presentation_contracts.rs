use std::collections::BTreeMap;
use trove_core::library::views::{
    AppPredicate, AppViewQuery, FieldFormat, FieldOp, FieldRegistry, TimeBound, ViewLayout,
    ViewMountSpec, ViewPresentation, ViewSource, ViewSourceKind, ViewSpec, presets,
    validate_view_spec,
};
use trove_ui::{
    action_center::{ActionIntent, WorkRatingInput},
    connection::Capabilities,
    error::{MediaItemKind, UiErrorCode},
    inspector::{DisambiguationState, InspectorDetail, InspectorPhase, InspectorSnapshot},
    presentation::{
        ActionLabel, ColumnSpec, ColumnWidthBudget, ComicControlAction, CommandPaletteActionKind,
        CommandPaletteCategory, CommandPaletteContext, CommandPaletteEntry, CommandPaletteTabItem,
        CommandPaletteViewItem, ConflictBannerPresentation, DEFAULT_HUD_AUTO_HIDE_MS,
        DirectoryRestoreOutcome, FALLBACK_ENTITY_LABEL, FieldFormatHint,
        MAX_DIRECTORY_RESTORE_DEPTH, ManagementSurfaceKind, MediaStageControlsSpec,
        QuickFilterPredicateKind, RatingTargetFreezeRequest, StillZoomAction,
        UndoToastPresentation, apply_quick_filters_to_view_spec,
        apply_quick_filters_to_view_spec_at, build_command_palette, contains_raw_uuid,
        default_quick_filter_chips, find_rating_field, fit_list_columns,
        fit_list_columns_with_budget, fitted_widths_for_list_columns, format_conflict_summary,
        format_rating100_label, format_undo_summary, freeze_rating_target,
        freeze_rating_target_from_inspector, freeze_rating_target_from_view_row,
        humanize_action_label, humanize_field_label, humanize_operator_label,
        humanize_rating_disabled_reason, humanize_status_label, is_rating_field_key, is_raw_uuid,
        is_title_field_key, media_stage_controls_for_kind, merge_visible_column_edits,
        normalize_list_column_preferences, normalize_saved_column_widths,
        plan_bounded_directory_restore, quick_filter_chips_for_source, sanitize_display_text,
        sanitize_entity_title, should_fetch_next_page, should_fetch_prev_page,
    },
    view_session::{
        FieldDisplayValue, ListColumnPreferences, ListColumnSpec, RowBinding, RowFieldValue,
        ViewRow, evaluate_rating_predicate_match,
    },
};
use weft_core::items::ItemPeerVersion;

fn v(peer: u64, counter: u32) -> Vec<ItemPeerVersion> {
    vec![ItemPeerVersion {
        peer_id: peer,
        counter,
    }]
}

fn sample_columns() -> Vec<ColumnSpec> {
    vec![
        ColumnSpec {
            field_key: "work.title".into(),
            label: "Title".into(),
            preferred_width_pt: 240.0,
            min_width_pt: 160.0,
            max_width_pt: None,
            flex_weight: 1.0,
            sortable: true,
            compact_priority: 0,
        },
        ColumnSpec {
            field_key: "work.rating100".into(),
            label: "Rating".into(),
            preferred_width_pt: 96.0,
            min_width_pt: 80.0,
            max_width_pt: Some(120.0),
            flex_weight: 0.0,
            sortable: true,
            compact_priority: 1,
        },
        ColumnSpec {
            field_key: "work.mediaCount".into(),
            label: "Items".into(),
            preferred_width_pt: 72.0,
            min_width_pt: 60.0,
            max_width_pt: Some(100.0),
            flex_weight: 0.0,
            sortable: true,
            compact_priority: 2,
        },
        ColumnSpec {
            field_key: "work.latestImport".into(),
            label: "Imported".into(),
            preferred_width_pt: 132.0,
            min_width_pt: 110.0,
            max_width_pt: Some(180.0),
            flex_weight: 0.0,
            sortable: true,
            compact_priority: 3,
        },
    ]
}

fn sample_works_spec() -> ViewSpec {
    presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "recent_imports")
        .expect("recent_imports builtin preset")
        .spec
}

// ============================================================================
// 1. Semantic Keys & Human-Readable Labels
// ============================================================================

#[test]
fn semantic_action_field_and_status_labels_eliminate_raw_keys() {
    let rate = humanize_action_label("work.rate");
    assert_eq!(rate.label, "Rate Work");
    assert_eq!(rate.short_label, "Rate");
    assert!(!rate.icon_token.is_empty());
    assert!(!rate.destructive);

    let clear = humanize_action_label("work.clearRating");
    assert_eq!(clear.label, "Clear Rating");
    assert_eq!(clear.short_label, "Clear");
    assert!(clear.destructive);

    let clear_snake = humanize_action_label("work.clear_rating");
    assert_eq!(clear_snake, clear);

    let cancel = humanize_action_label("job.cancel");
    assert!(cancel.destructive);
    assert_eq!(cancel.label, "Cancel Job");

    // Unknown dotted keys fall back cleanly to Title Case with zero raw dot prefix.
    let unknown = humanize_action_label("work.archiveOriginal");
    assert_eq!(unknown.label, "Archive Original");
    assert!(!unknown.label.contains('.'));
    assert!(!unknown.destructive);

    let unknown_destructive = humanize_action_label("custom.purgeCache");
    assert_eq!(unknown_destructive.label, "Purge Cache");
    assert!(unknown_destructive.destructive);

    // Every registered field in FieldRegistry produces a clean non-empty label with no dots.
    for desc in FieldRegistry::builtin().all() {
        let pres = humanize_field_label(desc.key);
        assert!(
            !pres.label.is_empty() && !pres.label.contains('.'),
            "field `{}` produced raw label `{}`",
            desc.key,
            pres.label
        );
    }

    // Redundant fields are flagged so Inspector avoids duplicate work.rating100 / title rows.
    let rating_pres = humanize_field_label("work.rating100");
    assert_eq!(rating_pres.label, "Rating");
    assert!(rating_pres.hidden_when_redundant);
    assert_eq!(rating_pres.format_hint, FieldFormatHint::Rating);

    let source_pres = humanize_field_label("work.source");
    assert_eq!(source_pres.label, "Source");
    assert!(!source_pres.hidden_when_redundant);
    assert_eq!(source_pres.format_hint, FieldFormatHint::Badge);

    let size_pres = humanize_field_label("dir.fileSize");
    assert_eq!(size_pres.label, "File Size");
    assert_eq!(size_pres.format_hint, FieldFormatHint::Bytes);

    // Status labels normalize snake_case and PascalCase consistently.
    assert_eq!(humanize_status_label("connected"), "Connected");
    assert_eq!(
        humanize_status_label("DaemonUnavailable"),
        "Daemon Unavailable"
    );
    assert_eq!(
        humanize_status_label("daemon_unavailable"),
        "Daemon Unavailable"
    );
    assert_eq!(humanize_status_label("local_saved"), "Saved Locally");
    assert_eq!(humanize_status_label("pending_sync"), "Pending Sync");
    assert_eq!(
        humanize_status_label("remote_confirmed"),
        "Remote Confirmed"
    );
    assert_eq!(
        humanize_status_label("unknown_awaiting_reconcile"),
        "Awaiting Verification"
    );
    assert_eq!(humanize_status_label("index_catching_up"), "Updating Index");
    assert_eq!(humanize_status_label("some_unrecognized_status"), "Unknown");

    // Operator and rating helpers
    assert_eq!(humanize_operator_label(FieldOp::Gte), "is at least");
    assert_eq!(humanize_operator_label(FieldOp::Missing), "is empty");
    assert_eq!(
        humanize_rating_disabled_reason("orphan_file_no_work"),
        "Preview-only file without a Work binding cannot be rated"
    );
    assert_eq!(format_rating100_label(None), "Unrated");
    assert_eq!(format_rating100_label(Some(80)), "4★");
    assert_eq!(format_rating100_label(Some(79)), "79/100");
    assert_eq!(format_rating100_label(Some(0)), "0/100");

    // Serde round-trip for ActionLabel
    let json = serde_json::to_string(&rate).expect("serialize ActionLabel");
    let decoded: ActionLabel = serde_json::from_str(&json).expect("deserialize ActionLabel");
    assert_eq!(decoded, rate);
}

// ============================================================================
// 2. Titled Undo & Conflict Summaries (Zero Raw UUID Leakage)
// ============================================================================

#[test]
fn undo_and_conflict_summaries_never_leak_raw_uuids_or_raw_action_keys() {
    let raw_uuid = "01944c5e-1234-7000-8000-abcdef123456";
    let upper_uuid = "550E8400-E29B-41D4-A716-446655440000";

    assert!(is_raw_uuid(raw_uuid));
    assert!(is_raw_uuid(upper_uuid));
    assert!(!is_raw_uuid("Sunset 01"));
    assert!(contains_raw_uuid(&format!("Work {raw_uuid} failed")));
    assert!(!contains_raw_uuid("Work Sunset 01 failed"));

    // Sanitizer handles bare UUID, braced UUID, urn:uuid, embedded UUID, and Unicode.
    assert_eq!(sanitize_entity_title(Some(raw_uuid)), FALLBACK_ENTITY_LABEL);
    assert_eq!(sanitize_entity_title(None), FALLBACK_ENTITY_LABEL);
    assert_eq!(sanitize_entity_title(Some("   ")), FALLBACK_ENTITY_LABEL);
    assert_eq!(
        sanitize_display_text(&format!("urn:uuid:{raw_uuid}")),
        FALLBACK_ENTITY_LABEL
    );
    assert_eq!(
        sanitize_display_text(&format!("Conflict on {{{upper_uuid}}}")),
        "Conflict on this item"
    );
    assert_eq!(
        sanitize_display_text(&format!("夕焼け 01 ({raw_uuid})")),
        "夕焼け 01 (this item)"
    );

    // Titled Undo summary for rating & clearing
    let rated = format_undo_summary("work.rate", Some("Sunset 01"), Some(80));
    assert_eq!(rated.message, "Rated \"Sunset 01\" 4★");
    assert_eq!(rated.target_label, "Sunset 01");
    assert_eq!(rated.rating_badge.as_deref(), Some("4★"));
    assert_eq!(rated.undo_button_label, "Undo");
    assert!(!rated.message.contains("work.rate"));
    assert!(!contains_raw_uuid(&rated.message));

    let cleared = format_undo_summary("work.clearRating", Some("Sunset 01"), None);
    assert_eq!(cleared.message, "Cleared rating for \"Sunset 01\"");
    assert_eq!(cleared.rating_badge.as_deref(), Some("Unrated"));
    assert!(!cleared.message.contains("work.clearRating"));

    // Raw UUID passed as title MUST fall back to "this item" with zero UUID bytes anywhere.
    let uuid_undo = format_undo_summary("work.rate", Some(raw_uuid), Some(100));
    assert_eq!(uuid_undo.target_label, FALLBACK_ENTITY_LABEL);
    assert_eq!(uuid_undo.message, "Rated this item 5★");
    assert!(!contains_raw_uuid(&uuid_undo.message));
    assert!(!contains_raw_uuid(&uuid_undo.target_label));

    // Historical rating value preserved accurately in Undo summary
    let historical = format_undo_summary("work.undoRating", Some("Archive"), Some(79));
    assert_eq!(
        historical.message,
        "Restored rating for \"Archive\" to 79/100"
    );
    assert_eq!(historical.rating_badge.as_deref(), Some("79/100"));

    // Conflict summary scrubs UUIDs from both entity_title AND reason!
    let conflict_titled = format_conflict_summary(
        Some("Sunset 01"),
        &format!("version mismatch on {raw_uuid}"),
    );
    assert_eq!(conflict_titled.target_label, "Sunset 01");
    assert!(conflict_titled.title.contains("Sunset 01"));
    assert!(!contains_raw_uuid(&conflict_titled.title));
    assert!(!contains_raw_uuid(&conflict_titled.message));
    assert!(
        conflict_titled
            .technical_detail
            .as_deref()
            .is_none_or(|d| !contains_raw_uuid(d))
    );

    let conflict_uuid_title = format_conflict_summary(
        Some(raw_uuid),
        &format!("concurrent update for {upper_uuid}"),
    );
    assert_eq!(conflict_uuid_title.target_label, FALLBACK_ENTITY_LABEL);
    assert_eq!(conflict_uuid_title.title, "Update conflict on this item");
    assert!(!contains_raw_uuid(&conflict_uuid_title.title));
    assert!(!contains_raw_uuid(&conflict_uuid_title.message));
    assert!(
        conflict_uuid_title
            .technical_detail
            .as_deref()
            .is_none_or(|d| !contains_raw_uuid(d))
    );

    // Serde round-trip check
    let u_json = serde_json::to_string(&rated).expect("serialize UndoToastPresentation");
    let u_dec: UndoToastPresentation = serde_json::from_str(&u_json).expect("deserialize");
    assert_eq!(u_dec, rated);

    let c_json = serde_json::to_string(&conflict_titled).expect("serialize ConflictBanner");
    let c_dec: ConflictBannerPresentation = serde_json::from_str(&c_json).expect("deserialize");
    assert_eq!(c_dec, conflict_titled);
}

// ============================================================================
// 3. Cross-Platform List Column Width Fitter & Preference Normalization
// ============================================================================

#[test]
fn list_column_width_fitter_handles_wide_slack_tight_compact_saved_and_swift_parity() {
    let cols = sample_columns();
    let empty_saved = BTreeMap::new();

    // Wide mode with slack: min sum = 410, pref sum = 540, viewport = 800 -> title absorbs +260 slack.
    let wide = fit_list_columns(800.0, &cols, &empty_saved, 480.0);
    assert!(!wide.is_compact);
    assert!(wide.show_sticky_header);
    assert!(wide.overflow_to_inspector.is_empty());
    assert_eq!(wide.visible_columns.len(), 4);
    assert!((wide.visible_columns[0].width_pt - 500.0).abs() < 1e-6);
    assert!((wide.visible_columns[1].width_pt - 96.0).abs() < 1e-6);
    assert!((wide.visible_columns[2].width_pt - 72.0).abs() < 1e-6);
    assert!((wide.visible_columns[3].width_pt - 132.0).abs() < 1e-6);
    assert!((wide.total_fitted_width_pt - 800.0).abs() < 1e-6);

    // Proportional slack with water-fill max_width_pt clamping across two flexible columns.
    let capped_flex = vec![
        ColumnSpec {
            field_key: "a".into(),
            label: "A".into(),
            preferred_width_pt: 200.0,
            min_width_pt: 100.0,
            max_width_pt: Some(250.0),
            flex_weight: 1.0,
            sortable: false,
            compact_priority: 0,
        },
        ColumnSpec {
            field_key: "b".into(),
            label: "B".into(),
            preferred_width_pt: 200.0,
            min_width_pt: 100.0,
            max_width_pt: None,
            flex_weight: 1.0,
            sortable: false,
            compact_priority: 1,
        },
    ];
    let waterfill = fit_list_columns(600.0, &capped_flex, &empty_saved, 250.0);
    assert!(!waterfill.is_compact);
    assert!((waterfill.visible_columns[0].width_pt - 250.0).abs() < 1e-6);
    assert!((waterfill.visible_columns[1].width_pt - 350.0).abs() < 1e-6);

    // Tight wide mode (viewport = 475 between min 410 and pref 540 -> fraction = 0.5).
    let tight = fit_list_columns(475.0, &cols, &empty_saved, 400.0);
    assert!(!tight.is_compact);
    assert!(tight.show_sticky_header);
    assert!((tight.visible_columns[0].width_pt - 200.0).abs() < 1e-6);
    assert!((tight.visible_columns[1].width_pt - 88.0).abs() < 1e-6);
    assert!((tight.visible_columns[2].width_pt - 66.0).abs() < 1e-6);
    assert!((tight.visible_columns[3].width_pt - 121.0).abs() < 1e-6);
    assert!((tight.total_fitted_width_pt - 475.0).abs() < 1e-6);

    // Budgeted wide pane with trailing row action space (Swift 494pt..640pt overflow guard).
    let budgeted = fit_list_columns_with_budget(
        &ColumnWidthBudget {
            viewport_width_pt: 500.0,
            leading_reserved_pt: 44.0,
            trailing_reserved_pt: 80.0,
            column_gap_pt: 4.0,
            compact_breakpoint_pt: 400.0,
        },
        &cols,
        &empty_saved,
    );
    assert!(!budgeted.is_compact);
    assert!(budgeted.total_fitted_width_pt <= budgeted.available_width_pt + 1e-6);

    // Compact mode below breakpoint: keeps title + rating + fitting items, overflows imported.
    let compact = fit_list_columns(360.0, &cols, &empty_saved, 480.0);
    assert!(compact.is_compact);
    assert!(!compact.show_sticky_header);
    assert_eq!(
        compact
            .visible_columns
            .iter()
            .map(|c| c.field_key.as_str())
            .collect::<Vec<_>>(),
        vec!["work.title", "work.rating100", "work.mediaCount"]
    );
    assert_eq!(compact.overflow_to_inspector, vec!["work.latestImport"]);
    assert!(compact.total_fitted_width_pt <= 360.0 + 1e-6);

    // Saved widths override preferred, clamp to [min, max], and drop invalid/unknown keys.
    let mut saved = BTreeMap::new();
    saved.insert("work.title".into(), 300.0);
    saved.insert("work.rating100".into(), 999.0); // clamped to max 120
    saved.insert("work.mediaCount".into(), 10.0); // clamped to min 60
    saved.insert("work.latestImport".into(), f64::NAN); // dropped
    saved.insert("unknown.col".into(), 150.0); // dropped
    let norm_saved = normalize_saved_column_widths(&cols, &saved);
    assert_eq!(norm_saved.len(), 3);
    assert_eq!(norm_saved.get("work.title"), Some(&300.0));
    assert_eq!(norm_saved.get("work.rating100"), Some(&120.0));
    assert_eq!(norm_saved.get("work.mediaCount"), Some(&60.0));

    // Direct Swift `ListColumnWidthFitter.fittedWidths` parity test.
    let prefs = ListColumnPreferences::default_works_list();
    let fitted = fitted_widths_for_list_columns(&prefs.columns, 520.0, 440.0);
    assert_eq!(fitted.len(), prefs.columns.len());
    let sum: f64 = fitted.iter().sum();
    assert!((sum - 440.0).abs() < 1e-6);

    // Preference normalization & compact edit merging NEVER delete overflowed columns.
    let messy = ListColumnPreferences {
        columns: vec![
            ListColumnSpec {
                field_key: "work.title".into(),
                label: "work.title".into(),
                width: 10.0,
                min_width: 10.0,
                sortable: true,
                compact_priority: 0,
            },
            ListColumnSpec {
                field_key: "work.title".into(), // duplicate
                label: "Dup".into(),
                width: 200.0,
                min_width: 100.0,
                sortable: true,
                compact_priority: 0,
            },
            ListColumnSpec {
                field_key: "work.source".into(),
                label: "".into(),
                width: f64::INFINITY,
                min_width: 80.0,
                sortable: true,
                compact_priority: 4,
            },
        ],
    };
    let cleaned = normalize_list_column_preferences(&messy, None);
    assert_eq!(cleaned.columns.len(), 2);
    assert_eq!(cleaned.columns[0].label, "Title");
    assert!(cleaned.columns[0].width >= cleaned.columns[0].min_width);
    assert_eq!(cleaned.columns[1].label, "Source");
    assert!(cleaned.columns[1].width.is_finite());

    let mut resized = BTreeMap::new();
    resized.insert("work.rating100".into(), 112.0);
    let merged = merge_visible_column_edits(
        &prefs,
        &["work.rating100".into(), "work.title".into()],
        &resized,
    );
    assert_eq!(merged.columns.len(), prefs.columns.len());
    assert_eq!(merged.columns[0].field_key, "work.rating100");
    assert_eq!(merged.columns[0].width, 112.0);
    assert_eq!(merged.columns[1].field_key, "work.title");
    assert!(merged.columns.iter().any(|c| c.field_key == "work.source"));

    // Title & rating key helpers
    assert!(is_title_field_key("work.title"));
    assert!(is_title_field_key("dir.name"));
    assert!(!is_title_field_key("work.rating100"));
    assert!(is_rating_field_key("work.rating100"));
    assert!(is_rating_field_key("search.rating100"));

    let row_fields = vec![
        RowFieldValue {
            key: "work.source".into(),
            format: FieldFormat::Badge,
            value: FieldDisplayValue::Text {
                value: "local".into(),
            },
        },
        RowFieldValue {
            key: "work.rating100".into(),
            format: FieldFormat::Rating,
            value: FieldDisplayValue::Rating100 { value: 80 },
        },
    ];
    let rating_field = find_rating_field(&row_fields).expect("rating field found");
    assert_eq!(rating_field.key, "work.rating100");
}

// ============================================================================
// 4. Pagination & Bounded Deep-Directory Restore Helpers
// ============================================================================

#[test]
fn pagination_and_bounded_directory_restore_enforce_guards_and_fallback() {
    // Next-page prefetch gates
    assert!(!should_fetch_next_page(0, Some(100), 0, 10, false, true));
    assert!(!should_fetch_next_page(64, Some(200), 60, 10, true, true)); // in_flight
    assert!(!should_fetch_next_page(64, Some(200), 60, 10, false, false)); // !has_more
    assert!(!should_fetch_next_page(64, Some(64), 60, 10, false, true)); // reached total_hint
    assert!(!should_fetch_next_page(64, Some(0), 60, 10, false, true));
    assert!(!should_fetch_next_page(64, Some(200), 53, 10, false, true)); // 53 + 10 = 63 < 64
    assert!(should_fetch_next_page(64, Some(200), 54, 10, false, true)); // 54 + 10 = 64 >= 64
    assert!(should_fetch_next_page(192, None, 185, 8, false, true)); // sliding window unknown total
    assert!(should_fetch_next_page(
        10,
        None,
        usize::MAX,
        10,
        false,
        true
    )); // overflow-safe

    // Previous-page prefetch gates
    assert!(!should_fetch_prev_page(0, 5, true, true));
    assert!(!should_fetch_prev_page(0, 5, false, false));
    assert!(!should_fetch_prev_page(6, 5, false, true));
    assert!(should_fetch_prev_page(5, 5, false, true));

    // Exact restore
    let exact =
        plan_bounded_directory_restore(&["photos".into(), "2025".into(), "autumn".into()], 8);
    assert_eq!(exact.outcome, DirectoryRestoreOutcome::Exact);
    assert_eq!(exact.resolved_segments, vec!["photos", "2025", "autumn"]);
    assert_eq!(exact.restore_steps.len(), 3);
    assert_eq!(exact.restore_steps[0], vec!["photos"]);
    assert_eq!(exact.restore_steps[1], vec!["photos", "2025"]);
    assert_eq!(exact.restore_steps[2], vec!["photos", "2025", "autumn"]);
    assert_eq!(exact.fallback_ancestor, vec!["photos", "2025"]);
    assert_eq!(exact.dropped_segment_count, 0);
    assert!(exact.rejected_reason.is_none());
    assert_eq!(exact.fallback_after_missing(2), vec!["photos", "2025"]);
    assert_eq!(exact.fallback_after_missing(0), Vec::<String>::new());

    // Bounded depth truncation
    let deep: Vec<String> = (0..10).map(|i| format!("dir_{i}")).collect();
    let bounded = plan_bounded_directory_restore(&deep, 4);
    assert_eq!(bounded.outcome, DirectoryRestoreOutcome::TruncatedToDepth);
    assert_eq!(
        bounded.resolved_segments,
        vec!["dir_0", "dir_1", "dir_2", "dir_3"]
    );
    assert_eq!(
        bounded.fallback_ancestor,
        vec!["dir_0", "dir_1", "dir_2", "dir_3"]
    );
    assert_eq!(bounded.dropped_segment_count, 6);
    assert_eq!(bounded.max_depth_applied, 4);

    // Hard upper cap MAX_DIRECTORY_RESTORE_DEPTH
    let huge: Vec<String> = (0..100).map(|i| format!("d{i}")).collect();
    let capped = plan_bounded_directory_restore(&huge, 500);
    assert_eq!(capped.max_depth_applied, MAX_DIRECTORY_RESTORE_DEPTH);
    assert_eq!(capped.resolved_segments.len(), MAX_DIRECTORY_RESTORE_DEPTH);
    assert_eq!(capped.outcome, DirectoryRestoreOutcome::TruncatedToDepth);

    // Traversal and invalid segment rejections -> deterministic safe ancestor fallback
    for (bad_segments, expected_prefix) in [
        (
            vec!["photos", "2025", "..", "secret"],
            vec!["photos", "2025"],
        ),
        (vec!["..", "etc", "passwd"], vec![]),
        (vec!["photos", "", "leaf"], vec!["photos"]),
        (vec!["photos", "   "], vec!["photos"]),
        (vec!["photos", "."], vec!["photos"]),
        (vec!["photos", "a/b"], vec!["photos"]),
        (vec!["photos", "a\\b"], vec!["photos"]),
        (vec!["photos", "bad\0name"], vec!["photos"]),
    ] {
        let input: Vec<String> = bad_segments.into_iter().map(str::to_owned).collect();
        let plan = plan_bounded_directory_restore(&input, 8);
        assert_eq!(
            plan.outcome,
            DirectoryRestoreOutcome::RejectedInvalidSegment
        );
        assert_eq!(plan.resolved_segments, expected_prefix);
        assert_eq!(plan.fallback_ancestor, expected_prefix);
        assert!(plan.rejected_reason.is_some());
        assert!(plan.dropped_segment_count >= 1);
    }

    // Even when traversal occurs past max_depth, it MUST still be flagged as rejected.
    let late_traversal =
        plan_bounded_directory_restore(&["a".into(), "b".into(), "..".into(), "c".into()], 2);
    assert_eq!(
        late_traversal.outcome,
        DirectoryRestoreOutcome::RejectedInvalidSegment
    );
    assert_eq!(late_traversal.resolved_segments, vec!["a", "b"]);
}

// ============================================================================
// 5. Quick Filter Presets & Save-As Spec Builder
// ============================================================================

#[test]
fn quick_filters_produce_validated_view_specs_and_strip_mounts_on_save_as() {
    let chips = default_quick_filter_chips();
    assert_eq!(chips.len(), 7);
    let kinds: Vec<QuickFilterPredicateKind> = chips.iter().map(|c| c.predicate_kind).collect();
    assert!(kinds.contains(&QuickFilterPredicateKind::Unrated));
    assert!(kinds.contains(&QuickFilterPredicateKind::Rated4Plus));
    assert!(kinds.contains(&QuickFilterPredicateKind::Rated5));
    assert!(kinds.contains(&QuickFilterPredicateKind::VideosOnly));
    assert!(kinds.contains(&QuickFilterPredicateKind::ImagesOnly));
    assert!(kinds.contains(&QuickFilterPredicateKind::ComicsOnly));
    assert!(kinds.contains(&QuickFilterPredicateKind::Recent7Days));

    let base_works = sample_works_spec();
    let fixed_now_ms: i64 = 1_766_880_000_000;

    // Every individual chip produces a ViewSpec accepted by core `validate_view_spec`.
    for chip in &chips {
        let filtered = apply_quick_filters_to_view_spec_at(
            &base_works,
            std::slice::from_ref(&chip.id),
            None,
            fixed_now_ms,
        );
        validate_view_spec(&filtered).unwrap_or_else(|err| {
            panic!("chip `{}` failed ViewSpec validation: {err}", chip.id);
        });
        assert!(filtered.query.predicate.is_some());
    }

    // Rated4Plus enforces exact >= 80 (historical 79 must NOT match!).
    let rated4 = apply_quick_filters_to_view_spec_at(
        &base_works,
        &["rated_4_plus".into()],
        None,
        fixed_now_ms,
    );
    assert_eq!(
        evaluate_rating_predicate_match(rated4.query.predicate.as_ref(), Some(79)),
        Some(false)
    );
    assert_eq!(
        evaluate_rating_predicate_match(rated4.query.predicate.as_ref(), Some(80)),
        Some(true)
    );

    // Recent7Days constructs an exact 7-day TimeRangePredicate.
    let recent = apply_quick_filters_to_view_spec_at(
        &base_works,
        &["recent_7_days".into()],
        None,
        fixed_now_ms,
    );
    match recent.query.predicate.as_ref() {
        Some(AppPredicate::TimeRange(wrapped)) => {
            assert_eq!(wrapped.time_range.field, "work.latestImport");
            assert_eq!(
                wrapped.time_range.start,
                Some(TimeBound::InstantMs {
                    value: fixed_now_ms - 604_800_000
                })
            );
            assert!(wrapped.time_range.end.is_none());
        }
        other => panic!("expected TimeRange predicate, got {other:?}"),
    }

    // Multi-chip composition + Save-As sets title and strips directory mounts.
    let mut mounted_dir = presets::app_builtin_views()
        .into_iter()
        .find(|p| p.id == "native")
        .expect("native preset")
        .spec;
    let native_def = presets::native_with_providers(&[]);
    let native_query = presets::registry()
        .expect("preset query registry")
        .compile(&native_def.query)
        .expect("compile native query");
    mounted_dir.mount = Some(ViewMountSpec {
        definition: native_def,
        matching: native_query,
        subroot: Vec::new(),
        publish: true,
    });

    // Ephemeral filter overlay keeps existing name & mount intact.
    let ephemeral = apply_quick_filters_to_view_spec_at(
        &mounted_dir,
        &["videos_only".into(), "rated_5".into()],
        None,
        fixed_now_ms,
    );
    assert_eq!(ephemeral.name, mounted_dir.name);
    assert!(ephemeral.mount.is_some());
    validate_view_spec(&ephemeral).expect("ephemeral directory filtered spec validates");

    // Save-As updates title and strips mount so filtered copies never publish Finder mounts.
    let saved_as = apply_quick_filters_to_view_spec_at(
        &mounted_dir,
        &["videos_only".into(), "rated_5".into(), "videos_only".into()],
        Some("  Top Rated Videos\n"),
        fixed_now_ms,
    );
    assert_eq!(saved_as.name, "Top Rated Videos");
    assert!(saved_as.mount.is_none());
    validate_view_spec(&saved_as).expect("save-as spec validates");

    // Default wall-clock entrypoint also validates cleanly.
    let live_filtered = apply_quick_filters_to_view_spec(
        &base_works,
        &[
            "unrated".into(),
            "comics_only".into(),
            "recent_7_days".into(),
        ],
        Some("Unrated Recent Comics"),
    );
    validate_view_spec(&live_filtered).expect("wall-clock quick-filter spec validates");

    // Source-aware chip filtering excludes inapplicable chips (e.g. Subscriptions has no rating/media chips).
    let sub_chips = quick_filter_chips_for_source(ViewSourceKind::Subscriptions);
    assert_eq!(sub_chips.len(), 1);
    assert_eq!(
        sub_chips[0].predicate_kind,
        QuickFilterPredicateKind::Recent7Days
    );

    // Search source validates all its supported chips too.
    let search_spec = ViewSpec {
        version: 1,
        name: "Search".into(),
        source: ViewSource::Search,
        query: AppViewQuery::default(),
        presentation: ViewPresentation {
            layout: ViewLayout::List,
            fields: Vec::new(),
            inspector: Vec::new(),
        },
        actions: Vec::new(),
        mount: None,
    };
    for chip in quick_filter_chips_for_source(ViewSourceKind::Search) {
        let filtered = apply_quick_filters_to_view_spec_at(
            &search_spec,
            std::slice::from_ref(&chip.id),
            None,
            fixed_now_ms,
        );
        validate_view_spec(&filtered)
            .unwrap_or_else(|err| panic!("search chip `{}` failed: {err}", chip.id));
    }
}

// ============================================================================
// 6. Media-Kind Adaptive Stage Action Set
// ============================================================================

#[test]
fn media_stage_controls_adapt_strictly_by_media_kind_fullscreen_and_rateability() {
    for kind in [MediaItemKind::Video, MediaItemKind::Audio] {
        let spec = media_stage_controls_for_kind(kind, false, true);
        assert!(spec.show_playback_transport);
        assert!(spec.show_timeline_scrubber);
        assert!(spec.show_audio_controls);
        assert!(!spec.show_still_zoom_controls);
        assert!(!spec.show_comic_page_controls);
        assert!(spec.show_top_rating_stars);
        assert_eq!(spec.hud_auto_hide_ms, Some(DEFAULT_HUD_AUTO_HIDE_MS));
        assert!(spec.still_zoom_actions.is_empty());
        assert!(spec.comic_actions.is_empty());
    }

    // Still image: NO playback/scrubber/audio, YES zoom actions, respects can_rate.
    let image = media_stage_controls_for_kind(MediaItemKind::Image, false, false);
    assert!(!image.show_playback_transport);
    assert!(!image.show_timeline_scrubber);
    assert!(!image.show_audio_controls);
    assert!(image.show_still_zoom_controls);
    assert!(!image.show_comic_page_controls);
    assert!(!image.show_top_rating_stars);
    assert_eq!(image.hud_auto_hide_ms, Some(DEFAULT_HUD_AUTO_HIDE_MS));
    assert_eq!(
        image.still_zoom_actions,
        vec![
            StillZoomAction::FitToWindow,
            StillZoomAction::ActualSize100,
            StillZoomAction::ZoomIn,
            StillZoomAction::ZoomOut,
            StillZoomAction::ResetZoom,
        ]
    );

    // Comic: page nav + reading direction + zoom, NO playback/audio; auto-hides in fullscreen.
    let comic_windowed = media_stage_controls_for_kind(MediaItemKind::Comic, false, true);
    assert!(!comic_windowed.show_playback_transport);
    assert!(!comic_windowed.show_timeline_scrubber);
    assert!(!comic_windowed.show_audio_controls);
    assert!(comic_windowed.show_still_zoom_controls);
    assert!(comic_windowed.show_comic_page_controls);
    assert!(comic_windowed.show_top_rating_stars);
    assert_eq!(comic_windowed.hud_auto_hide_ms, None);
    assert_eq!(
        comic_windowed.comic_actions,
        vec![
            ComicControlAction::PreviousPage,
            ComicControlAction::NextPage,
            ComicControlAction::ToggleSpreadMode,
            ComicControlAction::ToggleReadingDirection,
        ]
    );

    let comic_fs = media_stage_controls_for_kind(MediaItemKind::Comic, true, true);
    assert!(comic_fs.is_fullscreen);
    assert_eq!(comic_fs.hud_auto_hide_ms, Some(DEFAULT_HUD_AUTO_HIDE_MS));

    // Other media kind hides all specialized controls cleanly.
    let other = media_stage_controls_for_kind(MediaItemKind::Other, false, true);
    assert!(!other.show_playback_transport);
    assert!(!other.show_still_zoom_controls);
    assert!(!other.show_comic_page_controls);
    assert!(other.show_top_rating_stars);

    // Serde round-trip
    let json = serde_json::to_string(&comic_fs).expect("serialize MediaStageControlsSpec");
    let decoded: MediaStageControlsSpec = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(decoded, comic_fs);
}

// ============================================================================
// 7. Unified Rating Target Freeze Helper
// ============================================================================

#[test]
fn rating_target_freeze_prevents_mid_flight_selection_hijack_and_enforces_guards() {
    // Capture Work A in Inspector before user rapidly selects Work B.
    let mut inspector_snapshot = InspectorSnapshot {
        generation: 1,
        phase: InspectorPhase::Ready,
        target: None,
        detail: Some(InspectorDetail {
            title: "Sunset 01".into(),
            source_provider: Some("local".into()),
            media_count: 2,
            rating100: Some(40),
            locked_fields: Vec::new(),
            fields: Vec::new(),
            relations: Vec::new(),
            members: Vec::new(),
            disambiguation: DisambiguationState::SingleWork {
                work_id: "work-a".into(),
                work_title: "Sunset 01".into(),
                artifact_id: Some("art-a".into()),
                binding_id: Some("bind-a".into()),
                rating100: Some(40),
            },
            expected_version: Some(v(7, 3)),
        }),
        can_preview: true,
        can_rate: true,
        rating_disabled_reason: None,
        resolved_work_id: Some("work-a".into()),
        resolved_artifact_id: Some("art-a".into()),
        resolved_binding_id: Some("bind-a".into()),
        active_undo_token: None,
        consumed_undo_command_ids: Vec::new(),
    };

    let frozen = freeze_rating_target_from_inspector(
        &inspector_snapshot,
        WorkRatingInput::Stars { stars: 4 },
        true,
        false,
        true,
        false,
    )
    .expect("freeze Work A rating target");

    // Simulate user changing selection to Work B mid-flight!
    inspector_snapshot.resolved_work_id = Some("work-b".into());
    inspector_snapshot.detail.as_mut().unwrap().title = "Forest 01".into();
    inspector_snapshot.detail.as_mut().unwrap().expected_version = Some(v(7, 99));
    inspector_snapshot.detail.as_mut().unwrap().rating100 = None;

    // Frozen target MUST remain bound to Work A's exact version, previous rating, and title.
    assert_eq!(frozen.work_id, "work-a");
    assert_eq!(frozen.binding_id.as_deref(), Some("bind-a"));
    assert_eq!(frozen.expected_version, v(7, 3));
    assert_eq!(frozen.previous_rating100, Some(40));
    assert_eq!(frozen.target_rating100, Some(80));
    assert_eq!(frozen.work_title, "Sunset 01");
    assert_eq!(frozen.action_key, "work.rate");
    assert!(!frozen.is_noop);

    let intent = frozen.to_action_intent("cmd-1");
    match intent {
        ActionIntent::RateWork {
            command_id,
            work_id,
            expected_version,
            previous_rating100,
            input,
            ..
        } => {
            assert_eq!(command_id, "cmd-1");
            assert_eq!(work_id, "work-a");
            assert_eq!(expected_version, Some(v(7, 3)));
            assert_eq!(previous_rating100, Some(40));
            assert_eq!(input, WorkRatingInput::Stars { stars: 4 });
        }
        other => panic!("expected RateWork intent, got {other:?}"),
    }

    let write_target = frozen.to_frozen_write_target();
    assert_eq!(write_target.target_id, "work-a");
    assert_eq!(write_target.expected_version, Some(v(7, 3)));
    assert_eq!(write_target.action_key, "work.rate");

    let undo_preview = frozen.undo_preview();
    assert_eq!(undo_preview.message, "Rated \"Sunset 01\" 4★");

    // Clicking the already-active star with `toggle_clear_on_same_star = true` toggles to Clear.
    let toggle_clear = freeze_rating_target(&RatingTargetFreezeRequest {
        work_id: "work-a".into(),
        binding_id: None,
        expected_version: Some(v(7, 4)),
        previous_rating100: Some(80),
        work_title: Some("550e8400-e29b-41d4-a716-446655440000".into()), // raw UUID sanitized!
        input: WorkRatingInput::Stars { stars: 4 },
        toggle_clear_on_same_star: true,
        active_filter_may_exclude: true,
        can_write_rating: true,
        read_only_ceiling: false,
        rating_locked: false,
    })
    .expect("toggle clear");
    assert_eq!(toggle_clear.action_key, "work.clearRating");
    assert_eq!(toggle_clear.effective_input, WorkRatingInput::Clear);
    assert_eq!(toggle_clear.target_rating100, None);
    assert_eq!(toggle_clear.work_title, FALLBACK_ENTITY_LABEL);
    assert!(!contains_raw_uuid(&toggle_clear.undo_preview().message));

    // ViewRow helper freezes inline list/gallery rating targets cleanly.
    let row = ViewRow {
        row_id: "row-1".into(),
        item_id: Some("item-1".into()),
        work_id: Some("work-row".into()),
        binding: Some(RowBinding {
            artifact_id: None,
            binding_id: Some("bind-row".into()),
            file_id: None,
            expected_hash: None,
            expected_size: None,
            entry_identity: None,
            directory_key: None,
            alias_occurrence: None,
            is_directory: false,
        }),
        group_path: Vec::new(),
        sort_keys: Vec::new(),
        title: "Gallery Item".into(),
        subtitle: None,
        fields: Vec::new(),
        badges: Vec::new(),
        media_ref: None,
        available_actions: Vec::new(),
        highlighted_member_ids: Vec::new(),
        current_rating100: None,
        work_version: Some(v(2, 5)),
    };
    let row_frozen = freeze_rating_target_from_view_row(
        &row,
        WorkRatingInput::Stars { stars: 5 },
        true,
        false,
        false,
        false,
    )
    .expect("freeze from row");
    assert_eq!(row_frozen.work_id, "work-row");
    assert_eq!(row_frozen.work_title, "Gallery Item");
    assert_eq!(row_frozen.expected_version, v(2, 5));

    // Reject read-only ceiling, missing version, locked rating, and invalid star count.
    let ro_err = freeze_rating_target(&RatingTargetFreezeRequest {
        work_id: "work-a".into(),
        binding_id: None,
        expected_version: Some(v(1, 1)),
        previous_rating100: None,
        work_title: Some("Sunset 01".into()),
        input: WorkRatingInput::Stars { stars: 3 },
        toggle_clear_on_same_star: false,
        active_filter_may_exclude: false,
        can_write_rating: true,
        read_only_ceiling: true,
        rating_locked: false,
    })
    .unwrap_err();
    assert_eq!(ro_err.code, UiErrorCode::PermissionDenied);

    let missing_ver_err = freeze_rating_target(&RatingTargetFreezeRequest {
        work_id: "work-a".into(),
        binding_id: None,
        expected_version: None,
        previous_rating100: None,
        work_title: Some("Sunset 01".into()),
        input: WorkRatingInput::Stars { stars: 3 },
        toggle_clear_on_same_star: false,
        active_filter_may_exclude: false,
        can_write_rating: true,
        read_only_ceiling: false,
        rating_locked: false,
    })
    .unwrap_err();
    assert_eq!(missing_ver_err.code, UiErrorCode::FailedPrecondition);

    let locked_err = freeze_rating_target(&RatingTargetFreezeRequest {
        work_id: "work-a".into(),
        binding_id: None,
        expected_version: Some(v(1, 1)),
        previous_rating100: None,
        work_title: Some("Sunset 01".into()),
        input: WorkRatingInput::Stars { stars: 3 },
        toggle_clear_on_same_star: false,
        active_filter_may_exclude: false,
        can_write_rating: true,
        read_only_ceiling: false,
        rating_locked: true,
    })
    .unwrap_err();
    assert_eq!(locked_err.code, UiErrorCode::FailedPrecondition);

    let invalid_stars = freeze_rating_target(&RatingTargetFreezeRequest {
        work_id: "work-a".into(),
        binding_id: None,
        expected_version: Some(v(1, 1)),
        previous_rating100: None,
        work_title: Some("Sunset 01".into()),
        input: WorkRatingInput::Stars { stars: 6 },
        toggle_clear_on_same_star: false,
        active_filter_may_exclude: false,
        can_write_rating: true,
        read_only_ceiling: false,
        rating_locked: false,
    })
    .unwrap_err();
    assert_eq!(invalid_stars.code, UiErrorCode::InvalidArgument);
}

// ============================================================================
// 8. `⌘K` Command Palette Catalog, Fuzzy Filter & Capability Gating
// ============================================================================

#[test]
fn command_palette_covers_all_surfaces_ranks_fuzzy_queries_and_enforces_capabilities() {
    let raw_uuid = "01944c5e-1234-7000-8000-abcdef123456";
    let base_ctx = CommandPaletteContext {
        capabilities: Capabilities::all(),
        read_only_ceiling: false,
        views: vec![
            CommandPaletteViewItem {
                view_id: "recent_imports".into(),
                title: "Recent Imports".into(),
                subtitle: Some("Grouped by day".into()),
            },
            CommandPaletteViewItem {
                view_id: "rated".into(),
                title: "Rated".into(),
                subtitle: None,
            },
        ],
        tabs: vec![CommandPaletteTabItem {
            tab_id: "tab-1".into(),
            title: "Recent Imports".into(),
            is_active: true,
            is_pinned: true,
        }],
        active_quick_filter_ids: vec!["videos_only".into()],
        active_view_source: Some(ViewSourceKind::Works),
        inspector_open: false,
        can_split_pane: true,
        can_close_pane: true,
        can_close_active_tab: false,
        has_undo_available: true,
        undo_target_title: Some(raw_uuid.into()), // must never leak raw UUID!
        has_selected_rateable_work: true,
        selected_work_title: Some("Sunset 01".into()),
        rating_disabled_reason: None,
        active_media_kind: Some(MediaItemKind::Video),
        media_is_playing: false,
        media_is_muted: false,
        can_edit_active_view: true,
    };

    let full = build_command_palette(&base_ctx, "");
    // All 8 categories are represented in the full catalog.
    for category in [
        CommandPaletteCategory::Views,
        CommandPaletteCategory::Tabs,
        CommandPaletteCategory::QuickFilters,
        CommandPaletteCategory::Layout,
        CommandPaletteCategory::Rating,
        CommandPaletteCategory::Media,
        CommandPaletteCategory::Editing,
        CommandPaletteCategory::Management,
    ] {
        assert!(
            full.iter().any(|e| e.category == category),
            "missing category {category:?}"
        );
    }

    // Zero raw UUIDs leak into any palette entry.
    for entry in &full {
        assert!(
            !contains_raw_uuid(&entry.title),
            "UUID leaked in {}",
            entry.title
        );
        if let Some(sub) = &entry.subtitle {
            assert!(!contains_raw_uuid(sub), "UUID leaked in subtitle {sub}");
        }
    }

    // All 1..=5 rating shortcuts and Clear (0) are present and enabled.
    for stars in 1..=5_u8 {
        let entry = full
            .iter()
            .find(|e| e.action_kind == CommandPaletteActionKind::RateSelectedWork { stars })
            .expect("rating shortcut present");
        assert!(entry.enabled);
        assert_eq!(
            entry.shortcut_hint.as_deref(),
            Some(stars.to_string().as_str())
        );
    }
    let clear_entry = full
        .iter()
        .find(|e| e.action_kind == CommandPaletteActionKind::ClearSelectedWorkRating)
        .expect("clear rating shortcut");
    assert!(clear_entry.enabled);
    assert_eq!(clear_entry.shortcut_hint.as_deref(), Some("0"));

    // Fuzzy & multi-token query ranking
    let insp_matches = build_command_palette(&base_ctx, "shw insp");
    assert!(!insp_matches.is_empty());
    assert_eq!(
        insp_matches[0].action_kind,
        CommandPaletteActionKind::ToggleInspector
    );

    let rate4_matches = build_command_palette(&base_ctx, "rate 4");
    assert!(!rate4_matches.is_empty());
    assert_eq!(
        rate4_matches[0].action_kind,
        CommandPaletteActionKind::RateSelectedWork { stars: 4 }
    );

    let filter_vid = build_command_palette(&base_ctx, "filter vid");
    assert!(filter_vid.iter().any(|e| e.action_kind
        == CommandPaletteActionKind::ToggleQuickFilter {
            chip_id: "videos_only".into()
        }));

    assert!(build_command_palette(&base_ctx, "zzzz-no-match-999").is_empty());

    // Read-only ceiling + no management capabilities + still image media stage gating!
    let restricted_ctx = CommandPaletteContext {
        capabilities: Capabilities {
            local_library: true,
            local_management: false,
            remote_media: false,
            remote_management: false,
            search_ready: true,
        },
        read_only_ceiling: true,
        active_media_kind: Some(MediaItemKind::Image),
        ..base_ctx
    };
    let restricted = build_command_palette(&restricted_ctx, "");

    let find_action = |kind: CommandPaletteActionKind| -> &CommandPaletteEntry {
        restricted
            .iter()
            .find(|e| e.action_kind == kind)
            .unwrap_or_else(|| panic!("missing entry for {kind:?}"))
    };

    // Writes disabled under read-only ceiling with explicit reasons
    for write_action in [
        CommandPaletteActionKind::UndoLastRating,
        CommandPaletteActionKind::RateSelectedWork { stars: 5 },
        CommandPaletteActionKind::ClearSelectedWorkRating,
        CommandPaletteActionKind::OpenViewEditor,
        CommandPaletteActionKind::CreateNewView,
        CommandPaletteActionKind::SaveFilteredViewAs,
    ] {
        let entry = find_action(write_action);
        assert!(!entry.enabled);
        assert_eq!(
            entry.disabled_reason.as_deref(),
            Some("Read-only mode active")
        );
    }

    // Management destinations disabled without management capabilities; Connection stays enabled
    for surface in [
        ManagementSurfaceKind::Subscriptions,
        ManagementSurfaceKind::Routes,
        ManagementSurfaceKind::Jobs,
    ] {
        let entry = find_action(CommandPaletteActionKind::OpenManagementSurface { surface });
        assert!(!entry.enabled);
        assert_eq!(
            entry.disabled_reason.as_deref(),
            Some("Management access required")
        );
    }
    assert!(
        find_action(CommandPaletteActionKind::OpenManagementSurface {
            surface: ManagementSurfaceKind::ConnectionStatus
        })
        .enabled
    );

    // Still image stage disables video/audio playback & mute while keeping navigation enabled
    assert!(!find_action(CommandPaletteActionKind::MediaPlayPause).enabled);
    assert!(!find_action(CommandPaletteActionKind::MediaToggleMute).enabled);
    assert!(find_action(CommandPaletteActionKind::MediaNextItem).enabled);
    assert!(find_action(CommandPaletteActionKind::MediaToggleFullscreen).enabled);

    // Read-only navigation stays enabled
    assert!(find_action(CommandPaletteActionKind::ToggleInspector).enabled);
    assert!(
        find_action(CommandPaletteActionKind::OpenView {
            view_id: "recent_imports".into()
        })
        .enabled
    );

    // Serde round-trip check
    let json = serde_json::to_string(&restricted).expect("serialize palette entries");
    let decoded: Vec<CommandPaletteEntry> = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(decoded, restricted);
}
