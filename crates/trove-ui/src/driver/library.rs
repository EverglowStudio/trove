//! Portable async live drivers binding `ViewSession`, `InspectorSession`, `ActionCenter`,
//! and `ViewEditorSession` to a real `trove_core::library::Library` over `rust_state::Engine`.

use crate::{
    action_center::{
        ActionCenter, ActionCenterSnapshot, ActionIntent, ActionReply, ActionWork, CommandReceipt,
        CommandPersistenceStore, InMemoryCommandStore, ReconcileOutcome,
    },
    error::{MediaItemKind, UiError, UiErrorCode},
    inspector::{
        DisambiguationState, InspectorDetail, InspectorIntent, InspectorMemberSummary,
        InspectorRelation, InspectorReply, InspectorSession, InspectorSnapshot, InspectorWork,
        WorkBindingCandidate,
    },
    media_stage::{
        MediaOpenTarget, MediaSequence, SimilarClusterMediaGroup, SimilarMediaEntry, WorkMediaGroup,
    },
    view_editor::{
        EditorPermissions, ViewEditorIntent, ViewEditorReply, ViewEditorSession, ViewEditorSnapshot,
        ViewEditorWork, ViewPreviewResult,
    },
    view_session::{
        AvailableAction, Badge, BadgeTone, DirectoryMountContext, FieldDisplayValue, MediaRef,
        PageRequestDirection, ResidentPage, RowBinding, RowFieldValue, SearchReadinessPhase,
        SectionSnapshot, ViewIntent, ViewReply, ViewRow, ViewSession, ViewSnapshot, ViewWork,
    },
};
use futures::StreamExt;
use rust_runtime::{CancellationToken, TaskHandle};
use rust_state::{ActorError, BoxStream, Engine, Published};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemPredicate, ItemQueryScope, ItemReadVersion,
    ItemRelationDirection, ItemVersion, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, FILE_TYPE,
        IN_COLLECTION_RELATION, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            LOCKED_FIELDS_PROPERTY, MEDIA_KIND, MEDIA_ROLE, RATING100, SOURCE_PROVIDER,
            SUMMARY_PROPERTY, USER_NOTE_PROPERTY,
        },
        projection::{RatingPatch, WorkMetadataPatch},
        search::{
            ResolvedSearchHit, SearchField, SearchHit, SearchKind, SearchMatch, SearchPage,
            SearchRequest,
        },
    },
    views::{
        ActionScope, AggregatedWork, FieldFormat, FieldRegistry, MountDiffPreview,
        SimilarMemberRow, ViewEntry, ViewLookupRequest, ViewPage, ViewPageRequest, ViewQueryPage,
        ViewQueryRequest, ViewRecord, ViewRowPayload, ViewSectionHeader, ViewSource, ViewSpec,
        ViewTarget,
    },
};
use weft_core::{ConnectError, ErrorCode};

const MAX_CONSISTENT_VIEW_READ_ATTEMPTS: usize = 5;

/// Re-exported snapshot alias for ergonomic consumption.
pub type ActionSnapshot = ActionCenterSnapshot;

/// Collect deduplicated, registry-validated display field keys requested by `spec.presentation`
/// (both `fields` and `inspector`) plus any extra UI column keys (P1-03).
pub fn collect_requested_display_fields(spec: &ViewSpec, extra_fields: &[String]) -> Vec<String> {
    let registry = FieldRegistry::builtin();
    let source_kind = spec.source.kind();
    let mut keys = BTreeSet::new();
    for field in &spec.presentation.fields {
        if registry.get(source_kind, &field.key).is_some() {
            keys.insert(field.key.clone());
        }
    }
    for key in &spec.presentation.inspector {
        if registry.get(source_kind, key).is_some() {
            keys.insert(key.clone());
        }
    }
    for key in extra_fields {
        if registry.get(source_kind, key).is_some() {
            keys.insert(key.clone());
        }
    }
    keys.into_iter().collect()
}

/// Project a `trove_core::library::views::ViewQueryPage` into a `ResidentPage` of `ViewRow`s.
pub fn project_query_page_to_resident(spec: &ViewSpec, page: &ViewQueryPage) -> ResidentPage {
    project_query_page_to_resident_with_fields(spec, page, &[])
}

/// Project a `ViewQueryPage` into a `ResidentPage`, ensuring extra requested presentation/inspector
/// display fields (such as `work.authors`, `work.tags`, `work.collection`) are populated on rows.
pub fn project_query_page_to_resident_with_fields(
    spec: &ViewSpec,
    page: &ViewQueryPage,
    extra_display_fields: &[String],
) -> ResidentPage {
    let sections = page.sections.iter().map(project_section_header).collect();
    let rows = page
        .rows
        .iter()
        .map(|row| match &row.payload {
            ViewRowPayload::Work(work) => project_work_row(
                spec,
                row.row_id.clone(),
                &row.group_path,
                &row.sort_keys,
                work,
                extra_display_fields,
            ),
            ViewRowPayload::SimilarMember(member) => {
                project_similar_row(spec, row.row_id.clone(), &row.group_path, &row.sort_keys, member)
            }
        })
        .collect();
    ResidentPage {
        sections,
        rows,
        next_cursor: page.next_cursor.clone(),
        prev_cursor: page.prev_cursor.clone(),
        has_more: page.has_more,
        has_previous: page.has_previous,
    }
}

fn project_section_header(sec: &ViewSectionHeader) -> SectionSnapshot {
    SectionSnapshot {
        section_id: format!("L{}:{}", sec.level, sec.path.join("/")),
        level: sec.level,
        group_field: sec.group_field.clone(),
        group_key: sec.group_key.clone(),
        label: sec.label.clone(),
        path: sec.path.clone(),
        continued_from_previous: sec.continued_from_previous,
        total_items: sec.total_items,
    }
}

fn default_field_format(key: &str) -> FieldFormat {
    match key {
        "work.rating100" => FieldFormat::Rating,
        "work.mediaCount" => FieldFormat::Number,
        "work.durationMs" => FieldFormat::Duration,
        "work.latestImport" | "work.publishedAt" | "work.contentCreated" => FieldFormat::Date,
        "work.authors" | "work.tags" | "work.source" | "work.sourceProvider" | "work.visibility" => {
            FieldFormat::Badge
        }
        "work.hasVideo" | "work.hasImage" | "work.isPaid" => FieldFormat::Toggle,
        _ => FieldFormat::Text,
    }
}

fn project_work_row(
    spec: &ViewSpec,
    row_id: String,
    group_path: &[String],
    sort_keys: &[trove_core::library::views::CursorSortKey],
    work: &AggregatedWork,
    extra_display_fields: &[String],
) -> ViewRow {
    let mut fields: Vec<RowFieldValue> = spec
        .presentation
        .fields
        .iter()
        .map(|f| RowFieldValue {
            key: f.key.clone(),
            format: f.format,
            value: work_field_value(work, &f.key),
        })
        .collect();
    let mut seen: BTreeSet<String> = fields.iter().map(|f| f.key.clone()).collect();
    for key in spec
        .presentation
        .inspector
        .iter()
        .chain(extra_display_fields.iter())
    {
        if matches!(
            key.as_str(),
            "work.authors" | "work.tags" | "work.collection"
        ) && seen.insert(key.clone())
        {
            fields.push(RowFieldValue {
                key: key.clone(),
                format: default_field_format(key),
                value: work_field_value(work, key),
            });
        }
    }

    let mut badges = Vec::new();
    if work.has_video {
        badges.push(Badge {
            key: "media.video".into(),
            label: "Video".into(),
            tone: BadgeTone::Accent,
        });
    }
    if work.media_count > 1 {
        badges.push(Badge {
            key: "work.count".into(),
            label: format!("{} items", work.media_count),
            tone: BadgeTone::Neutral,
        });
    }

    let first_member = work.members.first();
    let media_ref = work.cover.as_ref().map(|rep| MediaRef {
        file_id: rep.file_id.clone(),
        expected_hash: rep.file.hash.clone(),
        expected_size: rep.file.size,
        media_type: rep.file.media_type.clone(),
        media_kind: MediaItemKind::from_hint(
            first_member.and_then(|m| m.media_kind.as_deref()),
            Some(rep.file.media_type.as_str()),
        ),
        width: first_member.and_then(|m| m.width),
        height: first_member.and_then(|m| m.height),
        duration_ms: work.duration_ms,
    });

    let binding = first_member.map(|m| RowBinding {
        artifact_id: Some(m.artifact_id.clone()),
        binding_id: Some(m.primary_representation.binding_id.clone()),
        file_id: Some(m.primary_representation.file_id.clone()),
        expected_hash: Some(m.primary_representation.file.hash.clone()),
        expected_size: Some(m.primary_representation.file.size),
        entry_identity: None,
        directory_key: None,
        alias_occurrence: None,
        is_directory: false,
    });

    let available_actions = spec
        .actions
        .iter()
        .filter(|a| a.scope == ActionScope::Row)
        .map(|a| AvailableAction {
            key: a.key.clone(),
            scope: a.scope,
            enabled: true,
            disabled_reason: None,
            input: a.input.clone(),
        })
        .collect();

    ViewRow {
        row_id,
        item_id: Some(work.work_id.clone()),
        work_id: Some(work.work_id.clone()),
        binding,
        group_path: group_path.to_vec(),
        sort_keys: sort_keys.to_vec(),
        title: work.title.clone(),
        subtitle: work.source_provider.clone(),
        fields,
        badges,
        media_ref,
        available_actions,
    }
}

fn work_field_value(work: &AggregatedWork, key: &str) -> FieldDisplayValue {
    match key {
        "work.id" => FieldDisplayValue::Text {
            value: work.work_id.clone(),
        },
        "work.title" => FieldDisplayValue::Text {
            value: work.title.clone(),
        },
        "work.source" | "work.sourceProvider" => match &work.source_provider {
            Some(v) => FieldDisplayValue::Text { value: v.clone() },
            None => FieldDisplayValue::Empty,
        },
        "work.rating100" => match work.rating100 {
            Some(v) => FieldDisplayValue::Rating100 { value: v },
            None => FieldDisplayValue::Empty,
        },
        "work.latestImport" => match work.latest_import_ms {
            Some(v) => FieldDisplayValue::TimestampMs { value: v },
            None => FieldDisplayValue::Empty,
        },
        "work.importDay" => match &work.import_day {
            Some(v) => FieldDisplayValue::Text { value: v.clone() },
            None => FieldDisplayValue::Empty,
        },
        "work.publishedAt" => match work.published_at_ms {
            Some(v) => FieldDisplayValue::TimestampMs { value: v },
            None => FieldDisplayValue::Empty,
        },
        "work.contentCreated" => match work.content_created_ms {
            Some(v) => FieldDisplayValue::TimestampMs { value: v },
            None => FieldDisplayValue::Empty,
        },
        "work.hasVideo" => FieldDisplayValue::Boolean {
            value: work.has_video,
        },
        "work.hasImage" => FieldDisplayValue::Boolean {
            value: work.has_image,
        },
        "work.mediaCount" => FieldDisplayValue::Integer {
            value: i64::try_from(work.media_count).unwrap_or(i64::MAX),
        },
        "work.durationMs" => match work.duration_ms {
            Some(v) => FieldDisplayValue::DurationMs { value: v },
            None => FieldDisplayValue::Empty,
        },
        "work.authors" => FieldDisplayValue::StringList {
            values: work.authors.clone(),
        },
        "work.tags" => FieldDisplayValue::StringList {
            values: work.tags.clone(),
        },
        "work.collection" => match &work.collection {
            Some(v) => FieldDisplayValue::Text { value: v.clone() },
            None => FieldDisplayValue::Empty,
        },
        "work.isPaid" => match work.is_paid {
            Some(v) => FieldDisplayValue::Boolean { value: v },
            None => FieldDisplayValue::Empty,
        },
        "work.visibility" => match &work.visibility {
            Some(v) => FieldDisplayValue::Text { value: v.clone() },
            None => FieldDisplayValue::Empty,
        },
        "work.summary" => match &work.summary {
            Some(v) => FieldDisplayValue::Text { value: v.clone() },
            None => FieldDisplayValue::Empty,
        },
        "work.userNote" => match &work.user_note {
            Some(v) => FieldDisplayValue::Text { value: v.clone() },
            None => FieldDisplayValue::Empty,
        },
        _ => FieldDisplayValue::Empty,
    }
}

fn project_similar_row(
    spec: &ViewSpec,
    row_id: String,
    group_path: &[String],
    sort_keys: &[trove_core::library::views::CursorSortKey],
    member: &SimilarMemberRow,
) -> ViewRow {
    let single_work = (member.work_bindings.len() == 1).then(|| &member.work_bindings[0]);
    let fields: Vec<RowFieldValue> = spec
        .presentation
        .fields
        .iter()
        .map(|f| RowFieldValue {
            key: f.key.clone(),
            format: f.format,
            value: similar_field_value(member, &f.key),
        })
        .collect();

    let media_kind = MediaItemKind::from_hint(
        member.cluster.media_kind.as_deref(),
        Some(member.file.media_type.as_str()),
    );
    let media_ref = Some(MediaRef {
        file_id: member.file_id.clone(),
        expected_hash: member.file.hash.clone(),
        expected_size: member.file.size,
        media_type: member.file.media_type.clone(),
        media_kind,
        width: None,
        height: None,
        duration_ms: None,
    });

    let binding = Some(RowBinding {
        artifact_id: single_work.map(|b| b.artifact_id.clone()),
        binding_id: single_work.map(|b| b.binding_id.clone()),
        file_id: Some(member.file_id.clone()),
        expected_hash: Some(member.file.hash.clone()),
        expected_size: Some(member.file.size),
        entry_identity: None,
        directory_key: None,
        alias_occurrence: None,
        is_directory: false,
    });

    let available_actions = spec
        .actions
        .iter()
        .filter(|a| a.scope == ActionScope::Row)
        .map(|a| {
            let needs_disambiguation =
                matches!(a.key.as_str(), "work.rate" | "work.clearRating")
                    && member.work_bindings.len() != 1;
            AvailableAction {
                key: a.key.clone(),
                scope: a.scope,
                enabled: !needs_disambiguation,
                disabled_reason: needs_disambiguation
                    .then(|| "select_work_to_disambiguate".to_owned()),
                input: a.input.clone(),
            }
        })
        .collect();

    ViewRow {
        row_id,
        item_id: Some(member.file_id.clone()),
        work_id: single_work.map(|b| b.work_id.clone()),
        binding,
        group_path: group_path.to_vec(),
        sort_keys: sort_keys.to_vec(),
        title: member.file_title.clone(),
        subtitle: Some(format!(
            "{} · #{} ({})",
            member.cluster.cluster_key, member.clarity_rank, member.clarity_grade
        )),
        fields,
        badges: vec![Badge {
            key: "similar.clarity".into(),
            label: format!("Rank {} ({})", member.clarity_rank, member.clarity_grade),
            tone: BadgeTone::Accent,
        }],
        media_ref,
        available_actions,
    }
}

fn similar_field_value(member: &SimilarMemberRow, key: &str) -> FieldDisplayValue {
    match key {
        "file.title" => FieldDisplayValue::Text {
            value: member.file_title.clone(),
        },
        "clarityRank" => FieldDisplayValue::Integer {
            value: member.clarity_rank,
        },
        "clarityScore" => FieldDisplayValue::Integer {
            value: member.clarity_score,
        },
        "clarityGrade" => FieldDisplayValue::Text {
            value: member.clarity_grade.clone(),
        },
        "effectiveResolution" => FieldDisplayValue::Integer {
            value: member.effective_resolution,
        },
        "bitrateBps" => FieldDisplayValue::Integer {
            value: member.bitrate_bps,
        },
        "fileSize" => FieldDisplayValue::Integer {
            value: i64::try_from(member.file_size).unwrap_or(i64::MAX),
        },
        "reclaimableBytes" => FieldDisplayValue::Integer {
            value: i64::try_from(member.cluster.reclaimable_bytes).unwrap_or(i64::MAX),
        },
        "clusterKey" => FieldDisplayValue::Text {
            value: member.cluster.cluster_key.clone(),
        },
        "similarity" => FieldDisplayValue::Text {
            value: member.cluster.tier.clone(),
        },
        "savingsBand" => FieldDisplayValue::Text {
            value: member.cluster.savings_band.clone(),
        },
        "work.title" => member
            .work_bindings
            .first()
            .map_or(FieldDisplayValue::Empty, |b| FieldDisplayValue::Text {
                value: b.work_title.clone(),
            }),
        "work.rating100" => member
            .work_bindings
            .first()
            .and_then(|b| b.rating100)
            .map_or(FieldDisplayValue::Empty, |v| {
                FieldDisplayValue::Rating100 { value: v }
            }),
        _ => FieldDisplayValue::Empty,
    }
}

/// Build a typed `MediaSequence` directly from a `ViewQueryPage` for `MediaStageSession`.
pub fn build_media_sequence_from_page(
    session_id: &str,
    query_generation: u64,
    page: &ViewQueryPage,
) -> MediaSequence {
    let mut work_groups = Vec::new();
    let mut cluster_map: BTreeMap<String, SimilarClusterMediaGroup> = BTreeMap::new();
    let mut cluster_order: Vec<String> = Vec::new();

    for row in &page.rows {
        match &row.payload {
            ViewRowPayload::Work(work) => {
                let members = work
                    .members
                    .iter()
                    .map(|m| MediaOpenTarget {
                        session_id: session_id.to_owned(),
                        query_generation,
                        row_id: row.row_id.clone(),
                        title: if m.artifact_title.is_empty() {
                            work.title.clone()
                        } else {
                            m.artifact_title.clone()
                        },
                        work_id: Some(work.work_id.clone()),
                        artifact_id: Some(m.artifact_id.clone()),
                        binding_id: Some(m.primary_representation.binding_id.clone()),
                        file_id: m.primary_representation.file_id.clone(),
                        expected_hash: m.primary_representation.file.hash.clone(),
                        expected_size: m.primary_representation.file.size,
                        alias_occurrence: None,
                        media_kind: MediaItemKind::from_hint(
                            m.media_kind.as_deref(),
                            Some(m.primary_representation.file.media_type.as_str()),
                        ),
                    })
                    .collect();
                work_groups.push(WorkMediaGroup {
                    work_id: work.work_id.clone(),
                    title: work.title.clone(),
                    rating100: work.rating100,
                    members,
                });
            }
            ViewRowPayload::SimilarMember(member) => {
                let cid = member.cluster.cluster_id.clone();
                if !cluster_map.contains_key(&cid) {
                    cluster_order.push(cid.clone());
                    cluster_map.insert(
                        cid.clone(),
                        SimilarClusterMediaGroup {
                            cluster_id: cid.clone(),
                            cluster_key: member.cluster.cluster_key.clone(),
                            members: Vec::new(),
                        },
                    );
                }
                let single_work = (member.work_bindings.len() == 1).then(|| &member.work_bindings[0]);
                let entry = SimilarMediaEntry {
                    target: MediaOpenTarget {
                        session_id: session_id.to_owned(),
                        query_generation,
                        row_id: row.row_id.clone(),
                        title: member.file_title.clone(),
                        work_id: single_work.map(|b| b.work_id.clone()),
                        artifact_id: single_work.map(|b| b.artifact_id.clone()),
                        binding_id: single_work.map(|b| b.binding_id.clone()),
                        file_id: member.file_id.clone(),
                        expected_hash: member.file.hash.clone(),
                        expected_size: member.file.size,
                        alias_occurrence: None,
                        media_kind: MediaItemKind::from_hint(
                            member.cluster.media_kind.as_deref(),
                            Some(member.file.media_type.as_str()),
                        ),
                    },
                    clarity_rank: member.clarity_rank,
                    original_rank: member.original_rank,
                    work_bindings: member.work_bindings.clone(),
                };
                if let Some(group) = cluster_map.get_mut(&cid) {
                    group.members.push(entry);
                }
            }
        }
    }

    if !work_groups.is_empty() {
        MediaSequence::Works {
            groups: work_groups,
        }
    } else if !cluster_order.is_empty() {
        let clusters = cluster_order
            .into_iter()
            .filter_map(|id| cluster_map.remove(&id))
            .collect();
        MediaSequence::SimilarClusters { clusters }
    } else {
        MediaSequence::Empty
    }
}

/// Project a `SearchPage` into a `ResidentPage`.
pub fn project_search_page_to_resident(page: &SearchPage, has_previous: bool) -> ResidentPage {
    let rows = page
        .hits
        .iter()
        .map(project_search_hit_row)
        .collect();
    ResidentPage {
        sections: Vec::new(),
        rows,
        next_cursor: page.next.clone(),
        prev_cursor: None,
        has_more: page.next.is_some(),
        has_previous,
    }
}

fn project_search_hit_row(hit: &SearchHit) -> ViewRow {
    let kind_label = format!("{:?}", hit.kind);
    let work_id = (hit.kind == SearchKind::Work).then(|| hit.item_id.clone());
    let file_id = (hit.kind == SearchKind::File).then(|| hit.item_id.clone());
    ViewRow {
        row_id: format!("search:{kind_label}:{}", hit.item_id),
        item_id: Some(hit.item_id.clone()),
        work_id,
        binding: Some(RowBinding {
            artifact_id: None,
            binding_id: None,
            file_id,
            expected_hash: None,
            expected_size: None,
            entry_identity: None,
            directory_key: None,
            alias_occurrence: None,
            is_directory: hit.kind == SearchKind::Directory,
        }),
        group_path: Vec::new(),
        sort_keys: Vec::new(),
        title: hit.title.clone(),
        subtitle: (!hit.snippet.is_empty()).then(|| hit.snippet.clone()),
        fields: vec![
            RowFieldValue {
                key: "search.title".into(),
                format: FieldFormat::Text,
                value: FieldDisplayValue::Text {
                    value: hit.title.clone(),
                },
            },
            RowFieldValue {
                key: "search.kind".into(),
                format: FieldFormat::Badge,
                value: FieldDisplayValue::Text {
                    value: kind_label.clone(),
                },
            },
            RowFieldValue {
                key: "search.field".into(),
                format: FieldFormat::Badge,
                value: FieldDisplayValue::Text {
                    value: format!("{:?}", hit.field),
                },
            },
            RowFieldValue {
                key: "search.match".into(),
                format: FieldFormat::Badge,
                value: FieldDisplayValue::Text {
                    value: format!("{:?}", hit.matched_as),
                },
            },
            RowFieldValue {
                key: "search.snippet".into(),
                format: FieldFormat::Text,
                value: FieldDisplayValue::Text {
                    value: hit.snippet.clone(),
                },
            },
        ],
        badges: vec![Badge {
            key: "search.match".into(),
            label: format!("{:?}", hit.matched_as),
            tone: BadgeTone::Neutral,
        }],
        media_ref: None,
        available_actions: vec![
            AvailableAction {
                key: "item.open".into(),
                scope: ActionScope::Row,
                enabled: matches!(
                    hit.kind,
                    SearchKind::Work | SearchKind::File | SearchKind::Directory
                ),
                disabled_reason: None,
                input: None,
            },
            AvailableAction {
                key: "work.rate".into(),
                scope: ActionScope::Row,
                enabled: hit.kind == SearchKind::Work,
                disabled_reason: (hit.kind != SearchKind::Work)
                    .then(|| "resolve_work_binding_first".to_owned()),
                input: Some("stars".into()),
            },
        ],
    }
}

/// Project a directory `ViewPage` into `ViewRow`s preserving distinct `EntryIdentity` for aliases.
pub fn project_directory_page_to_rows(page: &ViewPage) -> Vec<ViewRow> {
    page.entries.iter().map(project_directory_entry).collect()
}

fn project_directory_entry(entry: &ViewEntry) -> ViewRow {
    let identity_token =
        serde_json::to_string(&entry.identity).unwrap_or_else(|_| entry.name.clone());
    let row_id = format!(
        "dir:{}",
        blake3::hash(identity_token.as_bytes()).to_hex()
    );
    match &entry.target {
        ViewTarget::Directory { key } => ViewRow {
            row_id,
            item_id: None,
            work_id: None,
            binding: Some(RowBinding {
                artifact_id: None,
                binding_id: None,
                file_id: None,
                expected_hash: None,
                expected_size: None,
                entry_identity: Some(entry.identity.clone()),
                directory_key: Some(key.clone()),
                alias_occurrence: None,
                is_directory: true,
            }),
            group_path: Vec::new(),
            sort_keys: Vec::new(),
            title: entry.name.clone(),
            subtitle: None,
            fields: vec![
                RowFieldValue {
                    key: "dir.name".into(),
                    format: FieldFormat::Text,
                    value: FieldDisplayValue::Text {
                        value: entry.name.clone(),
                    },
                },
                RowFieldValue {
                    key: "dir.kind".into(),
                    format: FieldFormat::Badge,
                    value: FieldDisplayValue::Text {
                        value: "directory".into(),
                    },
                },
            ],
            badges: Vec::new(),
            media_ref: None,
            available_actions: vec![AvailableAction {
                key: "item.open".into(),
                scope: ActionScope::Row,
                enabled: true,
                disabled_reason: None,
                input: None,
            }],
        },
        ViewTarget::File { item } => {
            let (work_id, artifact_id, binding_id, alias_occurrence) = match &entry.identity {
                trove_core::library::views::EntryIdentity::Representation {
                    work,
                    artifact,
                    binding,
                    alias,
                    ..
                } => (
                    Some(work.clone()),
                    Some(artifact.clone()),
                    Some(binding.clone()),
                    alias.clone(),
                ),
                trove_core::library::views::EntryIdentity::LocationOccurrence {
                    work,
                    artifact,
                    binding,
                    ..
                } => (
                    Some(work.clone()),
                    Some(artifact.clone()),
                    Some(binding.clone()),
                    None,
                ),
                trove_core::library::views::EntryIdentity::SourceOccurrence { binding, .. }
                | trove_core::library::views::EntryIdentity::Occurrence { binding, .. } => {
                    (None, None, Some(binding.clone()), None)
                }
                _ => (None, None, None, None),
            };
            let media_ref = item.file.as_ref().map(|f| MediaRef {
                file_id: item.id.clone(),
                expected_hash: f.hash.clone(),
                expected_size: f.size,
                media_type: f.media_type.clone(),
                media_kind: MediaItemKind::from_hint(None, Some(f.media_type.as_str())),
                width: None,
                height: None,
                duration_ms: None,
            });
            ViewRow {
                row_id,
                item_id: Some(item.id.clone()),
                work_id: work_id.clone(),
                binding: Some(RowBinding {
                    artifact_id,
                    binding_id,
                    file_id: Some(item.id.clone()),
                    expected_hash: item.file.as_ref().map(|f| f.hash.clone()),
                    expected_size: item.file.as_ref().map(|f| f.size),
                    entry_identity: Some(entry.identity.clone()),
                    directory_key: None,
                    alias_occurrence,
                    is_directory: false,
                }),
                group_path: Vec::new(),
                sort_keys: Vec::new(),
                title: entry.name.clone(),
                subtitle: item.file.as_ref().map(|f| f.media_type.clone()),
                fields: vec![
                    RowFieldValue {
                        key: "dir.name".into(),
                        format: FieldFormat::Text,
                        value: FieldDisplayValue::Text {
                            value: entry.name.clone(),
                        },
                    },
                    RowFieldValue {
                        key: "dir.kind".into(),
                        format: FieldFormat::Badge,
                        value: FieldDisplayValue::Text {
                            value: "file".into(),
                        },
                    },
                    RowFieldValue {
                        key: "dir.fileSize".into(),
                        format: FieldFormat::Number,
                        value: item.file.as_ref().map_or(FieldDisplayValue::Empty, |f| {
                            FieldDisplayValue::Integer {
                                value: i64::try_from(f.size).unwrap_or(i64::MAX),
                            }
                        }),
                    },
                ],
                badges: Vec::new(),
                media_ref,
                available_actions: vec![
                    AvailableAction {
                        key: "item.open".into(),
                        scope: ActionScope::Row,
                        enabled: true,
                        disabled_reason: None,
                        input: None,
                    },
                    AvailableAction {
                        key: "work.rate".into(),
                        scope: ActionScope::Row,
                        enabled: work_id.is_some(),
                        disabled_reason: work_id
                            .is_none()
                            .then(|| "orphan_file_no_work".to_owned()),
                        input: Some("stars".into()),
                    },
                ],
            }
        }
    }
}

async fn open_directory_mount_context(
    library: &Library,
    view_id: &str,
    spec: &ViewSpec,
) -> Result<DirectoryMountContext, ConnectError> {
    match library
        .view_store()
        .open_mount_effective_root(view_id.to_owned(), None)
        .await
    {
        Ok((plan, effective_root)) => Ok(DirectoryMountContext {
            view_item_id: view_id.to_owned(),
            effective_root,
            view_ref: plan.definition.identity,
            generation: plan.generation,
        }),
        Err(err) if err.code == ErrorCode::NotFound => {
            let ViewSource::Directory {
                view_id: Some(ref_id),
                subroot,
            } = &spec.source
            else {
                return Err(err);
            };
            let (plan, base_root) = library
                .view_store()
                .open_mount_effective_root(ref_id.clone(), None)
                .await?;
            let effective_root = if subroot.is_empty() {
                base_root
            } else if base_root == plan.root {
                library.view_store().resolve_subroot(&plan, subroot).await?
            } else {
                let mut dir = base_root;
                for component in subroot {
                    let lookup = library
                        .view_store()
                        .lookup_mount(
                            ref_id.clone(),
                            ViewLookupRequest {
                                view: plan.definition.identity.clone(),
                                directory: dir.clone(),
                                generation: plan.generation.clone(),
                                name: component.clone(),
                            },
                        )
                        .await?;
                    match lookup.entry.map(|entry| entry.target) {
                        Some(ViewTarget::Directory { key }) => dir = key,
                        Some(ViewTarget::File { .. }) => {
                            return Err(ConnectError::failed_precondition(format!(
                                "subroot component `{component}` resolved to a file, not a directory"
                            )));
                        }
                        None => {
                            return Err(ConnectError::not_found(format!(
                                "subroot directory `{component}` not found"
                            )));
                        }
                    }
                }
                dir
            };
            plan.check_generation(&library.state().await?)?;
            Ok(DirectoryMountContext {
                view_item_id: ref_id.clone(),
                effective_root,
                view_ref: plan.definition.identity,
                generation: plan.generation,
            })
        }
        Err(err) => Err(err),
    }
}

fn map_media_connect_error(err: ConnectError) -> UiError {
    if err.code == ErrorCode::Aborted {
        UiError::version_changed(err.to_string())
    } else {
        UiError::from(err)
    }
}

#[allow(clippy::too_many_arguments)]
async fn resolve_open_media(
    library: &Library,
    session_id: String,
    generation: u64,
    row_id: String,
    row_title: String,
    work_id: Option<String>,
    item_id: Option<String>,
    binding: Option<RowBinding>,
    member_index: Option<usize>,
    scope: ItemQueryScope,
    read_version: Option<ItemReadVersion>,
) -> Result<MediaOpenTarget, UiError> {
    if binding.as_ref().is_some_and(|b| b.is_directory) {
        return Err(UiError::failed_precondition(
            "cannot open a directory row as media",
        ));
    }

    let current_state = library.state().await.map_err(map_media_connect_error)?;
    let current_version = ItemReadVersion::from(&current_state);
    if let Some(expected) = &read_version
        && *expected != current_version
    {
        return Err(UiError::version_changed(
            "library version changed since row was rendered; refresh before opening media",
        ));
    }

    // Work-backed row (Works view, Search Work hit, or explicit member_index lookup).
    let is_work_row = work_id.is_some()
        && (member_index.is_some() || item_id.as_deref() == work_id.as_deref());
    if is_work_row
        && let Some(wid) = work_id.clone()
    {
        let hit = SearchHit {
            item_id: wid.clone(),
            kind: SearchKind::Work,
            title: row_title.clone(),
            field: SearchField::Title,
            matched_as: SearchMatch::Exact,
            snippet: String::new(),
        };
        let resolved = library
            .catalog()
            .resolve_search_hit_checked(&hit, &scope, read_version.as_ref(), None)
            .await
            .map_err(map_media_connect_error)?;
        let ResolvedSearchHit::Work {
            work_id: live_work_id,
            title,
            members,
            ..
        } = resolved
        else {
            return Err(UiError::failed_precondition("resolved item was not a Work"));
        };
        let idx = member_index.unwrap_or(0);
        let Some(member) = members.get(idx) else {
            return Err(UiError::not_found(format!(
                "work `{live_work_id}` has no media member at index {idx}"
            )));
        };
        // If resolving the primary member pinned on the row, verify exact binding/file identity.
        if idx == 0
            && let Some(pinned) = &binding
        {
            if let Some(expected_file_id) = &pinned.file_id
                && member.file_id != *expected_file_id
            {
                return Err(UiError::version_changed(
                    "work primary file changed since row was rendered",
                ));
            }
            if let Some(expected_artifact_id) = &pinned.artifact_id
                && member.artifact_id != *expected_artifact_id
            {
                return Err(UiError::version_changed(
                    "work artifact binding changed since row was rendered",
                ));
            }
            if let Some(expected_binding_id) = &pinned.binding_id
                && member.binding_id != *expected_binding_id
            {
                return Err(UiError::version_changed(
                    "work representation binding changed since row was rendered",
                ));
            }
            if let Some(expected_hash) = &pinned.expected_hash
                && member.file.hash != *expected_hash
            {
                return Err(UiError::version_changed(
                    "file content hash changed since row was rendered",
                ));
            }
            if let Some(expected_size) = pinned.expected_size
                && member.file.size != expected_size
            {
                return Err(UiError::version_changed(
                    "file content size changed since row was rendered",
                ));
            }
        }
        return Ok(MediaOpenTarget {
            session_id,
            query_generation: generation,
            row_id,
            title: if member.artifact_title.is_empty() {
                title
            } else {
                member.artifact_title.clone()
            },
            work_id: Some(live_work_id),
            artifact_id: Some(member.artifact_id.clone()),
            binding_id: Some(member.binding_id.clone()),
            file_id: member.file_id.clone(),
            expected_hash: member.file.hash.clone(),
            expected_size: member.file.size,
            alias_occurrence: binding.and_then(|b| b.alias_occurrence),
            media_kind: MediaItemKind::from_hint(
                member.media_kind.as_deref(),
                Some(member.file.media_type.as_str()),
            ),
        });
    }

    // File-backed row (Directory file entry, Similar member row, or Search File hit).
    let target_file_id = binding
        .as_ref()
        .and_then(|b| b.file_id.clone())
        .or(item_id)
        .ok_or_else(|| UiError::not_found("row has no resolvable media file binding"))?;
    let expected_file = binding.as_ref().and_then(|b| {
        Some(ItemFile {
            hash: b.expected_hash.clone()?,
            size: b.expected_size?,
            media_type: String::new(),
        })
    });
    let hit = SearchHit {
        item_id: target_file_id,
        kind: SearchKind::File,
        title: row_title.clone(),
        field: SearchField::FileName,
        matched_as: SearchMatch::Exact,
        snippet: String::new(),
    };
    let resolved = library
        .catalog()
        .resolve_search_hit_checked(&hit, &scope, read_version.as_ref(), expected_file.as_ref())
        .await
        .map_err(map_media_connect_error)?;
    let ResolvedSearchHit::File {
        file_id,
        title,
        file,
        work_bindings,
        ..
    } = resolved
    else {
        return Err(UiError::failed_precondition("resolved item was not a File"));
    };

    // If the row was pinned to a Work/Artifact/Binding, verify that binding is still live!
    if let Some(pinned_work) = &work_id {
        let pinned_artifact = binding.as_ref().and_then(|b| b.artifact_id.as_deref());
        let pinned_binding = binding.as_ref().and_then(|b| b.binding_id.as_deref());
        let still_bound = work_bindings.iter().any(|wb| {
            wb.work_id == *pinned_work
                && pinned_artifact.is_none_or(|a| wb.artifact_id == a)
                && pinned_binding.is_none_or(|b| wb.binding_id == b)
        });
        if !still_bound {
            return Err(UiError::version_changed(
                "file Work/Artifact binding changed or was removed",
            ));
        }
    }

    let pinned_artifact = binding.as_ref().and_then(|b| b.artifact_id.as_deref());
    let pinned_binding = binding.as_ref().and_then(|b| b.binding_id.as_deref());
    let chosen_binding = if let Some(pinned_work) = &work_id {
        work_bindings.iter().find(|wb| {
            wb.work_id == *pinned_work
                && pinned_artifact.is_none_or(|a| wb.artifact_id == a)
                && pinned_binding.is_none_or(|b| wb.binding_id == b)
        })
    } else if work_bindings.len() == 1 {
        work_bindings.first()
    } else {
        None
    };

    Ok(MediaOpenTarget {
        session_id,
        query_generation: generation,
        row_id,
        title: if title.is_empty() { row_title } else { title },
        work_id: work_id.or_else(|| chosen_binding.map(|wb| wb.work_id.clone())),
        artifact_id: binding
            .as_ref()
            .and_then(|b| b.artifact_id.clone())
            .or_else(|| chosen_binding.map(|wb| wb.artifact_id.clone())),
        binding_id: binding
            .as_ref()
            .and_then(|b| b.binding_id.clone())
            .or_else(|| chosen_binding.map(|wb| wb.binding_id.clone())),
        file_id,
        expected_hash: file.hash,
        expected_size: file.size,
        alias_occurrence: binding.and_then(|b| b.alias_occurrence),
        media_kind: MediaItemKind::from_hint(
            chosen_binding.and_then(|wb| wb.media_role.as_deref()),
            Some(file.media_type.as_str()),
        ),
    })
}

/// Read a persisted `trove:view` record paired consistently with the library's `applied_version`
/// by bracketing the read (`state -> get -> state`, bounded retries) so conflict recovery NEVER
/// pairs an older View definition with a newer version (P0-07).
pub async fn read_consistent_view_record(
    library: &Library,
    item_id: &str,
) -> Result<(ViewRecord, ItemVersion), UiError> {
    for _ in 0..MAX_CONSISTENT_VIEW_READ_ATTEMPTS {
        let before = library.state().await.map_err(UiError::from)?;
        let record = library
            .view_store()
            .get(item_id.to_owned())
            .await
            .map_err(UiError::from)?;
        let after = library.state().await.map_err(UiError::from)?;
        if before.key == after.key
            && before.epoch == after.epoch
            && before.change_head == after.change_head
            && before.applied_version == after.applied_version
        {
            return Ok((record, after.applied_version));
        }
    }
    Err(UiError::conflict(
        "view changed concurrently while reloading consistent revision; retry conflict reload",
    ))
}

/// Execute one `ViewWork` command against a live `trove_core::library::Library`.
pub async fn execute_view_work(library: &Library, work: ViewWork) -> ViewReply {
    match work {
        ViewWork::QueryPage {
            view_id,
            generation,
            spec,
            scope,
            direction,
            cursor,
            expected_read_version,
            limit,
            display_fields,
            directory_mount,
            ..
        } => {
            if matches!(spec.source, ViewSource::Directory { .. }) {
                let mount = match (&direction, directory_mount) {
                    (PageRequestDirection::Initial | PageRequestDirection::Relocate { .. }, _)
                    | (_, None) => match open_directory_mount_context(library, &view_id, &spec).await
                    {
                        Ok(ctx) => ctx,
                        Err(err) => {
                            return ViewReply::Failed {
                                generation,
                                direction: Some(direction),
                                error: if err.code == ErrorCode::Aborted {
                                    UiError::version_changed(err.to_string())
                                } else {
                                    UiError::from(err)
                                },
                            };
                        }
                    },
                    (_, Some(existing)) => *existing,
                };
                let req = ViewPageRequest {
                    view: mount.view_ref.clone(),
                    directory: mount.effective_root.clone(),
                    generation: Some(mount.generation.clone()),
                    after: cursor.unwrap_or_default(),
                    limit,
                };
                return match library
                    .view_store()
                    .page_mount(mount.view_item_id.clone(), req)
                    .await
                {
                    Ok(page) => {
                        let rows = project_directory_page_to_rows(&page);
                        let total_rows = rows.len() as u64;
                        let read_version = ItemReadVersion {
                            epoch: page.generation.epoch.clone(),
                            change_head: page.generation.change_head,
                        };
                        let resident = ResidentPage {
                            sections: Vec::new(),
                            rows,
                            next_cursor: page.has_more.then_some(page.through),
                            prev_cursor: None,
                            has_more: page.has_more,
                            has_previous: false,
                        };
                        ViewReply::PageLoaded {
                            generation,
                            direction,
                            read_version,
                            page: resident,
                            total_rows,
                            anchor_row_id: None,
                            directory_mount: Some(Box::new(mount)),
                        }
                    }
                    Err(err) => ViewReply::Failed {
                        generation,
                        direction: Some(direction),
                        error: if err.code == ErrorCode::Aborted {
                            UiError::version_changed(err.to_string())
                        } else {
                            UiError::from(err)
                        },
                    },
                };
            }

            let anchor = match &direction {
                PageRequestDirection::Relocate { anchor } => Some(anchor.clone()),
                _ => None,
            };
            let req = ViewQueryRequest {
                scope,
                cursor,
                anchor,
                expected_read_version,
                limit,
            };
            let requested_fields = collect_requested_display_fields(&spec, &display_fields);
            match library
                .view_engine()
                .query_spec_with_display_fields(&spec, req, &requested_fields)
                .await
            {
                Ok(page) => {
                    let anchor_row_id = page
                        .anchor_index
                        .and_then(|idx| page.rows.get(idx))
                        .map(|r| r.row_id.clone());
                    let resident =
                        project_query_page_to_resident_with_fields(&spec, &page, &requested_fields);
                    ViewReply::PageLoaded {
                        generation,
                        direction,
                        read_version: page.read_version,
                        page: resident,
                        total_rows: page.total_rows,
                        anchor_row_id,
                        directory_mount: None,
                    }
                }
                Err(err) => ViewReply::Failed {
                    generation,
                    direction: Some(direction),
                    error: if err.code == ErrorCode::Aborted {
                        UiError::version_changed(err.to_string())
                    } else {
                        UiError::from(err)
                    },
                },
            }
        }
        ViewWork::ExecuteSearch {
            generation,
            text,
            scope,
            direction,
            cursor,
            limit,
            ..
        } => {
            let readiness = match library.catalog().search_readiness().await {
                Ok(r) if r.building => SearchReadinessPhase::Preparing,
                Ok(r) if !r.index_caught_up && r.search_version.is_none() => {
                    SearchReadinessPhase::Preparing
                }
                Ok(r) if !r.index_caught_up => SearchReadinessPhase::CatchingUp,
                Ok(_) => SearchReadinessPhase::Ready,
                Err(_) => SearchReadinessPhase::Ready,
            };
            let has_previous = cursor.is_some();
            let req = SearchRequest {
                text,
                scope,
                predicate: ItemPredicate::default(),
                after: cursor.unwrap_or_default(),
                limit,
            };
            match library.catalog().search(req).await {
                Ok(page) => {
                    let post_readiness = match library.catalog().search_readiness().await {
                        Ok(r) if r.building => SearchReadinessPhase::Preparing,
                        Ok(r) if !r.index_caught_up => SearchReadinessPhase::CatchingUp,
                        Ok(_) => SearchReadinessPhase::Ready,
                        Err(_) => readiness,
                    };
                    let resident = project_search_page_to_resident(&page, has_previous);
                    ViewReply::SearchLoaded {
                        generation,
                        direction,
                        readiness: post_readiness,
                        read_version: Some(page.version),
                        page: resident,
                        total_rows: page.total,
                    }
                }
                Err(err) => ViewReply::Failed {
                    generation,
                    direction: Some(direction),
                    error: UiError::from(err),
                },
            }
        }
        ViewWork::LoadColumnPage {
            column_index,
            column_generation,
            directory_key,
            directory_mount,
            cursor,
            limit,
            ..
        } => {
            let Some(dir_key) = directory_key else {
                return ViewReply::ColumnFailed {
                    column_index,
                    column_generation,
                    error: UiError::failed_precondition(
                        "column directory key missing; open mount root first",
                    ),
                };
            };
            let Some(mount) = directory_mount else {
                return ViewReply::ColumnFailed {
                    column_index,
                    column_generation,
                    error: UiError::failed_precondition(
                        "directory mount context missing; open mount root first",
                    ),
                };
            };
            let append = cursor.is_some();
            let req = ViewPageRequest {
                view: mount.view_ref,
                directory: dir_key,
                generation: Some(mount.generation),
                after: cursor.unwrap_or_default(),
                limit,
            };
            match library
                .view_store()
                .page_mount(mount.view_item_id, req)
                .await
            {
                Ok(page) => ViewReply::ColumnPageLoaded {
                    column_index,
                    column_generation,
                    rows: project_directory_page_to_rows(&page),
                    next_cursor: page.has_more.then_some(page.through),
                    has_more: page.has_more,
                    append,
                },
                Err(err) => ViewReply::ColumnFailed {
                    column_index,
                    column_generation,
                    error: if err.code == ErrorCode::Aborted {
                        UiError::version_changed(err.to_string())
                    } else {
                        UiError::from(err)
                    },
                },
            }
        }
        ViewWork::PrefetchWindow { generation, .. } => ViewReply::PrefetchCompleted { generation },
        ViewWork::ResolveOpenMedia {
            session_id,
            generation,
            row_id,
            row_title,
            work_id,
            item_id,
            binding,
            member_index,
            scope,
            read_version,
        } => {
            match resolve_open_media(
                library,
                session_id,
                generation,
                row_id.clone(),
                row_title,
                work_id,
                item_id,
                binding.map(|b| *b),
                member_index,
                scope,
                read_version,
            )
            .await
            {
                Ok(target) => ViewReply::MediaResolved {
                    generation,
                    target: Box::new(target),
                },
                Err(error) => ViewReply::MediaResolveFailed {
                    generation,
                    row_id,
                    error,
                },
            }
        }
        ViewWork::PreviewDefinition {
            generation, draft, ..
        } => {
            let requested_fields = collect_requested_display_fields(&draft, &[]);
            match library
                .view_engine()
                .query_spec_with_display_fields(
                    &draft,
                    ViewQueryRequest::default(),
                    &requested_fields,
                )
                .await
            {
                Ok(page) => ViewReply::PreviewCompleted {
                    generation,
                    row_count: page.rows.len(),
                },
                Err(err) => ViewReply::Failed {
                    generation,
                    direction: None,
                    error: UiError::from(err),
                },
            }
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
type SharedEngine<F> = Arc<Engine<F>>;
#[cfg(target_arch = "wasm32")]
type SharedEngine<F> = std::rc::Rc<Engine<F>>;

/// Live `Engine`-backed `ViewSession` driver bound to an `Arc<Library>` with live change watch.
pub struct LiveViewSession {
    engine: SharedEngine<ViewSession>,
    library: Arc<Library>,
    watch_cancel: CancellationToken,
    watch_task: Option<TaskHandle<()>>,
}

impl LiveViewSession {
    pub fn start(
        session_id: impl Into<String>,
        view_id: impl Into<String>,
        spec: ViewSpec,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let initial = ViewSession::new(session_id, view_id, spec);
        let driver_lib = library.clone();
        let engine = SharedEngine::new(Engine::start(initial, move |work| {
            let lib = driver_lib.clone();
            async move { execute_view_work(&lib, work).await }
        })?);
        Ok(Self {
            engine,
            library,
            watch_cancel: CancellationToken::new(),
            watch_task: None,
        })
    }

    /// Start watching `Library::watch()` to forward `ExternalChangeObserved` into the session.
    pub fn start_change_watch(&mut self) {
        if self.watch_task.is_some() {
            return;
        }
        let mut stream = self.library.watch();
        let cancel = self.watch_cancel.clone();
        let engine = self.engine.clone();
        let handle = rust_runtime::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    item = stream.next() => {
                        match item {
                            Some(Ok(space_state)) => {
                                let new_version = ItemReadVersion::from(&space_state);
                                if engine
                                    .dispatch(ViewIntent::ExternalChangeObserved { new_version })
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                            Some(Err(_)) => continue,
                            None => break,
                        }
                    }
                }
            }
        });
        self.watch_task = Some(handle);
    }

    pub async fn dispatch(&self, intent: ViewIntent) -> Result<(), ActorError> {
        self.engine.dispatch(intent).await
    }

    pub fn snapshot(&self) -> Option<Published<ViewSnapshot>> {
        self.engine.snapshot()
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Published<ViewSnapshot>, ActorError>> {
        self.engine.updates()
    }

    /// Resolve a `SearchHit` directly through `Catalog::resolve_search_hit_checked`.
    pub async fn resolve_search_hit(
        &self,
        hit: &SearchHit,
        scope: &ItemQueryScope,
        read_version: Option<&ItemReadVersion>,
    ) -> Result<ResolvedSearchHit, UiError> {
        self.library
            .catalog()
            .resolve_search_hit_checked(hit, scope, read_version, None)
            .await
            .map_err(UiError::from)
    }

    pub async fn close(mut self) -> Result<(), ActorError> {
        self.watch_cancel.cancel();
        if let Some(handle) = self.watch_task.take() {
            handle.cancel();
            let _ = handle.wait().await;
        }
        let _ = self.engine.dispatch(ViewIntent::Close).await;
        self.engine.shutdown().await
    }
}

/// Execute one `InspectorWork` detail load against a live `trove_core::library::Library`.
pub async fn execute_inspector_work(library: &Library, work: InspectorWork) -> InspectorReply {
    let InspectorWork::LoadDetail { generation, target } = work;
    let state = match library.state().await {
        Ok(s) => s,
        Err(err) => {
            return InspectorReply::LoadFailed {
                generation,
                error: UiError::from(err),
            };
        }
    };
    let expected_version = Some(state.applied_version.clone());

    if let Some(work_id) = &target.work_id {
        let item = match library.get(work_id.clone()).await {
            Ok(i) => i,
            Err(err) => {
                return InspectorReply::LoadFailed {
                    generation,
                    error: UiError::from(err),
                };
            }
        };
        let rating100 = item.properties.get(RATING100).and_then(Value::as_i64);
        let source_provider = item
            .properties
            .get(SOURCE_PROVIDER)
            .and_then(Value::as_str)
            .map(str::to_owned);
        let locked_fields: Vec<String> = item
            .properties
            .get(LOCKED_FIELDS_PROPERTY)
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();

        // Hydrate relations & members cleanly.
        let mut relations = Vec::new();
        for (rel, dir, ty) in [
            (AUTHORED_RELATION, ItemRelationDirection::Incoming, None),
            (WORK_TAG_RELATION, ItemRelationDirection::Outgoing, Some(TAG_TYPE)),
            (IN_COLLECTION_RELATION, ItemRelationDirection::Incoming, None),
        ] {
            if let Ok(list) = library
                .query(
                    trove_core::library::ItemQuery {
                        scope: match dir {
                            ItemRelationDirection::Outgoing => ItemQueryScope::Children {
                                parent: work_id.clone(),
                                relation: rel.into(),
                            },
                            ItemRelationDirection::Incoming => ItemQueryScope::Parents {
                                child: work_id.clone(),
                                relation: rel.into(),
                            },
                        },
                        predicate: match ty {
                            Some(t) => trove_core::library::ItemFilter {
                                types: vec![t.into()],
                                properties: Vec::new(),
                            }
                            .into(),
                            None => ItemPredicate::default(),
                        },
                        order: Vec::new(),
                    },
                    String::new(),
                    32,
                )
                .await
            {
                for entry in list.entries {
                    relations.push(InspectorRelation {
                        relation: rel.into(),
                        target_id: entry.item.id,
                        label: entry.item.title,
                    });
                }
            }
        }

        let mut members = Vec::new();
        if let Ok(art_list) = library
            .query(
                trove_core::library::ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: trove_core::library::ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                64,
            )
            .await
        {
            for art in art_list.entries {
                if let Ok(files) = library
                    .query(
                        trove_core::library::ItemQuery {
                            scope: ItemQueryScope::Children {
                                parent: art.item.id.clone(),
                                relation: ARTIFACT_FILE_RELATION.into(),
                            },
                            predicate: trove_core::library::ItemFilter {
                                types: vec![FILE_TYPE.into()],
                                properties: Vec::new(),
                            }
                            .into(),
                            order: Vec::new(),
                        },
                        String::new(),
                        8,
                    )
                    .await
                    && let Some(f_entry) = files
                        .entries
                        .into_iter()
                        .find(|e| e.item.kind == ItemContentKind::File && e.item.file.is_some())
                {
                    let item_file = f_entry.item.file.expect("checked");
                    members.push(InspectorMemberSummary {
                        artifact_id: art.item.id.clone(),
                        binding_id: f_entry
                            .edge
                            .map(|e| e.id)
                            .unwrap_or_else(|| art.item.id.clone()),
                        file_id: f_entry.item.id,
                        title: if art.item.title.is_empty() {
                            f_entry.item.title
                        } else {
                            art.item.title
                        },
                        media_kind: MediaItemKind::from_hint(
                            None,
                            Some(item_file.media_type.as_str()),
                        ),
                        expected_hash: item_file.hash,
                        expected_size: item_file.size,
                    });
                }
            }
        }

        let mut fields = vec![RowFieldValue {
            key: "work.rating100".into(),
            format: FieldFormat::Rating,
            value: rating100.map_or(FieldDisplayValue::Empty, |v| {
                FieldDisplayValue::Rating100 { value: v }
            }),
        }];
        if let Some(summary) = item.properties.get(SUMMARY_PROPERTY).and_then(Value::as_str) {
            fields.push(RowFieldValue {
                key: "work.summary".into(),
                format: FieldFormat::Text,
                value: FieldDisplayValue::Text {
                    value: summary.to_owned(),
                },
            });
        }
        if let Some(note) = item
            .properties
            .get(USER_NOTE_PROPERTY)
            .and_then(Value::as_str)
        {
            fields.push(RowFieldValue {
                key: "work.userNote".into(),
                format: FieldFormat::Text,
                value: FieldDisplayValue::Text {
                    value: note.to_owned(),
                },
            });
        }

                let single_artifact_id = target
                    .artifact_id
                    .clone()
                    .or_else(|| members.first().map(|m| m.artifact_id.clone()));
                let single_binding_id = target
                    .binding_id
                    .clone()
                    .or_else(|| members.first().map(|m| m.binding_id.clone()));
                return InspectorReply::DetailLoaded {
            generation,
            detail: Box::new(InspectorDetail {
                title: item.summary.title.clone(),
                source_provider,
                media_count: members.len() as u64,
                rating100,
                locked_fields,
                fields,
                relations,
                members,
                disambiguation: DisambiguationState::SingleWork {
                    work_id: work_id.clone(),
                    work_title: item.summary.title,
                    artifact_id: single_artifact_id,
                    binding_id: single_binding_id,
                    rating100,
                },
                expected_version,
            }),
        };
    }

    if let Some(file_id) = &target.file_id {
        let hit = SearchHit {
            item_id: file_id.clone(),
            kind: SearchKind::File,
            title: String::new(),
            field: trove_core::library::catalog::search::SearchField::FileName,
            matched_as: trove_core::library::catalog::search::SearchMatch::Exact,
            snippet: String::new(),
        };
        match library
            .catalog()
            .resolve_search_hit_checked(&hit, &ItemQueryScope::All, None, None)
            .await
        {
            Ok(ResolvedSearchHit::File {
                file_id,
                title,
                file,
                work_bindings,
                isolated,
                ..
            }) => {
                let disambiguation = if isolated || work_bindings.is_empty() {
                    DisambiguationState::OrphanFile {
                        file_id: file_id.clone(),
                    }
                } else if work_bindings.len() == 1 {
                    let only = &work_bindings[0];
                    DisambiguationState::SingleWork {
                        work_id: only.work_id.clone(),
                        work_title: only.work_title.clone(),
                        artifact_id: Some(only.artifact_id.clone()),
                        binding_id: Some(only.binding_id.clone()),
                        rating100: only.rating100,
                    }
                } else {
                    DisambiguationState::AmbiguousMultiWork {
                        file_id: file_id.clone(),
                        candidates: work_bindings
                            .iter()
                            .map(|b| WorkBindingCandidate {
                                work_id: b.work_id.clone(),
                                work_title: b.work_title.clone(),
                                artifact_id: b.artifact_id.clone(),
                                binding_id: b.binding_id.clone(),
                                rating100: b.rating100,
                            })
                            .collect(),
                        chosen_work_id: None,
                        chosen_artifact_id: None,
                        chosen_binding_id: None,
                    }
                };
                let rating100 = match &disambiguation {
                    DisambiguationState::SingleWork { rating100, .. } => *rating100,
                    _ => None,
                };
                let member = InspectorMemberSummary {
                    artifact_id: work_bindings
                        .first()
                        .map(|b| b.artifact_id.clone())
                        .unwrap_or_default(),
                    binding_id: work_bindings
                        .first()
                        .map(|b| b.binding_id.clone())
                        .unwrap_or_default(),
                    file_id: file_id.clone(),
                    title: title.clone(),
                    media_kind: MediaItemKind::from_hint(
                        work_bindings
                            .first()
                            .and_then(|b| b.media_role.as_deref()),
                        Some(file.media_type.as_str()),
                    ),
                    expected_hash: file.hash,
                    expected_size: file.size,
                };
                return InspectorReply::DetailLoaded {
                    generation,
                    detail: Box::new(InspectorDetail {
                        title,
                        source_provider: None,
                        media_count: 1,
                        rating100,
                        locked_fields: Vec::new(),
                        fields: Vec::new(),
                        relations: Vec::new(),
                        members: vec![member],
                        disambiguation,
                        expected_version,
                    }),
                };
            }
            Ok(_) => {
                return InspectorReply::LoadFailed {
                    generation,
                    error: UiError::failed_precondition("resolved item was not a file"),
                };
            }
            Err(err) => {
                return InspectorReply::LoadFailed {
                    generation,
                    error: UiError::from(err),
                };
            }
        }
    }

    if let Some(item_id) = &target.item_id {
        match library.get(item_id.clone()).await {
            Ok(item) => {
                let kind = item
                    .properties
                    .get(MEDIA_KIND)
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let _ = (MEDIA_ROLE, WORK_TYPE, kind);
                return InspectorReply::DetailLoaded {
                    generation,
                    detail: Box::new(InspectorDetail {
                        title: item.summary.title,
                        source_provider: item
                            .properties
                            .get(SOURCE_PROVIDER)
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        media_count: 0,
                        rating100: None,
                        locked_fields: Vec::new(),
                        fields: Vec::new(),
                        relations: Vec::new(),
                        members: Vec::new(),
                        disambiguation: DisambiguationState::NonMediaEntity {
                            item_id: item.summary.id,
                        },
                        expected_version,
                    }),
                };
            }
            Err(err) => {
                return InspectorReply::LoadFailed {
                    generation,
                    error: UiError::from(err),
                };
            }
        }
    }

    InspectorReply::LoadFailed {
        generation,
        error: UiError::not_found("inspector target had no resolvable ID"),
    }
}

/// Live `Engine`-backed `InspectorSession` bound to `Arc<Library>`.
pub struct LiveInspectorSession {
    engine: Engine<InspectorSession>,
}

impl LiveInspectorSession {
    pub fn start(library: Arc<Library>) -> Result<Self, ActorError> {
        let engine = Engine::start(InspectorSession::new(), move |work| {
            let lib = library.clone();
            async move { execute_inspector_work(&lib, work).await }
        })?;
        Ok(Self { engine })
    }

    pub async fn dispatch(&self, intent: InspectorIntent) -> Result<(), ActorError> {
        self.engine.dispatch(intent).await
    }

    pub fn snapshot(&self) -> Option<Published<InspectorSnapshot>> {
        self.engine.snapshot()
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Published<InspectorSnapshot>, ActorError>> {
        self.engine.updates()
    }

    pub async fn close(self) -> Result<(), ActorError> {
        let _ = self.engine.dispatch(InspectorIntent::Close).await;
        self.engine.shutdown().await
    }
}

/// Execute one `ActionWork` command against a live `trove_core::library::Library`
/// using an explicit `CommandPersistenceStore` for durable unresolved-command persistence (P1-14).
pub async fn execute_action_work_with_store(
    library: &Library,
    store: &dyn CommandPersistenceStore,
    work: ActionWork,
) -> ActionReply {
    match work {
        ActionWork::ExecuteWorkRating {
            command_id,
            work_id,
            patch,
            expected_version,
        } => {
            let metadata_patch = WorkMetadataPatch::for_rating(patch);
            match library
                .catalog()
                .patch_work_metadata_with_command_id(
                    &work_id,
                    &metadata_patch,
                    expected_version,
                    None,
                    Some(command_id.clone()),
                )
                .await
            {
                Ok(res) => {
                    if res
                        .skipped_locked_fields
                        .iter()
                        .any(|f| f == "rating100")
                    {
                        return ActionReply::Failed {
                            command_id,
                            error: UiError::failed_precondition(
                                "rating100 is locked on this Work",
                            ),
                        };
                    }
                    let (new_rating100, rating_cleared) = match patch {
                        RatingPatch::Set { value } => (Some(value), false),
                        RatingPatch::Clear => (None, true),
                        RatingPatch::Keep => (None, false),
                    };
                    ActionReply::Succeeded {
                        command_id: command_id.clone(),
                        receipt: Box::new(CommandReceipt {
                            command_id: res.command_id,
                            confirmed_version: Some(res.graph_version),
                            new_rating100,
                            rating_cleared,
                            skipped_locked_fields: res.skipped_locked_fields,
                            undo_token: None,
                            detail: None,
                        }),
                    }
                }
                Err(err) => {
                    let ui_err = UiError::from_write_error(err);
                    if ui_err.code == UiErrorCode::OutcomeUnknown {
                        ActionReply::OutcomeUnknown {
                            command_id,
                            reason: ui_err.message,
                        }
                    } else {
                        ActionReply::Failed {
                            command_id,
                            error: ui_err,
                        }
                    }
                }
            }
        }
        ActionWork::ExecuteCommand { command_id, .. } => ActionReply::Failed {
            command_id,
            error: UiError::unsupported("generic action execution must be routed by host driver"),
        },
        ActionWork::ReconcileCommand {
            command_id,
            action_key,
            target_entity_id,
            frozen,
            ..
        } => {
            if action_key == "work.rate" || action_key == "work.clearRating" {
                let patch: RatingPatch = match serde_json::from_value(frozen.params) {
                    Ok(p) => p,
                    Err(err) => {
                        return ActionReply::Reconciled {
                            command_id,
                            outcome: ReconcileOutcome::ConfirmedFailed {
                                error: UiError::invalid_argument(format!(
                                    "invalid frozen rating patch payload: {err}"
                                )),
                            },
                        };
                    }
                };
                let metadata_patch = WorkMetadataPatch::for_rating(patch);
                match library
                    .catalog()
                    .work_metadata_patch_receipt(&command_id, &target_entity_id, &metadata_patch)
                    .await
                {
                    Ok(Some(durable)) => {
                        let res = durable.result;
                        if res
                            .skipped_locked_fields
                            .iter()
                            .any(|f| f == "rating100")
                        {
                            return ActionReply::Reconciled {
                                command_id,
                                outcome: ReconcileOutcome::ConfirmedFailed {
                                    error: UiError::failed_precondition(
                                        "rating100 is locked on this Work",
                                    ),
                                },
                            };
                        }
                        let (new_rating100, rating_cleared) = match patch {
                            RatingPatch::Set { value } => (Some(value), false),
                            RatingPatch::Clear => (None, true),
                            RatingPatch::Keep => (None, false),
                        };
                        ActionReply::Reconciled {
                            command_id: command_id.clone(),
                            outcome: ReconcileOutcome::ConfirmedSucceeded {
                                receipt: Box::new(CommandReceipt {
                                    command_id: res.command_id,
                                    confirmed_version: Some(res.graph_version),
                                    new_rating100,
                                    rating_cleared,
                                    skipped_locked_fields: res.skipped_locked_fields,
                                    undo_token: None,
                                    detail: None,
                                }),
                            },
                        }
                    }
                    Ok(None) => ActionReply::Reconciled {
                        command_id,
                        outcome: ReconcileOutcome::ConfirmedNotApplied,
                    },
                    Err(err) if err.code == ErrorCode::Aborted => ActionReply::Reconciled {
                        command_id,
                        outcome: ReconcileOutcome::Conflict {
                            error: UiError::conflict(err.to_string()),
                        },
                    },
                    Err(err) => ActionReply::Reconciled {
                        command_id,
                        outcome: ReconcileOutcome::ConfirmedFailed {
                            error: UiError::from(err),
                        },
                    },
                }
            } else {
                ActionReply::Reconciled {
                    command_id,
                    outcome: ReconcileOutcome::ConfirmedFailed {
                        error: UiError::unsupported(
                            "reconciliation for this action must be routed by host driver",
                        ),
                    },
                }
            }
        }
        ActionWork::PersistUnresolved { commands } => match store.save_unresolved(&commands) {
            Ok(()) => ActionReply::UnresolvedPersisted,
            Err(error) => ActionReply::PersistFailed { error },
        },
    }
}

/// Execute one `ActionWork` command against a live `trove_core::library::Library`
/// using an ephemeral in-memory command persistence store.
pub async fn execute_action_work(library: &Library, work: ActionWork) -> ActionReply {
    let store = InMemoryCommandStore::default();
    execute_action_work_with_store(library, &store, work).await
}

/// Live `Engine`-backed `ActionCenter` bound to `Arc<Library>` and a `CommandPersistenceStore`.
pub struct LiveActionCenter {
    engine: Engine<ActionCenter>,
    store: Arc<dyn CommandPersistenceStore>,
}

impl LiveActionCenter {
    pub fn start(library: Arc<Library>) -> Result<Self, ActorError> {
        let store: Arc<dyn CommandPersistenceStore> = Arc::new(InMemoryCommandStore::default());
        let driver_store = store.clone();
        let engine = Engine::start(ActionCenter::new(), move |work| {
            let lib = library.clone();
            let st = driver_store.clone();
            async move { execute_action_work_with_store(&lib, &*st, work).await }
        })?;
        Ok(Self { engine, store })
    }

    /// Start a `LiveActionCenter` backed by a durable `CommandPersistenceStore`, restoring
    /// any unresolved commands persisted prior to restart into `UnknownAwaitingReconcile`.
    pub fn start_with_store(
        library: Arc<Library>,
        store: Arc<dyn CommandPersistenceStore>,
    ) -> Result<Self, UiError> {
        let persisted = store.load_unresolved()?;
        let initial = ActionCenter::from_persisted(persisted);
        let driver_store = store.clone();
        let engine = Engine::start(initial, move |work| {
            let lib = library.clone();
            let st = driver_store.clone();
            async move { execute_action_work_with_store(&lib, &*st, work).await }
        })
        .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        Ok(Self { engine, store })
    }

    pub fn persistence_store(&self) -> &Arc<dyn CommandPersistenceStore> {
        &self.store
    }

    pub async fn dispatch(&self, intent: ActionIntent) -> Result<(), ActorError> {
        self.engine.dispatch(intent).await
    }

    pub fn snapshot(&self) -> Option<Published<ActionSnapshot>> {
        self.engine.snapshot()
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Published<ActionSnapshot>, ActorError>> {
        self.engine.updates()
    }

    /// Close gracefully, awaiting durable persistence of unresolved commands before shutdown.
    pub async fn close(self) -> Result<(), ActorError> {
        if !self.engine.snapshot().is_some_and(|s| s.view.closed) {
            let mut updates = self.engine.updates();
            let _ = self.engine.dispatch(ActionIntent::Close).await;
            while let Some(item) = updates.next().await {
                match item {
                    Ok(published) if published.view.closed => break,
                    Ok(_) => continue,
                    Err(_) => break,
                }
            }
        }
        self.engine.shutdown().await
    }
}

/// Execute one `ViewEditorWork` command against a live `trove_core::library::Library`.
pub async fn execute_view_editor_work(
    library: &Library,
    work: ViewEditorWork,
) -> ViewEditorReply {
    match work {
        ViewEditorWork::RunIsolatedPreview {
            original_item_id,
            draft,
        } => {
            // Isolated preview: ZERO writes or mount publication!
            let mount_diff = if let Some(item_id) = original_item_id {
                match library
                    .view_store()
                    .preview_mount_diff(item_id, &draft, None)
                    .await
                {
                    Ok(diff) => Some(diff),
                    Err(err) => {
                        return ViewEditorReply::PreviewFailed {
                            error: UiError::from(err),
                        };
                    }
                }
            } else if draft.mount.is_some() {
                match draft.mount_plan_digest() {
                    Ok(proposed_digest) => {
                        let publish = draft.mount.as_ref().is_some_and(|m| m.publish);
                        Some(MountDiffPreview {
                            current_digest: None,
                            proposed_digest,
                            mount_changed: true,
                            publish_changed: publish,
                            added_paths: Vec::new(),
                            removed_paths: Vec::new(),
                            renamed_paths: Vec::new(),
                            conflicts: Vec::new(),
                            truncated: false,
                            requires_confirmation: true,
                        })
                    }
                    Err(err) => {
                        return ViewEditorReply::PreviewFailed {
                            error: UiError::from(err),
                        };
                    }
                }
            } else {
                None
            };

            let requested_fields = collect_requested_display_fields(&draft, &[]);
            match &draft.source {
                ViewSource::Works | ViewSource::Similar => match library
                    .view_engine()
                    .query_spec_with_display_fields(
                        &draft,
                        ViewQueryRequest::default(),
                        &requested_fields,
                    )
                    .await
                {
                    Ok(page) => {
                        let resident = project_query_page_to_resident_with_fields(
                            &draft,
                            &page,
                            &requested_fields,
                        );
                        ViewEditorReply::PreviewReady {
                            preview: Box::new(ViewPreviewResult {
                                sections: resident.sections,
                                rows: resident.rows,
                                total_rows: page.total_rows,
                                mount_diff,
                            }),
                        }
                    }
                    Err(err) => ViewEditorReply::PreviewFailed {
                        error: UiError::from(err),
                    },
                },
                _ => ViewEditorReply::PreviewReady {
                    preview: Box::new(ViewPreviewResult {
                        sections: Vec::new(),
                        rows: Vec::new(),
                        total_rows: 0,
                        mount_diff,
                    }),
                },
            }
        }
        ViewEditorWork::SaveView {
            command_id,
            item_id,
            expected_version,
            spec,
            enabled,
        } => match item_id {
            Some(existing_id) => {
                if expected_version.is_none() {
                    return ViewEditorReply::SaveFailed {
                        error: UiError::failed_precondition(
                            "saving an existing view requires expected_version",
                        ),
                    };
                }
                let record = ViewRecord {
                    item_id: existing_id.clone(),
                    spec: (*spec).clone(),
                    enabled,
                };
                match library
                    .view_store()
                    .replace(command_id, expected_version, record.clone())
                    .await
                {
                    Ok(res) => ViewEditorReply::Saved {
                        record: Box::new(record),
                        new_version: res.state.applied_version,
                    },
                    Err(err) if err.code == ErrorCode::Aborted => {
                        // OCC conflict -> read remote View + applied_version consistently (P0-07)!
                        match read_consistent_view_record(library, &existing_id).await {
                            Ok((remote, remote_version)) => ViewEditorReply::SaveConflict {
                                current_remote: Box::new(remote),
                                remote_version,
                            },
                            Err(reload_err) => ViewEditorReply::SaveFailed { error: reload_err },
                        }
                    }
                    Err(err) => ViewEditorReply::SaveFailed {
                        error: UiError::from(err),
                    },
                }
            }
            None => match library
                .view_store()
                .create(command_id, expected_version, (*spec).clone(), enabled)
                .await
            {
                Ok(res) => {
                    let Some(new_id) = res
                        .created_items
                        .get(trove_core::library::views::CREATED_VIEW)
                        .cloned()
                    else {
                        return ViewEditorReply::SaveFailed {
                            error: UiError::new(
                                crate::error::UiErrorCode::Internal,
                                "view create receipt missing created item id",
                            ),
                        };
                    };
                    ViewEditorReply::Saved {
                        record: Box::new(ViewRecord {
                            item_id: new_id,
                            spec: *spec,
                            enabled,
                        }),
                        new_version: res.state.applied_version,
                    }
                }
                Err(err) => ViewEditorReply::SaveFailed {
                    error: UiError::from(err),
                },
            },
        },
        ViewEditorWork::SaveAsView {
            source_item_id,
            new_name,
            spec,
        } => {
            if let Some(src_id) = source_item_id {
                match library
                    .view_store()
                    .save_as(src_id, new_name, Some(*spec), true)
                    .await
                {
                    Ok(res) => ViewEditorReply::SavedAs {
                        record: Box::new(res.record),
                        new_version: res.receipt.state.applied_version,
                    },
                    Err(err) => ViewEditorReply::SaveFailed {
                        error: UiError::from(err),
                    },
                }
            } else {
                let mut copy = *spec;
                copy.name = new_name;
                copy.mount = None;
                let cmd_id = format!("trove:view:save-as:{}", uuid::Uuid::now_v7());
                match library.view_store().create(cmd_id, None, copy.clone(), true).await {
                    Ok(res) => {
                        let Some(new_id) = res
                            .created_items
                            .get(trove_core::library::views::CREATED_VIEW)
                            .cloned()
                        else {
                            return ViewEditorReply::SaveFailed {
                                error: UiError::new(
                                    crate::error::UiErrorCode::Internal,
                                    "view save_as receipt missing created item id",
                                ),
                            };
                        };
                        ViewEditorReply::SavedAs {
                            record: Box::new(ViewRecord {
                                item_id: new_id,
                                spec: copy,
                                enabled: true,
                            }),
                            new_version: res.state.applied_version,
                        }
                    }
                    Err(err) => ViewEditorReply::SaveFailed {
                        error: UiError::from(err),
                    },
                }
            }
        }
    }
}

/// Live `Engine`-backed `ViewEditorSession` bound to `Arc<Library>`.
pub struct LiveViewEditorSession {
    engine: Engine<ViewEditorSession>,
}

impl LiveViewEditorSession {
    pub fn start_for_record(
        record: &ViewRecord,
        expected_version: Option<trove_core::library::ItemVersion>,
        permissions: EditorPermissions,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let initial = ViewEditorSession::from_record(record, expected_version, permissions);
        let engine = Engine::start(initial, move |work| {
            let lib = library.clone();
            async move { execute_view_editor_work(&lib, work).await }
        })?;
        Ok(Self { engine })
    }

    pub fn start_new(
        spec: ViewSpec,
        permissions: EditorPermissions,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let initial = ViewEditorSession::for_new_spec(spec, permissions);
        let engine = Engine::start(initial, move |work| {
            let lib = library.clone();
            async move { execute_view_editor_work(&lib, work).await }
        })?;
        Ok(Self { engine })
    }

    pub async fn dispatch(&self, intent: ViewEditorIntent) -> Result<(), ActorError> {
        self.engine.dispatch(intent).await
    }

    pub fn snapshot(&self) -> Option<Published<ViewEditorSnapshot>> {
        self.engine.snapshot()
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Published<ViewEditorSnapshot>, ActorError>> {
        self.engine.updates()
    }

    pub async fn close(self) -> Result<(), ActorError> {
        let _ = self.engine.dispatch(ViewEditorIntent::Cancel).await;
        self.engine.shutdown().await
    }
}
