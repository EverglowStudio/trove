//! Portable async live drivers binding `ViewSession`, `InspectorSession`, `ActionCenter`,
//! and `ViewEditorSession` to a real `trove_core::library::Library` over `rust_state::Engine`.

use crate::{
    action_center::{
        ActionCenter, ActionCenterSnapshot, ActionIntent, ActionReply, ActionWork,
        CommandPersistenceStore, CommandReceipt, InMemoryCommandStore, ReconcileOutcome,
    },
    connection::{
        Capabilities, ConnectionIntent, ConnectionPhase, ConnectionReply, ConnectionSession,
        ConnectionSnapshot, ConnectionWork, SyncCommitRecord,
    },
    error::{MediaItemKind, UiError, UiErrorCode},
    inspector::{
        DisambiguationState, InspectorDetail, InspectorIntent, InspectorMemberSummary,
        InspectorRelation, InspectorReply, InspectorSession, InspectorSnapshot, InspectorWork,
        WorkBindingCandidate,
    },
    media_stage::{
        MediaOpenTarget, MediaSequence, MediaSequenceSource, MediaSequenceWindow, MediaStageFact,
        MediaStageIntent, SequenceContinuationDirection, SimilarClusterMediaGroup,
        SimilarMediaEntry, WorkMediaGroup,
    },
    view_editor::{
        EditorPermissions, PendingSaveAsCommand, PendingSaveAsKey, PendingSaveAsLedger,
        ViewEditorIntent, ViewEditorReply, ViewEditorSession, ViewEditorSnapshot, ViewEditorWork,
        ViewPreviewResult, is_uncertain_save_as_error,
    },
    view_session::{
        AvailableAction, Badge, BadgeTone, BatchViewOpenContext, BuiltinViewAlias,
        DirectoryMountContext, FieldDisplayValue, MediaRef, PageRequestDirection, ResidentPage,
        RowBinding, RowFieldValue, SearchReadinessPhase, SectionSnapshot, ViewIntent,
        ViewReference, ViewReply, ViewRow, ViewSession, ViewSnapshot, ViewWork,
    },
};
use futures::StreamExt;
use rust_runtime::{CancellationToken, TaskHandle};
use rust_state::{ActorError, BoxStream, Engine, Published};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemPredicate, ItemPropertyFilter,
    ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemReadVersion, ItemRef,
    ItemRelationDirection, ItemScalar, ItemVersion, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, EXTERNAL_ID_PROPERTY, FILE_TYPE,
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
        ActionScope, AggregatedWork, AggregatedWorkMember, FieldFormat, FieldRegistry,
        MountDiffPreview, MountPresetKind, OrderKind, ResolvedSimilarClusterMembers,
        ResolvedWorkMembers, SimilarMemberRow, VIEW_TYPE, ViewAnchor, ViewEntry, ViewLookupRequest,
        ViewPage, ViewPageRequest, ViewQueryPage, ViewQueryRequest, ViewRecord, ViewRecordList,
        ViewRowPayload, ViewSectionHeader, ViewSource, ViewSpec, ViewTarget, generate_random_seed,
        order_work_artifacts,
        presets::{AppBuiltinMountRefs, app_builtin_views_with_refs},
        read::{ViewRead, ViewReadState},
        select_primary_work_member,
    },
};
use weft_core::{ConnectError, ErrorCode};

const MAX_CONSISTENT_VIEW_READ_ATTEMPTS: usize = 5;

/// Re-exported snapshot alias for ergonomic consumption.
pub type ActionSnapshot = ActionCenterSnapshot;

/// Execute a view page query through store-side `ViewQueryClient` (which runs directly in-process
/// for local/OPFS libraries and issues Connect RPCs to holder-side `ViewQueryService` for remote
/// or paired endpoints).
///
/// Remote/paired endpoints that return `ErrorCode::Unimplemented` FAIL CLOSED explicitly instead
/// of falling back to full-library client scanning over the network (G04).
pub async fn query_view_page_prefer_store(
    library: &Library,
    spec: &ViewSpec,
    request: ViewQueryRequest,
    extra_display_fields: &[String],
) -> Result<ViewQueryPage, ConnectError> {
    match library
        .view_query_client()
        .query_view_page(spec, request, extra_display_fields)
        .await
    {
        Ok(page) => Ok(page),
        Err(err) if err.code == ErrorCode::Unimplemented => Err(ConnectError::unimplemented(
            "remote library endpoint does not implement holder-side view query service; full-library client scan is unsupported",
        )),
        Err(err) => Err(err),
    }
}

/// Resolve all visible ordered content members of a Work through store-side `ViewQueryClient`.
///
/// Fails closed on remote `ErrorCode::Unimplemented` without performing a full-library client scan (G04).
pub async fn resolve_work_members_prefer_store(
    library: &Library,
    work_id: &str,
    scope: &ItemQueryScope,
    expected_read_version: Option<&ItemReadVersion>,
    group_tz: Option<&str>,
) -> Result<ResolvedWorkMembers, ConnectError> {
    match library
        .view_query_client()
        .resolve_work_members(
            work_id.to_owned(),
            scope.clone(),
            expected_read_version.cloned(),
            group_tz.map(str::to_owned),
        )
        .await
    {
        Ok(resolved) => Ok(resolved),
        Err(err) if err.code == ErrorCode::Unimplemented => Err(ConnectError::unimplemented(
            "remote library endpoint does not implement holder-side work member resolution",
        )),
        Err(err) => Err(err),
    }
}

/// Resolve all visible clarity-ordered members of a Similar cluster through store-side
/// `ViewQueryClient`.
///
/// Fails closed on remote `ErrorCode::Unimplemented` without performing a full-library client scan (G04).
pub async fn resolve_similar_cluster_members_prefer_store(
    library: &Library,
    cluster_id: &str,
    scope: &ItemQueryScope,
    expected_read_version: Option<&ItemReadVersion>,
    group_tz: Option<&str>,
) -> Result<ResolvedSimilarClusterMembers, ConnectError> {
    match library
        .view_query_client()
        .resolve_similar_cluster_members(
            cluster_id.to_owned(),
            scope.clone(),
            expected_read_version.cloned(),
            group_tz.map(str::to_owned),
        )
        .await
    {
        Ok(resolved) => Ok(resolved),
        Err(err) if err.code == ErrorCode::Unimplemented => Err(ConnectError::unimplemented(
            "remote library endpoint does not implement holder-side similar cluster resolution",
        )),
        Err(err) => Err(err),
    }
}

/// List all persisted `trove:view` records in `library` across pages.
pub async fn list_persisted_views(library: &Library) -> Result<Vec<ViewRecord>, ConnectError> {
    let store = library.view_store();
    collect_persisted_views(|| ViewRead::state(library), |after| store.list(after, 128)).await
}

async fn collect_persisted_views<S, P>(
    mut state: impl FnMut() -> S,
    mut list: impl FnMut(String) -> P,
) -> Result<Vec<ViewRecord>, ConnectError>
where
    S: Future<Output = Result<ViewReadState, ConnectError>>,
    P: Future<Output = Result<ViewRecordList, ConnectError>>,
{
    let mut multiple_pages = false;
    let mut attempts_left = 3;
    loop {
        attempts_left -= 1;
        let result = async {
            // The store validates a single page. Its cursor does not pin a generation,
            // so discard a partial first page and bracket the entire scan instead.
            if !multiple_pages {
                let first = list(String::new()).await?;
                if !first.has_more || first.through.is_empty() {
                    return Ok(first.entries);
                }
                multiple_pages = true;
            }
            let before = state().await?;
            let mut records = Vec::new();
            let mut after = String::new();
            for _ in 0..64 {
                let page = list(after).await?;
                records.extend(page.entries);
                if !page.has_more || page.through.is_empty() {
                    break;
                }
                after = page.through;
            }
            if before != state().await? {
                return Err(ConnectError::aborted(
                    "stale view generation; restart directory",
                ));
            }
            Ok(records)
        }
        .await;
        match result {
            Err(err) if err.code == ErrorCode::Aborted && attempts_left > 0 => continue,
            other => return other,
        }
    }
}

/// Fixed canonical initial random seed for the built-in `similar` view prior to any explicit
/// user re-randomize, guaranteeing deterministic order across reopenings (G02/E05).
pub const CANONICAL_BUILTIN_SIMILAR_SEED: &str = "trove-builtin-similar-v1";

/// Canonical `trove:external_id` property value tagging a persisted `trove:view` Item as the
/// authoritative built-in definition for `alias` (uses the `trove:*` namespace so catalog search
/// excludes it automatically and user-saved copies can NEVER hijack built-in identity).
pub fn builtin_view_external_id(alias: BuiltinViewAlias) -> String {
    format!("[\"trove:builtin_view\",\"{}\"]", alias.canonical_id())
}

fn alias_source_compatible(alias: BuiltinViewAlias, spec: &ViewSpec) -> bool {
    match alias {
        BuiltinViewAlias::Native | BuiltinViewAlias::ImportedFile | BuiltinViewAlias::Stash => {
            matches!(spec.source, ViewSource::Directory { .. }) || spec.mount.is_some()
        }
        BuiltinViewAlias::Similar => matches!(spec.source, ViewSource::Similar),
        BuiltinViewAlias::Rated | BuiltinViewAlias::RecentImports => {
            matches!(spec.source, ViewSource::Works)
        }
        BuiltinViewAlias::Subscriptions => matches!(spec.source, ViewSource::Subscriptions),
    }
}

/// Persist a new canonical built-in `trove:view` record and tag it with its authoritative
/// `EXTERNAL_ID_PROPERTY` built-in marker.
pub async fn persist_builtin_view(
    library: &Library,
    command_id: String,
    alias: BuiltinViewAlias,
    spec: ViewSpec,
    enabled: bool,
) -> Result<(String, ItemVersion), UiError> {
    let created = library
        .view_store()
        .create(command_id.clone(), None, spec, enabled)
        .await
        .map_err(UiError::from)?;
    let item_id = created
        .created_items
        .get(trove_core::library::views::CREATED_VIEW)
        .cloned()
        .ok_or_else(|| {
            UiError::new(
                UiErrorCode::Internal,
                "ViewStore::create did not return created view item_id",
            )
        })?;
    let tagged = library
        .apply(
            format!("{command_id}:builtin_tag"),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(item_id.clone()),
                key: EXTERNAL_ID_PROPERTY.into(),
                value: Some(builtin_view_external_id(alias).into()),
            }],
        )
        .await
        .map_err(UiError::from)?;
    Ok((item_id, tagged.state.applied_version))
}

/// Resolve published roots by their definition identity, never by the editable title.
const IMPORTED_FILE_VIEW_ID: &str = "trove:imported_file";

fn is_imported_root(record: &ViewRecord) -> bool {
    record.enabled
        && record.spec.mount.as_ref().is_some_and(|mount| {
            mount.publish
                && mount.subroot.is_empty()
                && mount.definition.identity.id == IMPORTED_FILE_VIEW_ID
        })
}

fn match_canonical_builtin_mount(
    records: &[ViewRecord],
    alias: BuiltinViewAlias,
) -> Option<&ViewRecord> {
    if alias == BuiltinViewAlias::ImportedFile
        && let Some(root) = records.iter().find(|record| is_imported_root(record))
    {
        return Some(root);
    }
    let mut candidates: Vec<&ViewRecord> = records.iter().filter(|r| r.enabled).collect();
    if candidates.is_empty() {
        candidates = records.iter().collect();
    }
    match alias {
        BuiltinViewAlias::Native => candidates.iter().copied().find(|r| {
            r.preset_kind() == Some(MountPresetKind::Native)
                && r.spec.mount.as_ref().is_some_and(|m| m.subroot.is_empty())
        }),
        BuiltinViewAlias::ImportedFile => candidates.iter().copied().find(|r| {
            r.preset_kind() == Some(MountPresetKind::Native)
                && r.spec.mount.as_ref().is_some_and(|m| {
                    m.subroot.as_slice() == ["imported-files"]
                        || m.subroot.as_slice() == ["local", "imported-files"]
                })
        }),
        BuiltinViewAlias::Stash => {
            let expected = BuiltinViewAlias::Stash.default_subroot();
            candidates.iter().copied().find(|r| {
                r.preset_kind() == Some(MountPresetKind::Native)
                    && r.spec.mount.as_ref().is_some_and(|m| m.subroot == expected)
            })
        }
        // Non-mount built-in views (`similar`, `rated`, `recent_imports`, `subscriptions`)
        // MUST ONLY match via explicit canonical built-in external_id — NEVER by user-saved name/source!
        BuiltinViewAlias::Similar
        | BuiltinViewAlias::Rated
        | BuiltinViewAlias::RecentImports
        | BuiltinViewAlias::Subscriptions => None,
    }
}

async fn find_tagged_builtin_view(
    library: &Library,
    alias: BuiltinViewAlias,
) -> Result<Option<ViewRecord>, ConnectError> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![VIEW_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![EXTERNAL_ID_PROPERTY.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(builtin_view_external_id(alias)),
                    }],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await?;
    let mut fallback_disabled = None;
    for entry in page.entries {
        if !entry.item.alive {
            continue;
        }
        let record = library.view_store().get(entry.item.id).await?;
        if !alias_source_compatible(alias, &record.spec) {
            continue;
        }
        if record.enabled {
            return Ok(Some(record));
        }
        if fallback_disabled.is_none() {
            fallback_disabled = Some(record);
        }
    }
    Ok(fallback_disabled)
}

/// Resolved result of opening a view by explicit UUID or built-in sidebar alias.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedViewReference {
    pub reference: ViewReference,
    /// Effective view ID passed to `ViewSession` (persisted UUID when backed by a saved
    /// `trove:view` record, otherwise canonical built-in alias).
    pub view_id: String,
    /// Persisted `trove:view` UUID if a matching canonical built-in or explicit UUID record exists.
    pub persisted_item_id: Option<String>,
    /// Consistent `ItemVersion` paired with `spec` when backed by a persisted `trove:view` record (G02/G03).
    pub definition_version: Option<ItemVersion>,
    pub spec: ViewSpec,
}

/// Resolve a view reference (`UUID` or built-in sidebar alias such as `"native"`,
/// `"imported-file"`, `"stash"`, `"rated"`, `"recent_imports"`, `"similar"`, `"subscriptions"`)
/// without EVER passing a non-UUID alias string to `get_item` (`weft-storage` returns
/// `InvalidArgument` on non-UUID item keys) and without letting user-saved copies hijack built-in aliases.
pub async fn resolve_view_reference(
    library: &Library,
    raw_ref: &str,
) -> Result<ResolvedViewReference, UiError> {
    let reference = ViewReference::parse(raw_ref)?;
    match reference.clone() {
        ViewReference::PersistedItem { item_id } => {
            let (record, version) = read_consistent_view_record(library, &item_id).await?;
            Ok(ResolvedViewReference {
                reference,
                view_id: record.item_id.clone(),
                persisted_item_id: Some(record.item_id),
                definition_version: Some(version),
                spec: record.spec,
            })
        }
        ViewReference::BuiltinAlias { alias } => {
            if let Some(tagged) = find_tagged_builtin_view(library, alias)
                .await
                .map_err(UiError::from)?
            {
                let (record, version) =
                    read_consistent_view_record(library, &tagged.item_id).await?;
                return Ok(ResolvedViewReference {
                    reference,
                    view_id: record.item_id.clone(),
                    persisted_item_id: Some(record.item_id),
                    definition_version: Some(version),
                    spec: record.spec,
                });
            }
            let persisted = if alias.is_directory() {
                list_persisted_views(library).await.map_err(UiError::from)?
            } else {
                Vec::new()
            };
            if let Some(canonical) = match_canonical_builtin_mount(&persisted, alias) {
                let (record, version) =
                    read_consistent_view_record(library, &canonical.item_id).await?;
                return Ok(ResolvedViewReference {
                    reference,
                    view_id: record.item_id.clone(),
                    persisted_item_id: Some(record.item_id),
                    definition_version: Some(version),
                    spec: record.spec,
                });
            }
            // Only a directory alias without its own mount needs the native parent.
            let mut refs = AppBuiltinMountRefs::default();
            if matches!(
                alias,
                BuiltinViewAlias::ImportedFile | BuiltinViewAlias::Stash
            ) {
                let native = find_tagged_builtin_view(library, BuiltinViewAlias::Native)
                    .await
                    .map_err(UiError::from)?
                    .or_else(|| {
                        match_canonical_builtin_mount(&persisted, BuiltinViewAlias::Native).cloned()
                    });
                let id = native.map(|record| record.item_id);
                if alias == BuiltinViewAlias::ImportedFile {
                    refs.imported_file_view_id = id;
                } else {
                    refs.stash_view_id = id;
                }
            }
            // Use the fixed canonical seed for unpersisted built-in `similar` so reopening
            // before an explicit re-randomize ALWAYS preserves exact deterministic order!
            let presets =
                app_builtin_views_with_refs(&refs, CANONICAL_BUILTIN_SIMILAR_SEED.to_owned());
            let preset = presets
                .into_iter()
                .find(|p| p.id == alias.preset_id())
                .ok_or_else(|| {
                    UiError::not_found(format!(
                        "built-in preset `{}` is not registered",
                        alias.canonical_id()
                    ))
                })?;
            Ok(ResolvedViewReference {
                reference,
                view_id: alias.canonical_id().to_owned(),
                persisted_item_id: None,
                definition_version: None,
                spec: preset.spec,
            })
        }
        ViewReference::Batch { run_command_id } => Err(UiError::failed_precondition(format!(
            "batch view `batch:{run_command_id}` requires explicit BatchViewOpenContext"
        ))),
    }
}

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
    project_query_page_to_resident_with_context(spec, page, extra_display_fields, &[])
}

/// Project a `ViewQueryPage` into a `ResidentPage` with optional D06 `batch_member_ids`
/// highlights for newly added/updated files inside existing Works.
pub fn project_query_page_to_resident_with_context(
    spec: &ViewSpec,
    page: &ViewQueryPage,
    extra_display_fields: &[String],
    batch_member_ids: &[String],
) -> ResidentPage {
    project_query_page_to_resident_with_context_and_version(
        spec,
        page,
        extra_display_fields,
        batch_member_ids,
        None,
    )
}

/// Project a `ViewQueryPage` into a `ResidentPage`, stamping every Work-backed row with its
/// authoritative persisted `current_rating100` and consistent snapshot `work_version` (A05/A06).
pub fn project_query_page_to_resident_with_context_and_version(
    spec: &ViewSpec,
    page: &ViewQueryPage,
    extra_display_fields: &[String],
    batch_member_ids: &[String],
    snapshot_version: Option<&ItemVersion>,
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
                batch_member_ids,
                snapshot_version,
            ),
            ViewRowPayload::SimilarMember(member) => project_similar_row(
                spec,
                row.row_id.clone(),
                &row.group_path,
                &row.sort_keys,
                member,
                snapshot_version,
            ),
        })
        .collect();
    ResidentPage {
        sections,
        rows,
        next_cursor: page.next_cursor.clone(),
        prev_cursor: page.prev_cursor.clone(),
        has_more: page.has_more,
        has_previous: page.has_previous,
        verified_definition_version: None,
    }
}

/// Capture the `ItemVersion` matching `expected_read_version` when the library's current
/// `(epoch, change_head)` matches, returning `None` if a concurrent write already moved the head.
async fn read_matching_item_version(
    library: &Library,
    expected: &ItemReadVersion,
) -> Option<ItemVersion> {
    let state = library.state().await.ok()?;
    if state.epoch == expected.epoch && state.change_head == expected.change_head {
        Some(state.applied_version)
    } else {
        None
    }
}

/// Execute `query_view_page_prefer_store` while capturing the exact consistent `ItemVersion`
/// matching `page.read_version` (never pairing a stale page with a fresher live head!).
async fn query_view_page_with_consistent_version(
    library: &Library,
    spec: &ViewSpec,
    req: ViewQueryRequest,
    requested_fields: &[String],
) -> Result<(ViewQueryPage, Option<ItemVersion>), ConnectError> {
    let attempts = if req.expected_read_version.is_some() {
        1
    } else {
        3
    };
    for attempt in 0..attempts {
        let pre_state = library.state().await.ok();
        let page = match query_view_page_prefer_store(library, spec, req.clone(), requested_fields)
            .await
        {
            Err(error)
                if attempt == 0
                    && error.code == ErrorCode::Aborted
                    && req.expected_read_version.is_none()
                    && req.cursor.is_none()
                    && req.anchor.is_none() =>
            {
                // A first page has no previous rows to mix with a fresh snapshot.
                continue;
            }
            result => result?,
        };
        if let Some(st) = pre_state
            && st.epoch == page.read_version.epoch
            && st.change_head == page.read_version.change_head
        {
            return Ok((page, Some(st.applied_version)));
        }
        if let Some(post_ver) = read_matching_item_version(library, &page.read_version).await {
            return Ok((page, Some(post_ver)));
        }
        if attempt + 1 == attempts {
            return Ok((page, None));
        }
    }
    unreachable!("attempts >= 1")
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
        "work.authors"
        | "work.tags"
        | "work.source"
        | "work.sourceProvider"
        | "work.visibility" => FieldFormat::Badge,
        "work.hasVideo" | "work.hasImage" | "work.isPaid" => FieldFormat::Toggle,
        _ => FieldFormat::Text,
    }
}

#[allow(clippy::too_many_arguments)]
fn project_work_row(
    spec: &ViewSpec,
    row_id: String,
    group_path: &[String],
    sort_keys: &[trove_core::library::views::CursorSortKey],
    work: &AggregatedWork,
    extra_display_fields: &[String],
    batch_member_ids: &[String],
    snapshot_version: Option<&ItemVersion>,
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

    let highlighted_member_ids: Vec<String> = if batch_member_ids.is_empty() {
        Vec::new()
    } else {
        let batch_set: BTreeSet<&str> = batch_member_ids.iter().map(String::as_str).collect();
        let mut matched = Vec::new();
        for member in &work.members {
            if batch_set.contains(member.primary_representation.file_id.as_str()) {
                matched.push(member.primary_representation.file_id.clone());
            } else if batch_set.contains(member.artifact_id.as_str()) {
                matched.push(member.artifact_id.clone());
            } else if let Some(rep) = member
                .representations
                .iter()
                .find(|r| batch_set.contains(r.file_id.as_str()))
            {
                matched.push(rep.file_id.clone());
            }
        }
        matched
    };
    if !highlighted_member_ids.is_empty() {
        badges.push(Badge {
            key: "batch.new_member".into(),
            label: if highlighted_member_ids.len() == 1 {
                "New in batch".into()
            } else {
                format!("{} new in batch", highlighted_member_ids.len())
            },
            tone: BadgeTone::Accent,
        });
    }

    let first_member = select_primary_work_member(&work.members);
    let media_ref = work
        .cover
        .as_ref()
        .or_else(|| first_member.map(|m| &m.primary_representation))
        .map(|rep| MediaRef {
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

    let show_source_subtitle = spec.presentation.fields.is_empty()
        || spec
            .presentation
            .fields
            .iter()
            .any(|f| matches!(f.key.as_str(), "work.source" | "work.sourceProvider"));

    ViewRow {
        row_id,
        item_id: Some(work.work_id.clone()),
        work_id: Some(work.work_id.clone()),
        binding,
        group_path: group_path.to_vec(),
        sort_keys: sort_keys.to_vec(),
        title: work.title.clone(),
        subtitle: show_source_subtitle
            .then(|| work.source_provider.clone())
            .flatten(),
        fields,
        badges,
        media_ref,
        highlighted_member_ids,
        available_actions,
        current_rating100: work.rating100,
        work_version: snapshot_version.cloned(),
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
    snapshot_version: Option<&ItemVersion>,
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
            let needs_disambiguation = matches!(a.key.as_str(), "work.rate" | "work.clearRating")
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
        highlighted_member_ids: Vec::new(),
        available_actions,
        current_rating100: single_work.and_then(|b| b.rating100),
        work_version: single_work.and_then(|_| snapshot_version.cloned()),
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
            .map_or(FieldDisplayValue::Empty, |v| FieldDisplayValue::Rating100 {
                value: v,
            }),
        _ => FieldDisplayValue::Empty,
    }
}

fn aggregated_member_to_open_target(
    session_id: &str,
    query_generation: u64,
    row_id: &str,
    work_id: &str,
    work_title: &str,
    member: &AggregatedWorkMember,
) -> MediaOpenTarget {
    MediaOpenTarget {
        session_id: session_id.to_owned(),
        query_generation,
        row_id: row_id.to_owned(),
        title: if member.artifact_title.is_empty() {
            work_title.to_owned()
        } else {
            member.artifact_title.clone()
        },
        work_id: Some(work_id.to_owned()),
        artifact_id: Some(member.artifact_id.clone()),
        binding_id: Some(member.primary_representation.binding_id.clone()),
        file_id: member.primary_representation.file_id.clone(),
        expected_hash: member.primary_representation.file.hash.clone(),
        expected_size: member.primary_representation.file.size,
        alias_occurrence: None,
        media_kind: MediaItemKind::from_hint(
            member.media_kind.as_deref(),
            Some(member.primary_representation.file.media_type.as_str()),
        ),
    }
}

fn similar_member_to_entry(
    session_id: &str,
    query_generation: u64,
    row_id: String,
    member: &SimilarMemberRow,
) -> SimilarMediaEntry {
    let single_work = (member.work_bindings.len() == 1).then(|| &member.work_bindings[0]);
    SimilarMediaEntry {
        target: MediaOpenTarget {
            session_id: session_id.to_owned(),
            query_generation,
            row_id,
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
                let mut ordered = work.members.clone();
                order_work_artifacts(&mut ordered, |m| {
                    (m.page_ordinal, m.latest_import_ms, m.artifact_id.as_str())
                });
                let members = ordered
                    .iter()
                    .map(|m| {
                        aggregated_member_to_open_target(
                            session_id,
                            query_generation,
                            &row.row_id,
                            &work.work_id,
                            &work.title,
                            m,
                        )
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
                let entry = similar_member_to_entry(
                    session_id,
                    query_generation,
                    row.row_id.clone(),
                    member,
                );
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

/// Resolved initial media sequence window together with the exact anchored `(group_index, member_index)`.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedMediaSequenceAnchor {
    pub window: MediaSequenceWindow,
    pub group_index: usize,
    pub member_index: usize,
}

/// One adjacent sequence page returned by `fetch_media_sequence_boundary`.
#[derive(Clone, Debug, PartialEq)]
pub struct SequenceBoundaryPage {
    pub page: MediaSequence,
    pub prev_cursor: Option<String>,
    pub next_cursor: Option<String>,
    pub has_more_in_direction: bool,
}

fn directory_page_to_media_targets(
    session_id: &str,
    query_generation: u64,
    page: &ViewPage,
) -> Vec<MediaOpenTarget> {
    let mut items = Vec::new();
    for entry in &page.entries {
        let row = project_directory_entry(entry);
        let Some(binding) = row.binding else {
            continue;
        };
        if binding.is_directory {
            continue;
        }
        let (Some(file_id), Some(expected_hash), Some(expected_size)) = (
            binding.file_id,
            binding.expected_hash,
            binding.expected_size,
        ) else {
            continue;
        };
        let media_kind = row
            .media_ref
            .as_ref()
            .map_or(MediaItemKind::Other, |m| m.media_kind);
        items.push(MediaOpenTarget {
            session_id: session_id.to_owned(),
            query_generation,
            row_id: row.row_id,
            title: row.title,
            work_id: row.work_id,
            artifact_id: binding.artifact_id,
            binding_id: binding.binding_id,
            file_id,
            expected_hash,
            expected_size,
            alias_occurrence: binding.alias_occurrence,
            media_kind,
        });
    }
    items
}

async fn search_hits_to_work_groups(
    library: &Library,
    session_id: &str,
    query_generation: u64,
    scope: &ItemQueryScope,
    page: &SearchPage,
) -> Result<Vec<WorkMediaGroup>, UiError> {
    let mut groups = Vec::new();
    let mut seen_keys = BTreeSet::new();
    for hit in &page.hits {
        let row_id = format!("search:{:?}:{}", hit.kind, hit.item_id);
        match hit.kind {
            SearchKind::Work => {
                if !seen_keys.insert(hit.item_id.clone()) {
                    continue;
                }
                let resolved = match resolve_work_members_prefer_store(
                    library,
                    &hit.item_id,
                    scope,
                    Some(&page.version),
                    None,
                )
                .await
                {
                    Ok(r) => Some(r),
                    Err(err) if err.code == ErrorCode::Unimplemented => {
                        return Err(UiError::unsupported(err.to_string()));
                    }
                    Err(_) => match resolve_work_members_prefer_store(
                        library,
                        &hit.item_id,
                        scope,
                        None,
                        None,
                    )
                    .await
                    {
                        Ok(r) => Some(r),
                        Err(err) if err.code == ErrorCode::Unimplemented => {
                            return Err(UiError::unsupported(err.to_string()));
                        }
                        Err(_) => None,
                    },
                };
                if let Some(mut resolved) = resolved {
                    order_work_artifacts(&mut resolved.members, |m| {
                        (m.page_ordinal, m.latest_import_ms, m.artifact_id.as_str())
                    });
                    let members: Vec<MediaOpenTarget> = resolved
                        .members
                        .iter()
                        .map(|m| {
                            aggregated_member_to_open_target(
                                session_id,
                                query_generation,
                                &row_id,
                                &resolved.work_id,
                                &resolved.title,
                                m,
                            )
                        })
                        .collect();
                    if !members.is_empty() {
                        merge_work_media_group(
                            &mut groups,
                            WorkMediaGroup {
                                work_id: resolved.work_id,
                                title: resolved.title,
                                rating100: resolved.rating100,
                                members,
                            },
                        );
                    }
                }
            }
            SearchKind::File => {
                if !seen_keys.insert(format!("file:{}", hit.item_id)) {
                    continue;
                }
                let hit_resolved = match library
                    .catalog()
                    .resolve_search_hit_checked(hit, scope, None, None)
                    .await
                {
                    Ok(v) => Some(v),
                    Err(err) if err.code == ErrorCode::Unimplemented => {
                        return Err(UiError::unsupported(err.to_string()));
                    }
                    Err(_) => None,
                };
                if let Some(ResolvedSearchHit::File {
                    file_id,
                    title,
                    file,
                    work_bindings,
                    ..
                }) = hit_resolved
                {
                    let single_work = (work_bindings.len() == 1).then(|| &work_bindings[0]);
                    // When a file-level search hit belongs to a unique owning Work, resolve the
                    // Work's full ordered member sequence so `←`/`→` navigates all sibling members
                    // while anchoring playback on the exact matched file/binding (A04/B03).
                    if let Some(wb) = single_work {
                        let resolved_work = match resolve_work_members_prefer_store(
                            library,
                            &wb.work_id,
                            scope,
                            Some(&page.version),
                            None,
                        )
                        .await
                        {
                            Ok(r) => Some(r),
                            Err(err) if err.code == ErrorCode::Unimplemented => {
                                return Err(UiError::unsupported(err.to_string()));
                            }
                            Err(_) => match resolve_work_members_prefer_store(
                                library,
                                &wb.work_id,
                                scope,
                                None,
                                None,
                            )
                            .await
                            {
                                Ok(r) => Some(r),
                                Err(err) if err.code == ErrorCode::Unimplemented => {
                                    return Err(UiError::unsupported(err.to_string()));
                                }
                                Err(_) => None,
                            },
                        };
                        if let Some(mut resolved) = resolved_work
                            && !resolved.members.is_empty()
                        {
                            order_work_artifacts(&mut resolved.members, |m| {
                                (m.page_ordinal, m.latest_import_ms, m.artifact_id.as_str())
                            });
                            let mut matched_present = false;
                            let mut members: Vec<MediaOpenTarget> = resolved
                                .members
                                .iter()
                                .map(|m| {
                                    let matched_rep = m
                                        .representations
                                        .iter()
                                        .find(|r| {
                                            r.file_id == file_id && r.binding_id == wb.binding_id
                                        })
                                        .or_else(|| {
                                            m.representations.iter().find(|r| r.file_id == file_id)
                                        });
                                    if let Some(rep) = matched_rep {
                                        matched_present = true;
                                        MediaOpenTarget {
                                            session_id: session_id.to_owned(),
                                            query_generation,
                                            row_id: row_id.clone(),
                                            title: if m.artifact_title.is_empty() {
                                                resolved.title.clone()
                                            } else {
                                                m.artifact_title.clone()
                                            },
                                            work_id: Some(resolved.work_id.clone()),
                                            artifact_id: Some(m.artifact_id.clone()),
                                            binding_id: Some(rep.binding_id.clone()),
                                            file_id: rep.file_id.clone(),
                                            expected_hash: rep.file.hash.clone(),
                                            expected_size: rep.file.size,
                                            alias_occurrence: None,
                                            media_kind: MediaItemKind::from_hint(
                                                m.media_kind.as_deref(),
                                                Some(rep.file.media_type.as_str()),
                                            ),
                                        }
                                    } else {
                                        let member_row_id = format!(
                                            "search:File:{}",
                                            m.primary_representation.file_id
                                        );
                                        aggregated_member_to_open_target(
                                            session_id,
                                            query_generation,
                                            &member_row_id,
                                            &resolved.work_id,
                                            &resolved.title,
                                            m,
                                        )
                                    }
                                })
                                .collect();
                            if !matched_present {
                                members.push(MediaOpenTarget {
                                    session_id: session_id.to_owned(),
                                    query_generation,
                                    row_id: row_id.clone(),
                                    title: if title.is_empty() {
                                        hit.title.clone()
                                    } else {
                                        title.clone()
                                    },
                                    work_id: Some(wb.work_id.clone()),
                                    artifact_id: Some(wb.artifact_id.clone()),
                                    binding_id: Some(wb.binding_id.clone()),
                                    file_id: file_id.clone(),
                                    expected_hash: file.hash.clone(),
                                    expected_size: file.size,
                                    alias_occurrence: None,
                                    media_kind: MediaItemKind::from_hint(
                                        wb.media_role.as_deref(),
                                        Some(file.media_type.as_str()),
                                    ),
                                });
                            }
                            merge_work_media_group(
                                &mut groups,
                                WorkMediaGroup {
                                    work_id: resolved.work_id,
                                    title: resolved.title,
                                    rating100: resolved.rating100.or(wb.rating100),
                                    members,
                                },
                            );
                            continue;
                        }
                    }
                    let target = MediaOpenTarget {
                        session_id: session_id.to_owned(),
                        query_generation,
                        row_id,
                        title: if title.is_empty() {
                            hit.title.clone()
                        } else {
                            title.clone()
                        },
                        work_id: single_work.map(|b| b.work_id.clone()),
                        artifact_id: single_work.map(|b| b.artifact_id.clone()),
                        binding_id: single_work.map(|b| b.binding_id.clone()),
                        file_id: file_id.clone(),
                        expected_hash: file.hash,
                        expected_size: file.size,
                        alias_occurrence: None,
                        media_kind: MediaItemKind::from_hint(
                            single_work.and_then(|b| b.media_role.as_deref()),
                            Some(file.media_type.as_str()),
                        ),
                    };
                    merge_work_media_group(
                        &mut groups,
                        WorkMediaGroup {
                            work_id: single_work
                                .map(|b| b.work_id.clone())
                                .unwrap_or_else(|| format!("file:{file_id}")),
                            title: target.title.clone(),
                            rating100: single_work.and_then(|b| b.rating100),
                            members: vec![target],
                        },
                    );
                }
            }
            _ => {}
        }
    }
    Ok(groups)
}

/// Merge `incoming` into `groups` by `work_id`, deduplicating sibling members by
/// `(file_id, binding_id, alias_occurrence)` so two hits from the same Work across a search
/// or directory page boundary are combined cleanly without dropping members (B03).
fn merge_work_media_group(groups: &mut Vec<WorkMediaGroup>, incoming: WorkMediaGroup) {
    if let Some(existing) = groups.iter_mut().find(|g| g.work_id == incoming.work_id) {
        if existing.rating100.is_none() {
            existing.rating100 = incoming.rating100;
        }
        for member in incoming.members {
            let duplicate = existing.members.iter().any(|cur| {
                cur.file_id == member.file_id
                    && cur.binding_id == member.binding_id
                    && cur.alias_occurrence == member.alias_occurrence
            });
            if !duplicate {
                existing.members.push(member);
            }
        }
    } else {
        groups.push(incoming);
    }
}

const MAX_SEQUENCE_DISCOVERY_PAGES: usize = 10_000;

/// Locate an explicit anchor (`anchor_row_id` / `anchor_file_id` / `anchor_member_index`) inside
/// `sequence`. When ANY explicit anchor constraint is provided, NEVER silently falls back to
/// item 0 if the requested item is missing, deleted, or out of bounds!
fn locate_anchor_in_sequence(
    sequence: &MediaSequence,
    anchor_row_id: Option<&str>,
    anchor_member_index: Option<usize>,
    anchor_file_id: Option<&str>,
    batch_member_ids: &[String],
) -> Result<(usize, usize), UiError> {
    let explicit_anchor =
        anchor_row_id.is_some() || anchor_file_id.is_some() || anchor_member_index.is_some();
    let batch_set: BTreeSet<&str> = batch_member_ids.iter().map(String::as_str).collect();
    match sequence {
        MediaSequence::Empty => Err(UiError::not_found(
            "media sequence contains no playable items",
        )),
        MediaSequence::Works { groups } => {
            if let Some(row_or_work) = anchor_row_id {
                let implied_file_id = row_or_work.strip_prefix("search:File:");
                let implied_work_id = row_or_work.strip_prefix("search:Work:");
                let Some(g_idx) = groups.iter().position(|g| {
                    g.work_id == row_or_work
                        || implied_work_id.is_some_and(|wid| g.work_id == wid)
                        || g.members.iter().any(|m| {
                            m.row_id == row_or_work
                                || implied_file_id.is_some_and(|fid| m.file_id == fid)
                        })
                }) else {
                    return Err(UiError::not_found(format!(
                        "requested anchor `{row_or_work}` is no longer present in media sequence"
                    )));
                };
                let members = &groups[g_idx].members;
                if members.is_empty() {
                    return Err(UiError::not_found(format!(
                        "requested anchor `{row_or_work}` has no visible playable members"
                    )));
                }
                let m_idx = if let Some(explicit) = anchor_member_index {
                    if explicit >= members.len() {
                        return Err(UiError::not_found(format!(
                            "requested member index {explicit} is out of bounds for `{row_or_work}`"
                        )));
                    }
                    if let Some(fid) = anchor_file_id
                        && members[explicit].file_id != fid
                    {
                        return Err(UiError::version_changed(format!(
                            "requested file `{fid}` no longer matches member index {explicit} of `{row_or_work}`"
                        )));
                    }
                    explicit
                } else if let Some(fid) = anchor_file_id {
                    members
                        .iter()
                        .position(|m| m.file_id == fid)
                        .ok_or_else(|| {
                            UiError::not_found(format!(
                                "requested anchor file `{fid}` is no longer present on `{row_or_work}`"
                            ))
                        })?
                } else if row_or_work != groups[g_idx].work_id
                    && let Some(pos) = members.iter().position(|m| {
                        m.row_id == row_or_work
                            || implied_file_id.is_some_and(|fid| m.file_id == fid)
                    })
                {
                    pos
                } else if !batch_set.is_empty()
                    && let Some(pos) = members.iter().position(|m| {
                        batch_set.contains(m.file_id.as_str())
                            || m.artifact_id
                                .as_deref()
                                .is_some_and(|a| batch_set.contains(a))
                    })
                {
                    pos
                } else {
                    0
                };
                return Ok((g_idx, m_idx));
            }
            if let Some(fid) = anchor_file_id {
                for (g_idx, group) in groups.iter().enumerate() {
                    if let Some(m_idx) = group.members.iter().position(|m| m.file_id == fid) {
                        return Ok((g_idx, m_idx));
                    }
                }
                return Err(UiError::not_found(format!(
                    "requested anchor file `{fid}` is not present in media sequence"
                )));
            }
            if let Some(explicit) = anchor_member_index {
                let first_group = groups
                    .iter()
                    .position(|g| !g.members.is_empty())
                    .ok_or_else(|| UiError::not_found("media sequence has no playable members"))?;
                if explicit < groups[first_group].members.len() {
                    return Ok((first_group, explicit));
                }
                return Err(UiError::not_found(format!(
                    "requested member index {explicit} is out of bounds"
                )));
            }
            if explicit_anchor {
                return Err(UiError::not_found("requested media anchor was not found"));
            }
            groups
                .iter()
                .position(|g| !g.members.is_empty())
                .map(|g| (g, 0))
                .ok_or_else(|| UiError::not_found("media sequence contains no playable works"))
        }
        MediaSequence::SimilarClusters { clusters } => {
            if let Some(row_id) = anchor_row_id {
                for (c_idx, cluster) in clusters.iter().enumerate() {
                    if let Some(m_idx) = cluster
                        .members
                        .iter()
                        .position(|m| m.target.row_id == row_id)
                    {
                        if let Some(fid) = anchor_file_id
                            && cluster.members[m_idx].target.file_id != fid
                        {
                            return Err(UiError::version_changed(format!(
                                "requested file `{fid}` does not match similar row `{row_id}`"
                            )));
                        }
                        return Ok((c_idx, m_idx));
                    }
                }
                return Err(UiError::not_found(format!(
                    "requested similar anchor `{row_id}` is no longer present"
                )));
            }
            if let Some(fid) = anchor_file_id {
                for (c_idx, cluster) in clusters.iter().enumerate() {
                    if let Some(m_idx) =
                        cluster.members.iter().position(|m| m.target.file_id == fid)
                    {
                        return Ok((c_idx, m_idx));
                    }
                }
                return Err(UiError::not_found(format!(
                    "requested similar anchor file `{fid}` is no longer present"
                )));
            }
            if let Some(explicit) = anchor_member_index {
                let Some(first) = clusters.first() else {
                    return Err(UiError::not_found("similar cluster sequence is empty"));
                };
                if explicit < first.members.len() {
                    return Ok((0, explicit));
                }
                return Err(UiError::not_found(format!(
                    "requested similar member index {explicit} is out of bounds"
                )));
            }
            clusters
                .iter()
                .position(|c| !c.members.is_empty())
                .map(|c| (c, 0))
                .ok_or_else(|| UiError::not_found("similar cluster contains no visible members"))
        }
        MediaSequence::Flat { items } => {
            if items.is_empty() {
                return Err(UiError::not_found(
                    "media sequence contains no playable items",
                ));
            }
            if let Some(row_id) = anchor_row_id {
                let idx = items
                    .iter()
                    .position(|m| m.row_id == row_id)
                    .ok_or_else(|| {
                        UiError::not_found(format!(
                            "requested anchor `{row_id}` is no longer present"
                        ))
                    })?;
                if let Some(fid) = anchor_file_id
                    && items[idx].file_id != fid
                {
                    return Err(UiError::version_changed(format!(
                        "requested file `{fid}` no longer matches anchor `{row_id}`"
                    )));
                }
                return Ok((0, idx));
            }
            if let Some(fid) = anchor_file_id {
                let idx = items.iter().position(|m| m.file_id == fid).ok_or_else(|| {
                    UiError::not_found(format!(
                        "requested anchor file `{fid}` is no longer present"
                    ))
                })?;
                return Ok((0, idx));
            }
            if let Some(explicit) = anchor_member_index {
                if explicit < items.len() {
                    return Ok((0, explicit));
                }
                return Err(UiError::not_found(format!(
                    "requested member index {explicit} is out of bounds"
                )));
            }
            Ok((0, 0))
        }
    }
}

/// Resolve a full Rust-backed `MediaSequenceWindow` + anchored `(group_index, member_index)`
/// for ANY UI origin (`View`, `Search`, `Directory`, `SimilarCluster`, or `Batch`), including
/// ALL visible content members of every Work (e.g., 2 images + 1 video) and continuation cursors
/// for seamless cross-page stepping.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_media_sequence_for_source(
    library: &Library,
    session_id: &str,
    query_generation: u64,
    source: MediaSequenceSource,
    anchor_row_id: Option<&str>,
    anchor_member_index: Option<usize>,
    anchor_file_id: Option<&str>,
    page_limit: u32,
) -> Result<ResolvedMediaSequenceAnchor, UiError> {
    let limit = page_limit.clamp(1, 128);
    match source {
        MediaSequenceSource::View {
            view_id,
            spec,
            scope,
            read_version,
            batch_member_ids,
        } => {
            if matches!(spec.source, ViewSource::Directory { .. }) {
                let mount = open_directory_mount_context(library, &view_id, &spec)
                    .await
                    .map_err(map_media_connect_error)?;
                let dir_key = mount.effective_root.clone();
                return Box::pin(resolve_media_sequence_for_source(
                    library,
                    session_id,
                    query_generation,
                    MediaSequenceSource::Directory {
                        view_id,
                        mount: Box::new(mount),
                        directory_key: dir_key,
                        scope,
                    },
                    anchor_row_id,
                    anchor_member_index,
                    anchor_file_id,
                    limit,
                ))
                .await;
            }
            let mut cursor: Option<String> = None;
            let mut pinned_read_version = read_version;
            let mut pages_scanned = 0usize;
            loop {
                let req = ViewQueryRequest {
                    scope: scope.clone(),
                    cursor: cursor.clone(),
                    anchor: if pages_scanned == 0 {
                        anchor_row_id.map(|id| ViewAnchor {
                            row_id: id.to_owned(),
                            last_known_keys: None,
                        })
                    } else {
                        None
                    },
                    expected_read_version: pinned_read_version.clone(),
                    limit,
                };
                let page = query_view_page_prefer_store(library, &spec, req, &[])
                    .await
                    .map_err(map_media_connect_error)?;
                if pinned_read_version.is_none() {
                    pinned_read_version = Some(page.read_version.clone());
                }
                let sequence = build_media_sequence_from_page(session_id, query_generation, &page);
                match locate_anchor_in_sequence(
                    &sequence,
                    anchor_row_id,
                    anchor_member_index,
                    anchor_file_id,
                    &batch_member_ids,
                ) {
                    Ok((group_index, member_index)) => {
                        let pinned_source = MediaSequenceSource::View {
                            view_id,
                            spec,
                            scope,
                            read_version: Some(page.read_version),
                            batch_member_ids,
                        };
                        return Ok(ResolvedMediaSequenceAnchor {
                            window: MediaSequenceWindow {
                                sequence,
                                source: Some(Box::new(pinned_source)),
                                prev_cursor: page.prev_cursor,
                                next_cursor: page.next_cursor,
                                has_prev_page: page.has_previous,
                                has_next_page: page.has_more,
                            },
                            group_index,
                            member_index,
                        });
                    }
                    Err(err) => {
                        // When `anchor_row_id` was supplied, store-side anchor relocation already
                        // jumped straight to the target page; if absent, the item was deleted/revoked!
                        if anchor_row_id.is_some() {
                            return Err(if page.anchor_exact == Some(false) {
                                UiError::version_changed(
                                    "requested anchor row is no longer present in view; reload view",
                                )
                            } else {
                                err
                            });
                        }
                        // When only `anchor_file_id` was supplied, scan forward until found or exhausted.
                        pages_scanned += 1;
                        let Some(next) = page.next_cursor.filter(|c| !c.is_empty()) else {
                            return Err(err);
                        };
                        if !page.has_more
                            || cursor.as_deref() == Some(next.as_str())
                            || pages_scanned >= MAX_SEQUENCE_DISCOVERY_PAGES
                        {
                            return Err(err);
                        }
                        cursor = Some(next);
                    }
                }
            }
        }
        MediaSequenceSource::Batch {
            context,
            spec,
            scope,
            read_version,
        } => {
            let mut cursor: Option<String> = None;
            let mut pinned_read_version = read_version;
            let mut pages_scanned = 0usize;
            loop {
                let req = ViewQueryRequest {
                    scope: scope.clone(),
                    cursor: cursor.clone(),
                    anchor: if pages_scanned == 0 {
                        anchor_row_id.map(|id| ViewAnchor {
                            row_id: id.to_owned(),
                            last_known_keys: None,
                        })
                    } else {
                        None
                    },
                    expected_read_version: pinned_read_version.clone(),
                    limit,
                };
                let page = query_view_page_prefer_store(library, &spec, req, &[])
                    .await
                    .map_err(map_media_connect_error)?;
                if pinned_read_version.is_none() {
                    pinned_read_version = Some(page.read_version.clone());
                }
                let sequence = build_media_sequence_from_page(session_id, query_generation, &page);
                match locate_anchor_in_sequence(
                    &sequence,
                    anchor_row_id,
                    anchor_member_index,
                    anchor_file_id,
                    &context.batch_member_ids,
                ) {
                    Ok((group_index, member_index)) => {
                        let pinned_source = MediaSequenceSource::Batch {
                            context,
                            spec,
                            scope,
                            read_version: Some(page.read_version),
                        };
                        return Ok(ResolvedMediaSequenceAnchor {
                            window: MediaSequenceWindow {
                                sequence,
                                source: Some(Box::new(pinned_source)),
                                prev_cursor: page.prev_cursor,
                                next_cursor: page.next_cursor,
                                has_prev_page: page.has_previous,
                                has_next_page: page.has_more,
                            },
                            group_index,
                            member_index,
                        });
                    }
                    Err(err) => {
                        if anchor_row_id.is_some() {
                            return Err(if page.anchor_exact == Some(false) {
                                UiError::version_changed(
                                    "requested batch anchor row is no longer present; reload batch",
                                )
                            } else {
                                err
                            });
                        }
                        pages_scanned += 1;
                        let Some(next) = page.next_cursor.filter(|c| !c.is_empty()) else {
                            return Err(err);
                        };
                        if !page.has_more
                            || cursor.as_deref() == Some(next.as_str())
                            || pages_scanned >= MAX_SEQUENCE_DISCOVERY_PAGES
                        {
                            return Err(err);
                        }
                        cursor = Some(next);
                    }
                }
            }
        }
        MediaSequenceSource::Search { query_text, scope } => {
            let mut after = String::new();
            let mut all_groups = Vec::new();
            let mut next_cursor = None;
            let mut has_next_page = false;
            let need_anchor = anchor_row_id.is_some() || anchor_file_id.is_some();
            for _ in 0..MAX_SEQUENCE_DISCOVERY_PAGES {
                let page = library
                    .catalog()
                    .search(SearchRequest {
                        text: query_text.clone(),
                        scope: scope.clone(),
                        predicate: ItemPredicate::default(),
                        after: after.clone(),
                        limit,
                    })
                    .await
                    .map_err(UiError::from)?;
                let page_groups = search_hits_to_work_groups(
                    library,
                    session_id,
                    query_generation,
                    &scope,
                    &page,
                )
                .await?;
                for group in page_groups {
                    merge_work_media_group(&mut all_groups, group);
                }
                next_cursor = page.next.clone();
                has_next_page = page.next.as_ref().is_some_and(|c| !c.is_empty());
                let candidate = MediaSequence::Works {
                    groups: all_groups.clone(),
                };
                let found_exact = if need_anchor {
                    locate_anchor_in_sequence(
                        &candidate,
                        anchor_row_id,
                        anchor_member_index,
                        anchor_file_id,
                        &[],
                    )
                    .is_ok()
                } else {
                    !all_groups.is_empty()
                };
                if found_exact || !has_next_page {
                    break;
                }
                let next_after = next_cursor.clone().unwrap_or_default();
                if next_after.is_empty() || next_after == after {
                    break;
                }
                after = next_after;
            }
            let sequence = if all_groups.is_empty() {
                MediaSequence::Empty
            } else {
                MediaSequence::Works { groups: all_groups }
            };
            let (group_index, member_index) = locate_anchor_in_sequence(
                &sequence,
                anchor_row_id,
                anchor_member_index,
                anchor_file_id,
                &[],
            )?;
            Ok(ResolvedMediaSequenceAnchor {
                window: MediaSequenceWindow {
                    sequence,
                    source: Some(Box::new(MediaSequenceSource::Search { query_text, scope })),
                    prev_cursor: None,
                    next_cursor,
                    has_prev_page: false,
                    has_next_page,
                },
                group_index,
                member_index,
            })
        }
        MediaSequenceSource::Directory {
            view_id,
            mount,
            directory_key,
            scope,
        } => {
            let mut after = String::new();
            let mut items = Vec::new();
            let mut next_cursor = None;
            let mut has_next_page = false;
            let need_anchor = anchor_row_id.is_some() || anchor_file_id.is_some();
            for _ in 0..MAX_SEQUENCE_DISCOVERY_PAGES {
                let page = library
                    .view_store()
                    .page_directory_for_display(
                        mount.view_item_id.clone(),
                        ViewPageRequest {
                            view: mount.view_ref.clone(),
                            directory: directory_key.clone(),
                            generation: Some(mount.generation.clone()),
                            after: after.clone(),
                            limit,
                        },
                    )
                    .await
                    .map_err(map_media_connect_error)?;
                items.extend(directory_page_to_media_targets(
                    session_id,
                    query_generation,
                    &page,
                ));
                has_next_page = page.has_more && !page.through.is_empty();
                next_cursor = has_next_page.then_some(page.through.clone());
                let found_exact = if need_anchor {
                    let candidate = MediaSequence::Flat {
                        items: items.clone(),
                    };
                    locate_anchor_in_sequence(
                        &candidate,
                        anchor_row_id,
                        anchor_member_index,
                        anchor_file_id,
                        &[],
                    )
                    .is_ok()
                } else {
                    !items.is_empty()
                };
                if found_exact || !has_next_page {
                    break;
                }
                if page.through == after {
                    break;
                }
                after = page.through;
            }
            let sequence = if items.is_empty() {
                MediaSequence::Empty
            } else {
                MediaSequence::Flat { items }
            };
            let (group_index, member_index) = locate_anchor_in_sequence(
                &sequence,
                anchor_row_id,
                anchor_member_index,
                anchor_file_id,
                &[],
            )?;
            Ok(ResolvedMediaSequenceAnchor {
                window: MediaSequenceWindow {
                    sequence,
                    source: Some(Box::new(MediaSequenceSource::Directory {
                        view_id,
                        mount,
                        directory_key,
                        scope,
                    })),
                    prev_cursor: None,
                    next_cursor,
                    has_prev_page: false,
                    has_next_page,
                },
                group_index,
                member_index,
            })
        }
        MediaSequenceSource::SimilarCluster {
            cluster_id,
            scope,
            read_version,
        } => {
            let resolved = resolve_similar_cluster_members_prefer_store(
                library,
                &cluster_id,
                &scope,
                read_version.as_ref(),
                None,
            )
            .await
            .map_err(map_media_connect_error)?;
            let members: Vec<SimilarMediaEntry> = resolved
                .members
                .iter()
                .map(|m| {
                    let row_id = format!("sim:{}:{}", m.cluster.cluster_id, m.file_id);
                    similar_member_to_entry(session_id, query_generation, row_id, m)
                })
                .collect();
            let sequence = if members.is_empty() {
                MediaSequence::Empty
            } else {
                MediaSequence::SimilarClusters {
                    clusters: vec![SimilarClusterMediaGroup {
                        cluster_id: resolved.cluster.cluster_id,
                        cluster_key: resolved.cluster.cluster_key,
                        members,
                    }],
                }
            };
            let (group_index, member_index) = locate_anchor_in_sequence(
                &sequence,
                anchor_row_id,
                anchor_member_index,
                anchor_file_id,
                &[],
            )?;
            Ok(ResolvedMediaSequenceAnchor {
                window: MediaSequenceWindow {
                    sequence,
                    source: Some(Box::new(MediaSequenceSource::SimilarCluster {
                        cluster_id,
                        scope,
                        read_version: Some(resolved.read_version),
                    })),
                    prev_cursor: None,
                    next_cursor: None,
                    has_prev_page: false,
                    has_next_page: false,
                },
                group_index,
                member_index,
            })
        }
    }
}

/// Fetch one adjacent boundary page for a `MediaStageSession`'s `MediaSequenceSource`.
pub async fn fetch_media_sequence_boundary(
    library: &Library,
    session_id: &str,
    query_generation: u64,
    source: &MediaSequenceSource,
    direction: SequenceContinuationDirection,
    cursor: Option<String>,
    page_limit: u32,
) -> Result<SequenceBoundaryPage, UiError> {
    let limit = page_limit.clamp(1, 128);
    match source {
        MediaSequenceSource::View {
            spec,
            scope,
            read_version,
            ..
        }
        | MediaSequenceSource::Batch {
            spec,
            scope,
            read_version,
            ..
        } => {
            let Some(cursor) = cursor else {
                return Ok(SequenceBoundaryPage {
                    page: MediaSequence::Empty,
                    prev_cursor: None,
                    next_cursor: None,
                    has_more_in_direction: false,
                });
            };
            let req = ViewQueryRequest {
                scope: scope.clone(),
                cursor: Some(cursor),
                anchor: None,
                expected_read_version: read_version.clone(),
                limit,
            };
            let page = query_view_page_prefer_store(library, spec, req, &[])
                .await
                .map_err(map_media_connect_error)?;
            let has_more_in_direction = match direction {
                SequenceContinuationDirection::Prev => page.has_previous,
                SequenceContinuationDirection::Next => page.has_more,
            };
            Ok(SequenceBoundaryPage {
                page: build_media_sequence_from_page(session_id, query_generation, &page),
                prev_cursor: page.prev_cursor,
                next_cursor: page.next_cursor,
                has_more_in_direction,
            })
        }
        MediaSequenceSource::Search { query_text, scope } => {
            if direction == SequenceContinuationDirection::Prev {
                return Ok(SequenceBoundaryPage {
                    page: MediaSequence::Empty,
                    prev_cursor: None,
                    next_cursor: None,
                    has_more_in_direction: false,
                });
            }
            let Some(after) = cursor else {
                return Ok(SequenceBoundaryPage {
                    page: MediaSequence::Empty,
                    prev_cursor: None,
                    next_cursor: None,
                    has_more_in_direction: false,
                });
            };
            let page = library
                .catalog()
                .search(SearchRequest {
                    text: query_text.clone(),
                    scope: scope.clone(),
                    predicate: ItemPredicate::default(),
                    after,
                    limit,
                })
                .await
                .map_err(UiError::from)?;
            let groups =
                search_hits_to_work_groups(library, session_id, query_generation, scope, &page)
                    .await?;
            let seq = if groups.is_empty() {
                MediaSequence::Empty
            } else {
                MediaSequence::Works { groups }
            };
            Ok(SequenceBoundaryPage {
                page: seq,
                prev_cursor: None,
                next_cursor: page.next.clone(),
                has_more_in_direction: page.next.is_some(),
            })
        }
        MediaSequenceSource::Directory {
            mount,
            directory_key,
            ..
        } => {
            if direction == SequenceContinuationDirection::Prev {
                return Ok(SequenceBoundaryPage {
                    page: MediaSequence::Empty,
                    prev_cursor: None,
                    next_cursor: None,
                    has_more_in_direction: false,
                });
            }
            let Some(after) = cursor else {
                return Ok(SequenceBoundaryPage {
                    page: MediaSequence::Empty,
                    prev_cursor: None,
                    next_cursor: None,
                    has_more_in_direction: false,
                });
            };
            let page = library
                .view_store()
                .page_directory_for_display(
                    mount.view_item_id.clone(),
                    ViewPageRequest {
                        view: mount.view_ref.clone(),
                        directory: directory_key.clone(),
                        generation: Some(mount.generation.clone()),
                        after,
                        limit,
                    },
                )
                .await
                .map_err(map_media_connect_error)?;
            let items = directory_page_to_media_targets(session_id, query_generation, &page);
            let seq = if items.is_empty() {
                MediaSequence::Empty
            } else {
                MediaSequence::Flat { items }
            };
            Ok(SequenceBoundaryPage {
                page: seq,
                prev_cursor: None,
                next_cursor: page.has_more.then_some(page.through),
                has_more_in_direction: page.has_more,
            })
        }
        MediaSequenceSource::SimilarCluster { .. } => Ok(SequenceBoundaryPage {
            page: MediaSequence::Empty,
            prev_cursor: None,
            next_cursor: None,
            has_more_in_direction: false,
        }),
    }
}

/// Bridge a `MediaStageFact::SequenceBoundaryRequested` into the matching `MediaStageIntent`
/// (`ApplySequenceBoundary` or `SequenceBoundaryFailed`) by querying `library`.
pub async fn fulfill_media_stage_boundary_request(
    library: &Library,
    session_id: &str,
    query_generation: u64,
    fact: &MediaStageFact,
    page_limit: u32,
) -> Option<MediaStageIntent> {
    let MediaStageFact::SequenceBoundaryRequested {
        request_id,
        direction,
        source,
        cursor,
        ..
    } = fact
    else {
        return None;
    };
    Some(
        match fetch_media_sequence_boundary(
            library,
            session_id,
            query_generation,
            source,
            *direction,
            cursor.clone(),
            page_limit,
        )
        .await
        {
            Ok(boundary) => MediaStageIntent::ApplySequenceBoundary {
                request_id: *request_id,
                direction: *direction,
                page: boundary.page,
                prev_cursor: boundary.prev_cursor,
                next_cursor: boundary.next_cursor,
                has_more_in_direction: boundary.has_more_in_direction,
            },
            Err(error) => MediaStageIntent::SequenceBoundaryFailed {
                request_id: *request_id,
                direction: *direction,
                error,
            },
        },
    )
}

fn project_search_rating(row: &mut ViewRow, rating100: Option<i64>, version: Option<ItemVersion>) {
    row.current_rating100 = rating100;
    row.work_version = version;
    row.fields.push(RowFieldValue {
        key: "search.rating100".into(),
        format: FieldFormat::Rating,
        value: rating100.map_or(FieldDisplayValue::Empty, |value| {
            FieldDisplayValue::Rating100 { value }
        }),
    });
}

/// Hydrate a `SearchPage` into a `ResidentPage` with populated `media_ref`, primary
/// representation bindings, authoritative `current_rating100`, and consistent `work_version`,
/// failing closed on remote `Unimplemented` (`UiErrorCode::Unsupported`) without swallowing it (G04).
pub async fn try_hydrate_search_page_to_resident(
    library: &Library,
    scope: &ItemQueryScope,
    page: &SearchPage,
    has_previous: bool,
) -> Result<ResidentPage, UiError> {
    let snapshot_version = read_matching_item_version(library, &page.version).await;
    let mut rows = Vec::with_capacity(page.hits.len());
    for hit in &page.hits {
        let mut row = project_search_hit_row(hit);
        match hit.kind {
            SearchKind::Work => {
                let resolved = match resolve_work_members_prefer_store(
                    library,
                    &hit.item_id,
                    scope,
                    Some(&page.version),
                    None,
                )
                .await
                {
                    Ok(r) => Some(r),
                    Err(err) if err.code == ErrorCode::Unimplemented => {
                        return Err(UiError::unsupported(err.to_string()));
                    }
                    Err(_) => match resolve_work_members_prefer_store(
                        library,
                        &hit.item_id,
                        scope,
                        None,
                        None,
                    )
                    .await
                    {
                        Ok(r) => Some(r),
                        Err(err) if err.code == ErrorCode::Unimplemented => {
                            return Err(UiError::unsupported(err.to_string()));
                        }
                        Err(_) => None,
                    },
                };
                if let Some(resolved) = resolved {
                    let first = select_primary_work_member(&resolved.members);
                    let cover = resolved
                        .cover
                        .as_ref()
                        .or_else(|| first.map(|m| &m.primary_representation));
                    if let Some(rep) = cover {
                        row.media_ref = Some(MediaRef {
                            file_id: rep.file_id.clone(),
                            expected_hash: rep.file.hash.clone(),
                            expected_size: rep.file.size,
                            media_type: rep.file.media_type.clone(),
                            media_kind: MediaItemKind::from_hint(
                                first.and_then(|m| m.media_kind.as_deref()),
                                Some(rep.file.media_type.as_str()),
                            ),
                            width: first.and_then(|m| m.width),
                            height: first.and_then(|m| m.height),
                            duration_ms: first.and_then(|m| m.duration_ms),
                        });
                    }
                    if let Some(m) = first {
                        row.binding = Some(RowBinding {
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
                    }
                    project_search_rating(&mut row, resolved.rating100, snapshot_version.clone());
                }
            }
            SearchKind::File => {
                let hit_resolved = match library
                    .catalog()
                    .resolve_search_hit_checked(hit, scope, None, None)
                    .await
                {
                    Ok(v) => Some(v),
                    Err(err) if err.code == ErrorCode::Unimplemented => {
                        return Err(UiError::unsupported(err.to_string()));
                    }
                    Err(_) => None,
                };
                if let Some(ResolvedSearchHit::File {
                    file_id,
                    file,
                    work_bindings,
                    ..
                }) = hit_resolved
                {
                    let single_work = (work_bindings.len() == 1).then(|| &work_bindings[0]);
                    row.media_ref = Some(MediaRef {
                        file_id: file_id.clone(),
                        expected_hash: file.hash.clone(),
                        expected_size: file.size,
                        media_type: file.media_type.clone(),
                        media_kind: MediaItemKind::from_hint(
                            single_work.and_then(|wb| wb.media_role.as_deref()),
                            Some(file.media_type.as_str()),
                        ),
                        width: None,
                        height: None,
                        duration_ms: None,
                    });
                    if let Some(wb) = single_work {
                        row.work_id = Some(wb.work_id.clone());
                        project_search_rating(&mut row, wb.rating100, snapshot_version.clone());
                    }
                    if let Some(binding) = &mut row.binding {
                        binding.file_id = Some(file_id);
                        binding.expected_hash = Some(file.hash);
                        binding.expected_size = Some(file.size);
                        if let Some(wb) = single_work {
                            binding.artifact_id = Some(wb.artifact_id.clone());
                            binding.binding_id = Some(wb.binding_id.clone());
                        }
                    }
                } else if let Ok(item) = library.get(hit.item_id.clone()).await
                    && let Some(item_file) = item.summary.file
                {
                    let kind_hint = item.properties.get(MEDIA_KIND).and_then(Value::as_str);
                    row.media_ref = Some(MediaRef {
                        file_id: item.summary.id.clone(),
                        expected_hash: item_file.hash.clone(),
                        expected_size: item_file.size,
                        media_type: item_file.media_type.clone(),
                        media_kind: MediaItemKind::from_hint(
                            kind_hint,
                            Some(item_file.media_type.as_str()),
                        ),
                        width: None,
                        height: None,
                        duration_ms: None,
                    });
                    if let Some(binding) = &mut row.binding {
                        binding.file_id = Some(item.summary.id);
                        binding.expected_hash = Some(item_file.hash);
                        binding.expected_size = Some(item_file.size);
                    }
                }
            }
            _ => {}
        }
        rows.push(row);
    }
    Ok(ResidentPage {
        sections: Vec::new(),
        rows,
        next_cursor: page.next.clone(),
        prev_cursor: None,
        has_more: page.next.is_some(),
        has_previous,
        verified_definition_version: None,
    })
}

/// Hydrate a `SearchPage` into a `ResidentPage` (prefer `try_hydrate_search_page_to_resident`
/// to propagate remote `Unsupported` errors cleanly).
pub async fn hydrate_search_page_to_resident(
    library: &Library,
    scope: &ItemQueryScope,
    page: &SearchPage,
    has_previous: bool,
) -> ResidentPage {
    try_hydrate_search_page_to_resident(library, scope, page, has_previous)
        .await
        .unwrap_or_else(|_| project_search_page_to_resident(page, has_previous))
}

/// Project a `SearchPage` into a `ResidentPage`.
pub fn project_search_page_to_resident(page: &SearchPage, has_previous: bool) -> ResidentPage {
    let rows = page.hits.iter().map(project_search_hit_row).collect();
    ResidentPage {
        sections: Vec::new(),
        rows,
        next_cursor: page.next.clone(),
        prev_cursor: None,
        has_more: page.next.is_some(),
        has_previous,
        verified_definition_version: None,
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
        highlighted_member_ids: Vec::new(),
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
        current_rating100: None,
        work_version: None,
    }
}

/// Project a directory `ViewPage` into `ViewRow`s preserving distinct `EntryIdentity` for aliases.
pub fn project_directory_page_to_rows(page: &ViewPage) -> Vec<ViewRow> {
    page.entries.iter().map(project_directory_entry).collect()
}

fn project_directory_entry(entry: &ViewEntry) -> ViewRow {
    let identity_token =
        serde_json::to_string(&entry.identity).unwrap_or_else(|_| entry.name.clone());
    let row_id = format!("dir:{}", blake3::hash(identity_token.as_bytes()).to_hex());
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
            highlighted_member_ids: Vec::new(),
            available_actions: vec![AvailableAction {
                key: "item.open".into(),
                scope: ActionScope::Row,
                enabled: true,
                disabled_reason: None,
                input: None,
            }],
            current_rating100: None,
            work_version: None,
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
                media_kind: MediaItemKind::from_directory_file(&entry.name, &f.media_type),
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
                highlighted_member_ids: Vec::new(),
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
                current_rating100: None,
                work_version: None,
            }
        }
    }
}

async fn walk_directory_subroot(
    library: &Library,
    ref_id: &str,
    plan: &trove_core::library::views::ViewPlan,
    base_root: trove_core::library::views::DirectoryKey,
    components: &[String],
) -> Result<trove_core::library::views::DirectoryKey, ConnectError> {
    if components.is_empty() {
        return Ok(base_root);
    }
    if base_root == plan.root {
        return library.view_store().resolve_subroot(plan, components).await;
    }
    let mut dir = base_root;
    for component in components {
        let lookup = library
            .view_store()
            .lookup_mount(
                ref_id.to_owned(),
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
    Ok(dir)
}

async fn open_directory_mount_context(
    library: &Library,
    view_id: &str,
    spec: &ViewSpec,
) -> Result<DirectoryMountContext, ConnectError> {
    // 1. Only probe `open_mount_effective_root(view_id)` when `view_id` is a valid UUID!
    // Passing non-UUID built-in aliases (`native`, `imported-file`, `stash`) to `get_item`
    // fails in `weft-storage` with `InvalidArgument`.
    if ViewReference::is_valid_uuid(view_id) {
        match library
            .view_store()
            .open_mount_effective_root(view_id.to_owned(), None)
            .await
        {
            Ok((plan, effective_root)) => {
                return Ok(DirectoryMountContext {
                    view_item_id: view_id.to_owned(),
                    effective_root,
                    view_ref: plan.definition.identity,
                    generation: plan.generation,
                });
            }
            Err(err)
                if !matches!(
                    err.code,
                    ErrorCode::NotFound | ErrorCode::FailedPrecondition
                ) =>
            {
                return Err(err);
            }
            Err(_) => {}
        }
    }

    // 2. Resolve target persisted mount UUID + desired subroot from either `spec.source`
    // or built-in sidebar alias lookup against `ViewStore::list`.
    let (source_ref_id, source_subroot) = match &spec.source {
        ViewSource::Directory { view_id, subroot } => (view_id.as_deref(), subroot.clone()),
        _ => {
            return Err(ConnectError::failed_precondition(
                "view is not backed by a directory source",
            ));
        }
    };

    let alias_hint = BuiltinViewAlias::from_alias(view_id)
        .or_else(|| source_ref_id.and_then(BuiltinViewAlias::from_alias))
        .or_else(|| BuiltinViewAlias::from_alias(&spec.name));

    let (ref_id, desired_subroot) = if let Some(explicit_ref) = source_ref_id
        && ViewReference::is_valid_uuid(explicit_ref)
    {
        (explicit_ref.to_owned(), source_subroot)
    } else if let Some(alias) = alias_hint {
        let persisted = list_persisted_views(library).await?;
        let target_record = if let Some(tagged) = find_tagged_builtin_view(library, alias).await? {
            Some(tagged)
        } else if let Some(canonical) = match_canonical_builtin_mount(&persisted, alias) {
            Some(canonical.clone())
        } else if let Some(native_tagged) =
            find_tagged_builtin_view(library, BuiltinViewAlias::Native).await?
        {
            Some(native_tagged)
        } else {
            match_canonical_builtin_mount(&persisted, BuiltinViewAlias::Native).cloned()
        }
        .ok_or_else(|| {
            ConnectError::not_found(format!(
                "no persisted directory mount found for built-in alias `{}`",
                alias.canonical_id()
            ))
        })?;
        let subroot = if alias == BuiltinViewAlias::ImportedFile && is_imported_root(&target_record)
        {
            Vec::new()
        } else if source_subroot.is_empty() {
            alias.default_subroot()
        } else {
            source_subroot
        };
        (target_record.item_id, subroot)
    } else {
        return Err(ConnectError::not_found(format!(
            "directory view reference `{view_id}` could not be resolved to a persisted mount UUID"
        )));
    };

    let (_, base_subroot) = library
        .view_store()
        .resolve_mount_spec(ref_id.clone(), None)
        .await?;
    let (plan, base_root) = library
        .view_store()
        .open_mount_effective_root(ref_id.clone(), None)
        .await?;

    // Unregistered sources are automatically grouped by source ID at the native root.
    // Registered source trees use the provider's escaped directory boundary.
    let desired_subroot = if view_id == BuiltinViewAlias::Stash.canonical_id()
        && base_subroot.is_empty()
        && desired_subroot == BuiltinViewAlias::Stash.default_subroot()
        && plan.definition.identity.id == trove_core::library::views::presets::NATIVE_VIEW
        && !plan.definition.providers.iter().any(|p| p.id == "stash")
    {
        vec!["stash".to_owned()]
    } else {
        desired_subroot
    };

    // Deduplicate already-applied mount subroots (e.g., `["imported-files"]` or
    // `["local", "imported-files"]` or `["Stash %2F", "data"]`) so we never double-walk!
    let effective_root = if desired_subroot.is_empty()
        || desired_subroot == base_subroot
        || (!base_subroot.is_empty() && base_subroot.ends_with(&desired_subroot))
    {
        base_root
    } else if !base_subroot.is_empty() && desired_subroot.starts_with(&base_subroot) {
        let suffix = &desired_subroot[base_subroot.len()..];
        walk_directory_subroot(library, &ref_id, &plan, base_root, suffix).await?
    } else {
        match walk_directory_subroot(library, &ref_id, &plan, base_root.clone(), &desired_subroot)
            .await
        {
            Ok(dir) => dir,
            Err(err)
                if err.code == ErrorCode::NotFound
                    && alias_hint == Some(BuiltinViewAlias::ImportedFile)
                    && desired_subroot == ["imported-files"] =>
            {
                let local_subroot = vec!["local".to_owned(), "imported-files".to_owned()];
                walk_directory_subroot(library, &ref_id, &plan, base_root, &local_subroot).await?
            }
            Err(err) => return Err(err),
        }
    };

    plan.check_generation(&library.state().await?)?;
    Ok(DirectoryMountContext {
        view_item_id: ref_id,
        effective_root,
        view_ref: plan.definition.identity,
        generation: plan.generation,
    })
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
    // Uses the unified `resolve_work_members_prefer_store` + `order_work_artifacts` +
    // `select_primary_work_member` ordering so row projection and open verification NEVER disagree!
    let is_work_row =
        work_id.is_some() && (member_index.is_some() || item_id.as_deref() == work_id.as_deref());
    if is_work_row && let Some(wid) = work_id.clone() {
        let mut resolved =
            resolve_work_members_prefer_store(library, &wid, &scope, read_version.as_ref(), None)
                .await
                .map_err(map_media_connect_error)?;
        order_work_artifacts(&mut resolved.members, |m| {
            (m.page_ordinal, m.latest_import_ms, m.artifact_id.as_str())
        });
        let idx = member_index.unwrap_or(0);
        let member = if idx == 0 {
            select_primary_work_member(&resolved.members)
        } else {
            resolved.members.get(idx)
        };
        let Some(member) = member else {
            return Err(UiError::not_found(format!(
                "work `{}` has no media member at index {idx}",
                resolved.work_id
            )));
        };
        let rep = &member.primary_representation;
        // If resolving the primary member pinned on the row, verify exact binding/file identity.
        if idx == 0
            && let Some(pinned) = &binding
        {
            if let Some(expected_file_id) = &pinned.file_id
                && rep.file_id != *expected_file_id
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
                && rep.binding_id != *expected_binding_id
            {
                return Err(UiError::version_changed(
                    "work representation binding changed since row was rendered",
                ));
            }
            if let Some(expected_hash) = &pinned.expected_hash
                && rep.file.hash != *expected_hash
            {
                return Err(UiError::version_changed(
                    "file content hash changed since row was rendered",
                ));
            }
            if let Some(expected_size) = pinned.expected_size
                && rep.file.size != expected_size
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
                resolved.title
            } else {
                member.artifact_title.clone()
            },
            work_id: Some(resolved.work_id),
            artifact_id: Some(member.artifact_id.clone()),
            binding_id: Some(rep.binding_id.clone()),
            file_id: rep.file_id.clone(),
            expected_hash: rep.file.hash.clone(),
            expected_size: rep.file.size,
            alias_occurrence: binding.and_then(|b| b.alias_occurrence),
            media_kind: MediaItemKind::from_hint(
                member.media_kind.as_deref(),
                Some(rep.file.media_type.as_str()),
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

fn resolve_target_random_rule_index(
    spec: &ViewSpec,
    order_index: usize,
    target_rule_key: Option<&str>,
    target_scope: Option<&[String]>,
    expected_seed: Option<&str>,
) -> Result<usize, UiError> {
    let rules = crate::view_session::random_order_rules_for_spec(spec);
    if target_rule_key.is_some() || target_scope.is_some() || expected_seed.is_some() {
        let mut matches = Vec::new();
        for rule in &rules {
            let OrderKind::Random { seed } = &spec.query.orders[rule.order_index].kind else {
                continue;
            };
            if let Some(req_key) = target_rule_key
                && rule.rule_key != req_key
            {
                continue;
            }
            if let Some(req_scope) = target_scope
                && rule.scope.as_slice() != req_scope
            {
                continue;
            }
            if let Some(req_seed) = expected_seed
                && seed != req_seed
            {
                continue;
            }
            matches.push(rule.order_index);
        }
        return match matches.as_slice() {
            [idx] => {
                if *idx != order_index && target_rule_key.is_some() {
                    return Err(UiError::conflict(
                        "target random order rule position changed concurrently; reload before re-randomizing",
                    ));
                }
                Ok(*idx)
            }
            [] => Err(UiError::conflict(
                "target random order rule no longer matches persisted view definition; reload before re-randomizing",
            )),
            _ => {
                if matches.contains(&order_index) {
                    Ok(order_index)
                } else {
                    Err(UiError::conflict(
                        "multiple random order rules match without a unique stable identity; reload before re-randomizing",
                    ))
                }
            }
        };
    }

    let Some(rule) = spec.query.orders.get(order_index) else {
        return Err(UiError::invalid_argument(format!(
            "random order_index {order_index} is out of bounds"
        )));
    };
    if !matches!(rule.kind, OrderKind::Random { .. }) {
        return Err(UiError::invalid_argument(format!(
            "order_index {order_index} is not a random order rule"
        )));
    }
    Ok(order_index)
}

/// Seamlessly re-anchor a search continuation (`Next` or `Prev`) onto the fresh search index
/// generation after an in-place mutation (such as rating a Work during active search) invalidated
/// the previous cursor with `ErrorCode::Aborted`, without dropping hits or scrambling order (A06/F02).
async fn reanchor_search_page(
    library: &Library,
    text: &str,
    scope: &ItemQueryScope,
    direction: &PageRequestDirection,
    limit: u32,
    reanchor_after_row_id: Option<&str>,
    reanchor_page_index: Option<usize>,
) -> Result<SearchPage, ConnectError> {
    let mut after = String::new();
    match direction {
        PageRequestDirection::Next => {
            let Some(anchor_row_id) = reanchor_after_row_id else {
                return Err(ConnectError::aborted(
                    "search cursor expired without re-anchor row",
                ));
            };
            let mut return_next_page = false;
            for _ in 0..MAX_SEQUENCE_DISCOVERY_PAGES {
                let page = library
                    .catalog()
                    .search(SearchRequest {
                        text: text.to_owned(),
                        scope: scope.clone(),
                        predicate: ItemPredicate::default(),
                        after: after.clone(),
                        limit,
                    })
                    .await?;
                if return_next_page {
                    return Ok(page);
                }
                if let Some(pos) = page
                    .hits
                    .iter()
                    .position(|h| format!("search:{:?}:{}", h.kind, h.item_id) == anchor_row_id)
                {
                    if pos + 1 < page.hits.len() {
                        return Ok(SearchPage {
                            hits: page.hits[pos + 1..].to_vec(),
                            ..page
                        });
                    }
                    // Anchor was the exact trailing hit of this page -> fetch the very next page!
                    let Some(next_cursor) = page.next.clone().filter(|c| !c.is_empty()) else {
                        return Ok(SearchPage {
                            hits: Vec::new(),
                            next: None,
                            ..page
                        });
                    };
                    after = next_cursor;
                    return_next_page = true;
                    continue;
                }
                let Some(next_cursor) = page.next.clone().filter(|c| !c.is_empty()) else {
                    return Err(ConnectError::aborted(
                        "search continuation anchor not found on refreshed index",
                    ));
                };
                if next_cursor == after {
                    return Err(ConnectError::aborted(
                        "search continuation cursor stalled during re-anchor",
                    ));
                }
                after = next_cursor;
            }
            Err(ConnectError::aborted(
                "search re-anchor exceeded discovery page budget",
            ))
        }
        PageRequestDirection::Prev => {
            let target_idx = reanchor_page_index.unwrap_or(0);
            for idx in 0..=target_idx {
                let page = library
                    .catalog()
                    .search(SearchRequest {
                        text: text.to_owned(),
                        scope: scope.clone(),
                        predicate: ItemPredicate::default(),
                        after: after.clone(),
                        limit,
                    })
                    .await?;
                if idx == target_idx {
                    return Ok(page);
                }
                let Some(next_cursor) = page.next.clone().filter(|c| !c.is_empty()) else {
                    return Ok(page);
                };
                after = next_cursor;
            }
            unreachable!("target_idx inclusive loop always returns")
        }
        _ => Err(ConnectError::aborted(
            "unexpected direction for search re-anchor",
        )),
    }
}

/// Execute one `ViewWork` command against a live `trove_core::library::Library`.
pub async fn execute_view_work(library: &Library, work: ViewWork) -> ViewReply {
    // Bound a single browse operation, including its internal reads. Never time
    // out a mutation or turn an uncertain write into a retryable page error.
    let timeout_error = || UiError::new(UiErrorCode::DeadlineExceeded, "view read timed out");
    let deadline = std::time::Duration::from_secs(120);
    // Keep the large query future off the executor stack, including inside the timer.
    let read = |work| Box::pin(run_view_work(library, work));
    match &work {
        ViewWork::QueryPage {
            generation,
            direction,
            ..
        }
        | ViewWork::ExecuteSearch {
            generation,
            direction,
            ..
        } => {
            let (generation, direction) = (*generation, direction.clone());
            weft_core::timeout(deadline, read(work))
                .await
                .unwrap_or_else(|_| ViewReply::Failed {
                    generation,
                    direction: Some(direction),
                    error: timeout_error(),
                })
        }
        ViewWork::LoadColumnPage {
            column_index,
            column_generation,
            ..
        } => {
            let (column_index, column_generation) = (*column_index, *column_generation);
            weft_core::timeout(deadline, read(work))
                .await
                .unwrap_or_else(|_| ViewReply::ColumnFailed {
                    column_index,
                    column_generation,
                    error: timeout_error(),
                })
        }
        _ => read(work).await,
    }
}

async fn run_view_work(library: &Library, work: ViewWork) -> ViewReply {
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
            directory_key,
            batch_member_ids,
            ..
        } => {
            if matches!(spec.source, ViewSource::Directory { .. }) {
                // Only reuse an existing mount generation for same-snapshot continuation (`Next`/`Prev`);
                // ALWAYS open a fresh mount generation on `Initial`/`Relocate` refresh so deep
                // directory refreshes & search exits never fail on a stale generation (A02/A06)!
                let is_refresh = matches!(
                    direction,
                    PageRequestDirection::Initial | PageRequestDirection::Relocate { .. }
                );
                let mount = match (is_refresh, directory_mount) {
                    (false, Some(existing)) => *existing,
                    _ => match open_directory_mount_context(library, &view_id, &spec).await {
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
                };
                let target_directory =
                    directory_key.unwrap_or_else(|| mount.effective_root.clone());
                let req = ViewPageRequest {
                    view: mount.view_ref.clone(),
                    directory: target_directory,
                    generation: Some(mount.generation.clone()),
                    after: cursor.unwrap_or_default(),
                    limit,
                };
                return match library
                    .view_store()
                    .page_directory_for_display(mount.view_item_id.clone(), req)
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
                            verified_definition_version: None,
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
            match query_view_page_with_consistent_version(library, &spec, req, &requested_fields)
                .await
            {
                Ok((page, snapshot_version)) => {
                    let anchor_row_id = page
                        .anchor_index
                        .and_then(|idx| page.rows.get(idx))
                        .map(|r| r.row_id.clone());
                    let mut resident = project_query_page_to_resident_with_context_and_version(
                        &spec,
                        &page,
                        &requested_fields,
                        &batch_member_ids,
                        snapshot_version.as_ref(),
                    );
                    // On initial/relocate loads of a persisted `trove:view`, attach its
                    // spec-verified OCC `definition_version` when the stored spec matches
                    // verbatim so sessions opened via `start()` or `ViewSession::new()` ALSO
                    // enforce real OCC on subsequent `ReRandomize` (G02/G03)!
                    if matches!(
                        direction,
                        PageRequestDirection::Initial | PageRequestDirection::Relocate { .. }
                    ) && let Ok(ViewReference::PersistedItem { item_id }) =
                        ViewReference::parse(&view_id)
                        && let Ok((rec, ver)) = read_consistent_view_record(library, &item_id).await
                        && rec.spec == *spec
                    {
                        resident.verified_definition_version = Some(ver);
                    }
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
        ViewWork::ReRandomizeView {
            view_id,
            generation,
            command_id,
            spec: _caller_spec,
            order_index,
            target_rule_key,
            target_scope,
            expected_seed,
            expected_version,
            new_seed,
            scope,
            limit,
            display_fields,
            ..
        } => {
            let parsed_ref = match ViewReference::parse(&view_id) {
                Ok(r) => r,
                Err(error) => {
                    return ViewReply::ReRandomizeFailed {
                        generation,
                        command_id,
                        error,
                    };
                }
            };

            // Strictly resolve existing record vs verified-absent built-in preset.
            // NEVER swallow PermissionDenied/Unavailable errors as absent, and NEVER persist
            // or enable any caller-supplied `mount` spec via re-randomize!
            enum ReRandomizeTarget {
                ExistingItem(String),
                MissingBuiltin {
                    alias: BuiltinViewAlias,
                    canonical_spec: Box<ViewSpec>,
                },
            }

            let target = match parsed_ref {
                ViewReference::PersistedItem { item_id } => {
                    ReRandomizeTarget::ExistingItem(item_id)
                }
                ViewReference::BuiltinAlias { alias } => {
                    match resolve_view_reference(library, alias.canonical_id()).await {
                        Ok(resolved) => match resolved.persisted_item_id {
                            Some(existing_id) => ReRandomizeTarget::ExistingItem(existing_id),
                            None => ReRandomizeTarget::MissingBuiltin {
                                alias,
                                canonical_spec: Box::new(resolved.spec),
                            },
                        },
                        Err(error) => {
                            return ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error,
                            };
                        }
                    }
                }
                ViewReference::Batch { run_command_id } => {
                    return ViewReply::ReRandomizeFailed {
                        generation,
                        command_id,
                        error: UiError::failed_precondition(format!(
                            "ephemeral batch view `batch:{run_command_id}` cannot persist re-randomization"
                        )),
                    };
                }
            };

            let (persisted_view_id, updated_spec, rerandomized_scope, new_version) = match target {
                ReRandomizeTarget::ExistingItem(existing_id) => {
                    // Enforce OCC (`expected_version`) AND stable random rule identity
                    // (`target_rule_key`, `target_scope`, `expected_seed`) so concurrent
                    // rule reordering NEVER mutates the wrong random layer (G02/G03)!
                    let (mut record, live_version) =
                        match read_consistent_view_record(library, &existing_id).await {
                            Ok(pair) => pair,
                            Err(error) => {
                                return ViewReply::ReRandomizeFailed {
                                    generation,
                                    command_id,
                                    error,
                                };
                            }
                        };
                    let Some(req_version) = expected_version.as_ref() else {
                        return ViewReply::ReRandomizeFailed {
                            generation,
                            command_id,
                            error: UiError::failed_precondition(
                                "expected_version is required to re-randomize a persisted view; reload view definition first",
                            ),
                        };
                    };
                    if *req_version != live_version {
                        return ViewReply::ReRandomizeFailed {
                            generation,
                            command_id,
                            error: UiError::conflict(
                                "view definition changed concurrently; reload before re-randomizing",
                            ),
                        };
                    }
                    let target_idx = match resolve_target_random_rule_index(
                        &record.spec,
                        order_index,
                        target_rule_key.as_deref(),
                        target_scope.as_deref(),
                        expected_seed.as_deref(),
                    ) {
                        Ok(idx) => idx,
                        Err(error) => {
                            return ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error,
                            };
                        }
                    };
                    let rule = &mut record.spec.query.orders[target_idx];
                    let rule_scope = rule.scope.clone();
                    rule.kind = OrderKind::Random {
                        seed: new_seed.clone(),
                    };
                    if let Err(err) = record.spec.validate() {
                        return ViewReply::ReRandomizeFailed {
                            generation,
                            command_id,
                            error: UiError::from(err),
                        };
                    }
                    let updated_spec = record.spec.clone();
                    match library
                        .view_store()
                        .replace(command_id.clone(), Some(live_version), record)
                        .await
                    {
                        Ok(res) => (
                            Some(existing_id),
                            updated_spec,
                            rule_scope,
                            res.state.applied_version,
                        ),
                        Err(err) if err.code == ErrorCode::Aborted => {
                            return ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error: UiError::conflict(
                                    "view definition changed concurrently while re-randomizing",
                                ),
                            };
                        }
                        Err(err) => {
                            return ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error: UiError::from(err),
                            };
                        }
                    }
                }
                ReRandomizeTarget::MissingBuiltin {
                    alias,
                    canonical_spec,
                } => {
                    // Explicitly strip any mount spec when persisting a missing built-in preset
                    // through re-randomize (mount publication requires explicit editor policy!).
                    let mut canonical_spec = *canonical_spec;
                    canonical_spec.mount = None;
                    let target_idx = match resolve_target_random_rule_index(
                        &canonical_spec,
                        order_index,
                        target_rule_key.as_deref(),
                        target_scope.as_deref(),
                        expected_seed.as_deref(),
                    ) {
                        Ok(idx) => idx,
                        Err(error) => {
                            return ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error,
                            };
                        }
                    };
                    let rule = &mut canonical_spec.query.orders[target_idx];
                    let rule_scope = rule.scope.clone();
                    rule.kind = OrderKind::Random {
                        seed: new_seed.clone(),
                    };
                    if let Err(err) = canonical_spec.validate() {
                        return ViewReply::ReRandomizeFailed {
                            generation,
                            command_id,
                            error: UiError::from(err),
                        };
                    }
                    match persist_builtin_view(
                        library,
                        command_id.clone(),
                        alias,
                        canonical_spec.clone(),
                        true,
                    )
                    .await
                    {
                        Ok((created_id, version)) => {
                            (Some(created_id), canonical_spec, rule_scope, version)
                        }
                        Err(error) => {
                            return ViewReply::ReRandomizeFailed {
                                generation,
                                command_id,
                                error,
                            };
                        }
                    }
                }
            };

            // Persistence SUCCEEDED above! Separate post-persist query refresh errors from durable
            // write failure so callers ALWAYS receive the committed seed & version cleanly.
            let requested_fields = collect_requested_display_fields(&updated_spec, &display_fields);
            let req = ViewQueryRequest {
                scope,
                cursor: None,
                anchor: None,
                expected_read_version: None,
                limit,
            };
            match query_view_page_with_consistent_version(
                library,
                &updated_spec,
                req,
                &requested_fields,
            )
            .await
            {
                Ok((page, snapshot_version)) => {
                    let resident = project_query_page_to_resident_with_context_and_version(
                        &updated_spec,
                        &page,
                        &requested_fields,
                        &[],
                        snapshot_version.as_ref(),
                    );
                    ViewReply::ReRandomized {
                        generation,
                        command_id,
                        persisted_view_id,
                        updated_spec: Box::new(updated_spec),
                        rerandomized_scope,
                        new_seed,
                        new_version,
                        read_version: Some(page.read_version),
                        page: Some(resident),
                        total_rows: Some(page.total_rows),
                        refresh_error: None,
                    }
                }
                Err(err) => ViewReply::ReRandomized {
                    generation,
                    command_id,
                    persisted_view_id,
                    updated_spec: Box::new(updated_spec),
                    rerandomized_scope,
                    new_seed,
                    new_version,
                    read_version: None,
                    page: None,
                    total_rows: None,
                    refresh_error: Some(map_media_connect_error(err)),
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
            reanchor_after_row_id,
            reanchor_page_index,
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
                text: text.clone(),
                scope: scope.clone(),
                predicate: ItemPredicate::default(),
                after: cursor.clone().unwrap_or_default(),
                limit,
            };
            let search_result = match library.catalog().search(req).await {
                Ok(page) => Ok(page),
                Err(err)
                    if err.code == ErrorCode::Aborted
                        && cursor.is_some()
                        && matches!(
                            direction,
                            PageRequestDirection::Next | PageRequestDirection::Prev
                        ) =>
                {
                    // Stale search continuation cursor (e.g. an in-place rating advanced the
                    // search index head during active search): seamlessly re-anchor on the fresh
                    // search generation without dropping hits or scrambling order (A06/F02)!
                    reanchor_search_page(
                        library,
                        &text,
                        &scope,
                        &direction,
                        limit,
                        reanchor_after_row_id.as_deref(),
                        reanchor_page_index,
                    )
                    .await
                }
                Err(err) => Err(err),
            };
            match search_result {
                Ok(page) => {
                    let post_readiness = match library.catalog().search_readiness().await {
                        Ok(r) if r.building => SearchReadinessPhase::Preparing,
                        Ok(r) if !r.index_caught_up => SearchReadinessPhase::CatchingUp,
                        Ok(_) => SearchReadinessPhase::Ready,
                        Err(_) => readiness,
                    };
                    match try_hydrate_search_page_to_resident(library, &scope, &page, has_previous)
                        .await
                    {
                        Ok(resident) => ViewReply::SearchLoaded {
                            generation,
                            direction,
                            readiness: post_readiness,
                            read_version: Some(page.version),
                            page: resident,
                            total_rows: page.total,
                        },
                        Err(error) => ViewReply::Failed {
                            generation,
                            direction: Some(direction),
                            error,
                        },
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
        ViewWork::LoadColumnPage {
            column_index,
            column_generation,
            directory_key,
            directory_mount,
            direction,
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
            let append = matches!(direction, PageRequestDirection::Next);
            let req = ViewPageRequest {
                view: mount.view_ref,
                directory: dir_key,
                generation: Some(mount.generation),
                after: cursor.unwrap_or_default(),
                limit,
            };
            match library
                .view_store()
                .page_directory_for_display(mount.view_item_id, req)
                .await
            {
                Ok(page) => ViewReply::ColumnPageLoaded {
                    column_index,
                    column_generation,
                    direction: Some(direction),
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
            match query_view_page_prefer_store(
                library,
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
        ViewWork::SearchDebounceTimer {
            generation,
            deadline,
            ..
        } => {
            if deadline.delay_ms > 0 {
                rust_runtime::sleep(std::time::Duration::from_millis(deadline.delay_ms)).await;
            }
            ViewReply::SearchDebounceFired { generation }
        }
    }
}

/// Resolve entropy at the SDK boundary. The applied input is safe to replay.
pub fn prepare_view_intent(intent: ViewIntent) -> ViewIntent {
    intent.prepare_random_seed(generate_random_seed)
}

pub fn prepare_editor_intent(
    intent: ViewEditorIntent,
    pending: Option<&PendingSaveAsCommand>,
) -> ViewEditorIntent {
    intent
        .prepare_random_seed(generate_random_seed)
        .prepare_save_as(pending, || uuid::Uuid::now_v7().to_string())
}

/// Live `Engine`-backed `ViewSession` driver bound to an `Arc<Library>` with live change watch.
pub struct LiveViewSession {
    engine: Engine<ViewSession>,
    library: Arc<Library>,
    watch_cancel: CancellationToken,
    watch_task: Option<TaskHandle<()>>,
}

impl Drop for LiveViewSession {
    fn drop(&mut self) {
        self.watch_cancel.cancel();
        if let Some(handle) = self.watch_task.take() {
            handle.cancel();
        }
    }
}

impl LiveViewSession {
    pub fn start(
        session_id: impl Into<String>,
        view_id: impl Into<String>,
        spec: ViewSpec,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let initial = ViewSession::new(session_id, view_id, spec);
        Self::start_session(initial, library)
    }

    /// Start a `LiveViewSession` from a pre-configured `ViewSession` (e.g. with batch context or scope).
    pub fn start_session(initial: ViewSession, library: Arc<Library>) -> Result<Self, ActorError> {
        let driver_lib = library.clone();
        let engine = Engine::start(initial, move |work| {
            let lib = driver_lib.clone();
            async move { execute_view_work(&lib, work).await }
        })?;
        Ok(Self {
            engine,
            library,
            watch_cancel: CancellationToken::new(),
            watch_task: None,
        })
    }

    /// Resolve a view by explicit UUID OR built-in sidebar alias (`native`, `imported-file`,
    /// `stash`, `rated`, `recent_imports`, `similar`, `subscriptions`) and start its `LiveViewSession`.
    pub async fn start_by_ref(
        session_id: impl Into<String>,
        view_ref: &str,
        library: Arc<Library>,
    ) -> Result<Self, UiError> {
        let resolved = resolve_view_reference(&library, view_ref).await?;
        let initial = ViewSession::new(session_id, resolved.view_id, resolved.spec)
            .with_definition_version(resolved.definition_version);
        Self::start_session(initial, library)
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))
    }

    /// Reload a persisted view definition and its consistent `ItemVersion` from the library,
    /// atomically updating this live session's `spec` and `definition_version` (G02/G03).
    pub async fn reload_definition(
        &self,
        view_ref: &str,
    ) -> Result<ResolvedViewReference, UiError> {
        let resolved = resolve_view_reference(&self.library, view_ref).await?;
        self.engine
            .dispatch(ViewIntent::DefinitionVersionedRefreshed {
                view_id: resolved.view_id.clone(),
                spec: Box::new(resolved.spec.clone()),
                rerandomized_scope: None,
                definition_version: resolved.definition_version.clone(),
            })
            .await
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        Ok(resolved)
    }

    /// Start a `LiveViewSession` for a D06 batch result view carrying `batch_member_ids` highlights.
    pub fn start_with_batch_context(
        session_id: impl Into<String>,
        spec: ViewSpec,
        batch_context: BatchViewOpenContext,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let view_id = format!("batch:{}", batch_context.run_command_id);
        let initial = ViewSession::new(session_id, view_id, spec).with_batch_context(batch_context);
        Self::start_session(initial, library)
    }

    /// Enforce or lift a read-only ceiling on this live view session.
    pub async fn set_read_only_ceiling(&self, read_only: bool) -> Result<(), ActorError> {
        self.dispatch(ViewIntent::SetReadOnlyCeiling { read_only })
            .await
    }

    /// Update whether this live view session holds view-definition write authorization.
    pub async fn set_write_authorization(&self, can_write_views: bool) -> Result<(), ActorError> {
        self.dispatch(ViewIntent::SetWriteAuthorization { can_write_views })
            .await
    }

    /// Start watching `Library::watch()` to forward `ExternalChangeObserved` into the session.
    pub fn start_change_watch(&mut self) {
        if self.watch_task.is_some() {
            return;
        }
        let mut stream = self.library.watch();
        let cancel = self.watch_cancel.clone();
        let engine = self.engine.inbox();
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
        self.engine
            .dispatch(prepare_view_intent(intent))
            .await
            .map(drop)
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

/// Propagate a committed rating change (or Undo reversal) across all open `LiveViewSession`s
/// so each session authoritatively refilters/resorts according to its own predicate & order
/// (e.g., removing rated items from `unrated`, inserting/resorting into `rated`, preserving
/// neighbor anchors and active playback).
pub async fn propagate_work_rating_to_views(
    sessions: &[&LiveViewSession],
    work_id: &str,
    new_rating100: Option<i64>,
) -> Result<(), ActorError> {
    propagate_work_rating_with_version_to_views(sessions, work_id, new_rating100, None).await
}

/// Propagate a committed rating change AND its confirmed `ItemVersion` across all open
/// `LiveViewSession`s so in-place search rows also advance `work_version` for subsequent OCC writes.
pub async fn propagate_work_rating_with_version_to_views(
    sessions: &[&LiveViewSession],
    work_id: &str,
    new_rating100: Option<i64>,
    new_version: Option<ItemVersion>,
) -> Result<(), ActorError> {
    for session in sessions {
        session
            .dispatch(ViewIntent::TargetedWorkInvalidatedVersioned {
                work_id: work_id.to_owned(),
                new_rating100,
                new_version: new_version.clone(),
                removed_from_filter: false,
            })
            .await?;
    }
    Ok(())
}

/// Propagate a durable `view.rerandomize` update to all sibling `LiveViewSession`s bound to
/// the same view, atomically propagating `definition_version` so siblings can re-randomize again
/// cleanly without false OCC conflicts (G02/G03).
pub async fn propagate_rerandomize_to_sibling_views(
    sessions: &[&LiveViewSession],
    source_session_id: &str,
    view_id: &str,
    updated_spec: &ViewSpec,
    rerandomized_scope: Vec<String>,
) -> Result<(), ActorError> {
    let resolved_version = if let Some(first) = sessions.first() {
        resolve_view_reference(&first.library, view_id)
            .await
            .ok()
            .and_then(|r| r.definition_version)
    } else {
        None
    };
    propagate_rerandomize_to_sibling_views_with_version(
        sessions,
        source_session_id,
        view_id,
        updated_spec,
        rerandomized_scope,
        resolved_version,
    )
    .await
}

/// Propagate a durable `view.rerandomize` update together with its explicit committed `ItemVersion`
/// to all sibling `LiveViewSession`s bound to the same view (G02/G03).
pub async fn propagate_rerandomize_to_sibling_views_with_version(
    sessions: &[&LiveViewSession],
    source_session_id: &str,
    view_id: &str,
    updated_spec: &ViewSpec,
    rerandomized_scope: Vec<String>,
    new_version: Option<ItemVersion>,
) -> Result<(), ActorError> {
    for session in sessions {
        let Some(snap) = session.snapshot() else {
            continue;
        };
        if snap.view.session_id == source_session_id {
            continue;
        }
        let same_view = snap.view.view_id == view_id
            || (BuiltinViewAlias::from_alias(&snap.view.view_id).is_some()
                && snap.view.source_kind == updated_spec.source.kind()
                && snap.view.title.eq_ignore_ascii_case(&updated_spec.name));
        if same_view {
            session
                .dispatch(ViewIntent::DefinitionVersionedRefreshed {
                    view_id: view_id.to_owned(),
                    spec: Box::new(updated_spec.clone()),
                    rerandomized_scope: Some(rerandomized_scope.clone()),
                    definition_version: new_version.clone(),
                })
                .await?;
        }
    }
    Ok(())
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
            (
                WORK_TAG_RELATION,
                ItemRelationDirection::Outgoing,
                Some(TAG_TYPE),
            ),
            (
                IN_COLLECTION_RELATION,
                ItemRelationDirection::Incoming,
                None,
            ),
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
        if let Ok(mut resolved_members) =
            resolve_work_members_prefer_store(library, work_id, &ItemQueryScope::All, None, None)
                .await
        {
            order_work_artifacts(&mut resolved_members.members, |m| {
                (m.page_ordinal, m.latest_import_ms, m.artifact_id.as_str())
            });
            for m in resolved_members.members {
                let rep = m.primary_representation;
                members.push(InspectorMemberSummary {
                    artifact_id: m.artifact_id,
                    binding_id: rep.binding_id,
                    file_id: rep.file_id,
                    title: if m.artifact_title.is_empty() {
                        item.summary.title.clone()
                    } else {
                        m.artifact_title
                    },
                    media_kind: MediaItemKind::from_hint(
                        m.media_kind.as_deref(),
                        Some(rep.file.media_type.as_str()),
                    ),
                    expected_hash: rep.file.hash,
                    expected_size: rep.file.size,
                });
            }
        } else if let Ok(art_list) = library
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
            value: rating100.map_or(FieldDisplayValue::Empty, |v| FieldDisplayValue::Rating100 {
                value: v,
            }),
        }];
        if let Some(summary) = item
            .properties
            .get(SUMMARY_PROPERTY)
            .and_then(Value::as_str)
        {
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
                        work_bindings.first().and_then(|b| b.media_role.as_deref()),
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
        self.engine.dispatch(intent).await.map(drop)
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

/// Classify a `ConnectError` encountered during receipt reconciliation:
/// - `Aborted` -> `ReconcileOutcome::Conflict`
/// - `Unavailable | DeadlineExceeded | Canceled | Unknown` -> `ReconcileOutcome::Unknown`
///   (keeps the entity queue held & preserves the original `command_id` for retry!)
/// - All other errors -> `ReconcileOutcome::ConfirmedFailed`.
pub fn classify_reconcile_connect_error(err: ConnectError) -> ReconcileOutcome {
    match err.code {
        ErrorCode::Aborted => ReconcileOutcome::Conflict {
            error: UiError::conflict(err.to_string()),
        },
        ErrorCode::Unavailable
        | ErrorCode::DeadlineExceeded
        | ErrorCode::Canceled
        | ErrorCode::Unknown => ReconcileOutcome::Unknown {
            reason: err.to_string(),
        },
        _ => ReconcileOutcome::ConfirmedFailed {
            error: UiError::from(err),
        },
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
                    if res.skipped_locked_fields.iter().any(|f| f == "rating100") {
                        return ActionReply::Failed {
                            command_id,
                            error: UiError::failed_precondition("rating100 is locked on this Work"),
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
            if matches!(
                action_key.as_str(),
                "work.rate"
                    | "work.clearRating"
                    | "work.clear_rating"
                    | "work.undoRating"
                    | "work.undo_rating"
            ) {
                let patch: RatingPatch =
                    match crate::action_center::parse_rating_patch_from_params(&frozen.params) {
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
                        if res.skipped_locked_fields.iter().any(|f| f == "rating100") {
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
                    Err(err) => ActionReply::Reconciled {
                        command_id,
                        outcome: classify_reconcile_connect_error(err),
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
        ActionWork::PersistUnresolved { commands } => {
            match store.save_unresolved(&commands).await {
                Ok(()) => ActionReply::UnresolvedPersisted,
                Err(error) => ActionReply::PersistFailed { error },
            }
        }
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
    pub async fn start_with_store(
        library: Arc<Library>,
        store: Arc<dyn CommandPersistenceStore>,
    ) -> Result<Self, UiError> {
        let persisted = store.load_unresolved().await?;
        let initial = ActionCenter::from_persisted(persisted);
        let driver_store = store.clone();
        // The observer only captures business data. Writes are serialized on
        // the driver side via an async mutex, where a failed checkpoint prevents transmission.
        let pending = Arc::new(Mutex::new(initial.unresolved_commands()));
        let updates = pending.clone();
        let writer = Arc::new(tokio::sync::Mutex::new(()));
        let engine = Engine::builder(initial)
            .observe(move |publication| {
                if publication.batch.changed {
                    *updates.lock().unwrap() = publication.batch.view.unresolved_commands();
                }
                Ok(())
            })
            .start(move |_, work, _| {
                let lib = library.clone();
                let st = driver_store.clone();
                let pending = pending.clone();
                let writer = writer.clone();
                async move {
                    {
                        let _guard = writer.lock().await;
                        match &work {
                            ActionWork::ExecuteCommand { command_id, .. }
                            | ActionWork::ExecuteWorkRating { command_id, .. } => {
                                let snapshot = pending.lock().unwrap().clone();
                                if !snapshot
                                    .iter()
                                    .any(|record| record.command_id == *command_id)
                                {
                                    return Ok(ActionReply::Failed {
                                        command_id: command_id.clone(),
                                        error: UiError::failed_precondition(
                                            "command is no longer pending",
                                        ),
                                    });
                                }
                                if let Err(error) = st.save_unresolved(&snapshot).await {
                                    return Ok(ActionReply::Failed {
                                        command_id: command_id.clone(),
                                        error,
                                    });
                                }
                            }
                            ActionWork::PersistUnresolved { commands } => {
                                return Ok(match st.save_unresolved(commands).await {
                                    Ok(()) => ActionReply::UnresolvedPersisted,
                                    Err(error) => ActionReply::PersistFailed { error },
                                });
                            }
                            ActionWork::ReconcileCommand { .. } => {}
                        }
                    }
                    Ok(execute_action_work_with_store(&lib, &*st, work).await)
                }
            })
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        Ok(Self { engine, store })
    }

    pub fn persistence_store(&self) -> &Arc<dyn CommandPersistenceStore> {
        &self.store
    }

    pub async fn dispatch(&self, intent: ActionIntent) -> Result<(), ActorError> {
        self.engine.dispatch(intent).await.map(drop)
    }

    /// Build and dispatch a row-level `ViewSpec.actions` (`available_actions`) command through
    /// `ActionCenter`, reading the library's current `ItemVersion` for OCC enforcement (A05).
    pub async fn dispatch_view_row_action(
        &self,
        library: &Library,
        snapshot: &ViewSnapshot,
        row_id: &str,
        action_key: &str,
        command_id: impl Into<String>,
        params: Value,
    ) -> Result<ActionIntent, UiError> {
        let intent = prepare_view_row_action_intent(
            library, snapshot, row_id, action_key, command_id, params,
        )
        .await?;
        self.engine
            .dispatch(intent.clone())
            .await
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        Ok(intent)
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

/// Prepare an executable `ActionIntent` for a row-level `available_actions` entry declared on a
/// `ViewSnapshot`, binding `previous_rating100` AND `expected_version` strictly from the row's
/// consistent `(current_rating100, work_version)` snapshot pair (NEVER substituting live head, A05/A06).
pub async fn prepare_view_row_action_intent(
    _library: &Library,
    snapshot: &ViewSnapshot,
    row_id: &str,
    action_key: &str,
    command_id: impl Into<String>,
    params: Value,
) -> Result<ActionIntent, UiError> {
    let row = snapshot.row_for_action(row_id)?;
    if matches!(
        action_key,
        "work.rate" | "work.clearRating" | "work.clear_rating"
    ) && row.work_version.is_none()
    {
        return Err(UiError::failed_precondition(format!(
            "row `{row_id}` is missing authoritative snapshot work_version; refresh view before executing `{action_key}`"
        )));
    }
    snapshot.build_row_action_intent(
        row_id,
        action_key,
        command_id.into(),
        Some(params),
        row.work_version.clone(),
        false,
    )
}

/// Execute one `ViewEditorWork` command against a live `trove_core::library::Library`.
pub async fn execute_view_editor_work(library: &Library, work: ViewEditorWork) -> ViewEditorReply {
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
                ViewSource::Works | ViewSource::Similar => match query_view_page_prefer_store(
                    library,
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
                        error: UiError::from_write_error(err),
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
                    error: UiError::from_write_error(err),
                },
            },
        },
        ViewEditorWork::SaveAsView {
            command_id,
            source_item_id,
            new_name,
            spec,
        } => {
            let copy = match prepare_save_as_copy(library, source_item_id, new_name, *spec).await {
                Ok(copy) => copy,
                Err(error) => return ViewEditorReply::SaveFailed { error },
            };
            let effective_cmd_id = effective_save_as_command_id(command_id, &copy);
            match library
                .view_store()
                .create(effective_cmd_id, None, copy.clone(), true)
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
                    error: UiError::from_write_error(err),
                },
            }
        }
        ViewEditorWork::ReconcileSaveAsReceipt {
            command_id,
            source_item_id,
            new_name,
            spec,
        } => {
            let copy = match prepare_save_as_copy(library, source_item_id, new_name, *spec).await {
                Ok(copy) => copy,
                Err(error) => {
                    return ViewEditorReply::SaveAsReceiptReconciled {
                        command_id,
                        outcome: crate::view_editor::SaveAsReconcileOutcome::Unknown {
                            reason: error.message,
                        },
                    };
                }
            };
            let effective_cmd_id = effective_save_as_command_id(command_id.clone(), &copy);
            // Strictly read-only receipt check; NEVER calls `ViewStore::create`!
            match library
                .view_store()
                .create_receipt(&effective_cmd_id, &copy, true)
                .await
            {
                Ok(Some(res)) => {
                    let Some(new_id) = res
                        .created_items
                        .get(trove_core::library::views::CREATED_VIEW)
                        .cloned()
                    else {
                        return ViewEditorReply::SaveAsReceiptReconciled {
                            command_id,
                            outcome: crate::view_editor::SaveAsReconcileOutcome::Unknown {
                                reason: "view save_as receipt missing created item id".into(),
                            },
                        };
                    };
                    ViewEditorReply::SaveAsReceiptReconciled {
                        command_id,
                        outcome: crate::view_editor::SaveAsReconcileOutcome::ConfirmedApplied {
                            record: Box::new(ViewRecord {
                                item_id: new_id,
                                spec: copy,
                                enabled: true,
                            }),
                            new_version: res.state.applied_version,
                        },
                    }
                }
                Ok(None) => ViewEditorReply::SaveAsReceiptReconciled {
                    command_id,
                    outcome: crate::view_editor::SaveAsReconcileOutcome::ConfirmedNotApplied,
                },
                Err(err) if err.code == weft_core::ErrorCode::Aborted => {
                    ViewEditorReply::SaveAsReceiptReconciled {
                        command_id,
                        outcome: crate::view_editor::SaveAsReconcileOutcome::Conflict {
                            error: UiError::from(err),
                        },
                    }
                }
                Err(err) => ViewEditorReply::SaveAsReceiptReconciled {
                    command_id,
                    outcome: crate::view_editor::SaveAsReconcileOutcome::Unknown {
                        reason: UiError::from(err).message,
                    },
                },
            }
        }
    }
}

async fn prepare_save_as_copy(
    library: &Library,
    source_item_id: Option<String>,
    new_name: String,
    mut copy: ViewSpec,
) -> Result<ViewSpec, UiError> {
    copy.name = new_name;
    if let Some(src_id) = source_item_id {
        let original = library
            .view_store()
            .get(src_id.clone())
            .await
            .map_err(UiError::from)?;
        if let ViewSource::Directory { view_id, subroot } = &mut copy.source
            && view_id.is_none()
            && original.spec.mount.is_some()
        {
            *view_id = Some(src_id);
            if subroot.is_empty()
                && let Some(mount) = &original.spec.mount
                && !mount.subroot.is_empty()
            {
                *subroot = mount.subroot.clone();
            }
        }
    }
    copy.mount = None;
    copy.validate().map_err(UiError::from)?;
    Ok(copy)
}

fn effective_save_as_command_id(command_id: String, copy: &ViewSpec) -> String {
    if command_id.trim().is_empty() {
        let digest = blake3::hash(serde_json::to_vec(copy).unwrap_or_default().as_slice()).to_hex();
        format!("trove:view:save-as:{}", &digest[..24])
    } else {
        command_id
    }
}

/// Live `Engine`-backed `ViewEditorSession` bound to `Arc<Library>`.
pub struct LiveViewEditorSession {
    engine: Engine<ViewEditorSession>,
    ledger: Option<(PendingSaveAsLedger, PendingSaveAsKey)>,
}

impl LiveViewEditorSession {
    fn start_inner(
        mut initial: ViewEditorSession,
        library: Arc<Library>,
        ledger: Option<(PendingSaveAsLedger, PendingSaveAsKey)>,
    ) -> Result<Self, ActorError> {
        let should_auto_reconcile = if let Some((ref l, ref key)) = ledger {
            if initial.pending_save_as().is_none()
                && let Some(retained) = l.get(key)
            {
                let awaiting = retained.awaiting_reconcile;
                initial = initial.with_pending_save_as(Some(retained));
                awaiting
            } else {
                initial
                    .pending_save_as()
                    .is_some_and(|p| p.awaiting_reconcile)
            }
        } else {
            false
        };
        let work_ledger = ledger.clone();
        let engine = Engine::start(initial, move |work| {
            let lib = library.clone();
            let ledger_ctx = work_ledger.clone();
            async move {
                if let ViewEditorWork::SaveAsView {
                    ref command_id,
                    ref source_item_id,
                    ref new_name,
                    ref spec,
                } = work
                    && let Some((ref l, ref key)) = ledger_ctx
                {
                    l.record(
                        key.clone(),
                        PendingSaveAsCommand {
                            command_id: command_id.clone(),
                            source_item_id: source_item_id.clone(),
                            new_name: new_name.clone(),
                            spec: (**spec).clone(),
                            awaiting_reconcile: true,
                            reason: Some("in_flight_save_as".into()),
                        },
                    );
                }
                let is_save_as_or_reconcile = matches!(
                    work,
                    ViewEditorWork::SaveAsView { .. }
                        | ViewEditorWork::ReconcileSaveAsReceipt { .. }
                );
                let reply = execute_view_editor_work(&lib, work).await;
                if is_save_as_or_reconcile && let Some((ref l, ref key)) = ledger_ctx {
                    match &reply {
                        ViewEditorReply::SavedAs { .. }
                        | ViewEditorReply::SaveAsReceiptReconciled {
                            outcome:
                                crate::view_editor::SaveAsReconcileOutcome::ConfirmedApplied { .. }
                                | crate::view_editor::SaveAsReconcileOutcome::Conflict { .. },
                            ..
                        } => {
                            l.clear(key);
                        }
                        ViewEditorReply::SaveAsReceiptReconciled {
                            outcome: crate::view_editor::SaveAsReconcileOutcome::ConfirmedNotApplied,
                            ..
                        } => {
                            if let Some(mut cur) = l.get(key) {
                                cur.awaiting_reconcile = true;
                                cur.reason = Some("confirmed_not_applied_awaiting_retry".into());
                                l.record(key.clone(), cur);
                            }
                        }
                        ViewEditorReply::SaveAsReceiptReconciled {
                            outcome: crate::view_editor::SaveAsReconcileOutcome::Unknown { reason },
                            ..
                        } => {
                            if let Some(mut cur) = l.get(key) {
                                cur.awaiting_reconcile = true;
                                cur.reason = Some(reason.clone());
                                l.record(key.clone(), cur);
                            }
                        }
                        ViewEditorReply::SaveFailed { error } => {
                            if is_uncertain_save_as_error(error) {
                                if let Some(mut cur) = l.get(key) {
                                    cur.awaiting_reconcile = true;
                                    cur.reason = Some(error.message.clone());
                                    l.record(key.clone(), cur);
                                }
                            } else {
                                l.clear(key);
                            }
                        }
                        _ => {}
                    }
                }
                reply
            }
        })?;
        if should_auto_reconcile {
            let eng = engine.inbox();
            let _ = rust_runtime::spawn(async move {
                let _ = eng.dispatch(ViewEditorIntent::ReconcilePendingSaveAs).await;
            });
        }
        Ok(Self { engine, ledger })
    }

    pub fn start_for_record(
        record: &ViewRecord,
        expected_version: Option<trove_core::library::ItemVersion>,
        permissions: EditorPermissions,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let initial = ViewEditorSession::from_record(record, expected_version, permissions);
        Self::start_inner(initial, library, None)
    }

    pub fn start_for_record_with_ledger(
        record: &ViewRecord,
        expected_version: Option<trove_core::library::ItemVersion>,
        permissions: EditorPermissions,
        library: Arc<Library>,
        ledger: PendingSaveAsLedger,
    ) -> Result<Self, ActorError> {
        let key = PendingSaveAsKey::new(
            library.space().workspace_id.clone(),
            Some(record.item_id.clone()),
        );
        let initial = ViewEditorSession::from_record(record, expected_version, permissions);
        Self::start_inner(initial, library, Some((ledger, key)))
    }

    pub fn start_for_record_with_pending_save_as(
        record: &ViewRecord,
        expected_version: Option<trove_core::library::ItemVersion>,
        permissions: EditorPermissions,
        library: Arc<Library>,
        pending_save_as: Option<PendingSaveAsCommand>,
    ) -> Result<Self, ActorError> {
        let initial = ViewEditorSession::from_record(record, expected_version, permissions)
            .with_pending_save_as(pending_save_as);
        Self::start_inner(initial, library, None)
    }

    pub fn start_new(
        spec: ViewSpec,
        permissions: EditorPermissions,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let initial = ViewEditorSession::for_new_spec(spec, permissions);
        Self::start_inner(initial, library, None)
    }

    pub fn start_new_with_ledger(
        spec: ViewSpec,
        permissions: EditorPermissions,
        library: Arc<Library>,
        ledger: PendingSaveAsLedger,
    ) -> Result<Self, ActorError> {
        let key = PendingSaveAsKey::new(library.space().workspace_id.clone(), None);
        let initial = ViewEditorSession::for_new_spec(spec, permissions);
        Self::start_inner(initial, library, Some((ledger, key)))
    }

    pub fn start_new_with_pending_save_as(
        spec: ViewSpec,
        permissions: EditorPermissions,
        library: Arc<Library>,
        pending_save_as: Option<PendingSaveAsCommand>,
    ) -> Result<Self, ActorError> {
        let initial = ViewEditorSession::for_new_spec(spec, permissions)
            .with_pending_save_as(pending_save_as);
        Self::start_inner(initial, library, None)
    }

    /// Export any retained unresolved Save-As command before tearing down this editor session (F03).
    pub fn export_pending_save_as(&self) -> Option<PendingSaveAsCommand> {
        self.engine
            .snapshot()
            .and_then(|s| s.view.pending_save_as.clone())
            .or_else(|| self.ledger.as_ref().and_then(|(l, k)| l.get(k)))
    }

    pub async fn dispatch(&self, intent: ViewEditorIntent) -> Result<(), ActorError> {
        let pending = if matches!(intent, ViewEditorIntent::SaveAs { .. }) {
            self.export_pending_save_as()
        } else {
            None
        };
        self.engine
            .dispatch(prepare_editor_intent(intent, pending.as_ref()))
            .await
            .map(drop)
    }

    pub fn snapshot(&self) -> Option<Published<ViewEditorSnapshot>> {
        self.engine.snapshot()
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Published<ViewEditorSnapshot>, ActorError>> {
        self.engine.updates()
    }

    pub async fn close(self) -> Result<(), ActorError> {
        let _ = self.engine.dispatch(ViewEditorIntent::Cancel).await;
        if let Some((ref ledger, ref key)) = self.ledger
            && let Some(pending) = self
                .engine
                .snapshot()
                .and_then(|s| s.view.pending_save_as.clone())
        {
            ledger.record(key.clone(), pending);
        }
        self.engine.shutdown().await
    }
}

// ============================================================================
// Offline Sync Watermark & ConnectionSession Live Helpers (E01)
// ============================================================================

/// Authoritative library sync watermark snapshot read from `Library::state()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncWatermarkSnapshot {
    pub node_id: String,
    pub workspace_id: String,
    pub epoch: String,
    pub change_head: u64,
    pub applied_version: ItemVersion,
}

impl SyncWatermarkSnapshot {
    /// Deterministic non-empty watermark token binding `(node_id, epoch, change_head, applied_version)`.
    pub fn watermark_token(&self) -> String {
        let digest = crate::view_editor::canonical_item_version_digest(Some(&self.applied_version))
            .unwrap_or_else(|| "empty".into());
        format!(
            "{}:{}:{}:{}",
            self.node_id, self.epoch, self.change_head, digest
        )
    }
}

/// Truthful result of checking whether a local commit has settled on a target/remote library.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitSettlementCheck {
    pub command_id: String,
    pub settled: bool,
    pub remote_version: Option<ItemVersion>,
}

/// Return true when `version` is non-empty and every peer entry carries a strictly positive
/// causal counter (`counter > 0`).
pub fn is_valid_commit_version(version: &ItemVersion) -> bool {
    !version.is_empty() && version.iter().all(|pv| pv.counter > 0)
}

/// Return true when `watermark` causally dominates `target` across all CRDT peers
/// (`!target.is_empty() && ∀ (peer_id, counter) ∈ target: counter > 0 && watermark[peer_id] >= counter`).
///
/// Rejects empty versions and any entry with `counter == 0` so malformed zero-counter versions
/// can never satisfy causal settlement or remote confirmation checks.
pub fn item_version_dominates(watermark: &ItemVersion, target: &ItemVersion) -> bool {
    if !is_valid_commit_version(target) {
        return false;
    }
    let mut wm: BTreeMap<u64, u32> = BTreeMap::new();
    for entry in watermark {
        wm.entry(entry.peer_id)
            .and_modify(|cur| *cur = (*cur).max(entry.counter))
            .or_insert(entry.counter);
    }
    target
        .iter()
        .all(|req| wm.get(&req.peer_id).copied().unwrap_or(0) >= req.counter)
}

/// Query the live CRDT sync watermark (`node_id`, `workspace_id`, `epoch`, `change_head`,
/// `applied_version`) of `library`.
pub async fn query_library_sync_watermark(
    node_id: impl Into<String>,
    library: &Library,
) -> Result<SyncWatermarkSnapshot, UiError> {
    let node_id = node_id.into();
    if node_id.trim().is_empty() {
        return Err(UiError::invalid_argument(
            "node_id must be non-empty when querying sync watermark",
        ));
    }
    let state = library.state().await.map_err(UiError::from)?;
    Ok(SyncWatermarkSnapshot {
        node_id,
        workspace_id: state.key.workspace_id,
        epoch: state.epoch,
        change_head: state.change_head,
        applied_version: state.applied_version,
    })
}

/// Check whether `command_id` (committed locally at `local_version`) has causally settled on
/// `target_library` by comparing `target_library.state().applied_version` against `local_version`.
pub async fn check_commit_settled(
    target_library: &Library,
    command_id: &str,
    local_version: Option<&ItemVersion>,
) -> Result<CommitSettlementCheck, UiError> {
    let state = target_library.state().await.map_err(UiError::from)?;
    let remote_version = state.applied_version;
    let settled = local_version.is_some_and(|v| item_version_dominates(&remote_version, v));
    Ok(CommitSettlementCheck {
        command_id: command_id.to_owned(),
        settled,
        remote_version: Some(remote_version),
    })
}

/// Validate a remote peer's `SyncWatermarkSnapshot` against `local_watermark` and `snapshot`:
/// - Rejects self-confirmation (`remote.node_id` empty or equal to `local.node_id` / `snapshot.node_id`)
/// - Requires non-empty `remote.epoch` (note: Weft `weft_item_space.epoch` is a node-local
///   projection incarnation UUID and differs across genuinely paired nodes, while causal CRDT
///   coverage is established by `applied_version`)
/// - Requires exact `workspace_id` match before promoting any commit to `RemoteConfirmed`
/// - Requires non-empty `local_version` causally dominated by `remote.applied_version`
/// - Excludes commits already `RemoteConfirmed` or in `Conflict`.
pub fn confirm_remote_watermark_snapshot(
    local_watermark: &SyncWatermarkSnapshot,
    remote_watermark: &SyncWatermarkSnapshot,
    snapshot: &ConnectionSnapshot,
) -> Result<Option<ConnectionIntent>, UiError> {
    let remote_node = remote_watermark.node_id.trim();
    if remote_node.is_empty()
        || remote_node == local_watermark.node_id.trim()
        || remote_node == snapshot.node_id.trim()
    {
        return Err(UiError::failed_precondition(
            "remote sync confirmation requires a distinct remote peer node identity",
        ));
    }
    if remote_watermark.epoch.trim().is_empty()
        || remote_watermark.workspace_id != local_watermark.workspace_id
        || remote_watermark.workspace_id != snapshot.workspace_id
    {
        return Ok(None);
    }
    let mut confirmed_ids = Vec::new();
    for (commit_id, record) in &snapshot.sync_commits {
        if matches!(
            record.state,
            crate::connection::SyncCommitState::RemoteConfirmed { .. }
                | crate::connection::SyncCommitState::Conflict { .. }
        ) {
            continue;
        }
        let local_version = record.state.local_version();
        if is_valid_commit_version(local_version)
            && item_version_dominates(&remote_watermark.applied_version, local_version)
        {
            confirmed_ids.push(commit_id.clone());
        }
    }
    if confirmed_ids.is_empty() {
        return Ok(None);
    }
    Ok(Some(ConnectionIntent::ConfirmRemoteWatermark {
        commit_ids: confirmed_ids,
        watermark: remote_watermark.watermark_token(),
    }))
}

/// Build `ConnectionIntent::ConfirmRemoteWatermark` when one or more unconfirmed local commits
/// in `snapshot` are causally dominated by a DISTINCT `remote_library`'s live `applied_version`
/// for the exact same `workspace_id` (with a non-empty remote projection `epoch`).
///
/// Rejects self-confirmation if `remote_library` points to the same `Library` instance or carries
/// the same `node_id` as the local session!
pub async fn query_remote_watermark_confirmation(
    local_library: &Library,
    local_node_id: &str,
    remote_library: &Library,
    remote_node_id: &str,
    snapshot: &ConnectionSnapshot,
) -> Result<Option<ConnectionIntent>, UiError> {
    if std::ptr::eq(local_library, remote_library) {
        return Err(UiError::failed_precondition(
            "local library cannot self-confirm remote sync watermarks",
        ));
    }
    let remote_node = remote_node_id.trim();
    if remote_node.is_empty()
        || remote_node == local_node_id.trim()
        || remote_node == snapshot.node_id.trim()
    {
        return Err(UiError::failed_precondition(
            "remote sync confirmation requires a distinct remote peer node identity",
        ));
    }
    let local_wm = query_library_sync_watermark(local_node_id, local_library).await?;
    let remote_wm = query_library_sync_watermark(remote_node, remote_library).await?;
    confirm_remote_watermark_snapshot(&local_wm, &remote_wm, snapshot)
}

/// Convert a committed `ActionCenter` rating receipt into `ConnectionIntent::RecordLocalWrite`
/// so `ConnectionSession` tracks local durability and remote sync watermarks truthfully (E01).
pub fn connection_intent_for_action_receipt(
    receipt: &CommandReceipt,
    remote_sync_configured: bool,
) -> Option<ConnectionIntent> {
    let local_version = receipt.confirmed_version.clone()?;
    if !is_valid_commit_version(&local_version) {
        return None;
    }
    Some(ConnectionIntent::RecordLocalWrite {
        commit_id: receipt.command_id.clone(),
        local_version,
        remote_sync_configured,
    })
}

/// Convert a committed view-save/re-randomize receipt into `ConnectionIntent::RecordLocalWrite`.
pub fn connection_intent_for_view_save(
    commit_id: impl Into<String>,
    new_version: ItemVersion,
    remote_sync_configured: bool,
) -> ConnectionIntent {
    ConnectionIntent::RecordLocalWrite {
        commit_id: commit_id.into(),
        local_version: new_version,
        remote_sync_configured,
    }
}

/// Execute one `ConnectionWork` against a live `Library`, performing REAL route verification
/// and REAL CRDT watermark settlement checks on `ReconcileCommand` (never returning hardcoded
/// unsettled!).
pub async fn execute_connection_work(
    library: &Library,
    bound_node_id: &str,
    bound_workspace_id: &str,
    base_capabilities: Capabilities,
    tracked_commits: &BTreeMap<String, SyncCommitRecord>,
    work: ConnectionWork,
) -> ConnectionReply {
    match work {
        ConnectionWork::VerifyRoute {
            node_id,
            workspace_id,
            route_generation,
        } => {
            if node_id != bound_node_id || workspace_id != bound_workspace_id {
                return ConnectionReply::RouteFailed {
                    route_generation,
                    phase: ConnectionPhase::Unauthorized,
                    error: UiError::new(
                        UiErrorCode::PermissionDenied,
                        format!(
                            "connected library is bound to ({bound_node_id}, {bound_workspace_id}); cannot verify route for ({node_id}, {workspace_id})"
                        ),
                    ),
                };
            }
            match library.state().await {
                Ok(space_state) => {
                    if space_state.key.workspace_id != workspace_id {
                        ConnectionReply::RouteFailed {
                            route_generation,
                            phase: ConnectionPhase::Unauthorized,
                            error: UiError::new(
                                UiErrorCode::FailedPrecondition,
                                format!(
                                    "library space mismatch: connected '{}' != requested '{}'",
                                    space_state.key.workspace_id, workspace_id
                                ),
                            ),
                        }
                    } else {
                        let search_ready = library
                            .catalog()
                            .search_readiness()
                            .await
                            .is_ok_and(|r| r.is_fully_ready());
                        let mut caps = base_capabilities;
                        caps.local_library = true;
                        caps.search_ready = search_ready;
                        ConnectionReply::RouteVerified {
                            node_id,
                            workspace_id,
                            route_generation,
                            capabilities: caps,
                        }
                    }
                }
                Err(err) => {
                    let phase = match err.code {
                        ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => {
                            ConnectionPhase::Unauthorized
                        }
                        _ => ConnectionPhase::DaemonUnavailable,
                    };
                    ConnectionReply::RouteFailed {
                        route_generation,
                        phase,
                        error: UiError::from(err),
                    }
                }
            }
        }
        ConnectionWork::RunScopedRead {
            read_key,
            route_generation,
        } => {
            let _ = library.state().await;
            ConnectionReply::ScopedReadCompleted {
                read_key,
                route_generation,
            }
        }
        ConnectionWork::ReconcileCommand { command_id, .. } => {
            let local_version = tracked_commits
                .get(&command_id)
                .map(|c| c.state.local_version());
            let settled = check_commit_settled(library, &command_id, local_version)
                .await
                .is_ok_and(|res| res.settled);
            ConnectionReply::CommandReconciled {
                command_id,
                settled,
            }
        }
    }
}

/// Live `Engine`-backed `ConnectionSession` bound to a `Library` with real CRDT watermark tracking.
pub struct LiveConnectionSession {
    engine: Engine<ConnectionSession>,
    node_id: String,
    library: Arc<Library>,
    tracked_versions: Arc<Mutex<BTreeMap<String, ItemVersion>>>,
}

impl LiveConnectionSession {
    pub fn start(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
        library: Arc<Library>,
    ) -> Result<Self, ActorError> {
        let bound_node = node_id.into();
        let bound_workspace = workspace_id.into();
        let tracked_versions: Arc<Mutex<BTreeMap<String, ItemVersion>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let driver_lib = library.clone();
        let driver_tracked = tracked_versions.clone();
        let initial = ConnectionSession::new(bound_node.clone(), bound_workspace.clone());
        let engine_node = bound_node.clone();
        let engine = Engine::start(initial, move |work| {
            let lib = driver_lib.clone();
            let tracked = driver_tracked.clone();
            let node = engine_node.clone();
            let ws = bound_workspace.clone();
            async move {
                let commits: BTreeMap<String, SyncCommitRecord> = tracked
                    .lock()
                    .map(|guard| {
                        guard
                            .iter()
                            .map(|(cid, ver)| {
                                (
                                    cid.clone(),
                                    SyncCommitRecord {
                                        commit_id: cid.clone(),
                                        state: crate::connection::SyncCommitState::LocalSaved {
                                            local_version: ver.clone(),
                                        },
                                        updated_at_ms: 0,
                                    },
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                execute_connection_work(&lib, &node, &ws, capabilities, &commits, work).await
            }
        })?;
        Ok(Self {
            engine,
            node_id: bound_node,
            library,
            tracked_versions,
        })
    }

    pub async fn dispatch(&self, intent: ConnectionIntent) -> Result<(), ActorError> {
        if matches!(
            intent,
            ConnectionIntent::SwitchWorkspace { .. } | ConnectionIntent::RevokeAuthorization { .. }
        ) {
            self.tracked_versions.lock().unwrap().clear();
        }
        if let ConnectionIntent::RecordLocalWrite {
            ref commit_id,
            ref local_version,
            ..
        } = intent
            && !commit_id.trim().is_empty()
            && is_valid_commit_version(local_version)
            && let Ok(mut guard) = self.tracked_versions.lock()
        {
            guard.insert(commit_id.clone(), local_version.clone());
        }
        self.engine.dispatch(intent).await.map(drop)
    }

    /// Record a committed `ActionCenter` rating receipt onto this `ConnectionSession`.
    pub async fn record_action_receipt(
        &self,
        receipt: &CommandReceipt,
        remote_sync_configured: bool,
    ) -> Result<bool, ActorError> {
        let Some(intent) = connection_intent_for_action_receipt(receipt, remote_sync_configured)
        else {
            return Ok(false);
        };
        self.dispatch(intent).await?;
        Ok(true)
    }

    /// Record a committed view-save or re-randomize receipt onto this `ConnectionSession`.
    pub async fn record_view_save(
        &self,
        commit_id: impl Into<String>,
        new_version: ItemVersion,
        remote_sync_configured: bool,
    ) -> Result<(), ActorError> {
        self.dispatch(connection_intent_for_view_save(
            commit_id,
            new_version,
            remote_sync_configured,
        ))
        .await
    }

    /// Check whether `commit_id` has causally settled against `target_library` (or this
    /// session's bound `library` when `target_library` is `None`).
    pub async fn check_commit_settled(
        &self,
        commit_id: &str,
        target_library: Option<&Library>,
    ) -> Result<CommitSettlementCheck, UiError> {
        let local_version = self
            .snapshot()
            .and_then(|s| {
                s.view
                    .sync_commits
                    .get(commit_id)
                    .map(|c| c.state.local_version().clone())
            })
            .or_else(|| {
                self.tracked_versions
                    .lock()
                    .ok()
                    .and_then(|g| g.get(commit_id).cloned())
            });
        let lib = target_library.unwrap_or(&self.library);
        check_commit_settled(lib, commit_id, local_version.as_ref()).await
    }

    /// Confirm commits against a distinct remote peer's `SyncWatermarkSnapshot` (matching
    /// `workspace_id`, non-empty remote `epoch`, and distinct `node_id`), returning ONLY the
    /// commit IDs that `ConnectionSession` actually transitioned to `RemoteConfirmed`.
    pub async fn confirm_from_remote_watermark(
        &self,
        remote_watermark: &SyncWatermarkSnapshot,
    ) -> Result<Vec<String>, UiError> {
        let Some(before_snap) = self.snapshot() else {
            return Ok(Vec::new());
        };
        let local_wm = query_library_sync_watermark(&self.node_id, &self.library).await?;
        let Some(intent) =
            confirm_remote_watermark_snapshot(&local_wm, remote_watermark, &before_snap.view)?
        else {
            return Ok(Vec::new());
        };
        self.apply_remote_confirmation_intent(&before_snap.view, intent)
            .await
    }

    /// Poll a DISTINCT `remote_library`'s live CRDT watermark (`remote_node_id != self.node_id`,
    /// distinct library endpoint, matching `workspace_id` and non-empty remote `epoch`) and return
    /// ONLY the commit IDs that `ConnectionSession` actually transitioned to `RemoteConfirmed`.
    pub async fn poll_remote_watermarks(
        &self,
        remote_node_id: &str,
        remote_library: &Library,
    ) -> Result<Vec<String>, UiError> {
        let Some(before_snap) = self.snapshot() else {
            return Ok(Vec::new());
        };
        let Some(intent) = query_remote_watermark_confirmation(
            &self.library,
            &self.node_id,
            remote_library,
            remote_node_id,
            &before_snap.view,
        )
        .await?
        else {
            return Ok(Vec::new());
        };
        self.apply_remote_confirmation_intent(&before_snap.view, intent)
            .await
    }

    async fn apply_remote_confirmation_intent(
        &self,
        before: &ConnectionSnapshot,
        intent: ConnectionIntent,
    ) -> Result<Vec<String>, UiError> {
        // An asynchronous sample may outlive its route or the tracked local version.
        let Some(current) = self.snapshot() else {
            return Ok(Vec::new());
        };
        if current.view.route_generation != before.route_generation {
            return Ok(Vec::new());
        }
        let ConnectionIntent::ConfirmRemoteWatermark {
            mut commit_ids,
            watermark,
        } = intent
        else {
            return Ok(Vec::new());
        };
        commit_ids.retain(|id| current.view.sync_commits.get(id) == before.sync_commits.get(id));
        if commit_ids.is_empty() {
            return Ok(Vec::new());
        }
        let decision = self
            .engine
            .dispatch(ConnectionIntent::ConfirmRemoteWatermark {
                commit_ids,
                watermark,
            })
            .await
            .map_err(|err| UiError::new(UiErrorCode::Internal, err.to_string()))?;
        Ok(decision
            .facts
            .into_iter()
            .find_map(|fact| match fact {
                crate::ConnectionFact::RemoteWatermarkConfirmed { commit_ids, .. } => {
                    Some(commit_ids)
                }
                _ => None,
            })
            .unwrap_or_default())
    }

    pub fn snapshot(&self) -> Option<Published<ConnectionSnapshot>> {
        self.engine.snapshot()
    }

    pub fn updates(&self) -> BoxStream<'static, Result<Published<ConnectionSnapshot>, ActorError>> {
        self.engine.updates()
    }

    pub async fn close(self) -> Result<(), ActorError> {
        let _ = self.engine.dispatch(ConnectionIntent::Close).await;
        self.engine.shutdown().await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod persisted_views_tests;
