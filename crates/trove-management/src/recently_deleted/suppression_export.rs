//! Pure human-state export, replay, and fail-closed verification for active
//! deletion suppressions (`RECOVERABLE` and `EXPIRED`).
//!
//! Used during candidate library rebuild so 100% of active deletion suppressions
//! across all three unified member identity classes (`Platform`, `SingleFileTarget`,
//! `Local`) are mapped, replayed, and verified before cutover. Any unmapped or
//! mismatched active deletion suppression blocks cutover fail-closed.

use super::{
    EXPIRED, RECOVERABLE, RETENTION_MS, TrashScope, decode_entry, directory, item_error,
    ownership::edge_variant_key, schema::entry, validate_origin,
};
use crate::{
    Error, Management, ManagementStore, Result,
    api::{
        MemberTrashReceipt, PublicationFile, RecentlyDeletedEntry, RecentlyDeletedKey, TrashMember,
        TrashOrigin,
    },
    store::{self, encode},
};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, Set};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemMutation, ItemRef, ItemSpaceKey,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, EXTERNAL_ID_PROPERTY, ExternalId,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::MEDIA_ROLE,
        identity::{self, MemberIdentityClass},
    },
};
use weft_storage::{
    Store,
    items::publication::{
        publication_edge, publication_edges_from, publication_edges_to, publication_item,
        publication_state,
    },
};

pub const SUPPRESSION_EXPORT_FORMAT_VERSION: u32 = 1;

/// Active deletion suppression lifecycle state. `RESTORED` entries are never exported
/// because restoration ends suppression.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeletionSuppressionState {
    Recoverable,
    Expired,
}

impl DeletionSuppressionState {
    fn to_db_code(self) -> i32 {
        match self {
            Self::Recoverable => RECOVERABLE,
            Self::Expired => EXPIRED,
        }
    }

    fn from_db_code(code: i32) -> Option<Self> {
        match code {
            RECOVERABLE => Some(Self::Recoverable),
            EXPIRED => Some(Self::Expired),
            _ => None,
        }
    }
}

/// Whether the active deletion suppresses the entire canonical logical member
/// (`source_variant_key IS NULL`) or only a single representation variant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SuppressionScope {
    WholeMember,
    Variant { variant_key: String },
}

/// Authoritative three-class member identity classification captured in the export.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "class", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExportedMemberClass {
    Platform,
    SingleFileTarget,
    Local { member_uuid: String },
}

impl From<MemberIdentityClass> for ExportedMemberClass {
    fn from(value: MemberIdentityClass) -> Self {
        match value {
            MemberIdentityClass::Platform => Self::Platform,
            MemberIdentityClass::SingleFileTarget => Self::SingleFileTarget,
            MemberIdentityClass::Local { member_uuid } => Self::Local { member_uuid },
        }
    }
}

/// Exact catalog item coordinates captured when the member was deleted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportedTrashMember {
    pub work_id: String,
    pub artifact_id: String,
    pub binding_id: String,
    pub file_id: String,
    pub file_hash: String,
    pub file_size: u64,
    pub file_media_type: String,
}

/// Recoverable-only original directory coordinates and reserved trash display name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportedTrashOrigin {
    pub view_version: u32,
    pub name: String,
    pub parent_json: String,
    pub display_name: String,
}

/// Single canonical active deletion suppression record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActiveDeletionSuppression {
    pub trash_id: String,
    pub workspace_id: String,
    pub operator: String,
    pub command_id: String,
    pub deletion_revision: u64,
    pub trashed_at_ms: i64,
    pub expires_at_ms: i64,
    pub state: DeletionSuppressionState,
    pub member_class: ExportedMemberClass,
    pub source_member_key: String,
    pub scope: SuppressionScope,
    pub deleted_variant_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_work_key: Option<String>,
    pub member: ExportedTrashMember,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<ExportedTrashOrigin>,
}

impl ActiveDeletionSuppression {
    /// Validate all structural, identity, timestamp, and origin invariants fail-closed.
    pub fn validate(&self, expected_workspace: &str) -> Result<()> {
        if self.workspace_id != expected_workspace {
            return Err(Error::Invalid("suppression workspace mismatch"));
        }
        let scope = TrashScope::new(&self.workspace_id, &self.operator)?;
        store::uuid(&self.trash_id)?;
        store::uuid(&self.command_id)?;
        if self.deletion_revision == 0 || self.deletion_revision > i64::MAX as u64 {
            return Err(Error::Invalid("invalid deletion revision"));
        }
        if self.trashed_at_ms.checked_add(RETENTION_MS) != Some(self.expires_at_ms) {
            return Err(Error::Invalid("inconsistent suppression expiry window"));
        }
        let parsed_class = identity::parse_member_key_class(&self.source_member_key)
            .ok_or(Error::Invalid("non-canonical source_member_key"))?;
        if ExportedMemberClass::from(parsed_class) != self.member_class {
            return Err(Error::Invalid(
                "member_class does not match source_member_key",
            ));
        }
        store::text(&self.deleted_variant_key, 128)?;
        if let SuppressionScope::Variant { variant_key } = &self.scope {
            store::text(variant_key, 128)?;
            if variant_key != &self.deleted_variant_key {
                return Err(Error::Invalid(
                    "variant suppression scope must match deleted_variant_key",
                ));
            }
        }
        if let Some(work_key) = &self.source_work_key {
            store::text(work_key, 4096)?;
        }
        for id in [
            &self.member.work_id,
            &self.member.artifact_id,
            &self.member.binding_id,
            &self.member.file_id,
        ] {
            store::uuid(id)?;
        }
        let item_file = trove_core::library::ItemFile {
            hash: self.member.file_hash.clone(),
            size: self.member.file_size,
            media_type: self.member.file_media_type.clone(),
        };
        weft_storage::items::publication::validate_publication_file(&item_file)
            .map_err(super::item_error)?;
        match (self.state, &self.origin) {
            (DeletionSuppressionState::Recoverable, Some(origin)) => {
                if !directory::valid_name(&origin.display_name) {
                    return Err(Error::Invalid("invalid recoverable display name"));
                }
                let wire_origin = TrashOrigin {
                    view_version: origin.view_version,
                    name: origin.name.clone(),
                    parent_json: origin.parent_json.as_bytes().to_vec(),
                    ..Default::default()
                };
                validate_origin(&scope, &wire_origin)?;
            }
            (DeletionSuppressionState::Expired, None) => {}
            _ => {
                return Err(Error::Invalid(
                    "origin presence must match recoverable suppression state",
                ));
            }
        }
        Ok(())
    }

    fn source_variant_key(&self) -> Option<&str> {
        match &self.scope {
            SuppressionScope::WholeMember => None,
            SuppressionScope::Variant { variant_key } => Some(variant_key.as_str()),
        }
    }
}

/// Active deletion row that could not be mapped to a canonical three-class identity.
/// Any non-empty `unmapped_entries` list blocks replay and cutover fail-closed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnmappedDeletionEntry {
    pub trash_id: String,
    pub workspace_id: String,
    pub operator: String,
    pub state: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_source_member_key: Option<String>,
    pub reason: String,
}

/// Self-verifying pure human-state export bundle for a workspace's active deletion suppressions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeletionSuppressionExport {
    pub format_version: u32,
    pub workspace_id: String,
    pub entries: Vec<ActiveDeletionSuppression>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmapped_entries: Vec<UnmappedDeletionEntry>,
    pub content_digest: String,
}

impl DeletionSuppressionExport {
    /// Compute the deterministic BLAKE3 digest over `(format_version, workspace_id, entries, unmapped_entries)`.
    pub fn compute_digest(&self) -> Result<String> {
        let payload = serde_json::to_vec(&(
            self.format_version,
            &self.workspace_id,
            &self.entries,
            &self.unmapped_entries,
        ))
        .map_err(|_| Error::Schema)?;
        Ok(blake3::hash(&payload).to_hex().to_string())
    }

    /// Validate format version, digest integrity, ordering/uniqueness, and every entry.
    pub fn validate(&self) -> Result<()> {
        if self.format_version != SUPPRESSION_EXPORT_FORMAT_VERSION {
            return Err(Error::Schema);
        }
        store::text(&self.workspace_id, 256)?;
        if self.compute_digest()? != self.content_digest {
            return Err(Error::Invalid("suppression export digest mismatch"));
        }
        let mut seen = BTreeSet::new();
        for entry in &self.entries {
            if !seen.insert(entry.trash_id.as_str()) {
                return Err(Error::Invalid("duplicate trash_id in suppression export"));
            }
            entry.validate(&self.workspace_id)?;
        }
        for unmapped in &self.unmapped_entries {
            if unmapped.workspace_id != self.workspace_id {
                return Err(Error::Invalid("unmapped entry workspace mismatch"));
            }
            if !seen.insert(unmapped.trash_id.as_str()) {
                return Err(Error::Invalid("duplicate trash_id in suppression export"));
            }
        }
        Ok(())
    }

    /// Returns `true` iff every active deletion row mapped cleanly to a canonical
    /// three-class member identity with zero unmapped entries.
    pub fn is_complete(&self) -> bool {
        self.unmapped_entries.is_empty()
    }

    /// Serialize the export bundle to JSON after verifying internal integrity.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        serde_json::to_vec(self).map_err(|_| Error::Schema)
    }

    /// Deserialize and strictly validate a JSON export bundle.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self> {
        let bundle: Self =
            serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid export JSON"))?;
        bundle.validate()?;
        Ok(bundle)
    }
}

/// Summary of an idempotent suppression replay operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuppressionReplayReport {
    pub workspace_id: String,
    pub replayed_count: usize,
    pub already_present_count: usize,
    #[serde(default)]
    pub hidden_bindings_count: usize,
    #[serde(default)]
    pub mapped_references_count: usize,
}

/// Single discrepancy detected during fail-closed suppression verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SuppressionMismatch {
    Missing {
        trash_id: String,
        source_member_key: String,
    },
    CorruptRow {
        trash_id: String,
        reason: String,
    },
    FieldMismatch {
        trash_id: String,
        field: String,
        expected: String,
        actual: String,
    },
    LiveProbeFailed {
        trash_id: String,
        source_member_key: String,
        scope: SuppressionScope,
    },
    /// A replayed suppression row points to stale/unmapped source UUIDs or
    /// non-existent/mismatched destination catalog graph items.
    UnresolvedGraphReference {
        trash_id: String,
        reason: String,
    },
    /// A suppressed member or variant is still live and visible in the
    /// destination catalog graph (hard cutover block).
    LiveSuppressedVisibility {
        trash_id: String,
        source_member_key: String,
        artifact_id: String,
        binding_id: String,
        variant_key: String,
    },
}

/// Complete verification verdict gating candidate cutover.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuppressionVerificationReport {
    pub workspace_id: String,
    pub expected_count: usize,
    pub verified_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmapped_entries: Vec<UnmappedDeletionEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mismatches: Vec<SuppressionMismatch>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_active_trash_ids: Vec<String>,
}

impl SuppressionVerificationReport {
    /// Returns `true` iff 100% of expected active suppressions are mapped, present
    /// with identical metadata, and actively enforced by live exclusion probes.
    pub fn is_cutover_safe(&self) -> bool {
        self.unmapped_entries.is_empty()
            && self.mismatches.is_empty()
            && self.verified_count == self.expected_count
    }

    /// Fail-closed cutover gate: returns `Err(Error::Conflict)` if any active
    /// suppression is unmapped, missing, mismatched, or fails its live probe.
    pub fn require_cutover_safe(&self) -> Result<()> {
        if self.is_cutover_safe() {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }
}

fn export_row(
    row: &entry::Model,
) -> std::result::Result<ActiveDeletionSuppression, Box<UnmappedDeletionEntry>> {
    let make_unmapped = |reason: String| {
        Box::new(UnmappedDeletionEntry {
            trash_id: row.trash_id.clone(),
            workspace_id: row.workspace.clone(),
            operator: row.operator.clone(),
            state: row.state,
            raw_source_member_key: row.source_member_key.clone(),
            reason,
        })
    };
    let Some(state) = DeletionSuppressionState::from_db_code(row.state) else {
        return Err(make_unmapped(format!(
            "unexpected active state {}",
            row.state
        )));
    };
    let decoded = match decode_entry(row) {
        Ok(entry) => entry,
        Err(error) => {
            return Err(make_unmapped(format!(
                "invalid recently_deleted row: {error:?}"
            )));
        }
    };
    let Some(source_member_key) = row.source_member_key.clone() else {
        return Err(make_unmapped(
            "active deletion row missing canonical source_member_key".into(),
        ));
    };
    let Some(member_class) = identity::parse_member_key_class(&source_member_key) else {
        return Err(make_unmapped(
            "source_member_key does not match any canonical three-class identity".into(),
        ));
    };
    let Some(deleted_variant_key) = row.deleted_variant_key.clone() else {
        return Err(make_unmapped(
            "active deletion row missing deleted_variant_key".into(),
        ));
    };
    let scope = match &row.source_variant_key {
        None => SuppressionScope::WholeMember,
        Some(variant_key) => SuppressionScope::Variant {
            variant_key: variant_key.clone(),
        },
    };
    let deletion = decoded
        .deletion
        .into_option()
        .ok_or_else(|| make_unmapped("missing deletion receipt".into()))?;
    let member = decoded
        .member
        .into_option()
        .ok_or_else(|| make_unmapped("missing trash member".into()))?;
    let file = member
        .file
        .into_option()
        .ok_or_else(|| make_unmapped("missing trash member file".into()))?;
    let origin = match state {
        DeletionSuppressionState::Recoverable => {
            let origin = decoded
                .origin
                .into_option()
                .ok_or_else(|| make_unmapped("recoverable entry missing origin".into()))?;
            let display_name = decoded
                .display_name
                .ok_or_else(|| make_unmapped("recoverable entry missing display_name".into()))?;
            let parent_json = String::from_utf8(origin.parent_json)
                .map_err(|_| make_unmapped("recoverable origin parent_json is not UTF-8".into()))?;
            Some(ExportedTrashOrigin {
                view_version: origin.view_version,
                name: origin.name,
                parent_json,
                display_name,
            })
        }
        DeletionSuppressionState::Expired => None,
    };
    let exported = ActiveDeletionSuppression {
        trash_id: row.trash_id.clone(),
        workspace_id: row.workspace.clone(),
        operator: row.operator.clone(),
        command_id: deletion.command_id,
        deletion_revision: row.deletion_revision as u64,
        trashed_at_ms: deletion.trashed_at_ms,
        expires_at_ms: row.expires_at_ms,
        state,
        member_class: member_class.into(),
        source_member_key,
        scope,
        deleted_variant_key,
        source_work_key: row.source_work_key.clone(),
        member: ExportedTrashMember {
            work_id: member.work_id,
            artifact_id: member.artifact_id,
            binding_id: member.binding_id,
            file_id: member.file_id,
            file_hash: file.hash,
            file_size: file.size,
            file_media_type: file.media_type,
        },
        origin,
    };
    if let Err(error) = exported.validate(&row.workspace) {
        return Err(make_unmapped(format!(
            "exported suppression failed validation: {error:?}"
        )));
    }
    Ok(exported)
}

fn build_row_model(item: &ActiveDeletionSuppression) -> Result<entry::ActiveModel> {
    let receipt = MemberTrashReceipt {
        key: Some(RecentlyDeletedKey {
            workspace_id: item.workspace_id.clone(),
            trash_id: item.trash_id.clone(),
            deletion_revision: item.deletion_revision,
            ..Default::default()
        })
        .into(),
        command_id: item.command_id.clone(),
        trashed_at_ms: item.trashed_at_ms,
        expires_at_ms: item.expires_at_ms,
        change_head: item.deletion_revision,
        ..Default::default()
    };
    let member = TrashMember {
        work_id: item.member.work_id.clone(),
        artifact_id: item.member.artifact_id.clone(),
        binding_id: item.member.binding_id.clone(),
        file_id: item.member.file_id.clone(),
        file: Some(PublicationFile {
            hash: item.member.file_hash.clone(),
            size: item.member.file_size,
            media_type: item.member.file_media_type.clone(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    let wire_entry = RecentlyDeletedEntry {
        deletion: Some(receipt).into(),
        member: Some(member).into(),
        ..Default::default()
    };
    let (origin_bytes, display_name) = match &item.origin {
        Some(origin) => {
            let wire_origin = TrashOrigin {
                view_version: origin.view_version,
                name: origin.name.clone(),
                parent_json: origin.parent_json.as_bytes().to_vec(),
                ..Default::default()
            };
            (
                Some(encode(&wire_origin)?),
                Some(origin.display_name.clone()),
            )
        }
        None => (None, None),
    };
    Ok(entry::ActiveModel {
        trash_id: Set(item.trash_id.clone()),
        workspace: Set(item.workspace_id.clone()),
        operator: Set(item.operator.clone()),
        deletion_revision: Set(i64::try_from(item.deletion_revision).map_err(|_| Error::Capacity)?),
        expires_at_ms: Set(item.expires_at_ms),
        state: Set(item.state.to_db_code()),
        file_hash: Set(item.member.file_hash.clone()),
        source_member_key: Set(Some(item.source_member_key.clone())),
        source_variant_key: Set(item.source_variant_key().map(str::to_owned)),
        deleted_variant_key: Set(Some(item.deleted_variant_key.clone())),
        source_work_key: Set(item.source_work_key.clone()),
        entry: Set(encode(&wire_entry)?),
        origin: Set(origin_bytes),
        display_name: Set(display_name),
    })
}

fn catalog_error(error: connectrpc::ConnectError) -> Error {
    Error::Catalog(std::sync::Arc::new(error))
}

fn parse_external_id_key(raw: &str) -> Result<ExternalId> {
    let (namespace, value): (String, String) =
        serde_json::from_str(raw).map_err(|_| Error::Invalid("invalid external_id key"))?;
    let ext = ExternalId { namespace, value };
    let canonical = ext
        .key()
        .map_err(|_| Error::Invalid("invalid external_id key"))?;
    if canonical != raw {
        return Err(Error::Invalid("non-canonical external_id key"));
    }
    Ok(ext)
}

fn counts_as_member(artifact: &Item, binding: &ItemEdge) -> bool {
    matches!(
        binding
            .properties
            .get(MEDIA_ROLE)
            .or_else(|| artifact.properties.get(MEDIA_ROLE))
            .and_then(serde_json::Value::as_str),
        Some("primary" | "cover" | "attachment" | "ugoira")
    )
}

fn binding_matches_scope(scope: &SuppressionScope, binding: &ItemEdge) -> bool {
    match scope {
        SuppressionScope::WholeMember => true,
        SuppressionScope::Variant { variant_key } => edge_variant_key(binding) == variant_key,
    }
}

async fn edges_from_in(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    parent: &str,
    relation: &str,
) -> Result<Vec<ItemEdge>> {
    let mut edges: Vec<ItemEdge> = Vec::new();
    loop {
        let after = edges.last().map(|edge| edge.id.as_str());
        let mut page = publication_edges_from(tx, space, parent, relation, after, store::MAX_PAGE)
            .await
            .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        edges.append(&mut page);
        if !full {
            return Ok(edges);
        }
    }
}

async fn edges_to_in(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    child: &str,
    relation: &str,
) -> Result<Vec<ItemEdge>> {
    let mut edges: Vec<ItemEdge> = Vec::new();
    loop {
        let after = edges.last().map(|edge| edge.id.as_str());
        let mut page = publication_edges_to(tx, space, child, relation, after, store::MAX_PAGE)
            .await
            .map_err(item_error)?;
        let full = page.len() == store::MAX_PAGE as usize;
        edges.append(&mut page);
        if !full {
            return Ok(edges);
        }
    }
}

async fn resolve_unique_parent_work(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    artifact_id: &str,
    expected_work_key: Option<&str>,
    live_work_hint: Option<&str>,
) -> Result<Item> {
    let edges = edges_to_in(tx, space, artifact_id, WORK_ARTIFACT_RELATION).await?;
    let mut matched: Option<Item> = None;
    for edge in edges {
        if !edge.alive {
            continue;
        }
        let Some(work) = publication_item(tx, space, &edge.parent)
            .await
            .map_err(item_error)?
        else {
            continue;
        };
        if !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            continue;
        }
        if let Some(expected_wk) = expected_work_key
            && work
                .properties
                .get(EXTERNAL_ID_PROPERTY)
                .and_then(serde_json::Value::as_str)
                != Some(expected_wk)
        {
            continue;
        }
        if matched.is_some() {
            return Err(Error::Conflict);
        }
        matched = Some(work);
    }
    let work = matched.ok_or(Error::Conflict)?;
    if let Some(hint) = live_work_hint
        && work.summary.id != hint
    {
        return Err(Error::Conflict);
    }
    Ok(work)
}

async fn compute_hide_mutations(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    work: &Item,
    artifact: &Item,
    primary_binding_id: Option<&str>,
    extra_binding_ids: &[String],
    trash_id: &str,
) -> Result<Vec<ItemMutation>> {
    let mut hiding: BTreeSet<&str> = BTreeSet::new();
    let mut mutations = Vec::new();
    if let Some(binding_id) = primary_binding_id {
        hiding.insert(binding_id);
        mutations.push(ItemMutation::SetManagedEdgeHidden {
            edge_id: binding_id.to_owned(),
            tag: trash_id.to_owned(),
            hidden: true,
        });
    }
    let extra_tag = format!("trove:suppression-replay:{trash_id}");
    for binding_id in extra_binding_ids {
        if hiding.insert(binding_id.as_str()) {
            mutations.push(ItemMutation::SetManagedEdgeHidden {
                edge_id: binding_id.clone(),
                tag: extra_tag.clone(),
                hidden: true,
            });
        }
    }
    if hiding.is_empty() {
        return Ok(mutations);
    }
    let mut artifact_has_sibling = false;
    let mut work_has_sibling = false;
    for edge in edges_from_in(tx, space, &work.summary.id, WORK_ARTIFACT_RELATION).await? {
        if !edge.visible {
            continue;
        }
        let Some(sib_artifact) = publication_item(tx, space, &edge.child)
            .await
            .map_err(item_error)?
        else {
            continue;
        };
        for binding in edges_from_in(tx, space, &edge.child, ARTIFACT_FILE_RELATION).await? {
            if !binding.visible || hiding.contains(binding.id.as_str()) {
                continue;
            }
            if counts_as_member(&sib_artifact, &binding) {
                work_has_sibling = true;
                if edge.child == artifact.summary.id {
                    artifact_has_sibling = true;
                }
            }
        }
    }
    if !artifact_has_sibling && artifact.summary.alive {
        mutations.push(ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(artifact.summary.id.clone()),
            tag: artifact.summary.id.clone(),
            hidden: true,
        });
    }
    if !work_has_sibling && work.summary.alive {
        mutations.push(ItemMutation::SetManagedItemHidden {
            item: ItemRef::Id(work.summary.id.clone()),
            tag: work.summary.id.clone(),
            hidden: true,
        });
    }
    Ok(mutations)
}

impl Management {
    /// Idempotently replay a validated, complete suppression export into this library,
    /// mapping canonical identities against the destination catalog graph and hiding
    /// any matching live visible bindings atomically.
    pub async fn replay_deletion_suppressions(
        &self,
        export: &DeletionSuppressionExport,
    ) -> Result<SuppressionReplayReport> {
        self.store
            .replay_deletion_suppressions(&self.platform, export)
            .await
    }
}

impl ManagementStore {
    /// Export every active deletion suppression (`RECOVERABLE` and `EXPIRED`) for `workspace_id`.
    ///
    /// Any active row missing a canonical three-class member key is captured under
    /// `unmapped_entries` so downstream replay and cutover fail closed.
    pub async fn export_active_deletion_suppressions(
        &self,
        workspace_id: &str,
    ) -> Result<DeletionSuppressionExport> {
        store::text(workspace_id, 256)?;
        let rows = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(workspace_id))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .order_by_asc(entry::Column::TrashId)
            .all(&self.connection)
            .await?;
        let mut entries = Vec::with_capacity(rows.len());
        let mut unmapped_entries = Vec::new();
        for row in &rows {
            match export_row(row) {
                Ok(exported) => entries.push(exported),
                Err(unmapped) => unmapped_entries.push(*unmapped),
            }
        }
        let mut export = DeletionSuppressionExport {
            format_version: SUPPRESSION_EXPORT_FORMAT_VERSION,
            workspace_id: workspace_id.to_owned(),
            entries,
            unmapped_entries,
            content_digest: String::new(),
        };
        export.content_digest = export.compute_digest()?;
        export.validate()?;
        Ok(export)
    }

    /// Idempotently replay a validated, complete suppression export into this destination
    /// library by resolving each suppression's canonical identity (`source_member_key`,
    /// `source_work_key`, `scope`) against the destination catalog graph, mapping references
    /// to destination UUIDs (never blindly copying stale source UUIDs), and atomically
    /// hiding any matching live visible bindings in the destination graph.
    ///
    /// Fails closed if the export has invalid integrity, any `unmapped_entries`, an
    /// unmappable `Recoverable` entry, ambiguous destination entities, or conflicting
    /// existing `trash_id` metadata.
    pub async fn replay_deletion_suppressions(
        &self,
        platform: &Store,
        export: &DeletionSuppressionExport,
    ) -> Result<SuppressionReplayReport> {
        export.validate()?;
        if !export.is_complete() {
            return Err(Error::Conflict);
        }
        let library = self.library(&export.workspace_id)?;
        let catalog = library.catalog();
        let space = library.space();

        let mut replayed_count = 0usize;
        let mut already_present_count = 0usize;
        let mut hidden_bindings_count = 0usize;
        let mut mapped_references_count = 0usize;
        let mut mapped_works: BTreeMap<String, String> = BTreeMap::new();
        let mut mapped_artifacts: BTreeMap<String, String> = BTreeMap::new();

        for item in &export.entries {
            let member_ext = parse_external_id_key(&item.source_member_key)?;
            let work_ext_opt = item
                .source_work_key
                .as_deref()
                .map(parse_external_id_key)
                .transpose()?;

            // Perform Catalog lookups before opening any SQLite write transaction.
            let live_artifacts = catalog
                .lookup(
                    Some(ARTIFACT_TYPE.into()),
                    member_ext.clone(),
                    String::new(),
                    2,
                )
                .await
                .map_err(catalog_error)?;
            if live_artifacts.entries.len() > 1 {
                return Err(Error::Conflict);
            }
            let live_artifact_id = live_artifacts.entries.first().map(|e| e.item.id.clone());

            let live_work_id = if let Some(work_ext) = &work_ext_opt {
                let live_works = catalog
                    .lookup(Some(WORK_TYPE.into()), work_ext.clone(), String::new(), 2)
                    .await
                    .map_err(catalog_error)?;
                if live_works.entries.len() > 1 {
                    return Err(Error::Conflict);
                }
                live_works.entries.first().map(|e| e.item.id.clone())
            } else {
                None
            };

            let tx = self.begin().await?;
            let step_result = async {
                if let Some(existing) = entry::Entity::find_by_id(&item.trash_id).one(&tx).await? {
                    let existing_exported = export_row(&existing).map_err(|_| Error::Conflict)?;
                    let mut diffs = Vec::new();
                    compare_canonical_suppressions(item, &existing_exported, &mut diffs);
                    if !diffs.is_empty() {
                        return Err(Error::Conflict);
                    }
                    // Fail closed if the existing destination row still points at unmapped
                    // source UUIDs or leaves any suppressed variant visible.
                    verify_row_graph_references_in(
                        &tx,
                        &space,
                        item,
                        &existing_exported,
                        live_work_id.as_deref(),
                    )
                    .await
                    .map_err(|_| Error::Conflict)?;
                    if let Some(art_id) = live_artifact_id.as_deref() {
                        let visible_violations =
                            find_live_suppressed_bindings_in(&tx, &space, art_id, &item.scope)
                                .await?;
                        if !visible_violations.is_empty() {
                            return Err(Error::Conflict);
                        }
                    }
                    let known_work = existing_exported
                        .source_work_key
                        .clone()
                        .map(|wk| (wk, existing_exported.member.work_id.clone()));
                    let known_art =
                        if publication_item(&tx, &space, &existing_exported.member.artifact_id)
                            .await
                            .map_err(item_error)?
                            .is_some()
                        {
                            Some((
                                item.source_member_key.clone(),
                                existing_exported.member.artifact_id.clone(),
                            ))
                        } else {
                            None
                        };
                    return Ok((false, 0, false, known_work, known_art, None));
                }

                // Resolve destination Artifact ID (live lookup -> batch cache -> existing row).
                let mut dest_artifact_id = live_artifact_id.clone();
                if dest_artifact_id.is_none() {
                    if let Some(cached) = mapped_artifacts.get(&item.source_member_key) {
                        dest_artifact_id = Some(cached.clone());
                    } else if let Some(prev) = entry::Entity::find()
                        .filter(entry::Column::Workspace.eq(&item.workspace_id))
                        .filter(entry::Column::SourceMemberKey.eq(&item.source_member_key))
                        .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                        .order_by_asc(entry::Column::TrashId)
                        .one(&tx)
                        .await?
                        && let Ok(decoded) = decode_entry(&prev)
                        && let Some(member) = decoded.member.into_option()
                        && let Some(art) = publication_item(&tx, &space, &member.artifact_id)
                            .await
                            .map_err(item_error)?
                        && art.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
                        && art
                            .properties
                            .get(EXTERNAL_ID_PROPERTY)
                            .and_then(serde_json::Value::as_str)
                            == Some(item.source_member_key.as_str())
                    {
                        dest_artifact_id = Some(member.artifact_id);
                    }
                }

                // Resolve destination Work ID (live lookup -> batch cache -> existing row).
                let mut dest_work_hint = live_work_id.clone();
                if dest_work_hint.is_none()
                    && let Some(wk) = item.source_work_key.as_deref()
                {
                    if let Some(cached) = mapped_works.get(wk) {
                        dest_work_hint = Some(cached.clone());
                    } else if let Some(prev) = entry::Entity::find()
                        .filter(entry::Column::Workspace.eq(&item.workspace_id))
                        .filter(entry::Column::SourceWorkKey.eq(wk))
                        .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
                        .order_by_asc(entry::Column::TrashId)
                        .one(&tx)
                        .await?
                        && let Ok(decoded) = decode_entry(&prev)
                        && let Some(member) = decoded.member.into_option()
                        && let Some(work) = publication_item(&tx, &space, &member.work_id)
                            .await
                            .map_err(item_error)?
                        && work.summary.types.iter().any(|ty| ty == WORK_TYPE)
                        && work
                            .properties
                            .get(EXTERNAL_ID_PROPERTY)
                            .and_then(serde_json::Value::as_str)
                            == Some(wk)
                    {
                        dest_work_hint = Some(member.work_id);
                    }
                }

                let mut mapped_item = item.clone();
                let mut hidden_count = 0usize;
                let mut mapped_ref = false;
                let mut committed_changes = None;
                let mut recorded_work = None;
                let mut recorded_art = None;

                match item.state {
                    DeletionSuppressionState::Recoverable => {
                        let art_id = dest_artifact_id.ok_or(Error::Conflict)?;
                        let artifact = publication_item(&tx, &space, &art_id)
                            .await
                            .map_err(item_error)?
                            .ok_or(Error::Conflict)?;
                        if !artifact.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
                            || artifact
                                .properties
                                .get(EXTERNAL_ID_PROPERTY)
                                .and_then(serde_json::Value::as_str)
                                != Some(item.source_member_key.as_str())
                        {
                            return Err(Error::Conflict);
                        }
                        let work = resolve_unique_parent_work(
                            &tx,
                            &space,
                            &art_id,
                            item.source_work_key.as_deref(),
                            dest_work_hint.as_deref(),
                        )
                        .await?;

                        let rep_edges =
                            edges_from_in(&tx, &space, &art_id, ARTIFACT_FILE_RELATION).await?;
                        let mut primary_binding: Option<(ItemEdge, Item)> = None;
                        let mut extra_visible_to_hide: Vec<String> = Vec::new();
                        for edge in rep_edges {
                            let is_primary_variant =
                                edge_variant_key(&edge) == item.deleted_variant_key;
                            if is_primary_variant {
                                let Some(file_item) = publication_item(&tx, &space, &edge.child)
                                    .await
                                    .map_err(item_error)?
                                else {
                                    continue;
                                };
                                let file_matches = file_item.summary.alive
                                    && file_item.summary.kind == ItemContentKind::File
                                    && file_item.summary.file.as_ref().is_some_and(|f| {
                                        f.hash == item.member.file_hash
                                            && f.size == item.member.file_size
                                            && f.media_type == item.member.file_media_type
                                    });
                                if file_matches && counts_as_member(&artifact, &edge) {
                                    if primary_binding.is_some() {
                                        return Err(Error::Conflict);
                                    }
                                    primary_binding = Some((edge, file_item));
                                    continue;
                                }
                            }
                            if edge.visible && binding_matches_scope(&item.scope, &edge) {
                                extra_visible_to_hide.push(edge.id);
                            }
                        }
                        let (dest_binding, dest_file) = primary_binding.ok_or(Error::Conflict)?;
                        let primary_to_hide =
                            dest_binding.visible.then_some(dest_binding.id.as_str());
                        if !dest_binding.visible && dest_binding.alive {
                            // Edge is alive but invisible only because parent was hidden without
                            // tagging this binding; still tag-hide the binding under `trash_id` so
                            // `restore_member` sees `!binding.alive` and can restore cleanly.
                            return Err(Error::Conflict);
                        }
                        let mutations = compute_hide_mutations(
                            &tx,
                            &space,
                            &work,
                            &artifact,
                            primary_to_hide,
                            &extra_visible_to_hide,
                            &item.trash_id,
                        )
                        .await?;
                        if !mutations.is_empty() {
                            hidden_count = usize::from(primary_to_hide.is_some())
                                + extra_visible_to_hide.len();
                            let state = publication_state(&tx, &space).await.map_err(item_error)?;
                            let cmd = format!("trove:suppression-replay:{}", item.trash_id);
                            let (applied, committed) = platform
                                .item_mutate_for_publish(
                                    &tx,
                                    &space,
                                    &cmd,
                                    &state.applied_version,
                                    &mutations,
                                )
                                .await
                                .map_err(item_error)?;
                            if !applied.receipt.applied || !applied.receipt.durable {
                                return Err(Error::Schema);
                            }
                            committed_changes = Some(committed);
                        }
                        mapped_item.member.work_id = work.summary.id.clone();
                        mapped_item.member.artifact_id = artifact.summary.id.clone();
                        mapped_item.member.binding_id = dest_binding.id;
                        mapped_item.member.file_id = dest_file.summary.id;
                        mapped_ref = true;
                        if let Some(wk) = &mapped_item.source_work_key {
                            recorded_work = Some((wk.clone(), work.summary.id));
                        }
                        recorded_art = Some((item.source_member_key.clone(), artifact.summary.id));
                    }
                    DeletionSuppressionState::Expired => {
                        if let Some(art_id) = dest_artifact_id {
                            let artifact = publication_item(&tx, &space, &art_id)
                                .await
                                .map_err(item_error)?
                                .ok_or(Error::Conflict)?;
                            if !artifact.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
                                || artifact
                                    .properties
                                    .get(EXTERNAL_ID_PROPERTY)
                                    .and_then(serde_json::Value::as_str)
                                    != Some(item.source_member_key.as_str())
                            {
                                return Err(Error::Conflict);
                            }
                            let work = resolve_unique_parent_work(
                                &tx,
                                &space,
                                &art_id,
                                item.source_work_key.as_deref(),
                                dest_work_hint.as_deref(),
                            )
                            .await?;
                            let rep_edges =
                                edges_from_in(&tx, &space, &art_id, ARTIFACT_FILE_RELATION).await?;
                            let mut visible_to_hide: Vec<ItemEdge> = Vec::new();
                            for edge in rep_edges {
                                if edge.visible && binding_matches_scope(&item.scope, &edge) {
                                    visible_to_hide.push(edge);
                                }
                            }
                            if !visible_to_hide.is_empty() {
                                let primary_edge = visible_to_hide
                                    .iter()
                                    .find(|e| edge_variant_key(e) == item.deleted_variant_key)
                                    .unwrap_or(&visible_to_hide[0])
                                    .clone();
                                let extra_ids: Vec<String> = visible_to_hide
                                    .iter()
                                    .filter(|e| e.id != primary_edge.id)
                                    .map(|e| e.id.clone())
                                    .collect();
                                let mutations = compute_hide_mutations(
                                    &tx,
                                    &space,
                                    &work,
                                    &artifact,
                                    Some(&primary_edge.id),
                                    &extra_ids,
                                    &item.trash_id,
                                )
                                .await?;
                                if !mutations.is_empty() {
                                    hidden_count = visible_to_hide.len();
                                    let state =
                                        publication_state(&tx, &space).await.map_err(item_error)?;
                                    let cmd = format!("trove:suppression-replay:{}", item.trash_id);
                                    let (applied, committed) = platform
                                        .item_mutate_for_publish(
                                            &tx,
                                            &space,
                                            &cmd,
                                            &state.applied_version,
                                            &mutations,
                                        )
                                        .await
                                        .map_err(item_error)?;
                                    if !applied.receipt.applied || !applied.receipt.durable {
                                        return Err(Error::Schema);
                                    }
                                    committed_changes = Some(committed);
                                }
                                mapped_item.member.binding_id = primary_edge.id;
                                mapped_item.member.file_id = primary_edge.child;
                            }
                            mapped_item.member.work_id = work.summary.id.clone();
                            mapped_item.member.artifact_id = artifact.summary.id.clone();
                            mapped_ref = true;
                            if let Some(wk) = &mapped_item.source_work_key {
                                recorded_work = Some((wk.clone(), work.summary.id));
                            }
                            recorded_art =
                                Some((item.source_member_key.clone(), artifact.summary.id));
                        } else if let Some(work_id) = dest_work_hint {
                            // Destination rebuilt library has the Work (via sibling artifacts)
                            // without re-importing this expired-deleted Artifact. Map `work_id`
                            // to the real destination Work UUID so sibling publication reuses it.
                            let work = publication_item(&tx, &space, &work_id)
                                .await
                                .map_err(item_error)?
                                .ok_or(Error::Conflict)?;
                            if !work.summary.types.iter().any(|ty| ty == WORK_TYPE)
                                || item.source_work_key.as_deref().is_some_and(|wk| {
                                    work.properties
                                        .get(EXTERNAL_ID_PROPERTY)
                                        .and_then(serde_json::Value::as_str)
                                        != Some(wk)
                                })
                            {
                                return Err(Error::Conflict);
                            }
                            mapped_item.member.work_id = work.summary.id.clone();
                            mapped_ref = true;
                            if let Some(wk) = &mapped_item.source_work_key {
                                recorded_work = Some((wk.clone(), work.summary.id));
                            }
                        } else {
                            // Neither the expired Artifact nor its Work exists in the rebuilt
                            // destination library. Clear `source_work_key` so stale source
                            // `work_id` is never dereferenced by sibling publication while
                            // `source_member_key` / `source_variant_key` remain active forever.
                            mapped_item.source_work_key = None;
                        }
                    }
                }

                let active = build_row_model(&mapped_item)?;
                entry::Entity::insert(active)
                    .exec_without_returning(&tx)
                    .await?;
                if mapped_item.state == DeletionSuppressionState::Recoverable {
                    directory::changed(&tx, &mapped_item.workspace_id, &mapped_item.operator)
                        .await?;
                }
                Ok((
                    true,
                    hidden_count,
                    mapped_ref,
                    recorded_work,
                    recorded_art,
                    committed_changes,
                ))
            }
            .await;

            let (replayed, hidden, mapped_ref, recorded_work, recorded_art, committed) =
                store::finish(tx, step_result).await?;
            if let Some(committed) = committed {
                platform.publish_committed_items(&space, committed);
            }
            if replayed {
                replayed_count += 1;
                hidden_bindings_count += hidden;
                if mapped_ref {
                    mapped_references_count += 1;
                }
            } else {
                already_present_count += 1;
            }
            if let Some((wk, work_id)) = recorded_work {
                mapped_works.insert(wk, work_id);
            }
            if let Some((mk, art_id)) = recorded_art {
                mapped_artifacts.insert(mk, art_id);
            }
        }

        if replayed_count > 0 {
            self.notify_storage_changed().await?;
        }
        Ok(SuppressionReplayReport {
            workspace_id: export.workspace_id.clone(),
            replayed_count,
            already_present_count,
            hidden_bindings_count,
            mapped_references_count,
        })
    }

    /// Fail-closed verification that 100% of active deletion suppressions in `expected`:
    /// (a) exist with valid canonical suppression metadata AND resolvable destination
    ///     catalog graph references (for restore and sibling publication — never stale
    ///     unmapped source UUIDs),
    /// (b) pass live exclusion probes, AND
    /// (c) have ZERO matching suppressed variants still live/visible in the destination
    ///     catalog graph.
    pub async fn verify_deletion_suppressions(
        &self,
        expected: &DeletionSuppressionExport,
    ) -> Result<SuppressionVerificationReport> {
        expected.validate()?;
        let library = self.library(&expected.workspace_id)?;
        let catalog = library.catalog();
        let space = library.space();
        let mut mismatches = Vec::new();
        let mut verified_count = 0usize;
        let expected_ids: BTreeSet<&str> = expected
            .entries
            .iter()
            .map(|entry| entry.trash_id.as_str())
            .collect();

        for exp in &expected.entries {
            let Some(row) = entry::Entity::find_by_id(&exp.trash_id)
                .one(&self.connection)
                .await?
            else {
                mismatches.push(SuppressionMismatch::Missing {
                    trash_id: exp.trash_id.clone(),
                    source_member_key: exp.source_member_key.clone(),
                });
                continue;
            };
            let actual = match export_row(&row) {
                Ok(parsed) => parsed,
                Err(unmapped) => {
                    mismatches.push(SuppressionMismatch::CorruptRow {
                        trash_id: exp.trash_id.clone(),
                        reason: unmapped.reason,
                    });
                    continue;
                }
            };
            let before_len = mismatches.len();
            compare_canonical_suppressions(exp, &actual, &mut mismatches);

            // Check live catalog lookups for destination Work & Artifact before reading storage.
            let member_ext = parse_external_id_key(&exp.source_member_key)?;
            let live_artifacts = catalog
                .lookup(
                    Some(ARTIFACT_TYPE.into()),
                    member_ext.clone(),
                    String::new(),
                    16,
                )
                .await
                .map_err(catalog_error)?;
            let live_work_id = if let Some(wk) = exp.source_work_key.as_deref() {
                let work_ext = parse_external_id_key(wk)?;
                let live_works = catalog
                    .lookup(Some(WORK_TYPE.into()), work_ext, String::new(), 2)
                    .await
                    .map_err(catalog_error)?;
                if live_works.entries.len() > 1 {
                    mismatches.push(SuppressionMismatch::UnresolvedGraphReference {
                        trash_id: exp.trash_id.clone(),
                        reason: "ambiguous live destination works for source_work_key".into(),
                    });
                    None
                } else {
                    live_works.entries.first().map(|e| e.item.id.clone())
                }
            } else {
                None
            };

            // (a) Verify destination graph references resolve cleanly (no stale source UUIDs)
            // and (b) verify ZERO suppressed variants remain live/visible in the destination graph.
            struct VerificationGraphCheck {
                ref_verdict: std::result::Result<(), String>,
                live_violations: Vec<(String, String, String)>,
            }
            let tx = self.begin().await?;
            let graph_check: Result<VerificationGraphCheck> = async {
                let ref_verdict = verify_row_graph_references_in(
                    &tx,
                    &space,
                    exp,
                    &actual,
                    live_work_id.as_deref(),
                )
                .await;
                let mut checked_artifacts: BTreeSet<String> = live_artifacts
                    .entries
                    .into_iter()
                    .map(|entry| entry.item.id)
                    .collect();
                if publication_item(&tx, &space, &actual.member.artifact_id)
                    .await
                    .map_err(item_error)?
                    .is_some()
                {
                    checked_artifacts.insert(actual.member.artifact_id.clone());
                }
                let mut live_violations = Vec::new();
                for artifact_id in checked_artifacts {
                    for (binding_id, variant_key) in
                        find_live_suppressed_bindings_in(&tx, &space, &artifact_id, &exp.scope)
                            .await?
                    {
                        live_violations.push((artifact_id.clone(), binding_id, variant_key));
                    }
                }
                Ok(VerificationGraphCheck {
                    ref_verdict,
                    live_violations,
                })
            }
            .await;
            let VerificationGraphCheck {
                ref_verdict,
                live_violations,
            } = store::finish(tx, graph_check).await?;
            if let Err(reason) = ref_verdict {
                mismatches.push(SuppressionMismatch::UnresolvedGraphReference {
                    trash_id: exp.trash_id.clone(),
                    reason,
                });
            }
            for (artifact_id, binding_id, variant_key) in live_violations {
                mismatches.push(SuppressionMismatch::LiveSuppressedVisibility {
                    trash_id: exp.trash_id.clone(),
                    source_member_key: exp.source_member_key.clone(),
                    artifact_id,
                    binding_id,
                    variant_key,
                });
            }

            // (c) Verify live exclusion probes enforce this suppression.
            let probe_ok = match &exp.scope {
                SuppressionScope::WholeMember => {
                    Self::recently_deleted_excludes_publication_in_transaction(
                        &self.connection,
                        &exp.workspace_id,
                        &exp.source_member_key,
                    )
                    .await?
                        && Self::recently_deleted_excludes_variant_in_transaction(
                            &self.connection,
                            &exp.workspace_id,
                            &exp.source_member_key,
                            &exp.deleted_variant_key,
                        )
                        .await?
                }
                SuppressionScope::Variant { variant_key } => {
                    Self::recently_deleted_excludes_variant_in_transaction(
                        &self.connection,
                        &exp.workspace_id,
                        &exp.source_member_key,
                        variant_key,
                    )
                    .await?
                }
            };
            if !probe_ok {
                mismatches.push(SuppressionMismatch::LiveProbeFailed {
                    trash_id: exp.trash_id.clone(),
                    source_member_key: exp.source_member_key.clone(),
                    scope: exp.scope.clone(),
                });
            }

            if mismatches.len() == before_len {
                verified_count += 1;
            }
        }

        let active_rows = entry::Entity::find()
            .filter(entry::Column::Workspace.eq(&expected.workspace_id))
            .filter(entry::Column::State.is_in([RECOVERABLE, EXPIRED]))
            .order_by_asc(entry::Column::TrashId)
            .all(&self.connection)
            .await?;
        let extra_active_trash_ids = active_rows
            .into_iter()
            .filter(|row| !expected_ids.contains(row.trash_id.as_str()))
            .map(|row| row.trash_id)
            .collect();

        Ok(SuppressionVerificationReport {
            workspace_id: expected.workspace_id.clone(),
            expected_count: expected.entries.len(),
            verified_count,
            unmapped_entries: expected.unmapped_entries.clone(),
            mismatches,
            extra_active_trash_ids,
        })
    }
}

async fn find_live_suppressed_bindings_in(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    artifact_id: &str,
    scope: &SuppressionScope,
) -> Result<Vec<(String, String)>> {
    let mut violations = Vec::new();
    for edge in edges_from_in(tx, space, artifact_id, ARTIFACT_FILE_RELATION).await? {
        if edge.visible && binding_matches_scope(scope, &edge) {
            violations.push((edge.id.clone(), edge_variant_key(&edge).to_owned()));
        }
    }
    Ok(violations)
}

async fn verify_row_graph_references_in(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    expected: &ActiveDeletionSuppression,
    actual: &ActiveDeletionSuppression,
    live_work_id: Option<&str>,
) -> std::result::Result<(), String> {
    match expected.state {
        DeletionSuppressionState::Recoverable => {
            let work = publication_item(tx, space, &actual.member.work_id)
                .await
                .map_err(|e| format!("failed to read destination work: {e:?}"))?
                .ok_or_else(|| {
                    format!(
                        "recoverable work_id '{}' does not exist in destination graph",
                        actual.member.work_id
                    )
                })?;
            if !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
                return Err("destination work_id is not a trove:work item".into());
            }
            if let Some(wk) = expected.source_work_key.as_deref()
                && work
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(serde_json::Value::as_str)
                    != Some(wk)
            {
                return Err(
                    "destination work_id external_id does not match source_work_key".into(),
                );
            }
            let artifact = publication_item(tx, space, &actual.member.artifact_id)
                .await
                .map_err(|e| format!("failed to read destination artifact: {e:?}"))?
                .ok_or_else(|| {
                    format!(
                        "recoverable artifact_id '{}' does not exist in destination graph",
                        actual.member.artifact_id
                    )
                })?;
            if !artifact.summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
                || artifact
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(serde_json::Value::as_str)
                    != Some(expected.source_member_key.as_str())
            {
                return Err(
                    "destination artifact_id does not match canonical source_member_key".into(),
                );
            }
            let file_item = publication_item(tx, space, &actual.member.file_id)
                .await
                .map_err(|e| format!("failed to read destination file: {e:?}"))?
                .ok_or_else(|| {
                    format!(
                        "recoverable file_id '{}' does not exist in destination graph",
                        actual.member.file_id
                    )
                })?;
            let file_matches = file_item.summary.alive
                && file_item.summary.kind == ItemContentKind::File
                && file_item.summary.file.as_ref().is_some_and(|f| {
                    f.hash == expected.member.file_hash
                        && f.size == expected.member.file_size
                        && f.media_type == expected.member.file_media_type
                });
            if !file_matches {
                return Err(
                    "destination file_id is not a live File matching exported hash/size/media_type"
                        .into(),
                );
            }
            let binding = publication_edge(tx, space, &actual.member.binding_id)
                .await
                .map_err(|e| format!("failed to read destination binding: {e:?}"))?
                .ok_or_else(|| {
                    format!(
                        "recoverable binding_id '{}' does not exist in destination graph",
                        actual.member.binding_id
                    )
                })?;
            if binding.relation != ARTIFACT_FILE_RELATION
                || binding.parent != actual.member.artifact_id
                || binding.child != actual.member.file_id
                || binding.alive
                || edge_variant_key(&binding) != expected.deleted_variant_key
                || !counts_as_member(&artifact, &binding)
            {
                return Err(
                    "destination binding_id is not a hidden representation matching this suppression"
                        .into(),
                );
            }
            let owns = edges_from_in(tx, space, &actual.member.work_id, WORK_ARTIFACT_RELATION)
                .await
                .map_err(|e| format!("failed to read work->artifact edges: {e:?}"))?
                .iter()
                .any(|edge| edge.alive && edge.child == actual.member.artifact_id);
            if !owns {
                return Err("destination work_id does not own destination artifact_id".into());
            }
            Ok(())
        }
        DeletionSuppressionState::Expired => {
            if let Some(wk) = actual.source_work_key.as_deref() {
                let work = publication_item(tx, space, &actual.member.work_id)
                    .await
                    .map_err(|e| format!("failed to read destination work: {e:?}"))?
                    .ok_or_else(|| {
                        format!(
                            "expired suppression retains source_work_key but work_id '{}' does not exist in destination graph",
                            actual.member.work_id
                        )
                    })?;
                if !work.summary.types.iter().any(|ty| ty == WORK_TYPE)
                    || work
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(serde_json::Value::as_str)
                        != Some(wk)
                {
                    return Err(
                        "expired suppression work_id does not match destination source_work_key"
                            .into(),
                    );
                }
            } else if expected.source_work_key.is_some() && live_work_id.is_some() {
                return Err(
                    "expired suppression cleared source_work_key even though a live destination Work exists"
                        .into(),
                );
            }
            Ok(())
        }
    }
}

fn compare_canonical_suppressions(
    exp: &ActiveDeletionSuppression,
    act: &ActiveDeletionSuppression,
    mismatches: &mut Vec<SuppressionMismatch>,
) {
    let mut check = |field: &str, expected: String, actual: String| {
        if expected != actual {
            mismatches.push(SuppressionMismatch::FieldMismatch {
                trash_id: exp.trash_id.clone(),
                field: field.into(),
                expected,
                actual,
            });
        }
    };
    check(
        "workspace_id",
        exp.workspace_id.clone(),
        act.workspace_id.clone(),
    );
    check("operator", exp.operator.clone(), act.operator.clone());
    check("command_id", exp.command_id.clone(), act.command_id.clone());
    check(
        "deletion_revision",
        exp.deletion_revision.to_string(),
        act.deletion_revision.to_string(),
    );
    check(
        "trashed_at_ms",
        exp.trashed_at_ms.to_string(),
        act.trashed_at_ms.to_string(),
    );
    check(
        "expires_at_ms",
        exp.expires_at_ms.to_string(),
        act.expires_at_ms.to_string(),
    );
    check(
        "state",
        format!("{:?}", exp.state),
        format!("{:?}", act.state),
    );
    check(
        "member_class",
        format!("{:?}", exp.member_class),
        format!("{:?}", act.member_class),
    );
    check(
        "source_member_key",
        exp.source_member_key.clone(),
        act.source_member_key.clone(),
    );
    check(
        "scope",
        format!("{:?}", exp.scope),
        format!("{:?}", act.scope),
    );
    check(
        "deleted_variant_key",
        exp.deleted_variant_key.clone(),
        act.deleted_variant_key.clone(),
    );
    if exp.state == DeletionSuppressionState::Recoverable || act.source_work_key.is_some() {
        check(
            "source_work_key",
            format!("{:?}", exp.source_work_key),
            format!("{:?}", act.source_work_key),
        );
    }
    check(
        "member.file_hash",
        exp.member.file_hash.clone(),
        act.member.file_hash.clone(),
    );
    check(
        "member.file_size",
        exp.member.file_size.to_string(),
        act.member.file_size.to_string(),
    );
    check(
        "member.file_media_type",
        exp.member.file_media_type.clone(),
        act.member.file_media_type.clone(),
    );
    check(
        "origin",
        format!("{:?}", exp.origin),
        format!("{:?}", act.origin),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::sea_query::Expr;
    use std::sync::Arc;
    use trove_core::library::{
        ItemContentKind, ItemFile, ItemMutation, ItemQuery, ItemQueryScope, Library,
        catalog::{
            ARTIFACT_FILE_RELATION, ExternalId, WORK_ARTIFACT_RELATION,
            identity::{AccountScope, LocalMemberIdentity, LocalPromotionEvidence, MemberIdentity},
            projection::{PublicationMetadata, PublishedFile},
        },
        views::{DirectoryKey, presets::DATE_TYPE_VIEW},
    };
    use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};

    fn id() -> String {
        uuid::Uuid::now_v7().to_string()
    }

    async fn open_store(
        dir: &std::path::Path,
        name: &str,
    ) -> (Arc<Owner>, Arc<weft_storage::Store>, ManagementStore) {
        let url = format!("sqlite:{}", dir.join(name).display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        (owner, platform, store)
    }

    async fn create_and_project_file(
        dir: &std::path::Path,
        files: &ManagedFiles,
        library: &Library,
        provider: &str,
        bytes: &[u8],
        name: &str,
        metadata: &PublicationMetadata,
    ) -> (String, String, String, String, ItemFile) {
        let path = dir.join(format!("{}-{name}", id()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = files.import_file(&path).await.unwrap();
        let file = ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "image/jpeg".into(),
        };
        let created = library
            .apply(
                id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: name.into(),
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap();
        let file_id = created.created_items["file"].clone();
        library
            .catalog()
            .project_metadata(
                provider,
                PublishedFile {
                    item_id: &file_id,
                    file: Some(&file),
                    first_published_at_ms: Some(1_780_450_000_000),
                    ..Default::default()
                },
                metadata,
            )
            .await
            .unwrap();
        let rep = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file_id.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        let artifact_id = rep.entries[0].item.id.clone();
        let binding_id = rep.entries[0].edge.as_ref().unwrap().id.clone();
        let works = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: artifact_id.clone(),
                        relation: WORK_ARTIFACT_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        let work_id = works.entries[0].item.id.clone();
        (work_id, artifact_id, binding_id, file_id, file)
    }

    fn trash_request(
        workspace: &str,
        work_id: String,
        artifact_id: String,
        binding_id: String,
        file_id: String,
        file: ItemFile,
        name: &str,
    ) -> crate::api::TrashMemberRequest {
        crate::api::TrashMemberRequest {
            workspace_id: workspace.into(),
            command_id: id(),
            member: Some(TrashMember {
                work_id,
                artifact_id,
                binding_id,
                file_id,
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
                name: name.into(),
                parent_json: serde_json::to_vec(&DirectoryKey {
                    library: trove_core::library::ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: workspace.into(),
                    },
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

    #[tokio::test]
    async fn export_replay_and_verify_covers_all_three_classes_and_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = "rebuild-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let (src_owner, src_platform, src_store) = open_store(dir.path(), "source.db").await;
        let src_lib = Library::local(src_owner.clone(), workspace);
        src_lib.catalog().initialize().await.unwrap();

        // 1. Class 1: Platform member with two variants (delete only "1080p" -> Variant scope;
        //    also delete a second platform member whole -> WholeMember + Expired).
        let plat_v1 = PublicationMetadata::parse(
            &serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "work:1" }, "title": "W1" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "m:1" }, "name": "orig.jpg", "kind": "image", "variant_key": "original" }
            }))
            .unwrap(),
        )
        .unwrap();
        let plat_v2 = PublicationMetadata::parse(
            &serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "work:1" }, "title": "W1" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "m:1" }, "name": "1080.jpg", "kind": "image", "variant_key": "1080p" }
            }))
            .unwrap(),
        )
        .unwrap();
        let _keep = create_and_project_file(
            dir.path(),
            &files,
            &src_lib,
            "trove.alpha",
            b"plat-orig",
            "orig.jpg",
            &plat_v1,
        )
        .await;
        let (w1, a1, b1, f1, file1) = create_and_project_file(
            dir.path(),
            &files,
            &src_lib,
            "trove.alpha",
            b"plat-1080",
            "1080.jpg",
            &plat_v2,
        )
        .await;
        let t0 = 1_780_500_000_000i64;
        src_store
            .delete_member(
                &src_platform,
                &scope,
                trash_request(
                    workspace,
                    w1.clone(),
                    a1.clone(),
                    b1.clone(),
                    f1.clone(),
                    file1,
                    "1080.jpg",
                ),
                || Ok(t0),
            )
            .await
            .unwrap();

        // 2. Class 2: SingleFileTarget member (whole member, expired).
        let dummy = ItemFile {
            hash: String::new(),
            size: 0,
            media_type: "image/jpeg".into(),
        };
        let single_meta = PublicationMetadata::from_file(
            "trove.cloud",
            "file:single-1",
            "single.jpg",
            &dummy,
            None,
        );
        let (w2, a2, b2, f2, file2) = create_and_project_file(
            dir.path(),
            &files,
            &src_lib,
            "trove.cloud",
            b"single-bytes",
            "single.jpg",
            &single_meta,
        )
        .await;
        let expired_receipt = src_store
            .delete_member(
                &src_platform,
                &scope,
                trash_request(workspace, w2, a2, b2, f2, file2, "single.jpg"),
                || Ok(t0 - RETENTION_MS - 1_000),
            )
            .await
            .unwrap();
        assert_eq!(
            src_store
                .expire_recently_deleted_at_for_test(t0)
                .await
                .unwrap(),
            1
        );

        // 3. Class 3: Local durable UUID member (whole member, recoverable).
        let local_id = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
        let local_uuid = local_id.member_uuid.clone();
        let local_meta =
            PublicationMetadata::from_local_member(local_id, "local.jpg", &dummy, None).unwrap();
        let (w3, a3, b3, f3, file3) = create_and_project_file(
            dir.path(),
            &files,
            &src_lib,
            "weft.local-import",
            b"local-bytes",
            "local.jpg",
            &local_meta,
        )
        .await;
        src_store
            .delete_member(
                &src_platform,
                &scope,
                trash_request(
                    workspace,
                    w3.clone(),
                    a3.clone(),
                    b3.clone(),
                    f3.clone(),
                    file3,
                    "local.jpg",
                ),
                || Ok(t0 + 100),
            )
            .await
            .unwrap();

        // 4. Restored member MUST NOT appear in export.
        let restored_meta = PublicationMetadata::from_file(
            "trove.cloud",
            "file:restored",
            "restored.jpg",
            &dummy,
            None,
        );
        let (w4, a4, b4, f4, file4) = create_and_project_file(
            dir.path(),
            &files,
            &src_lib,
            "trove.cloud",
            b"restored-bytes",
            "restored.jpg",
            &restored_meta,
        )
        .await;
        let restored_receipt = src_store
            .delete_member(
                &src_platform,
                &scope,
                trash_request(workspace, w4, a4, b4, f4, file4, "restored.jpg"),
                || Ok(t0 + 200),
            )
            .await
            .unwrap();
        src_store
            .restore_member(
                &src_platform,
                &scope,
                crate::api::RestoreMemberRequest {
                    command_id: id(),
                    key: restored_receipt.key,
                    ..Default::default()
                },
                || Ok(t0 + 300),
            )
            .await
            .unwrap();

        // Export and verify JSON round-trip + tamper detection.
        let export = src_store
            .export_active_deletion_suppressions(workspace)
            .await
            .unwrap();
        assert!(export.is_complete());
        assert_eq!(export.entries.len(), 3);
        assert!(export.entries.iter().any(|e| {
            e.member_class == ExportedMemberClass::Platform
                && e.state == DeletionSuppressionState::Recoverable
                && e.scope
                    == SuppressionScope::Variant {
                        variant_key: "1080p".into(),
                    }
        }));
        assert!(export.entries.iter().any(|e| {
            e.member_class == ExportedMemberClass::SingleFileTarget
                && e.state == DeletionSuppressionState::Expired
                && e.scope == SuppressionScope::WholeMember
                && e.origin.is_none()
                && e.trash_id == expired_receipt.key.as_option().unwrap().trash_id
        }));
        assert!(export.entries.iter().any(|e| {
            e.member_class
                == ExportedMemberClass::Local {
                    member_uuid: local_uuid.clone(),
                }
                && e.state == DeletionSuppressionState::Recoverable
                && e.scope == SuppressionScope::WholeMember
                && e.origin.is_some()
        }));

        let encoded = export.to_json_bytes().unwrap();
        let decoded = DeletionSuppressionExport::from_json_bytes(&encoded).unwrap();
        assert_eq!(decoded, export);

        // Tampering with an entry invalidates the digest fail-closed.
        let mut tampered = decoded.clone();
        tampered.entries[0].expires_at_ms += 1;
        assert!(matches!(tampered.validate(), Err(Error::Invalid(_))));

        // Replaying Recoverable entries into an empty destination library MUST fail closed
        // because destination catalog graph references cannot be mapped.
        let (dst_owner, dst_platform, dst_store) = open_store(dir.path(), "candidate.db").await;
        let dst_lib = Library::local(dst_owner.clone(), workspace);
        dst_lib.catalog().initialize().await.unwrap();
        assert!(matches!(
            dst_store
                .replay_deletion_suppressions(&dst_platform, &decoded)
                .await,
            Err(Error::Conflict)
        ));

        // Rebuild destination library exposing the recoverable members under BRAND-NEW UUIDs
        // (leaving the expired SingleFileTarget un-imported in candidate.db).
        let (dst_w1_orig, dst_a1_orig, _, _, _) = create_and_project_file(
            dir.path(),
            &files,
            &dst_lib,
            "trove.alpha",
            b"plat-orig",
            "orig.jpg",
            &plat_v1,
        )
        .await;
        let (dst_w1, dst_a1, dst_b1, dst_f1, _) = create_and_project_file(
            dir.path(),
            &files,
            &dst_lib,
            "trove.alpha",
            b"plat-1080",
            "1080.jpg",
            &plat_v2,
        )
        .await;
        assert_eq!(dst_w1, dst_w1_orig);
        assert_eq!(dst_a1, dst_a1_orig);
        assert_ne!(dst_w1, w1);
        assert_ne!(dst_a1, a1);
        assert_ne!(dst_b1, b1);
        assert_ne!(dst_f1, f1);
        let (dst_w3, dst_a3, dst_b3, dst_f3, _) = create_and_project_file(
            dir.path(),
            &files,
            &dst_lib,
            "weft.local-import",
            b"local-bytes",
            "local.jpg",
            &local_meta,
        )
        .await;
        assert_ne!(dst_w3, w3);
        assert_ne!(dst_a3, a3);
        assert_ne!(dst_b3, b3);
        assert_ne!(dst_f3, f3);

        // Replay onto the rebuilt candidate store -> maps to destination UUIDs, hides live
        // exposed suppressed bindings, and verifies 100% cutover-safe!
        let report = dst_store
            .replay_deletion_suppressions(&dst_platform, &decoded)
            .await
            .unwrap();
        assert_eq!(report.replayed_count, 3);
        assert_eq!(report.already_present_count, 0);
        assert_eq!(report.hidden_bindings_count, 2);
        assert_eq!(report.mapped_references_count, 2);

        // Live visibility check: suppressed "1080p" & local member are hidden while sibling "original" stays live.
        let dst_plat_reps = dst_lib
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: dst_a1.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .unwrap();
        assert_eq!(dst_plat_reps.entries.len(), 1);
        assert_eq!(
            dst_plat_reps.entries[0].edge.as_ref().unwrap().properties["trove:variant_key"],
            "original"
        );
        assert!(!dst_lib.get(dst_a3.clone()).await.unwrap().summary.alive);
        assert!(!dst_lib.get(dst_w3.clone()).await.unwrap().summary.alive);

        let replay_again = dst_store
            .replay_deletion_suppressions(&dst_platform, &decoded)
            .await
            .unwrap();
        assert_eq!(replay_again.replayed_count, 0);
        assert_eq!(replay_again.already_present_count, 3);

        let verdict = dst_store
            .verify_deletion_suppressions(&decoded)
            .await
            .unwrap();
        assert!(
            verdict.is_cutover_safe(),
            "unexpected mismatches: {verdict:?}"
        );
        assert_eq!(verdict.verified_count, 3);
        assert!(verdict.extra_active_trash_ids.is_empty());
        verdict.require_cutover_safe().unwrap();

        // Verify live suppression probe on candidate DB blocks the exact deleted variant
        // while allowing the live sibling variant ("original").
        let platform_key = MemberIdentity::platform(
            "trove.alpha",
            AccountScope::Shared,
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "work:1".into(),
            },
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "m:1".into(),
            },
        )
        .key()
        .unwrap();
        assert!(
            ManagementStore::recently_deleted_excludes_variant_in_transaction(
                &dst_store.connection,
                workspace,
                &platform_key,
                "1080p",
            )
            .await
            .unwrap()
        );
        assert!(
            !ManagementStore::recently_deleted_excludes_variant_in_transaction(
                &dst_store.connection,
                workspace,
                &platform_key,
                "original",
            )
            .await
            .unwrap()
        );

        // Corrupting a replayed row's expiry in the candidate DB causes verification to fail closed.
        let target_trash_id = decoded.entries[0].trash_id.clone();
        entry::Entity::update_many()
            .col_expr(entry::Column::ExpiresAtMs, Expr::val(t0 + 999))
            .filter(entry::Column::TrashId.eq(&target_trash_id))
            .exec(&dst_store.connection)
            .await
            .unwrap();
        let corrupted_verdict = dst_store
            .verify_deletion_suppressions(&decoded)
            .await
            .unwrap();
        assert!(!corrupted_verdict.is_cutover_safe());
        assert!(matches!(
            corrupted_verdict.require_cutover_safe(),
            Err(Error::Conflict)
        ));

        // Unmapped active row in source DB produces `unmapped_entries` and blocks replay & cutover!
        let unmapped_trash_id = expired_receipt.key.as_option().unwrap().trash_id.clone();
        entry::Entity::update_many()
            .col_expr(
                entry::Column::SourceMemberKey,
                Expr::val(Some("[\"legacy-ns\",\"raw-id\"]".to_owned())),
            )
            .filter(entry::Column::TrashId.eq(&unmapped_trash_id))
            .exec(&src_store.connection)
            .await
            .unwrap();
        let incomplete = src_store
            .export_active_deletion_suppressions(workspace)
            .await
            .unwrap();
        assert!(!incomplete.is_complete());
        assert_eq!(incomplete.unmapped_entries.len(), 1);
        assert_eq!(incomplete.unmapped_entries[0].trash_id, unmapped_trash_id);
        assert!(matches!(
            dst_store
                .replay_deletion_suppressions(&dst_platform, &incomplete)
                .await,
            Err(Error::Conflict)
        ));
        let blocked_verdict = dst_store
            .verify_deletion_suppressions(&incomplete)
            .await
            .unwrap();
        assert!(!blocked_verdict.is_cutover_safe());
        assert!(matches!(
            blocked_verdict.require_cutover_safe(),
            Err(Error::Conflict)
        ));

        drop((src_lib, dst_lib, src_store, dst_store));
        files.close().await.unwrap();
        src_owner.close().await.unwrap();
        dst_owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn suppression_replay_maps_new_uuids_hides_live_exposure_and_verify_blocks_stale_or_live()
    {
        let dir = tempfile::tempdir().unwrap();
        let workspace = "rebuild-remap-ws";
        let scope = TrashScope::library_owner(workspace).unwrap();
        let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
        let (src_owner, src_platform, src_store) = open_store(dir.path(), "src-remap.db").await;
        let src_lib = Library::local(src_owner.clone(), workspace);
        src_lib.catalog().initialize().await.unwrap();

        let p1_meta = PublicationMetadata::parse(
            &serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "work:remap" }, "title": "Remapped Work" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "m:p1" }, "name": "p1.jpg", "kind": "image", "variant_key": "4k" }
            }))
            .unwrap(),
        )
        .unwrap();
        let (src_w, src_a, src_b, src_f, file1) = create_and_project_file(
            dir.path(),
            &files,
            &src_lib,
            "trove.alpha",
            b"remap-4k-bytes",
            "p1.jpg",
            &p1_meta,
        )
        .await;
        let t0 = 1_780_600_000_000i64;
        let trash_receipt = src_store
            .delete_member(
                &src_platform,
                &scope,
                trash_request(
                    workspace,
                    src_w,
                    src_a,
                    src_b,
                    src_f,
                    file1.clone(),
                    "p1.jpg",
                ),
                || Ok(t0),
            )
            .await
            .unwrap();
        let export = src_store
            .export_active_deletion_suppressions(workspace)
            .await
            .unwrap();
        assert_eq!(export.entries.len(), 1);

        // Destination rebuilt library exposes the SAME suppressed member under BRAND-NEW UUIDs!
        let (dst_owner, dst_platform, dst_store) = open_store(dir.path(), "dst-remap.db").await;
        let dst_lib = Library::local(dst_owner.clone(), workspace);
        dst_lib.catalog().initialize().await.unwrap();
        let (dst_w, dst_a, dst_b, dst_f, _) = create_and_project_file(
            dir.path(),
            &files,
            &dst_lib,
            "trove.alpha",
            b"remap-4k-bytes",
            "p1.jpg",
            &p1_meta,
        )
        .await;

        // 1. If a stale unmapped row (old source UUIDs) is inserted without hiding the live
        //    destination binding, `verify_deletion_suppressions` MUST report BOTH
        //    `UnresolvedGraphReference` AND `LiveSuppressedVisibility`!
        let stale_model = build_row_model(&export.entries[0]).unwrap();
        entry::Entity::insert(stale_model)
            .exec_without_returning(&dst_store.connection)
            .await
            .unwrap();
        let stale_verdict = dst_store
            .verify_deletion_suppressions(&export)
            .await
            .unwrap();
        assert!(!stale_verdict.is_cutover_safe());
        assert!(
            stale_verdict
                .mismatches
                .iter()
                .any(|m| matches!(m, SuppressionMismatch::UnresolvedGraphReference { .. }))
        );
        assert!(stale_verdict.mismatches.iter().any(|m| matches!(
            m,
            SuppressionMismatch::LiveSuppressedVisibility {
                artifact_id,
                binding_id,
                variant_key,
                ..
            } if artifact_id == &dst_a && binding_id == &dst_b && variant_key == "4k"
        )));

        // Remove the raw stale row and perform real destination-aware replay.
        entry::Entity::delete_by_id(export.entries[0].trash_id.clone())
            .exec(&dst_store.connection)
            .await
            .unwrap();
        let replay = dst_store
            .replay_deletion_suppressions(&dst_platform, &export)
            .await
            .unwrap();
        assert_eq!(replay.replayed_count, 1);
        assert_eq!(replay.hidden_bindings_count, 1);
        assert_eq!(replay.mapped_references_count, 1);

        // 2. Destination references now resolve to dst_w/dst_a/dst_b/dst_f and live visibility is suppressed!
        assert!(!dst_lib.get(dst_a.clone()).await.unwrap().summary.alive);
        assert!(!dst_lib.get(dst_w.clone()).await.unwrap().summary.alive);
        let stored_row = entry::Entity::find_by_id(export.entries[0].trash_id.clone())
            .one(&dst_store.connection)
            .await
            .unwrap()
            .unwrap();
        let stored_member = decode_entry(&stored_row)
            .unwrap()
            .member
            .into_option()
            .unwrap();
        assert_eq!(stored_member.work_id, dst_w);
        assert_eq!(stored_member.artifact_id, dst_a);
        assert_eq!(stored_member.binding_id, dst_b);
        assert_eq!(stored_member.file_id, dst_f);

        let clean_verdict = dst_store
            .verify_deletion_suppressions(&export)
            .await
            .unwrap();
        assert!(
            clean_verdict.is_cutover_safe(),
            "expected cutover-safe after destination replay, got {clean_verdict:?}"
        );

        // 3. Sibling publication (`m:p2`) on the SAME Work succeeds cleanly via `project_subscribed_member`,
        //    reusing destination `dst_w` without crashing with NotFound, while keeping `dst_a` hidden!
        let p2_meta = PublicationMetadata::parse(
            &serde_json::to_vec(&serde_json::json!({
                "work": { "external_id": { "namespace": "trove.alpha", "value": "work:remap" }, "title": "Remapped Work" },
                "media": { "external_id": { "namespace": "trove.alpha", "value": "m:p2" }, "name": "p2.jpg", "kind": "image" }
            }))
            .unwrap(),
        )
        .unwrap();
        let p2_path = dir.path().join("p2.jpg");
        std::fs::write(&p2_path, b"sibling-p2-bytes").unwrap();
        let p2_man = files.import_file(&p2_path).await.unwrap();
        let p2_file = ItemFile {
            hash: p2_man.hash,
            size: p2_man.size,
            media_type: "image/jpeg".into(),
        };
        let p2_file_id = dst_lib
            .apply(
                id(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: "p2.jpg".into(),
                    properties: Default::default(),
                    file: Some(p2_file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["f"]
            .clone();
        dst_store
            .project_subscribed_member(
                &dst_platform,
                &dst_lib,
                "trove.alpha",
                PublishedFile {
                    item_id: &p2_file_id,
                    file: Some(&p2_file),
                    first_published_at_ms: Some(t0 + 1_000),
                    ..Default::default()
                },
                &p2_meta,
                "original",
                None,
            )
            .await
            .unwrap();
        let works_for_p2 = dst_lib.catalog().works_for_file(&p2_file_id).await.unwrap();
        assert_eq!(works_for_p2.len(), 1);
        assert_eq!(works_for_p2[0].summary.id, dst_w);
        assert!(!dst_lib.get(dst_a.clone()).await.unwrap().summary.alive);

        // 4. `restore_member` works directly against the mapped destination UUIDs!
        dst_store
            .restore_member(
                &dst_platform,
                &scope,
                crate::api::RestoreMemberRequest {
                    command_id: id(),
                    key: trash_receipt.key,
                    ..Default::default()
                },
                || Ok(t0 + 2_000),
            )
            .await
            .unwrap();
        assert!(dst_lib.get(dst_a).await.unwrap().summary.alive);

        drop((src_lib, dst_lib, src_store, dst_store));
        files.close().await.unwrap();
        src_owner.close().await.unwrap();
        dst_owner.close().await.unwrap();
    }
}
