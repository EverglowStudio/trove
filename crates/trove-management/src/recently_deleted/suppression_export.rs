//! Pure human-state export, replay, and fail-closed verification for active
//! deletion suppressions (`RECOVERABLE` and `EXPIRED`).
//!
//! Used during candidate library rebuild so 100% of active deletion suppressions
//! across all three unified member identity classes (`Platform`, `SingleFileTarget`,
//! `Local`) are mapped, replayed, and verified before cutover. Any unmapped or
//! mismatched active deletion suppression blocks cutover fail-closed.

use super::{
    EXPIRED, RECOVERABLE, RETENTION_MS, TrashScope, decode_entry, directory, schema::entry,
    validate_origin,
};
use crate::{
    Error, ManagementStore, Result,
    api::{
        MemberTrashReceipt, PublicationFile, RecentlyDeletedEntry, RecentlyDeletedKey, TrashMember,
        TrashOrigin,
    },
    store::{self, encode},
};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, Set};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use trove_core::library::catalog::identity::{self, MemberIdentityClass};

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

    /// Idempotently replay a validated, complete suppression export into this store.
    ///
    /// Fails closed if the export has invalid integrity, any `unmapped_entries`, or
    /// any existing `trash_id` row with conflicting metadata.
    pub async fn replay_deletion_suppressions(
        &self,
        export: &DeletionSuppressionExport,
    ) -> Result<SuppressionReplayReport> {
        export.validate()?;
        if !export.is_complete() {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            let mut replayed_count = 0usize;
            let mut already_present_count = 0usize;
            let mut touched_recoverable_scopes: BTreeSet<(String, String)> = BTreeSet::new();

            for item in &export.entries {
                if let Some(existing) = entry::Entity::find_by_id(&item.trash_id).one(&tx).await? {
                    let existing_exported = export_row(&existing).map_err(|_| Error::Conflict)?;
                    if &existing_exported != item {
                        return Err(Error::Conflict);
                    }
                    already_present_count += 1;
                    continue;
                }
                let active = build_row_model(item)?;
                entry::Entity::insert(active)
                    .exec_without_returning(&tx)
                    .await?;
                replayed_count += 1;
                if item.state == DeletionSuppressionState::Recoverable {
                    touched_recoverable_scopes
                        .insert((item.workspace_id.clone(), item.operator.clone()));
                }
            }
            for (workspace, operator) in touched_recoverable_scopes {
                directory::changed(&tx, &workspace, &operator).await?;
            }
            Ok(SuppressionReplayReport {
                workspace_id: export.workspace_id.clone(),
                replayed_count,
                already_present_count,
            })
        }
        .await;
        let report = store::finish(tx, result).await?;
        if report.replayed_count > 0 {
            self.notify_storage_changed().await?;
        }
        Ok(report)
    }

    /// Fail-closed verification that 100% of active deletion suppressions in `expected`
    /// are durably stored with exact metadata AND actively enforced by live exclusion probes.
    pub async fn verify_deletion_suppressions(
        &self,
        expected: &DeletionSuppressionExport,
    ) -> Result<SuppressionVerificationReport> {
        expected.validate()?;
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
            compare_suppressions(exp, &actual, &mut mismatches);
            if mismatches.len() != before_len {
                continue;
            }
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
                continue;
            }
            verified_count += 1;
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

fn compare_suppressions(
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
    check(
        "source_work_key",
        format!("{:?}", exp.source_work_key),
        format!("{:?}", act.source_work_key),
    );
    check(
        "member",
        format!("{:?}", exp.member),
        format!("{:?}", act.member),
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
                trash_request(workspace, w1, a1, b1, f1, file1, "1080.jpg"),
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
                trash_request(workspace, w3, a3, b3, f3, file3, "local.jpg"),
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

        // Replay onto a fresh candidate store -> verify 100% cutover-safe, then test idempotency.
        let (dst_owner, _dst_platform, dst_store) = open_store(dir.path(), "candidate.db").await;
        let report = dst_store
            .replay_deletion_suppressions(&decoded)
            .await
            .unwrap();
        assert_eq!(report.replayed_count, 3);
        assert_eq!(report.already_present_count, 0);

        let replay_again = dst_store
            .replay_deletion_suppressions(&decoded)
            .await
            .unwrap();
        assert_eq!(replay_again.replayed_count, 0);
        assert_eq!(replay_again.already_present_count, 3);

        let verdict = dst_store
            .verify_deletion_suppressions(&decoded)
            .await
            .unwrap();
        assert!(verdict.is_cutover_safe());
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
            dst_store.replay_deletion_suppressions(&incomplete).await,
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

        drop((src_lib, src_store, dst_store));
        files.close().await.unwrap();
        src_owner.close().await.unwrap();
        dst_owner.close().await.unwrap();
    }
}
