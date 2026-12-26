//! Optimistic-concurrency metadata patching, CRDT `trove:locked_fields` enforcement,
//! and positive `trove:work_body` CAS (Codex P1-4).

use super::*;
use crate::library::{ItemBatchReceipt, ItemCommandIntent, ItemIntentResult};
use std::collections::BTreeSet;
use weft_core::items::{
    ItemBodyKey, ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue, ItemVersion,
};

const WORK_METADATA_PATCH_INTENT_OP: &str = "trove:catalog:work-patch";

/// Positive CAS token capturing the observed state of a `trove:work`'s optional
/// `trove:work_body` text document between preview and apply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkBodyVersion {
    /// Canonical `trove:work_body` Item ID, or `None` when asserting no body item exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_item_id: Option<String>,
    /// Observed body CRDT frontier (`ItemVersion`), or `None` when no body item exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_version: Option<ItemVersion>,
    /// Lowercase BLAKE3 hex digest of the observed body text (digest of `b""` when absent).
    pub content_blake3: String,
}

impl WorkBodyVersion {
    /// Positive CAS assertion that the target Work currently has NO `trove:work_body` item.
    pub fn absent() -> Self {
        Self {
            body_item_id: None,
            body_version: None,
            content_blake3: blake3::hash(b"").to_hex().to_string(),
        }
    }
}

/// Explicit instruction for how `WorkMetadataPatch` affects a `trove:work`'s
/// optional `trove:work_body` Text item.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum WorkBodyPatch {
    /// Leave any existing `trove:work_body` untouched (default).
    ///
    /// A short `summary` (`<= 2 KiB`) with `WorkBodyPatch::Unchanged` NEVER
    /// retires or modifies an existing full `trove:work_body`. Only a `summary`
    /// exceeding 2 KiB spills into `trove:work_body`.
    #[default]
    Unchanged,
    /// Create or update the `trove:work_body` document with `text`.
    Set { text: String },
    /// Explicitly unlink and soft-delete any existing `trove:work_body` item
    /// (guarded by positive body-frontier CAS).
    Retire,
}

/// Explicit mutation intent for a `trove:work`'s `trove:rating100` property.
///
/// Star semantics:
/// - `1..=5` stars map to `20, 40, 60, 80, 100`.
/// - `0` / `Clear` explicitly deletes `trove:rating100` so the Work becomes unrated (`Missing`).
/// - Historical `0` stored in `trove:rating100` remains rated (`Present`), and historical
///   non-star values like `79` are preserved verbatim without rounding.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum RatingPatch {
    /// Leave `trove:rating100` untouched (default).
    #[default]
    Keep,
    /// Set `trove:rating100` to an explicit integer score in `0..=100`.
    Set { value: i64 },
    /// Explicitly delete `trove:rating100` so the Work is unrated (`Missing`).
    Clear,
}

impl RatingPatch {
    /// Convert a UI star action (`0` = Clear, `1..=5` = `20..=100`) into a `RatingPatch`.
    pub fn from_stars(stars: u8) -> Result<Self, ConnectError> {
        match stars {
            0 => Ok(Self::Clear),
            1..=5 => Ok(Self::Set {
                value: i64::from(stars) * 20,
            }),
            _ => Err(ConnectError::invalid_argument(
                "star rating must be between 0 and 5",
            )),
        }
    }
}

/// Typed, validated metadata patch applied to an existing `trove:work`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkMetadataPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Keep body writes independent when the summary has its own decision.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub suppress_body_summary: bool,
    /// Explicit operation on the Work's `trove:work_body` document (`Unchanged` by default).
    #[serde(default)]
    pub body: WorkBodyPatch,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_paid: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
    /// Explicitly delete `trove:rating100` (cannot be combined with `rating100: Some(_)`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clear_rating100: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_note: Option<String>,
    /// Additional aliases merged (deduplicated union) into `trove:aliases`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aliases: Option<Vec<String>>,
    /// Sub-key patch applied to `trove:ext` via field-level LoroMap `MapSet`.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub ext_set: Map<String, Value>,
    /// Top-level `trove:ext` sub-keys removed via `MapDelete`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ext_unset: Vec<String>,
    /// Field names to add to CRDT `trove:locked_fields` after applying this patch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_fields: Vec<String>,
    /// Field names to remove from CRDT `trove:locked_fields`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unlock_fields: Vec<String>,
    /// When `false` (default), fields listed in existing `trove:locked_fields` are
    /// skipped and reported in `skipped_locked_fields`. Set `true` only for explicit
    /// user overrides.
    #[serde(default)]
    pub force_locked: bool,
}

impl WorkMetadataPatch {
    /// Run full semantic & public-fact validation on this patch before admitting
    /// or committing any graph or promotion work.
    pub fn validate(&self) -> Result<(), ConnectError> {
        validate_patch_inputs(self)
    }

    /// Decode the combined `(rating100, clear_rating100)` fields into a typed `RatingPatch`.
    pub fn rating_patch(&self) -> Result<RatingPatch, ConnectError> {
        match (self.rating100, self.clear_rating100) {
            (Some(_), true) => Err(ConnectError::invalid_argument(
                "ambiguous rating patch: specify rating100 or clear_rating100, not both",
            )),
            (None, true) => Ok(RatingPatch::Clear),
            (Some(value), false) => Ok(RatingPatch::Set { value }),
            (None, false) => Ok(RatingPatch::Keep),
        }
    }

    /// Apply a typed `RatingPatch` to this metadata patch.
    pub fn with_rating(mut self, rating: RatingPatch) -> Self {
        match rating {
            RatingPatch::Keep => {
                self.rating100 = None;
                self.clear_rating100 = false;
            }
            RatingPatch::Set { value } => {
                self.rating100 = Some(value);
                self.clear_rating100 = false;
            }
            RatingPatch::Clear => {
                self.rating100 = None;
                self.clear_rating100 = true;
            }
        }
        self
    }

    /// Construct a rating-only patch from a `RatingPatch`.
    pub fn for_rating(rating: RatingPatch) -> Self {
        Self::default().with_rating(rating)
    }

    /// Construct a rating-only patch from a star value (`0` = Clear, `1..=5` = `20..=100`).
    pub fn for_stars(stars: u8) -> Result<Self, ConnectError> {
        Ok(Self::for_rating(RatingPatch::from_stars(stars)?))
    }
}

#[derive(Clone, Debug)]
struct PinnedBodyState {
    body_item_id: String,
    edge_id: String,
    applied_version: ItemVersion,
    content_blake3: String,
}

/// Planned mutations for one `WorkMetadataPatch`, reusable for multi-work
/// `ChangeSummaryBudget` batch packing.
#[derive(Clone, Debug)]
pub struct PlannedWorkMetadataPatch {
    pub work_id: String,
    pub mutations: Vec<ItemMutation>,
    pub applied_fields: Vec<String>,
    pub skipped_locked_fields: Vec<String>,
    pub pending_body_text: Option<String>,
    pub existing_body_id: Option<String>,
    pub created_body_temp_id: Option<String>,
    pub verified_body_version: Option<ItemVersion>,
    pinned_body: Option<PinnedBodyState>,
    retiring_body: bool,
    previous_work_properties: ItemProperties,
    previous_summary: Option<Option<String>>,
    previous_body_format: Option<Option<String>>,
}

/// Outcome of `Catalog::patch_work_metadata` and `Catalog::patch_work_metadata_with_command_id`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkMetadataPatchResult {
    /// Authoritative command ID applied (caller-supplied or deterministically derived).
    pub command_id: String,
    pub applied_fields: Vec<String>,
    pub skipped_locked_fields: Vec<String>,
    pub work_body_id: Option<String>,
    pub graph_version: ItemVersion,
    pub changed: bool,
    /// True when this result was served idempotently from an existing durable command receipt.
    pub duplicate: bool,
}

/// Authoritative durable receipt returned by `Catalog::work_metadata_patch_receipt`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkMetadataPatchReceipt {
    pub command_id: String,
    pub receipt: ItemBatchReceipt,
    pub result: WorkMetadataPatchResult,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedWorkPatchOutcome {
    applied_fields: Vec<String>,
    skipped_locked_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    existing_body_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_body_temp_id: Option<String>,
    #[serde(default)]
    retiring_body: bool,
    #[serde(default)]
    changed: bool,
}

fn work_metadata_patch_intent(
    work_id: &str,
    patch: &WorkMetadataPatch,
    extra_mutations: &[ItemMutation],
) -> Result<ItemCommandIntent, ConnectError> {
    let mut hasher = blake3::Hasher::new();
    serde_json::to_writer(&mut hasher, &(work_id, patch, extra_mutations))
        .map_err(|_| ConnectError::invalid_argument("invalid work metadata patch intent"))?;
    Ok(ItemCommandIntent {
        operation: WORK_METADATA_PATCH_INTENT_OP.into(),
        content_digest: *hasher.finalize().as_bytes(),
    })
}

fn decode_work_patch_intent_result(
    command_id: String,
    intent_res: ItemIntentResult,
) -> Result<WorkMetadataPatchReceipt, ConnectError> {
    if !intent_res.mutation.receipt.durable || !intent_res.mutation.receipt.applied {
        return Err(ConnectError::failed_precondition(
            "work metadata patch command is pending",
        ));
    }
    let outcome: PersistedWorkPatchOutcome = serde_json::from_slice(&intent_res.outcome)
        .map_err(|_| ConnectError::failed_precondition("invalid work metadata patch outcome"))?;
    let work_body_id = if outcome.retiring_body {
        None
    } else if let Some(temp_id) = outcome.created_body_temp_id {
        Some(
            intent_res
                .mutation
                .created_items
                .get(&temp_id)
                .cloned()
                .ok_or_else(|| {
                    ConnectError::failed_precondition(
                        "work metadata patch receipt missing created work body id",
                    )
                })?,
        )
    } else {
        outcome.existing_body_id
    };
    let receipt = intent_res.mutation.receipt;
    let duplicate = receipt.duplicate;
    let result = WorkMetadataPatchResult {
        command_id: command_id.clone(),
        applied_fields: outcome.applied_fields,
        skipped_locked_fields: outcome.skipped_locked_fields,
        work_body_id,
        graph_version: intent_res.mutation.state.applied_version,
        changed: outcome.changed,
        duplicate,
    };
    Ok(WorkMetadataPatchReceipt {
        command_id,
        receipt,
        result,
    })
}

#[derive(Clone, Debug)]
enum BodyAction {
    None,
    /// Write full text to an existing or newly created `trove:work_body`.
    Upsert {
        text: String,
    },
    /// Retire any obsolete `trove:work_body` because replacement text fits inline (`<= 2 KiB`).
    Retire,
}

impl Catalog<'_> {
    /// Read the current positive CAS token (`WorkBodyVersion`) for a `trove:work`'s
    /// optional `trove:work_body` document.
    pub async fn work_body_version(&self, work_id: &str) -> Result<WorkBodyVersion, ConnectError> {
        let work = self.get(work_id.to_owned()).await?;
        if !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            return Err(ConnectError::invalid_argument("item is not a trove:work"));
        }
        let Some((_, body)) = self.find_work_body_with_edge(work_id).await? else {
            return Ok(WorkBodyVersion::absent());
        };
        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: body.summary.id.clone(),
        };
        let current = self.library.client.item_body_get(key).await?;
        let hash = blake3::hash(current.text.as_deref().unwrap_or("").as_bytes())
            .to_hex()
            .to_string();
        Ok(WorkBodyVersion {
            body_item_id: Some(body.summary.id),
            body_version: Some(current.state.applied_version),
            content_blake3: hash,
        })
    }

    /// Lazily create, update, or retire a `trove:work`'s body with optional graph
    /// version and positive `WorkBodyVersion` CAS checks.
    ///
    /// When `expected_body_version` is `Some`, verifies both the `trove:work_body`
    /// item identity, CRDT body frontier, and content BLAKE3 digest BEFORE mutating
    /// the graph or writing text, aborting with `ErrorCode::Aborted` on concurrent drift.
    pub async fn upsert_work_body_checked(
        &self,
        work_id: &str,
        text: &str,
        format: Option<&str>,
        expected_graph_version: Option<&ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
    ) -> Result<Option<String>, ConnectError> {
        self.upsert_work_body_checked_with_hook(
            work_id,
            text,
            format,
            expected_graph_version,
            expected_body_version,
            || async {},
        )
        .await
    }

    async fn upsert_work_body_checked_with_hook<F, Fut>(
        &self,
        work_id: &str,
        text: &str,
        format: Option<&str>,
        expected_graph_version: Option<&ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
        before_retire_apply: F,
    ) -> Result<Option<String>, ConnectError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        if text.len() > MAX_ITEM_BODY_BYTES {
            return Err(ConnectError::invalid_argument("invalid work body text"));
        }
        facts::validate_public_text(text, "work body")?;
        if let Some(format) = format {
            facts::validate_body_format(format)?;
        }
        let observed_version = self.library.state().await?.applied_version;
        if let Some(expected) = expected_graph_version
            && observed_version != *expected
        {
            return Err(ConnectError::aborted(
                "catalog graph version changed before work body upsert",
            ));
        }
        let work = self.get(work_id.to_owned()).await?;
        if !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            return Err(ConnectError::invalid_argument("item is not a trove:work"));
        }
        let existing_body = self.find_work_body_with_edge(work_id).await?;
        let pinned_body = self
            .verify_and_pin_body_state(existing_body.as_ref(), expected_body_version)
            .await?;

        let summary = facts::truncate_summary(text);
        let prev_summary = work
            .properties
            .get(SUMMARY_PROPERTY)
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut summary_changed = false;
        let mut mutations = Vec::new();
        if prev_summary.as_deref() != Some(summary) {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: SUMMARY_PROPERTY.into(),
                value: Some(summary.into()),
            });
            summary_changed = true;
        }

        if text.len() <= MAX_SUMMARY_BYTES {
            if let Some((edge_id, body)) = existing_body {
                mutations.push(ItemMutation::Unlink { edge_id });
                mutations.push(ItemMutation::Delete {
                    item: ItemRef::Id(body.summary.id),
                });
            }
            if !mutations.is_empty() {
                before_retire_apply().await;
                let payload = serde_json::to_vec(&(&observed_version, work_id, &mutations))
                    .map_err(|_| ConnectError::internal("invalid work summary command"))?;
                let cmd = format!("trove:catalog:work-summary:{}", blake3::hash(&payload));
                let applied = self
                    .library
                    .apply(cmd, Some(observed_version), mutations)
                    .await?;
                if let Some(pinned) = pinned_body.as_ref() {
                    self.verify_body_retirement_or_restore(
                        work_id,
                        pinned,
                        &applied.state.applied_version,
                        summary_changed.then_some(&prev_summary),
                        None,
                    )
                    .await?;
                }
            }
            return Ok(None);
        }

        let existing_id = existing_body
            .as_ref()
            .map(|(_, item)| item.summary.id.clone());
        match existing_body {
            Some((_, body)) => {
                if let Some(format) = format
                    && body
                        .properties
                        .get(facts::BODY_FORMAT_PROPERTY)
                        .and_then(Value::as_str)
                        != Some(format)
                {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(body.summary.id),
                        key: facts::BODY_FORMAT_PROPERTY.into(),
                        value: Some(format.into()),
                    });
                }
            }
            None => {
                mutations.push(work_body_mutation(
                    WORK_BODY_TEMP_ID.into(),
                    work.summary.title.clone(),
                    format,
                )?);
                mutations.push(assertion_mutation(
                    "work-body-edge".into(),
                    HAS_BODY_RELATION.into(),
                    ItemRef::Id(work_id.to_owned()),
                    ItemRef::Temp(WORK_BODY_TEMP_ID.into()),
                    Assertion {
                        source: "trove:work_body".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )?);
            }
        }
        let (body_id, post_apply_version, is_newly_created) = if !mutations.is_empty() {
            let payload = serde_json::to_vec(&(&observed_version, work_id, &mutations))
                .map_err(|_| ConnectError::internal("invalid work body command"))?;
            let cmd = format!("trove:catalog:work-body-link:{}", blake3::hash(&payload));
            let applied = self
                .library
                .apply(cmd, Some(observed_version), mutations)
                .await?;
            let created = applied.created_items.get(WORK_BODY_TEMP_ID).cloned();
            let is_new = existing_id.is_none() && created.is_some();
            let id = existing_id
                .or(created)
                .ok_or_else(|| ConnectError::internal("missing created work body item"))?;
            (id, applied.state.applied_version, is_new)
        } else {
            let id = existing_id
                .ok_or_else(|| ConnectError::internal("missing existing work body item"))?;
            (id, observed_version, false)
        };
        if self.library.state().await?.applied_version != post_apply_version {
            if summary_changed {
                let _ = self
                    .rollback_work_summary_props(
                        work_id,
                        &post_apply_version,
                        Some(&prev_summary),
                        None,
                    )
                    .await;
            }
            return Err(ConnectError::aborted(
                "catalog changed before writing work body text",
            ));
        }
        let write_expected = if is_newly_created {
            let key = ItemBodyKey {
                space: self.library.space(),
                item_id: body_id.clone(),
            };
            let current = self.library.client.item_body_get(key).await?;
            if current
                .text
                .as_deref()
                .is_some_and(|existing| !existing.is_empty() && existing != text)
            {
                return Err(ConnectError::aborted(
                    "newly created work body was concurrently modified",
                ));
            }
            Some(current.state.applied_version)
        } else {
            pinned_body.as_ref().map(|p| p.applied_version.clone())
        };
        if let Err(err) = self
            .write_work_body_text(&body_id, text, write_expected.as_ref())
            .await
        {
            if err.code == ErrorCode::Aborted && summary_changed {
                let _ = self
                    .rollback_work_summary_props(
                        work_id,
                        &post_apply_version,
                        Some(&prev_summary),
                        None,
                    )
                    .await;
            }
            return Err(err);
        }
        Ok(Some(body_id))
    }

    /// Plan a trusted provider lookup. The caller must verify the provenance
    /// of the references candidate before selecting this entry point. Ordinary
    /// patch and sidecar paths never promote extension data into assertions.
    pub async fn plan_provider_work_metadata_patch(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        expected_body_version: Option<&WorkBodyVersion>,
        temp_id_prefix: Option<&str>,
        provider: &str,
    ) -> Result<PlannedWorkMetadataPatch, ConnectError> {
        let mut planned = self
            .plan_work_metadata_patch(work_id, patch, expected_body_version, temp_id_prefix)
            .await?;
        let Some(value) = patch.ext_set.get("references") else {
            return Ok(planned);
        };
        if planned
            .skipped_locked_fields
            .iter()
            .any(|key| matches!(key.as_str(), "ext" | "ext.references"))
        {
            return Ok(planned);
        }
        let mutations = self
            .reference_patch_mutations(
                work_id,
                &planned.previous_work_properties,
                value,
                provider,
                Some(temp_id_prefix.unwrap_or("work")),
            )
            .await?;
        if !mutations.is_empty()
            && !planned
                .applied_fields
                .iter()
                .any(|field| field == "ext.references")
        {
            planned.applied_fields.push("ext.references".into());
        }
        planned.mutations.extend(mutations);
        Ok(planned)
    }

    /// Plan the graph mutations and optional body write for a `WorkMetadataPatch`
    /// against an existing `trove:work`, enforcing `trove:locked_fields` (unless
    /// `patch.force_locked == true`), privacy gates, and positive `WorkBodyVersion` CAS.
    ///
    /// Pass a unique `temp_id_prefix` when packing multiple works into one
    /// `ChangeSummaryBudget` batch so temporary `trove:work_body` IDs do not collide.
    pub async fn plan_work_metadata_patch(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        expected_body_version: Option<&WorkBodyVersion>,
        temp_id_prefix: Option<&str>,
    ) -> Result<PlannedWorkMetadataPatch, ConnectError> {
        validate_patch_inputs(patch)?;
        let work = self.get(work_id.to_owned()).await?;
        if !work.summary.alive || !work.summary.types.iter().any(|ty| ty == WORK_TYPE) {
            return Err(ConnectError::invalid_argument(
                "item is not an alive trove:work",
            ));
        }

        let locked = facts::read_locked_fields(&work);
        let is_locked = |field: &str| !patch.force_locked && facts::is_field_locked(&locked, field);

        let mut mutations = Vec::new();
        let mut applied_fields = Vec::new();
        let mut skipped_locked_fields = BTreeSet::new();

        // 1. Title.
        if let Some(title) = &patch.title {
            if is_locked("title") {
                skipped_locked_fields.insert("title".to_owned());
            } else if work.summary.title != *title {
                mutations.push(ItemMutation::SetTitle {
                    item: ItemRef::Id(work_id.to_owned()),
                    title: title.clone(),
                });
                applied_fields.push("title".to_owned());
            }
        }

        // 2. Summary & Body text resolution (respecting independent locks on "summary" and "body").
        // Short summary-only patches (`summary <= 2 KiB` with `WorkBodyPatch::Unchanged`)
        // NEVER retire or touch an existing `trove:work_body` (Codex P1-8).
        let summary_locked = is_locked("summary");
        let body_locked = is_locked("body");
        if patch.summary.is_some() && summary_locked {
            skipped_locked_fields.insert("summary".to_owned());
        }
        if !matches!(patch.body, WorkBodyPatch::Unchanged) && body_locked {
            skipped_locked_fields.insert("body".to_owned());
        }

        let effective_inline_summary: Option<String> = if !summary_locked {
            if let Some(summary) = &patch.summary {
                Some(facts::truncate_summary(summary).to_owned())
            } else if !patch.suppress_body_summary
                && !body_locked
                && let WorkBodyPatch::Set { text } = &patch.body
            {
                Some(facts::truncate_summary(text).to_owned())
            } else {
                None
            }
        } else {
            None
        };

        let body_action = if body_locked {
            if matches!(patch.body, WorkBodyPatch::Unchanged)
                && patch
                    .summary
                    .as_deref()
                    .is_some_and(|s| s.len() > MAX_SUMMARY_BYTES)
            {
                skipped_locked_fields.insert("body".to_owned());
            }
            BodyAction::None
        } else {
            match &patch.body {
                WorkBodyPatch::Set { text } => BodyAction::Upsert { text: text.clone() },
                WorkBodyPatch::Retire => BodyAction::Retire,
                WorkBodyPatch::Unchanged => {
                    if let Some(summary) = &patch.summary
                        && summary.len() > MAX_SUMMARY_BYTES
                    {
                        BodyAction::Upsert {
                            text: summary.clone(),
                        }
                    } else {
                        BodyAction::None
                    }
                }
            }
        };

        // 3. Body format.
        let effective_body_format: Option<&str> = match &patch.body_format {
            Some(fmt) if is_locked("body_format") => {
                skipped_locked_fields.insert("body_format".to_owned());
                None
            }
            Some(fmt) => Some(fmt.as_str()),
            None => None,
        };

        // Verify positive body CAS BEFORE emitting any graph mutation when body is touched
        // (or when caller explicitly passed `expected_body_version`).
        let existing_body = if !matches!(body_action, BodyAction::None)
            || expected_body_version.is_some()
            || effective_body_format.is_some()
        {
            self.find_work_body_with_edge(work_id).await?
        } else {
            None
        };
        let pinned_body = self
            .verify_and_pin_body_state(existing_body.as_ref(), expected_body_version)
            .await?;

        let prev_summary = work
            .properties
            .get(SUMMARY_PROPERTY)
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut previous_summary = None;
        if let Some(summary) = effective_inline_summary
            && prev_summary.as_deref() != Some(summary.as_str())
        {
            previous_summary = Some(prev_summary);
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: SUMMARY_PROPERTY.into(),
                value: Some(summary.into()),
            });
            applied_fields.push("summary".to_owned());
        }

        let prev_body_format = work
            .properties
            .get(facts::BODY_FORMAT_PROPERTY)
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut previous_body_format = None;
        if let Some(fmt) = effective_body_format
            && prev_body_format.as_deref() != Some(fmt)
        {
            previous_body_format = Some(prev_body_format);
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: facts::BODY_FORMAT_PROPERTY.into(),
                value: Some(fmt.into()),
            });
            applied_fields.push("body_format".to_owned());
        }

        let mut pending_body_text = None;
        let mut created_body_temp_id = None;
        let mut retiring_body = false;
        let existing_body_id = existing_body
            .as_ref()
            .map(|(_, item)| item.summary.id.clone());

        match body_action {
            BodyAction::None => {
                if let Some(fmt) = effective_body_format
                    && let Some((_, body)) = &existing_body
                    && body
                        .properties
                        .get(facts::BODY_FORMAT_PROPERTY)
                        .and_then(Value::as_str)
                        != Some(fmt)
                {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(body.summary.id.clone()),
                        key: facts::BODY_FORMAT_PROPERTY.into(),
                        value: Some(fmt.into()),
                    });
                }
            }
            BodyAction::Retire => {
                if let Some((edge_id, body)) = existing_body {
                    mutations.push(ItemMutation::Unlink { edge_id });
                    mutations.push(ItemMutation::Delete {
                        item: ItemRef::Id(body.summary.id),
                    });
                    retiring_body = true;
                    applied_fields.push("body".to_owned());
                }
            }
            BodyAction::Upsert { text } => {
                match existing_body {
                    Some((_, body)) => {
                        if let Some(fmt) = effective_body_format
                            && body
                                .properties
                                .get(facts::BODY_FORMAT_PROPERTY)
                                .and_then(Value::as_str)
                                != Some(fmt)
                        {
                            mutations.push(ItemMutation::SetProperty {
                                item: ItemRef::Id(body.summary.id),
                                key: facts::BODY_FORMAT_PROPERTY.into(),
                                value: Some(fmt.into()),
                            });
                        }
                    }
                    None => {
                        let body_temp = match temp_id_prefix {
                            Some(prefix) => format!("{prefix}-{WORK_BODY_TEMP_ID}"),
                            None => WORK_BODY_TEMP_ID.to_owned(),
                        };
                        let edge_temp = match temp_id_prefix {
                            Some(prefix) => format!("{prefix}-work-body-edge"),
                            None => "work-body-edge".to_owned(),
                        };
                        let body_title = patch
                            .title
                            .as_deref()
                            .filter(|_| !is_locked("title"))
                            .unwrap_or(&work.summary.title);
                        mutations.push(work_body_mutation(
                            body_temp.clone(),
                            body_title.to_owned(),
                            effective_body_format,
                        )?);
                        mutations.push(assertion_mutation(
                            edge_temp,
                            HAS_BODY_RELATION.into(),
                            ItemRef::Id(work_id.to_owned()),
                            ItemRef::Temp(body_temp.clone()),
                            Assertion {
                                source: "trove:work_body".into(),
                                confirmed: true,
                                role: None,
                                properties: Default::default(),
                            },
                        )?);
                        created_body_temp_id = Some(body_temp);
                    }
                }
                pending_body_text = Some(text);
                applied_fields.push("body".to_owned());
            }
        }

        // 4. Published time (`published_at` or `published_at_ms`).
        if patch.published_at.is_some() || patch.published_at_ms.is_some() {
            if is_locked("published_at") {
                skipped_locked_fields.insert("published_at".to_owned());
            } else {
                let source_key = work
                    .properties
                    .get(facts::SOURCE_KEY)
                    .and_then(Value::as_str)
                    .unwrap_or(work_id)
                    .to_owned();
                let (field_ptr, raw) = if let Some(text) = &patch.published_at {
                    ("/patch/published_at", TimeInput::Text(text.clone()))
                } else {
                    (
                        "/patch/published_at_ms",
                        TimeInput::EpochMilliseconds(patch.published_at_ms.expect("checked")),
                    )
                };
                let time_fact = normalize_time(
                    TimeField::Published,
                    Some(raw),
                    FactOrigin {
                        source_key: source_key.clone(),
                        field: field_ptr.into(),
                    },
                    None,
                );
                let mut time_props = facts::fact_properties(&Facts {
                    source: Some(SourceFacts {
                        provider: None,
                        key: source_key,
                    }),
                    times: vec![time_fact],
                    ..Facts::default()
                })?;
                // Preserve existing `trove:source_key`; only mutate time projections + date_facts.
                time_props.remove(facts::SOURCE_KEY);
                let before_len = mutations.len();
                // If writing a civil date, clear stale instant property too (update_properties handles instant -> civil).
                let instant_prop = TimeField::Published.property();
                let civil_prop = TimeField::Published.civil_property();
                if time_props.contains_key(civil_prop)
                    && !time_props.contains_key(instant_prop)
                    && work.properties.contains_key(instant_prop)
                {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(work_id.to_owned()),
                        key: instant_prop.into(),
                        value: None,
                    });
                }
                update_properties(&work, time_props, &mut mutations)?;
                if mutations.len() > before_len {
                    applied_fields.push("published_at".to_owned());
                }
            }
        }

        // 5. Source URL & host.
        let mut applied_source_url = None;
        if let Some(url) = &patch.source_url {
            if is_locked("source_url") {
                skipped_locked_fields.insert("source_url".to_owned());
            } else {
                applied_source_url = Some(url.as_str());
                if work
                    .properties
                    .get(facts::SOURCE_URL)
                    .and_then(Value::as_str)
                    != Some(url.as_str())
                {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(work_id.to_owned()),
                        key: facts::SOURCE_URL.into(),
                        value: Some(url.clone().into()),
                    });
                    applied_fields.push("source_url".to_owned());
                }
            }
        }
        let explicit_host = match &patch.source_host {
            Some(host) if is_locked("source_host") => {
                skipped_locked_fields.insert("source_host".to_owned());
                None
            }
            Some(host) => Some(host.as_str()),
            None => None,
        };
        if !is_locked("source_host")
            && let Some(host) = derive_source_host(explicit_host, applied_source_url)
            && work
                .properties
                .get(facts::SOURCE_HOST)
                .and_then(Value::as_str)
                != Some(host.as_str())
        {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: facts::SOURCE_HOST.into(),
                value: Some(host.into()),
            });
            applied_fields.push("source_host".to_owned());
        }

        // 6. Scalar properties (`is_paid`, `visibility`, `rating100`, `user_note`).
        if let Some(is_paid) = patch.is_paid {
            if is_locked("is_paid") {
                skipped_locked_fields.insert("is_paid".to_owned());
            } else if work.properties.get(facts::IS_PAID).and_then(Value::as_bool) != Some(is_paid)
            {
                mutations.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(work_id.to_owned()),
                    key: facts::IS_PAID.into(),
                    value: Some(is_paid.into()),
                });
                applied_fields.push("is_paid".to_owned());
            }
        }
        if let Some(visibility) = &patch.visibility {
            if is_locked("visibility") {
                skipped_locked_fields.insert("visibility".to_owned());
            } else if work
                .properties
                .get(facts::VISIBILITY)
                .and_then(Value::as_str)
                != Some(visibility.as_str())
            {
                mutations.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(work_id.to_owned()),
                    key: facts::VISIBILITY.into(),
                    value: Some(visibility.clone().into()),
                });
                applied_fields.push("visibility".to_owned());
            }
        }
        match patch.rating_patch()? {
            RatingPatch::Keep => {}
            RatingPatch::Clear => {
                if is_locked("rating100") {
                    skipped_locked_fields.insert("rating100".to_owned());
                } else if work.properties.contains_key(facts::RATING100) {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(work_id.to_owned()),
                        key: facts::RATING100.into(),
                        value: None,
                    });
                    applied_fields.push("rating100".to_owned());
                }
            }
            RatingPatch::Set { value: rating } => {
                if is_locked("rating100") {
                    skipped_locked_fields.insert("rating100".to_owned());
                } else if work
                    .properties
                    .get(facts::RATING100)
                    .and_then(Value::as_i64)
                    != Some(rating)
                {
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(work_id.to_owned()),
                        key: facts::RATING100.into(),
                        value: Some(rating.into()),
                    });
                    applied_fields.push("rating100".to_owned());
                }
            }
        }
        if let Some(note) = &patch.user_note {
            if is_locked("user_note") {
                skipped_locked_fields.insert("user_note".to_owned());
            } else if work
                .properties
                .get(facts::USER_NOTE_PROPERTY)
                .and_then(Value::as_str)
                != Some(note.as_str())
            {
                mutations.push(ItemMutation::SetProperty {
                    item: ItemRef::Id(work_id.to_owned()),
                    key: facts::USER_NOTE_PROPERTY.into(),
                    value: Some(note.clone().into()),
                });
                applied_fields.push("user_note".to_owned());
            }
        }

        // 7. Aliases (sorted deduplicated union with existing `trove:aliases`).
        if let Some(new_aliases) = &patch.aliases {
            if is_locked("aliases") {
                skipped_locked_fields.insert("aliases".to_owned());
            } else {
                let mut merged: BTreeSet<String> = work
                    .properties
                    .get(facts::ALIASES_PROPERTY)
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let before = merged.len();
                for alias in new_aliases {
                    merged.insert(alias.clone());
                }
                if merged.len() != before {
                    let list: Vec<String> = merged.into_iter().collect();
                    mutations.push(ItemMutation::SetProperty {
                        item: ItemRef::Id(work_id.to_owned()),
                        key: facts::ALIASES_PROPERTY.into(),
                        value: Some(serde_json::json!(list)),
                    });
                    applied_fields.push("aliases".to_owned());
                }
            }
        }

        // 8. `trove:ext` sub-key patch (`MapSet` / `MapDelete`) respecting `"ext"` and `"ext.<key>"` locks.
        if !patch.ext_set.is_empty() || !patch.ext_unset.is_empty() {
            let mut filtered_set = Map::new();
            for (k, v) in &patch.ext_set {
                let ext_field = format!("ext.{k}");
                if is_locked(&ext_field) {
                    skipped_locked_fields.insert(if locked.contains("ext") {
                        "ext".to_owned()
                    } else {
                        ext_field
                    });
                } else {
                    filtered_set.insert(k.clone(), v.clone());
                }
            }
            let mut filtered_unset = Vec::new();
            for k in &patch.ext_unset {
                let ext_field = format!("ext.{k}");
                if is_locked(&ext_field) {
                    skipped_locked_fields.insert(if locked.contains("ext") {
                        "ext".to_owned()
                    } else {
                        ext_field
                    });
                } else {
                    filtered_unset.push(k.clone());
                }
            }
            let existing_ext = work
                .properties
                .get(facts::EXT_PROPERTY)
                .and_then(Value::as_object);
            let ext_muts = facts::ext_patch_and_unset_mutations(
                ItemRef::Id(work_id.to_owned()),
                existing_ext,
                &filtered_set,
                &filtered_unset,
            )?;
            if !ext_muts.is_empty() {
                for k in filtered_set.keys() {
                    applied_fields.push(format!("ext.{k}"));
                }
                for k in &filtered_unset {
                    if existing_ext.is_some_and(|m| m.contains_key(k)) {
                        applied_fields.push(format!("ext.{k}"));
                    }
                }
                mutations.extend(ext_muts);
            }
        }

        // 9. CRDT `trove:locked_fields` per-entry LoroList mutations (Codex P1-10).
        // Never replace or clear the list container via `SetProperty`; emit targeted
        // `ListDelete` / `ListInsert` operations so concurrent lock/unlock edits
        // across replicas converge without resurrecting unlocked fields.
        if !patch.lock_fields.is_empty() || !patch.unlock_fields.is_empty() {
            let mut updated_locked = locked.clone();
            for field in &patch.unlock_fields {
                updated_locked.remove(field);
            }
            for field in &patch.lock_fields {
                updated_locked.insert(field.clone());
            }
            let canonical_vec: Vec<String> = updated_locked.iter().cloned().collect();
            facts::validate_locked_fields(&canonical_vec)?;

            let lock_set: BTreeSet<&str> = patch.lock_fields.iter().map(String::as_str).collect();
            let unlock_only: BTreeSet<&str> = patch
                .unlock_fields
                .iter()
                .map(String::as_str)
                .filter(|f| !lock_set.contains(f))
                .collect();

            match work
                .properties
                .get(facts::LOCKED_FIELDS_PROPERTY)
                .and_then(Value::as_array)
            {
                None => {
                    if !canonical_vec.is_empty() {
                        let initial = canonical_vec.into_iter().map(Value::String).collect();
                        mutations.push(ItemMutation::EditProperties {
                            item: ItemRef::Id(work_id.to_owned()),
                            mutations: vec![ItemPropertyMutation::MapSet {
                                path: Vec::new(),
                                key: facts::LOCKED_FIELDS_PROPERTY.into(),
                                value: ItemPropertyValue::Json(Value::Array(initial)),
                            }],
                        });
                        applied_fields.push("locked_fields".to_owned());
                    }
                }
                Some(existing_arr) => {
                    let list_path = vec![ItemPropertyPathSegment::Key(
                        facts::LOCKED_FIELDS_PROPERTY.into(),
                    )];
                    let mut delete_indices = Vec::new();
                    let mut surviving = BTreeSet::new();
                    for (idx, val) in existing_arr.iter().enumerate() {
                        let Some(name) = val.as_str() else {
                            delete_indices.push(idx);
                            continue;
                        };
                        if unlock_only.contains(name) || !surviving.insert(name) {
                            delete_indices.push(idx);
                        }
                    }
                    let mut to_insert: Vec<String> = lock_set
                        .iter()
                        .filter(|name| !surviving.contains(**name))
                        .map(|name| (*name).to_owned())
                        .collect();
                    to_insert.sort();

                    let mut list_ops = Vec::new();
                    for idx in delete_indices.iter().rev() {
                        let index = u32::try_from(*idx).map_err(|_| {
                            ConnectError::invalid_argument("locked_fields index overflow")
                        })?;
                        list_ops.push(ItemPropertyMutation::ListDelete {
                            path: list_path.clone(),
                            index,
                            len: 1,
                        });
                    }
                    if !to_insert.is_empty() {
                        let insert_idx = u32::try_from(existing_arr.len() - delete_indices.len())
                            .map_err(|_| {
                            ConnectError::invalid_argument("locked_fields length overflow")
                        })?;
                        list_ops.push(ItemPropertyMutation::ListInsert {
                            path: list_path,
                            index: insert_idx,
                            values: to_insert
                                .into_iter()
                                .map(|name| ItemPropertyValue::Atomic(Value::String(name)))
                                .collect(),
                        });
                    }
                    if !list_ops.is_empty() {
                        mutations.push(ItemMutation::EditProperties {
                            item: ItemRef::Id(work_id.to_owned()),
                            mutations: list_ops,
                        });
                        applied_fields.push("locked_fields".to_owned());
                    }
                }
            }
        }

        applied_fields.sort();
        applied_fields.dedup();

        let verified_body_version = pinned_body.as_ref().map(|p| p.applied_version.clone());
        Ok(PlannedWorkMetadataPatch {
            work_id: work_id.to_owned(),
            mutations,
            applied_fields,
            skipped_locked_fields: skipped_locked_fields.into_iter().collect(),
            pending_body_text,
            existing_body_id,
            created_body_temp_id,
            verified_body_version,
            pinned_body,
            retiring_body,
            previous_work_properties: work.properties,
            previous_summary,
            previous_body_format,
        })
    }

    /// Atomically patch an existing `trove:work`'s metadata with OCC on
    /// `expected_graph_version`, positive CAS on `expected_body_version`, and
    /// CRDT `trove:locked_fields` enforcement.
    pub async fn patch_work_metadata(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        expected_graph_version: Option<ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        self.patch_work_metadata_with_extra_and_hook(
            work_id,
            patch,
            Vec::new(),
            expected_graph_version,
            expected_body_version,
            None,
            || async {},
        )
        .await
    }

    /// Atomically patch an existing `trove:work`'s metadata using an optional
    /// caller-supplied idempotent `command_id`.
    ///
    /// When `command_id` is `Some`, the mutation (including a no-op or lock-skipped
    /// patch) is durably bound to `(work_id, patch)` via Weft's command-intent receipt
    /// ledger so retries replay idempotently even after version advances and callers can
    /// reconcile post-disconnect outcomes via `Catalog::work_metadata_patch_receipt`.
    pub async fn patch_work_metadata_with_command_id(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        expected_graph_version: Option<ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
        command_id: Option<String>,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        self.patch_work_metadata_with_extra_and_hook(
            work_id,
            patch,
            Vec::new(),
            expected_graph_version,
            expected_body_version,
            command_id,
            || async {},
        )
        .await
    }

    /// Atomically patch an existing `trove:work`'s metadata together with
    /// caller-planned additional graph mutations (such as validated author/tag
    /// assertions) in ONE `Library::apply` OCC transaction pinned to
    /// `expected_graph_version`, preserving positive `expected_body_version` CAS
    /// and guarded body rollback.
    pub async fn patch_work_metadata_with_extra_mutations(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        extra_mutations: Vec<ItemMutation>,
        expected_graph_version: Option<ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        self.patch_work_metadata_with_extra_and_hook(
            work_id,
            patch,
            extra_mutations,
            expected_graph_version,
            expected_body_version,
            None,
            || async {},
        )
        .await
    }

    /// Atomically patch an existing `trove:work`'s metadata together with
    /// caller-planned additional graph mutations and an optional caller-supplied
    /// idempotent `command_id`.
    pub async fn patch_work_metadata_with_extra_mutations_and_command_id(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        extra_mutations: Vec<ItemMutation>,
        expected_graph_version: Option<ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
        command_id: Option<String>,
    ) -> Result<WorkMetadataPatchResult, ConnectError> {
        self.patch_work_metadata_with_extra_and_hook(
            work_id,
            patch,
            extra_mutations,
            expected_graph_version,
            expected_body_version,
            command_id,
            || async {},
        )
        .await
    }

    /// Query the authoritative durable receipt for a previously submitted
    /// `patch_work_metadata_with_command_id` (or `patch_work_metadata`) command.
    ///
    /// - Returns `Ok(Some(receipt))` when `command_id` has durably applied for `(work_id, patch)`.
    /// - Returns `Ok(None)` when `command_id` has not been applied.
    /// - Returns `Err(ErrorCode::Aborted)` when `command_id` is bound to a conflicting intent.
    pub async fn work_metadata_patch_receipt(
        &self,
        command_id: &str,
        work_id: &str,
        patch: &WorkMetadataPatch,
    ) -> Result<Option<WorkMetadataPatchReceipt>, ConnectError> {
        self.work_metadata_patch_receipt_with_extra(command_id, work_id, patch, &[])
            .await
    }

    /// Query the authoritative durable receipt for a Work metadata patch submitted
    /// together with `extra_mutations`.
    pub async fn work_metadata_patch_receipt_with_extra(
        &self,
        command_id: &str,
        work_id: &str,
        patch: &WorkMetadataPatch,
        extra_mutations: &[ItemMutation],
    ) -> Result<Option<WorkMetadataPatchReceipt>, ConnectError> {
        nonempty(command_id, 128, "work metadata patch command_id")?;
        validate_patch_inputs(patch)?;
        let intent = work_metadata_patch_intent(work_id, patch, extra_mutations)?;
        self.library
            .command_intent_receipt(command_id.to_owned(), intent)
            .await?
            .map(|replayed| decode_work_patch_intent_result(command_id.to_owned(), replayed))
            .transpose()
    }

    #[cfg(test)]
    async fn patch_work_metadata_with_hook<F, Fut>(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        expected_graph_version: Option<ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
        before_graph_apply: F,
    ) -> Result<WorkMetadataPatchResult, ConnectError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        self.patch_work_metadata_with_extra_and_hook(
            work_id,
            patch,
            Vec::new(),
            expected_graph_version,
            expected_body_version,
            None,
            before_graph_apply,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn patch_work_metadata_with_extra_and_hook<F, Fut>(
        &self,
        work_id: &str,
        patch: &WorkMetadataPatch,
        extra_mutations: Vec<ItemMutation>,
        expected_graph_version: Option<ItemVersion>,
        expected_body_version: Option<&WorkBodyVersion>,
        command_id: Option<String>,
        before_graph_apply: F,
    ) -> Result<WorkMetadataPatchResult, ConnectError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        validate_patch_inputs(patch)?;
        let intent = work_metadata_patch_intent(work_id, patch, &extra_mutations)?;
        let caller_supplied_command_id = command_id.is_some();
        if let Some(ref cid) = command_id {
            nonempty(cid, 128, "work metadata patch command_id")?;
            if let Some(replayed) = self
                .library
                .command_intent_receipt(cid.clone(), intent.clone())
                .await?
            {
                let decoded = decode_work_patch_intent_result(cid.clone(), replayed)?;
                let has_pending_body_write = matches!(patch.body, WorkBodyPatch::Set { .. })
                    || (matches!(patch.body, WorkBodyPatch::Unchanged)
                        && patch
                            .summary
                            .as_deref()
                            .is_some_and(|s| s.len() > MAX_SUMMARY_BYTES));
                if !has_pending_body_write {
                    return Ok(decoded.result);
                }
                if let Some(body_id) = decoded.result.work_body_id.as_deref() {
                    let target_text = match &patch.body {
                        WorkBodyPatch::Set { text } => Some(text.as_str()),
                        WorkBodyPatch::Unchanged => patch.summary.as_deref(),
                        WorkBodyPatch::Retire => None,
                    };
                    if let Some(body_text) = target_text {
                        let key = ItemBodyKey {
                            space: self.library.space(),
                            item_id: body_id.to_owned(),
                        };
                        let current = self.library.client.item_body_get(key).await?;
                        if current.text.as_deref() != Some(body_text) {
                            self.write_work_body_text(
                                body_id,
                                body_text,
                                Some(&current.state.applied_version),
                            )
                            .await?;
                        }
                    }
                }
                return Ok(decoded.result);
            }
        }

        let observed_version = self.library.state().await?.applied_version;
        if let Some(expected) = &expected_graph_version
            && observed_version != *expected
        {
            return Err(ConnectError::aborted(
                "catalog graph version changed before patch_work_metadata",
            ));
        }

        let planned = self
            .plan_work_metadata_patch(work_id, patch, expected_body_version, None)
            .await?;

        let mut all_mutations = planned.mutations;
        all_mutations.extend(extra_mutations);

        let mut work_body_id = if planned.retiring_body {
            None
        } else {
            planned.existing_body_id.clone()
        };
        let mut newly_created_body = false;
        let had_mutations = !all_mutations.is_empty();
        let resolved_command_id = match command_id {
            Some(cid) => cid,
            None => {
                let payload = serde_json::to_vec(&(&observed_version, work_id, &all_mutations))
                    .map_err(|_| ConnectError::internal("invalid work patch command"))?;
                format!("trove:catalog:work-patch:{}", blake3::hash(&payload))
            }
        };

        let (post_graph_version, graph_changed, duplicate) = if had_mutations
            || caller_supplied_command_id
        {
            if had_mutations {
                ChangeSummaryBudget::require_atomic(
                    &all_mutations,
                    &[(work_id.to_owned(), planned.previous_work_properties)].into(),
                )?;
                before_graph_apply().await;
            }
            let persisted_outcome = PersistedWorkPatchOutcome {
                applied_fields: planned.applied_fields.clone(),
                skipped_locked_fields: planned.skipped_locked_fields.clone(),
                existing_body_id: planned.existing_body_id.clone(),
                created_body_temp_id: planned.created_body_temp_id.clone(),
                retiring_body: planned.retiring_body,
                changed: had_mutations || planned.pending_body_text.is_some(),
            };
            let outcome_bytes = serde_json::to_vec(&persisted_outcome)
                .map_err(|_| ConnectError::internal("work patch outcome encoding failed"))?;
            let applied = self
                .library
                .apply_intent(
                    resolved_command_id.clone(),
                    Some(observed_version),
                    all_mutations,
                    intent,
                    outcome_bytes,
                )
                .await?;
            if !applied.mutation.receipt.applied || !applied.mutation.receipt.durable {
                return Err(ConnectError::failed_precondition(
                    "work metadata patch was not applied",
                ));
            }
            if applied.mutation.receipt.duplicate {
                let decoded =
                    decode_work_patch_intent_result(resolved_command_id.clone(), applied)?;
                if planned.pending_body_text.is_none() {
                    return Ok(decoded.result);
                }
                work_body_id = decoded.result.work_body_id;
                (decoded.result.graph_version, decoded.result.changed, true)
            } else {
                if planned.retiring_body
                    && let Some(pinned) = planned.pinned_body.as_ref()
                {
                    self.verify_body_retirement_or_restore(
                        work_id,
                        pinned,
                        &applied.mutation.state.applied_version,
                        planned.previous_summary.as_ref(),
                        planned.previous_body_format.as_ref(),
                    )
                    .await?;
                }
                if let Some(temp_id) = &planned.created_body_temp_id {
                    let id = applied
                        .mutation
                        .created_items
                        .get(temp_id)
                        .cloned()
                        .ok_or_else(|| ConnectError::internal("missing created work body item"))?;
                    work_body_id = Some(id);
                    newly_created_body = true;
                }
                (applied.mutation.state.applied_version, had_mutations, false)
            }
        } else {
            if self.library.state().await?.applied_version != observed_version {
                return Err(ConnectError::aborted(
                    "catalog changed while planning work metadata patch",
                ));
            }
            (observed_version, false, false)
        };

        let mut body_changed = false;
        if let Some(body_text) = planned.pending_body_text.as_deref() {
            let target_body_id = work_body_id
                .as_deref()
                .ok_or_else(|| ConnectError::internal("missing work body id for patch write"))?;
            if self.library.state().await?.applied_version != post_graph_version {
                let _ = self
                    .rollback_work_summary_props(
                        work_id,
                        &post_graph_version,
                        planned.previous_summary.as_ref(),
                        planned.previous_body_format.as_ref(),
                    )
                    .await;
                return Err(ConnectError::aborted(
                    "catalog changed before writing patched work body text",
                ));
            }
            let key = ItemBodyKey {
                space: self.library.space(),
                item_id: target_body_id.to_owned(),
            };
            let before = self.library.client.item_body_get(key).await?;
            let write_expected = if newly_created_body {
                if before
                    .text
                    .as_deref()
                    .is_some_and(|existing| !existing.is_empty() && existing != body_text)
                {
                    return Err(ConnectError::aborted(
                        "newly created work body was concurrently modified",
                    ));
                }
                Some(before.state.applied_version)
            } else {
                planned.verified_body_version.clone()
            };
            if before.text.as_deref() != Some(body_text) {
                if let Err(err) = self
                    .write_work_body_text(target_body_id, body_text, write_expected.as_ref())
                    .await
                {
                    if err.code == ErrorCode::Aborted {
                        let _ = self
                            .rollback_work_summary_props(
                                work_id,
                                &post_graph_version,
                                planned.previous_summary.as_ref(),
                                planned.previous_body_format.as_ref(),
                            )
                            .await;
                    }
                    return Err(err);
                }
                body_changed = true;
            }
        }

        Ok(WorkMetadataPatchResult {
            command_id: resolved_command_id,
            applied_fields: planned.applied_fields,
            skipped_locked_fields: planned.skipped_locked_fields,
            work_body_id,
            graph_version: post_graph_version,
            changed: graph_changed || body_changed,
            duplicate,
        })
    }

    async fn verify_and_pin_body_state(
        &self,
        existing_body: Option<&(String, Item)>,
        expected: Option<&WorkBodyVersion>,
    ) -> Result<Option<PinnedBodyState>, ConnectError> {
        if let Some(expected) = expected {
            match (&expected.body_item_id, existing_body) {
                (None, Some(_)) => {
                    return Err(ConnectError::aborted("work body was concurrently created"));
                }
                (None, None) => {
                    let empty_hash = blake3::hash(b"").to_hex();
                    if expected.body_version.is_some()
                        || (!expected.content_blake3.is_empty()
                            && expected.content_blake3 != empty_hash.as_str())
                    {
                        return Err(ConnectError::aborted(
                            "expected absent work body version does not match empty state",
                        ));
                    }
                    return Ok(None);
                }
                (Some(_), None) => {
                    return Err(ConnectError::aborted("work body was concurrently deleted"));
                }
                (Some(expected_id), Some((edge_id, live_body))) => {
                    if live_body.summary.id != *expected_id {
                        return Err(ConnectError::aborted(
                            "work body item identity changed concurrently",
                        ));
                    }
                    let key = ItemBodyKey {
                        space: self.library.space(),
                        item_id: live_body.summary.id.clone(),
                    };
                    let current = self.library.client.item_body_get(key).await?;
                    if let Some(exp_ver) = &expected.body_version
                        && current.state.applied_version != *exp_ver
                    {
                        return Err(ConnectError::aborted(
                            "work body CRDT version changed concurrently",
                        ));
                    }
                    let live_hash = blake3::hash(current.text.as_deref().unwrap_or("").as_bytes())
                        .to_hex()
                        .to_string();
                    if live_hash != expected.content_blake3 {
                        return Err(ConnectError::aborted(
                            "work body content hash changed concurrently",
                        ));
                    }
                    return Ok(Some(PinnedBodyState {
                        body_item_id: live_body.summary.id.clone(),
                        edge_id: edge_id.clone(),
                        applied_version: current.state.applied_version,
                        content_blake3: live_hash,
                    }));
                }
            }
        }
        let Some((edge_id, live_body)) = existing_body else {
            return Ok(None);
        };
        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: live_body.summary.id.clone(),
        };
        let current = self.library.client.item_body_get(key).await?;
        let live_hash = blake3::hash(current.text.as_deref().unwrap_or("").as_bytes())
            .to_hex()
            .to_string();
        Ok(Some(PinnedBodyState {
            body_item_id: live_body.summary.id.clone(),
            edge_id: edge_id.clone(),
            applied_version: current.state.applied_version,
            content_blake3: live_hash,
        }))
    }

    /// Post-Delete authoritative body frontier verification (Codex P1-7).
    ///
    /// Once `Delete(body_id)` commits, Weft's `editable_item` fence prevents any
    /// subsequent `item_body_edit` from succeeding while preserving `body_state`
    /// intact. Re-reading `item_body_get(body_id)` immediately after `Delete`
    /// proves whether a concurrent `item_body_edit` raced before `Delete`; if so,
    /// the body item, `has_body` edge, and overwritten summary properties are
    /// restored and `ErrorCode::Aborted` is returned so concurrent body edits are
    /// never silently lost.
    async fn verify_body_retirement_or_restore(
        &self,
        work_id: &str,
        pinned: &PinnedBodyState,
        post_retire_graph_version: &ItemVersion,
        previous_summary: Option<&Option<String>>,
        previous_body_format: Option<&Option<String>>,
    ) -> Result<(), ConnectError> {
        let key = ItemBodyKey {
            space: self.library.space(),
            item_id: pinned.body_item_id.clone(),
        };
        let post = self.library.client.item_body_get(key).await?;
        let post_hash = blake3::hash(post.text.as_deref().unwrap_or("").as_bytes())
            .to_hex()
            .to_string();
        if post.state.applied_version == pinned.applied_version
            && post_hash == pinned.content_blake3
        {
            return Ok(());
        }

        let mut restore = vec![
            ItemMutation::Restore {
                item: ItemRef::Id(pinned.body_item_id.clone()),
            },
            ItemMutation::RestoreEdge {
                edge_id: pinned.edge_id.clone(),
            },
        ];
        if let Some(prev_sum) = previous_summary {
            restore.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: SUMMARY_PROPERTY.into(),
                value: prev_sum.clone().map(Value::String),
            });
        }
        if let Some(prev_fmt) = previous_body_format {
            restore.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: facts::BODY_FORMAT_PROPERTY.into(),
                value: prev_fmt.clone().map(Value::String),
            });
        }
        let payload = serde_json::to_vec(&(
            "retire-rollback",
            post_retire_graph_version,
            &pinned.body_item_id,
            &restore,
        ))
        .map_err(|_| ConnectError::internal("invalid work body rollback command"))?;
        let cmd = format!(
            "trove:catalog:work-body-rollback:{}",
            blake3::hash(&payload)
        );
        if self
            .library
            .apply(cmd, Some(post_retire_graph_version.clone()), restore)
            .await
            .is_err()
        {
            // Even if another graph write advanced the graph version, always
            // restore the concurrently-edited body item and its `has_body` edge.
            let minimal = vec![
                ItemMutation::Restore {
                    item: ItemRef::Id(pinned.body_item_id.clone()),
                },
                ItemMutation::RestoreEdge {
                    edge_id: pinned.edge_id.clone(),
                },
            ];
            let min_payload =
                serde_json::to_vec(&("retire-restore-min", &pinned.body_item_id, &minimal))
                    .map_err(|_| ConnectError::internal("invalid minimal body restore command"))?;
            let min_cmd = format!(
                "trove:catalog:work-body-restore:{}",
                blake3::hash(&min_payload)
            );
            let _ = self.library.apply(min_cmd, None, minimal).await;
        }
        Err(ConnectError::aborted(
            "work body was concurrently edited during retirement; retirement aborted and body restored",
        ))
    }

    async fn rollback_work_summary_props(
        &self,
        work_id: &str,
        post_graph_version: &ItemVersion,
        previous_summary: Option<&Option<String>>,
        previous_body_format: Option<&Option<String>>,
    ) -> Result<(), ConnectError> {
        let mut restore = Vec::new();
        if let Some(prev_sum) = previous_summary {
            restore.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: SUMMARY_PROPERTY.into(),
                value: prev_sum.clone().map(Value::String),
            });
        }
        if let Some(prev_fmt) = previous_body_format {
            restore.push(ItemMutation::SetProperty {
                item: ItemRef::Id(work_id.to_owned()),
                key: facts::BODY_FORMAT_PROPERTY.into(),
                value: prev_fmt.clone().map(Value::String),
            });
        }
        if restore.is_empty() {
            return Ok(());
        }
        let payload =
            serde_json::to_vec(&("summary-rollback", post_graph_version, work_id, &restore))
                .map_err(|_| ConnectError::internal("invalid summary rollback command"))?;
        let cmd = format!(
            "trove:catalog:work-summary-rollback:{}",
            blake3::hash(&payload)
        );
        self.library
            .apply(cmd, Some(post_graph_version.clone()), restore)
            .await?;
        Ok(())
    }
}

fn validate_patch_inputs(patch: &WorkMetadataPatch) -> Result<(), ConnectError> {
    if let Some(title) = &patch.title {
        nonempty(title, MAX_ITEM_TITLE_BYTES, "work title")?;
        facts::validate_public_text(title, "work title")?;
    }
    if let Some(summary) = &patch.summary {
        if summary.len() > MAX_ITEM_BODY_BYTES {
            return Err(ConnectError::invalid_argument("invalid work summary"));
        }
        facts::validate_public_text(summary, "work summary")?;
    }
    if let WorkBodyPatch::Set { text } = &patch.body {
        if text.is_empty() || text.len() > MAX_ITEM_BODY_BYTES {
            return Err(ConnectError::invalid_argument(
                "invalid work body (use WorkBodyPatch::Retire to clear an existing body)",
            ));
        }
        facts::validate_public_text(text, "work body")?;
    }
    if let Some(format) = &patch.body_format {
        facts::validate_body_format(format)?;
    }
    if patch.published_at.is_some() && patch.published_at_ms.is_some() {
        return Err(ConnectError::invalid_argument(
            "ambiguous work publication time: specify published_at or published_at_ms, not both",
        ));
    }
    if let Some(published_at) = &patch.published_at {
        nonempty(published_at, 64, "work publication time")?;
        facts::validate_public_text(published_at, "work publication time")?;
    }
    if let Some(url) = &patch.source_url {
        facts::validate_public_url(url, "work source url")?;
    }
    if let Some(host) = &patch.source_host {
        nonempty(host, 255, "work source host")?;
        facts::validate_public_text(host, "work source host")?;
    }
    if let Some(vis) = &patch.visibility {
        nonempty(vis, 64, "work visibility")?;
        facts::validate_public_text(vis, "work visibility")?;
    }
    if let RatingPatch::Set { value: rating } = patch.rating_patch()?
        && !(0..=100).contains(&rating)
    {
        return Err(ConnectError::invalid_argument(
            "rating100 must be between 0 and 100",
        ));
    }
    if let Some(note) = &patch.user_note {
        if note.len() > MAX_ITEM_BODY_BYTES {
            return Err(ConnectError::invalid_argument("invalid work user_note"));
        }
        facts::validate_public_text(note, "work user_note")?;
    }
    if let Some(aliases) = &patch.aliases {
        for alias in aliases {
            nonempty(alias, MAX_ITEM_TITLE_BYTES, "work alias")?;
            facts::validate_public_text(alias, "work alias")?;
        }
    }
    if !patch.ext_set.is_empty() {
        facts::validate_ext(&patch.ext_set)?;
    }
    for key in &patch.ext_unset {
        nonempty(key, 256, "ext unset key")?;
    }
    facts::validate_locked_fields(&patch.lock_fields)?;
    facts::validate_locked_fields(&patch.unlock_fields)?;
    Ok(())
}

/// Filter incoming publication properties on an existing `trove:work` to skip
/// fields protected by `trove:locked_fields` (Codex P1-4).
pub(super) fn filter_locked_publication_properties(item: &Item, properties: &mut ItemProperties) {
    let locked = facts::read_locked_fields(item);
    if locked.is_empty() {
        return;
    }
    if facts::is_field_locked(&locked, "summary") {
        properties.remove(SUMMARY_PROPERTY);
    }
    if facts::is_field_locked(&locked, "body_format") {
        properties.remove(facts::BODY_FORMAT_PROPERTY);
    }
    if facts::is_field_locked(&locked, "published_at") {
        properties.remove(TimeField::Published.property());
        properties.remove(TimeField::Published.civil_property());
        if let Some(Value::Object(dates)) = properties.get_mut(facts::DATE_FACTS) {
            dates.remove("published");
            if dates.is_empty() {
                properties.remove(facts::DATE_FACTS);
            }
        }
    }
    if facts::is_field_locked(&locked, "source_url") {
        properties.remove(facts::SOURCE_URL);
        properties.remove(facts::SOURCE_HOST);
    }
    if facts::is_field_locked(&locked, "source_host") {
        properties.remove(facts::SOURCE_HOST);
    }
    if facts::is_field_locked(&locked, "is_paid") {
        properties.remove(facts::IS_PAID);
    }
    if facts::is_field_locked(&locked, "visibility") {
        properties.remove(facts::VISIBILITY);
    }
    if facts::is_field_locked(&locked, "aliases") {
        properties.remove(facts::ALIASES_PROPERTY);
    }
    if facts::is_field_locked(&locked, "rating100") {
        properties.remove(facts::RATING100);
    }
    if facts::is_field_locked(&locked, "user_note") {
        properties.remove(facts::USER_NOTE_PROPERTY);
    }
    if facts::is_field_locked(&locked, "ext") {
        properties.remove(facts::EXT_PROPERTY);
    } else if let Some(Value::Object(ext)) = properties.get_mut(facts::EXT_PROPERTY) {
        ext.retain(|key, _| !facts::is_field_locked(&locked, &format!("ext.{key}")));
        if ext.is_empty() {
            properties.remove(facts::EXT_PROPERTY);
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod race_tests {
    use super::*;
    use tempfile::tempdir;
    use weft_core::{client::Client, items::EditItemBody, service::Owner};

    #[tokio::test]
    async fn body_retirement_aborts_and_restores_when_concurrent_body_edit_races_before_delete() {
        let dir = tempdir().unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            dir.path().join("retire-race.sqlite").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "retire-race-space");
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();

        let seeded = library
            .apply(
                "seed-work".into(),
                None,
                vec![
                    record_mutation(
                        "w".into(),
                        Record {
                            type_id: WORK_TYPE.into(),
                            title: "Race Work".into(),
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
        let initial_body = format!("Initial long body. {}", "Original words. ".repeat(180));
        let body_id = catalog
            .upsert_work_body(&work_id, &initial_body, Some("markdown"))
            .await
            .unwrap()
            .expect("created work_body");
        let observed_body_ver = catalog.work_body_version(&work_id).await.unwrap();
        let client = Client::direct(owner.clone());
        let body_key = ItemBodyKey {
            space: library.space(),
            item_id: body_id.clone(),
        };

        // 1. Mid-flight race during `patch_work_metadata(WorkBodyPatch::Retire)`:
        //    concurrent `item_body_edit` commits AFTER pre-flight verification and
        //    RIGHT BEFORE `library.apply([Unlink, Delete(body_id)])`!
        let concurrent_text = format!("Concurrent user body edit! {}", "Saved prose. ".repeat(180));
        let retire_patch = WorkMetadataPatch {
            summary: Some("Short replacement summary".into()),
            body: WorkBodyPatch::Retire,
            ..WorkMetadataPatch::default()
        };
        let err = catalog
            .patch_work_metadata_with_hook(
                &work_id,
                &retire_patch,
                None,
                Some(&observed_body_ver),
                || {
                    let client = client.clone();
                    let key = body_key.clone();
                    let text = concurrent_text.clone();
                    async move {
                        client
                            .item_body_edit(EditItemBody {
                                key,
                                command_id: "race-edit-1".into(),
                                expected_version: None,
                                text,
                            })
                            .await
                            .unwrap();
                    }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Aborted);

        // Concurrent body edit MUST be live, linked, and completely intact!
        let live_body = catalog
            .find_work_body(&work_id)
            .await
            .unwrap()
            .expect("body restored");
        assert_eq!(live_body.summary.id, body_id);
        assert!(live_body.summary.alive);
        let snap = client.item_body_get(body_key.clone()).await.unwrap();
        assert_eq!(snap.text.as_deref(), Some(concurrent_text.as_str()));
        // Work summary was rolled back to its pre-retirement value too!
        let work_after = library.get(work_id.clone()).await.unwrap();
        assert_eq!(
            work_after.properties[SUMMARY_PROPERTY].as_str(),
            Some(facts::truncate_summary(&initial_body))
        );

        // 2. Same mid-flight race during `upsert_work_body_checked(short_text)`:
        let fresh_body_ver = catalog.work_body_version(&work_id).await.unwrap();
        let concurrent_text_2 = format!("Second concurrent edit! {}", "More prose. ".repeat(180));
        let err2 = catalog
            .upsert_work_body_checked_with_hook(
                &work_id,
                "Short text",
                Some("plain"),
                None,
                Some(&fresh_body_ver),
                || {
                    let client = client.clone();
                    let key = body_key.clone();
                    let text = concurrent_text_2.clone();
                    async move {
                        client
                            .item_body_edit(EditItemBody {
                                key,
                                command_id: "race-edit-2".into(),
                                expected_version: None,
                                text,
                            })
                            .await
                            .unwrap();
                    }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err2.code, ErrorCode::Aborted);
        assert!(catalog.find_work_body(&work_id).await.unwrap().is_some());
        let snap2 = client.item_body_get(body_key).await.unwrap();
        assert_eq!(snap2.text.as_deref(), Some(concurrent_text_2.as_str()));

        drop(library);
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn patch_work_metadata_with_extra_mutations_aborts_atomically_on_mid_flight_graph_conflict()
     {
        let dir = tempdir().unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            dir.path().join("atomic-extra-race.sqlite").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "atomic-extra-race-space");
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();
        let seeded = library
            .apply(
                "seed-work".into(),
                None,
                vec![
                    record_mutation(
                        "w".into(),
                        Record {
                            type_id: WORK_TYPE.into(),
                            title: "Original Title".into(),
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
        let v0 = library.state().await.unwrap().applied_version;

        let extra = vec![
            record_mutation(
                "extra-tag".into(),
                Record {
                    type_id: crate::library::catalog::TAG_TYPE.into(),
                    title: "atomic-race-tag".into(),
                    external_id: None,
                    properties: ItemProperties::new(),
                },
            )
            .unwrap(),
            assertion_mutation(
                "extra-tag-edge".into(),
                crate::library::catalog::WORK_TAG_RELATION.into(),
                ItemRef::Id(work_id.clone()),
                ItemRef::Temp("extra-tag".into()),
                Assertion {
                    source: "local".into(),
                    confirmed: true,
                    role: None,
                    properties: ItemProperties::new(),
                },
            )
            .unwrap(),
        ];

        let patch = WorkMetadataPatch {
            title: Some("Raced Title".into()),
            summary: Some("Raced Summary".into()),
            ..WorkMetadataPatch::default()
        };

        let race_library = Library::local(owner.clone(), "atomic-extra-race-space");
        let race_work_id = work_id.clone();
        let err = catalog
            .patch_work_metadata_with_extra_and_hook(
                &work_id,
                &patch,
                extra,
                Some(v0),
                None,
                None,
                || async move {
                    // Concurrent graph mutation commits AFTER planning and RIGHT BEFORE `library.apply`!
                    race_library
                        .apply(
                            "concurrent-graph-writer".into(),
                            None,
                            vec![ItemMutation::SetProperty {
                                item: ItemRef::Id(race_work_id),
                                key: facts::USER_NOTE_PROPERTY.into(),
                                value: Some(Value::String("Concurrent writer won".into())),
                            }],
                        )
                        .await
                        .unwrap();
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Aborted);

        // ZERO partial commit: title & summary unchanged, tag NOT created/linked, concurrent note intact!
        let live = catalog.get(work_id.clone()).await.unwrap();
        assert_eq!(live.summary.title, "Original Title");
        assert!(!live.properties.contains_key(SUMMARY_PROPERTY));
        assert_eq!(
            live.properties
                .get(facts::USER_NOTE_PROPERTY)
                .and_then(Value::as_str),
            Some("Concurrent writer won")
        );
        let tags = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: work_id,
                        relation: crate::library::catalog::WORK_TAG_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .unwrap();
        assert!(tags.entries.is_empty());

        drop(library);
        owner.close().await.unwrap();
    }
}
