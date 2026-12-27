//! `InspectorSession` state machine: tracks selected row/binding, hydrates detail metadata
//! via a replaceable `run_latest` slot, handles multi-Work disambiguation & orphan-file
//! restrictions, and freezes `(target_id, binding, expected_version)` before write dispatch.

use crate::{
    action_center::UndoToken,
    error::{MediaItemKind, UiError},
    view_session::RowFieldValue,
};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use trove_core::library::ItemVersion;

/// Maximum bounded consumed-undo command IDs retained per `InspectorSession` (Sink 9).
pub const MAX_CONSUMED_UNDO_IDS: usize = 512;

/// Candidate Work binding presented when a single File belongs to multiple Works (A04, §03).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkBindingCandidate {
    pub work_id: String,
    pub work_title: String,
    pub artifact_id: String,
    pub binding_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
}

/// Disambiguation status for the currently inspected item.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DisambiguationState {
    #[default]
    None,
    SingleWork {
        work_id: String,
        work_title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        artifact_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rating100: Option<i64>,
    },
    /// File belongs to >1 visible Works: user must pick one before rating or work-level writes!
    AmbiguousMultiWork {
        file_id: String,
        candidates: Vec<WorkBindingCandidate>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chosen_work_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chosen_artifact_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chosen_binding_id: Option<String>,
    },
    /// Isolated/orphan file with zero visible Work bindings: preview allowed, rating explicitly disabled!
    OrphanFile {
        file_id: String,
    },
    NonMediaEntity {
        item_id: String,
    },
}

impl DisambiguationState {
    /// Return the unambiguous Work ID if one is resolved (single Work or chosen candidate).
    pub fn resolved_work_id(&self) -> Option<&str> {
        match self {
            Self::SingleWork { work_id, .. } => Some(work_id.as_str()),
            Self::AmbiguousMultiWork { chosen_work_id, .. } => chosen_work_id.as_deref(),
            Self::None | Self::OrphanFile { .. } | Self::NonMediaEntity { .. } => None,
        }
    }

    /// Return the unambiguous Artifact ID paired with the resolved Work binding, if known.
    pub fn resolved_artifact_id(&self) -> Option<&str> {
        match self {
            Self::SingleWork { artifact_id, .. } => artifact_id.as_deref(),
            Self::AmbiguousMultiWork {
                candidates,
                chosen_work_id,
                chosen_artifact_id,
                ..
            } => chosen_artifact_id.as_deref().or_else(|| {
                let chosen = chosen_work_id.as_deref()?;
                candidates
                    .iter()
                    .find(|c| c.work_id == chosen)
                    .map(|c| c.artifact_id.as_str())
            }),
            Self::None | Self::OrphanFile { .. } | Self::NonMediaEntity { .. } => None,
        }
    }

    /// Return the unambiguous Binding ID paired with the resolved Work binding, if known.
    pub fn resolved_binding_id(&self) -> Option<&str> {
        match self {
            Self::SingleWork { binding_id, .. } => binding_id.as_deref(),
            Self::AmbiguousMultiWork {
                candidates,
                chosen_work_id,
                chosen_binding_id,
                ..
            } => chosen_binding_id.as_deref().or_else(|| {
                let chosen = chosen_work_id.as_deref()?;
                candidates
                    .iter()
                    .find(|c| c.work_id == chosen)
                    .map(|c| c.binding_id.as_str())
            }),
            Self::None | Self::OrphanFile { .. } | Self::NonMediaEntity { .. } => None,
        }
    }

    pub fn can_preview(&self) -> bool {
        matches!(
            self,
            Self::SingleWork { .. } | Self::AmbiguousMultiWork { .. } | Self::OrphanFile { .. }
        )
    }

    pub fn can_rate(&self) -> bool {
        self.resolved_work_id().is_some()
    }

    pub fn rating_disabled_reason(&self) -> Option<&'static str> {
        match self {
            Self::SingleWork { .. } => None,
            Self::AmbiguousMultiWork {
                chosen_work_id: Some(_),
                ..
            } => None,
            Self::AmbiguousMultiWork {
                chosen_work_id: None,
                ..
            } => Some("select_work_to_disambiguate"),
            Self::OrphanFile { .. } => Some("orphan_file_no_work"),
            Self::NonMediaEntity { .. } => Some("not_a_work"),
            Self::None => Some("no_selection"),
        }
    }
}

/// Summary of one member shown in the Inspector's Work member list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorMemberSummary {
    pub artifact_id: String,
    pub binding_id: String,
    pub file_id: String,
    pub title: String,
    pub media_kind: MediaItemKind,
    pub expected_hash: String,
    pub expected_size: u64,
}

/// Relation badge/row shown in the Inspector (authors, tags, collection).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorRelation {
    pub relation: String,
    pub target_id: String,
    pub label: String,
}

/// Lightweight target descriptor passed into `InspectorSession::Select`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorTarget {
    pub row_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_size: Option<u64>,
}

/// Full hydrated detail rendered in the Inspector panel.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorDetail {
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_provider: Option<String>,
    pub media_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating100: Option<i64>,
    pub locked_fields: Vec<String>,
    pub fields: Vec<RowFieldValue>,
    pub relations: Vec<InspectorRelation>,
    pub members: Vec<InspectorMemberSummary>,
    pub disambiguation: DisambiguationState,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::item_version_serde::option"
    )]
    pub expected_version: Option<ItemVersion>,
}

/// Frozen write envelope constructed BEFORE dispatching any mutation to `ActionCenter` (§03, §06).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenWriteTarget {
    /// Null is an observed absence of a rating. Do not substitute a later selection.
    pub previous_rating100: Option<i64>,
    pub target_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::item_version_serde::option"
    )]
    pub expected_version: Option<ItemVersion>,
    pub action_key: String,
    pub params: serde_json::Value,
}

/// Lifecycle phase of `InspectorSession`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "snake_case", deny_unknown_fields)]
pub enum InspectorPhase {
    #[default]
    Empty,
    Loading,
    Ready,
    PermissionDenied,
    Error {
        error: UiError,
    },
    Closed,
}

/// Snapshot emitted by `InspectorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorSnapshot {
    #[serde(with = "crate::u64_decimal_serde")]
    pub generation: u64,
    pub phase: InspectorPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<InspectorTarget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<InspectorDetail>,
    pub can_preview: bool,
    pub can_rate: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating_disabled_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_work_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_artifact_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_binding_id: Option<String>,
    /// Active undo token for this inspector, strictly filtered against Rust-owned
    /// consumed undo IDs (eliminating Swift's `consumedUndoOriginalCommandIds`, Sink 9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_undo_token: Option<UndoToken>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumed_undo_command_ids: Vec<String>,
}

/// Intents driving `InspectorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InspectorIntent {
    Select {
        target: InspectorTarget,
    },
    Clear,
    /// Disambiguate a multi-Work file by explicitly selecting one of its visible Work candidates.
    SelectDisambiguatedWork {
        work_id: String,
    },
    /// Freeze `(target_id, binding_id, expected_version)` and validate eligibility before write dispatch.
    PrepareWriteAction {
        action_key: String,
        params: serde_json::Value,
    },
    /// Apply targeted rating confirmation for `work_id` without resetting unrelated selections.
    WorkRatingUpdated {
        work_id: String,
        new_rating100: Option<i64>,
        #[serde(default, with = "crate::item_version_serde::option")]
        new_version: Option<ItemVersion>,
    },
    /// Offer an undo token from `ActionCenter`; ignored if already consumed (Sink 9).
    OfferUndoToken {
        token: UndoToken,
    },
    /// Record an undo token's `original_command_id` as consumed and clear it if active (Sink 9).
    MarkUndoConsumed {
        original_command_id: String,
    },
    /// Bulk-synchronize consumed undo command IDs from `ActionCenter` (Sink 9).
    SyncConsumedUndos {
        original_command_ids: Vec<String>,
    },
    Close,
}

/// Asynchronous work emitted by `InspectorSession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InspectorWork {
    LoadDetail {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        target: InspectorTarget,
    },
}

/// Asynchronous replies returned to `InspectorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InspectorReply {
    DetailLoaded {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        detail: Box<InspectorDetail>,
    },
    LoadFailed {
        #[serde(with = "crate::u64_decimal_serde")]
        generation: u64,
        error: UiError,
    },
}

/// Business facts emitted by `InspectorSession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InspectorFact {
    Disambiguated { work_id: String },
    WritePrepared { frozen: FrozenWriteTarget },
    WriteRejected { action_key: String, reason: String },
    Closed,
}

/// Allowlisted metric categories for `InspectorSession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InspectorMetric {
    DetailLoaded,
    Disambiguated,
    WritePrepared,
}

/// Portable `rust-state` feature owning the Inspector panel for a view pane.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InspectorSession {
    generation: u64,
    phase: InspectorPhase,
    target: Option<InspectorTarget>,
    detail: Option<InspectorDetail>,
    detail_slot: Option<TaskId>,
    active_undo_token: Option<UndoToken>,
    consumed_undo_command_ids: VecDeque<String>,
    closed: bool,
}

impl InspectorSession {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    fn is_undo_consumed(&self, original_command_id: &str) -> bool {
        self.consumed_undo_command_ids
            .iter()
            .any(|id| id == original_command_id)
    }

    fn record_undo_consumed(&mut self, original_command_id: &str) {
        let trimmed = original_command_id.trim();
        if trimmed.is_empty() {
            return;
        }
        if !self.is_undo_consumed(trimmed) {
            if self.consumed_undo_command_ids.len() >= MAX_CONSUMED_UNDO_IDS {
                self.consumed_undo_command_ids.pop_front();
            }
            self.consumed_undo_command_ids.push_back(trimmed.to_owned());
        }
        if self
            .active_undo_token
            .as_ref()
            .is_some_and(|tok| tok.original_command_id == trimmed)
        {
            self.active_undo_token = None;
        }
    }

    fn detail_matches_selection(&self, detail: &InspectorDetail) -> bool {
        let Some(target) = &self.target else {
            return false;
        };
        let agrees = |wanted: &Option<String>, actual: Option<&str>| {
            wanted
                .as_deref()
                .zip(actual)
                .is_none_or(|(left, right)| left == right)
        };
        match &detail.disambiguation {
            DisambiguationState::SingleWork {
                work_id,
                binding_id,
                artifact_id,
                ..
            } => {
                agrees(&target.work_id, Some(work_id))
                    && agrees(&target.binding_id, binding_id.as_deref())
                    && agrees(&target.artifact_id, artifact_id.as_deref())
            }
            DisambiguationState::AmbiguousMultiWork { file_id, .. }
            | DisambiguationState::OrphanFile { file_id } => agrees(&target.file_id, Some(file_id)),
            DisambiguationState::NonMediaEntity { item_id } => {
                agrees(&target.item_id, Some(item_id))
            }
            DisambiguationState::None => true,
        }
    }

    /// Synchronously validate and freeze a write target against the currently loaded Inspector state.
    pub fn prepare_write_target(
        &self,
        action_key: &str,
        params: serde_json::Value,
    ) -> Result<FrozenWriteTarget, UiError> {
        let Some(detail) = &self.detail else {
            return Err(UiError::failed_precondition(
                "inspector detail is not loaded",
            ));
        };
        let binding_id = detail
            .disambiguation
            .resolved_binding_id()
            .map(str::to_owned)
            .or_else(|| self.target.as_ref().and_then(|t| t.binding_id.clone()));

        if matches!(
            action_key,
            "work.rate" | "work.clearRating" | "work.clear_rating"
        ) {
            let Some(work_id) = detail.disambiguation.resolved_work_id() else {
                let reason = detail
                    .disambiguation
                    .rating_disabled_reason()
                    .unwrap_or("rating_not_allowed");
                return Err(UiError::failed_precondition(reason));
            };
            if detail.locked_fields.iter().any(|f| f == "rating100") {
                return Err(UiError::failed_precondition("rating100 field is locked"));
            }
            return Ok(FrozenWriteTarget {
                previous_rating100: detail.rating100,
                target_id: work_id.to_owned(),
                binding_id,
                expected_version: detail.expected_version.clone(),
                action_key: action_key.to_owned(),
                params,
            });
        }

        let target_id = detail
            .disambiguation
            .resolved_work_id()
            .map(str::to_owned)
            .or_else(|| self.target.as_ref().and_then(|t| t.item_id.clone()))
            .or_else(|| self.target.as_ref().and_then(|t| t.file_id.clone()))
            .ok_or_else(|| UiError::failed_precondition("no target entity selected"))?;

        Ok(FrozenWriteTarget {
            previous_rating100: None,
            target_id,
            binding_id,
            expected_version: detail.expected_version.clone(),
            action_key: action_key.to_owned(),
            params,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InspectorExpected {
    Detail(u64),
}
impl Feature for InspectorSession {
    type ExpectedReply = InspectorExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use InspectorExpected as E;
        use InspectorWork as W;
        match work {
            W::LoadDetail { generation, .. } => E::Detail(*generation),
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use InspectorExpected as E;
        use InspectorReply as R;
        let E::Detail(expected_generation) = expected;
        let (R::DetailLoaded { generation, .. } | R::LoadFailed { generation, .. }) = reply;
        self.detail_slot == Some(id)
            && generation == expected_generation
            && self.generation == *generation
            && !matches!(reply, R::DetailLoaded { detail, .. } if !self.detail_matches_selection(detail))
    }

    const SCHEMA: &'static str = "trove.ui.inspector/v3";

    type Intent = InspectorIntent;
    type Reply = InspectorReply;
    type Work = InspectorWork;
    type Fact = InspectorFact;
    type View = InspectorSnapshot;
    type Metric = InspectorMetric;

    fn view(&self) -> Self::View {
        let (can_preview, can_rate, rating_disabled_reason) = match &self.detail {
            Some(detail) => {
                let locked = detail.locked_fields.iter().any(|f| f == "rating100");
                let can_rate = detail.disambiguation.can_rate() && !locked;
                let reason = if locked {
                    Some("rating100_locked".to_owned())
                } else {
                    detail
                        .disambiguation
                        .rating_disabled_reason()
                        .map(str::to_owned)
                };
                (detail.disambiguation.can_preview(), can_rate, reason)
            }
            None => (false, false, Some("no_selection".to_owned())),
        };
        let (resolved_work_id, resolved_artifact_id, resolved_binding_id) = match &self.detail {
            Some(detail) => (
                detail.disambiguation.resolved_work_id().map(str::to_owned),
                detail
                    .disambiguation
                    .resolved_artifact_id()
                    .map(str::to_owned),
                detail
                    .disambiguation
                    .resolved_binding_id()
                    .map(str::to_owned),
            ),
            None => (None, None, None),
        };
        let active_undo_token = self
            .active_undo_token
            .as_ref()
            .filter(|tok| !self.is_undo_consumed(&tok.original_command_id))
            .cloned();
        InspectorSnapshot {
            generation: self.generation,
            phase: self.phase.clone(),
            target: self.target.clone(),
            detail: self.detail.clone(),
            can_preview,
            can_rate,
            rating_disabled_reason,
            resolved_work_id,
            resolved_artifact_id,
            resolved_binding_id,
            active_undo_token,
            consumed_undo_command_ids: self.consumed_undo_command_ids.iter().cloned().collect(),
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        let mut out = Vec::new();
        match input {
            Input::Receive {
                reply: InspectorReply::DetailLoaded { .. },
                ..
            } => out.push(InspectorMetric::DetailLoaded),
            Input::Send(InspectorIntent::SelectDisambiguatedWork { .. })
                if step
                    .facts
                    .iter()
                    .any(|f| matches!(f, InspectorFact::Disambiguated { .. })) =>
            {
                out.push(InspectorMetric::Disambiguated);
            }
            _ => {}
        }
        if step
            .facts
            .iter()
            .any(|f| matches!(f, InspectorFact::WritePrepared { .. }))
        {
            out.push(InspectorMetric::WritePrepared);
        }
        out
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if self.closed {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                InspectorIntent::Select { target } => {
                    self.generation = self.generation.saturating_add(1);
                    self.target = Some(target.clone());
                    self.detail = None;
                    self.phase = InspectorPhase::Loading;
                    // Replaceable `run_latest` cancels any previous in-flight detail read!
                    cx.run_latest(
                        &mut self.detail_slot,
                        InspectorWork::LoadDetail {
                            generation: self.generation,
                            target: target.clone(),
                        },
                    );
                }
                InspectorIntent::Clear => {
                    self.generation = self.generation.saturating_add(1);
                    cx.cancel_slot(&mut self.detail_slot);
                    self.target = None;
                    self.detail = None;
                    self.phase = InspectorPhase::Empty;
                }
                InspectorIntent::SelectDisambiguatedWork { work_id } => {
                    if let Some(detail) = &mut self.detail
                        && let DisambiguationState::AmbiguousMultiWork {
                            file_id,
                            candidates,
                            chosen_work_id,
                            chosen_artifact_id,
                            chosen_binding_id,
                        } = &mut detail.disambiguation
                        && let Some(cand) =
                            candidates.iter().find(|c| c.work_id == *work_id).cloned()
                    {
                        if chosen_work_id.as_ref() == Some(work_id) {
                            return;
                        }
                        cx.fact(InspectorFact::Disambiguated {
                            work_id: work_id.clone(),
                        });
                        let disambiguated_file_id = file_id.clone();
                        *chosen_work_id = Some(cand.work_id.clone());
                        *chosen_artifact_id = Some(cand.artifact_id.clone());
                        *chosen_binding_id = Some(cand.binding_id.clone());
                        detail.rating100 = cand.rating100;
                        // Synchronize active member binding identity so opening media after
                        // disambiguation uses the chosen Work's exact `(work_id, artifact_id, binding_id, file_id)`.
                        for member in &mut detail.members {
                            if member.file_id == disambiguated_file_id {
                                member.artifact_id = cand.artifact_id.clone();
                                member.binding_id = cand.binding_id.clone();
                            }
                        }
                        if let Some(target) = &mut self.target {
                            target.work_id = Some(cand.work_id);
                            target.artifact_id = Some(cand.artifact_id);
                            target.binding_id = Some(cand.binding_id);
                        }
                    }
                }
                InspectorIntent::PrepareWriteAction { action_key, params } => {
                    match self.prepare_write_target(action_key, params.clone()) {
                        Ok(frozen) => cx.fact(InspectorFact::WritePrepared { frozen }),
                        Err(err) => cx.fact(InspectorFact::WriteRejected {
                            action_key: action_key.clone(),
                            reason: err.message,
                        }),
                    }
                }
                InspectorIntent::WorkRatingUpdated {
                    work_id,
                    new_rating100,
                    new_version,
                } => {
                    if let Some(detail) = &mut self.detail {
                        let matches =
                            detail.disambiguation.resolved_work_id() == Some(work_id.as_str());
                        if let DisambiguationState::SingleWork {
                            work_id: w,
                            rating100,
                            ..
                        } = &mut detail.disambiguation
                            && w == work_id
                        {
                            *rating100 = *new_rating100;
                        }
                        if let DisambiguationState::AmbiguousMultiWork { candidates, .. } =
                            &mut detail.disambiguation
                        {
                            for c in candidates {
                                if c.work_id == *work_id {
                                    c.rating100 = *new_rating100;
                                }
                            }
                        }
                        if matches {
                            detail.rating100 = *new_rating100;
                            if let Some(ver) = new_version {
                                detail.expected_version = Some(ver.clone());
                            }
                        }
                    }
                }
                InspectorIntent::OfferUndoToken { token } => {
                    if !self.is_undo_consumed(&token.original_command_id) {
                        self.active_undo_token = Some(token.clone());
                    }
                }
                InspectorIntent::MarkUndoConsumed {
                    original_command_id,
                } => {
                    self.record_undo_consumed(original_command_id);
                }
                InspectorIntent::SyncConsumedUndos {
                    original_command_ids,
                } => {
                    for orig in original_command_ids {
                        self.record_undo_consumed(orig);
                    }
                }
                InspectorIntent::Close => {
                    self.closed = true;
                    self.phase = InspectorPhase::Closed;
                    cx.cancel_slot(&mut self.detail_slot);
                    cx.fact(InspectorFact::Closed);
                }
            },
            Input::Receive { id, reply } => {
                if self.detail_slot == Some(*id) {
                    self.detail_slot = None;
                }
                match reply {
                    InspectorReply::DetailLoaded { generation, detail } => {
                        if *generation != self.generation {
                            return;
                        }
                        self.detail = Some((**detail).clone());
                        self.phase = InspectorPhase::Ready;
                    }
                    InspectorReply::LoadFailed { generation, error } => {
                        if *generation != self.generation {
                            return;
                        }
                        self.phase = match error.code {
                            crate::error::UiErrorCode::PermissionDenied
                            | crate::error::UiErrorCode::Unauthenticated => {
                                InspectorPhase::PermissionDenied
                            }
                            _ => InspectorPhase::Error {
                                error: error.clone(),
                            },
                        };
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod test_store_tests {
    use super::*;
    use rust_state::TestStore;

    #[test]
    fn test_store_run_latest_cancels_prior_detail_and_drops_late_reply() {
        let initial = InspectorSession::new();
        let initial_view = InspectorSnapshot {
            generation: 0,
            phase: InspectorPhase::Empty,
            target: None,
            detail: None,
            can_preview: false,
            can_rate: false,
            rating_disabled_reason: Some("no_selection".into()),
            resolved_work_id: None,
            resolved_artifact_id: None,
            resolved_binding_id: None,
            active_undo_token: None,
            consumed_undo_command_ids: Vec::new(),
        };
        let mut s = TestStore::new(initial, initial_view);

        let target_a = InspectorTarget {
            row_id: "r-a".into(),
            item_id: Some("r-a".into()),
            work_id: Some("w-a".into()),
            artifact_id: None,
            binding_id: None,
            file_id: None,
            expected_hash: None,
            expected_size: None,
        };
        let target_b = InspectorTarget {
            row_id: "r-b".into(),
            item_id: Some("r-b".into()),
            work_id: Some("w-b".into()),
            artifact_id: None,
            binding_id: None,
            file_id: None,
            expected_hash: None,
            expected_size: None,
        };

        let task_a = s.send(
            InspectorIntent::Select {
                target: target_a.clone(),
            },
            |e| {
                e.state.generation = 1;
                e.state.phase = InspectorPhase::Loading;
                e.state.target = Some(target_a.clone());
                e.state.detail = None;
                let id = e.run_latest(
                    |st| &mut st.detail_slot,
                    InspectorWork::LoadDetail {
                        generation: 1,
                        target: target_a.clone(),
                    },
                );
                e.view.generation = 1;
                e.view.phase = InspectorPhase::Loading;
                e.view.target = Some(target_a);
                id
            },
        );

        let task_b = s.send(
            InspectorIntent::Select {
                target: target_b.clone(),
            },
            |e| {
                e.state.generation = 2;
                e.state.phase = InspectorPhase::Loading;
                e.state.target = Some(target_b.clone());
                e.state.detail = None;
                let id = e.run_latest(
                    |st| &mut st.detail_slot,
                    InspectorWork::LoadDetail {
                        generation: 2,
                        target: target_b.clone(),
                    },
                );
                e.view.generation = 2;
                e.view.target = Some(target_b);
                id
            },
        );

        // Late reply from cancelled `task_a` MUST be dropped via `TestStore::late`!
        s.late(
            task_a,
            InspectorReply::DetailLoaded {
                generation: 1,
                detail: Box::new(InspectorDetail {
                    title: "Stale A".into(),
                    source_provider: None,
                    media_count: 1,
                    rating100: None,
                    locked_fields: Vec::new(),
                    fields: Vec::new(),
                    relations: Vec::new(),
                    members: Vec::new(),
                    disambiguation: DisambiguationState::SingleWork {
                        work_id: "w-a".into(),
                        work_title: "Stale A".into(),
                        artifact_id: None,
                        binding_id: None,
                        rating100: None,
                    },
                    expected_version: None,
                }),
            },
        );

        let detail_b = InspectorDetail {
            title: "Work B".into(),
            source_provider: None,
            media_count: 1,
            rating100: Some(80),
            locked_fields: Vec::new(),
            fields: Vec::new(),
            relations: Vec::new(),
            members: Vec::new(),
            disambiguation: DisambiguationState::SingleWork {
                work_id: "w-b".into(),
                work_title: "Work B".into(),
                artifact_id: None,
                binding_id: None,
                rating100: Some(80),
            },
            expected_version: None,
        };
        s.receive(
            task_b,
            InspectorReply::DetailLoaded {
                generation: 2,
                detail: Box::new(detail_b.clone()),
            },
            |e| {
                e.state.detail_slot = None;
                e.state.phase = InspectorPhase::Ready;
                e.state.detail = Some(detail_b.clone());
                e.metric(InspectorMetric::DetailLoaded);
                e.view.phase = InspectorPhase::Ready;
                e.view.detail = Some(detail_b);
                e.view.can_rate = true;
                e.view.can_preview = true;
                e.view.rating_disabled_reason = None;
                e.view.resolved_work_id = Some("w-b".into());
            },
        );

        s.finish();
    }
}
