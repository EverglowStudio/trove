//! Shared contract for the isolated search-and-rate UI smoke run.

use crate::{
    action_center::{
        ActionCategory, ActionCenterSnapshot, CommandStatus, canonical_category_for_action_key,
        parse_rating_patch_from_params,
    },
    inspector::{InspectorPhase, InspectorSnapshot},
    view_session::{FieldDisplayValue, SearchReadinessPhase, ViewPhase, ViewSnapshot},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{catalog::projection::RatingPatch, views::ViewSourceKind};

const TITLES: [&str; 3] = ["Sunset 01", "Sunset 02", "Sunset 03"];
const CONTROL: &str = "Forest 01";

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Open,
    Search,
    Select,
    Rate,
    Quit,
    Reopen,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    step: u8,
    launch: u8,
    action: Action,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    scenario: String,
    run_id: String,
    platform: String,
    workspace_id: String,
    query: String,
    titles: [String; 3],
    target: String,
    neighbor: String,
    stars: u8,
    steps: [Step; 7],
}

impl Plan {
    fn new(run_id: &str, platform: &str, workspace_id: &str) -> Result<Self, String> {
        use Action::*;
        if run_id.trim().is_empty()
            || !matches!(platform, "web" | "electron" | "mac")
            || !workspace_id
                .strip_prefix("ui-smoke-")
                .is_some_and(|id| !id.trim().is_empty())
        {
            return Err("invalid smoke run identity".into());
        }
        let actions = [Open, Search, Select, Rate, Quit, Reopen, Quit];
        Ok(Self {
            scenario: "search_and_rate".into(),
            run_id: run_id.into(),
            platform: platform.into(),
            workspace_id: workspace_id.into(),
            query: "sunset".into(),
            titles: TITLES.map(String::from),
            target: TITLES[0].into(),
            neighbor: TITLES[1].into(),
            stars: 4,
            steps: std::array::from_fn(|i| Step {
                step: i as u8 + 1,
                launch: if i < 5 { 1 } else { 2 },
                action: actions[i],
            }),
        })
    }
}

// Never return serde diagnostics containing data from a host snapshot.
fn decode<T: DeserializeOwned>(json: &str, name: &str) -> Result<T, String> {
    serde_json::from_str(json).map_err(|_| format!("invalid smoke {name}"))
}

fn encode(value: &impl Serialize) -> Result<String, String> {
    serde_json::to_string(value).map_err(|_| "smoke serialization failed".into())
}

/// Generate the sole supported scenario for one isolated platform run.
pub fn plan(run_id: &str, platform: &str, workspace_id: &str) -> Result<String, String> {
    encode(&Plan::new(run_id, platform, workspace_id)?)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    title: String,
    work_id: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    rating100: Option<i64>,
}

#[derive(PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    id: String,
    work_id: String,
    status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    rating100: Option<i64>,
    confirmed: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Facts {
    ready: bool,
    query: String,
    rows: Vec<Row>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    selected: Option<String>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    inspected: Option<String>,
    commands: Vec<Command>,
}

fn commands(actions: ActionCenterSnapshot) -> Result<Vec<Command>, String> {
    let mut result = Vec::new();
    for (id, record) in actions.commands {
        if record.category == ActionCategory::ReadNav
            && canonical_category_for_action_key(&record.action_key)
                == Some(ActionCategory::ReadNav)
        {
            continue;
        }
        if record.category != ActionCategory::WorkWrite
            || record.action_key != "work.rate"
            || record.is_undo()
            || record.command_id != id
            || id.trim().is_empty()
            || record.target_entity_id != record.frozen.target_entity_id
        {
            return Err("unexpected smoke mutation".into());
        }
        let (status, rating100, confirmed, reason) = match record.status {
            CommandStatus::Queued => ("queued", None, false, None),
            CommandStatus::Pending => ("pending", None, false, None),
            CommandStatus::UnknownAwaitingReconcile { reason } => {
                ("unknown_awaiting_reconcile", None, false, Some(reason))
            }
            CommandStatus::Failed { error } => ("failed", None, false, Some(error.to_string())),
            CommandStatus::Succeeded { receipt } => {
                let confirmed = receipt.command_id == id
                    && receipt
                        .confirmed_version
                        .as_ref()
                        .is_some_and(|v| !v.is_empty())
                    && !receipt.rating_cleared
                    && receipt.skipped_locked_fields.is_empty()
                    && record.frozen.previous_rating100.is_none()
                    && matches!(parse_rating_patch_from_params(&record.frozen.params),
                        Ok(RatingPatch::Set { value }) if Some(value) == receipt.new_rating100);
                ("succeeded", receipt.new_rating100, confirmed, None)
            }
        };
        result.push(Command {
            id,
            work_id: record.target_entity_id,
            status: status.into(),
            reason,
            rating100,
            confirmed,
        });
    }
    Ok(result)
}

fn view_ready(view: &ViewSnapshot) -> bool {
    if !view.search.is_active {
        return matches!(view.phase, ViewPhase::Ready | ViewPhase::Empty)
            && view.search.query_text.is_empty();
    }
    view.phase == ViewPhase::Ready
        && view.source_kind == ViewSourceKind::Search
        && view.capabilities.can_rate
        && view.search.readiness == SearchReadinessPhase::Ready
        && !view.has_next
        && !view.has_previous
        && view.total_rows == view.rows.len() as u64
        && view.rows.iter().all(|row| {
            // A failed Work hydration also leaves current_rating100 absent.
            let rating = row
                .current_rating100
                .map_or(FieldDisplayValue::Empty, |value| {
                    FieldDisplayValue::Rating100 { value }
                });
            row.work_id.is_some()
                && row
                    .fields
                    .iter()
                    .any(|field| field.key == "search.rating100" && field.value == rating)
        })
}

/// Project the active pane and its real action center without dispatching any intents.
pub fn observe(
    view_json: &str,
    inspector_json: &str,
    actions_json: &str,
) -> Result<String, String> {
    let view: ViewSnapshot = decode(view_json, "view")?;
    let inspector: Option<InspectorSnapshot> = decode(inspector_json, "inspector")?;
    let actions: ActionCenterSnapshot = decode(actions_json, "actions")?;
    let ready = !view.read_only_ceiling
        && !actions.read_only_ceiling
        && !actions.closed
        && actions.last_persist_error.is_none()
        && view.last_refresh_error.is_none()
        && view.capabilities.can_search
        && view_ready(&view);
    let selection = view
        .rows
        .iter()
        .find(|row| Some(&row.row_id) == view.selection.as_ref());
    let selected = selection.and_then(|row| row.work_id.clone());
    let inspected = inspector.and_then(|snapshot| {
        let target = snapshot.target?;
        let detail = snapshot.detail?;
        let id = snapshot.resolved_work_id?;
        (snapshot.phase == InspectorPhase::Ready
            && snapshot.can_rate
            && detail.disambiguation.resolved_work_id() == Some(id.as_str())
            && target.work_id.as_ref().is_none_or(|work| work == &id)
            && selection.is_some_and(|row| target.row_id == row.row_id))
        .then_some(id)
    });
    let rows = view
        .rows
        .into_iter()
        .map(|row| Row {
            title: row.title,
            work_id: row.work_id.unwrap_or_default(),
            rating100: row.current_rating100,
        })
        .collect();
    encode(&Facts {
        ready,
        query: view.search.query_text,
        rows,
        selected,
        inspected,
        commands: commands(actions)?,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    works: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {
    scenario: String,
    run_id: String,
    platform: String,
    workspace_id: String,
    steps: [Observation; 7],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    step: u8,
    launch: u8,
    action: Action,
    pid: u32,
    rust: Option<Facts>,
    ui: Option<Ui>,
    close: Option<Close>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Ui {
    Open {
        opened: bool,
    },
    Search {
        titles: Vec<String>,
    },
    Select {
        title: String,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        stars: Option<u8>,
        enabled: bool,
    },
    Rate {
        title: String,
        stars: u8,
    },
    Reopen {
        titles: Vec<String>,
        title: String,
        stars: u8,
        neighbor_title: String,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        neighbor_stars: Option<u8>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Close {
    ui_clean: bool,
    library_clean: bool,
    ack: bool,
    exited: bool,
}

fn check_ui(plan: &Plan, action: Action, ui: &Ui) -> bool {
    let exact_titles = |titles: &[String]| {
        titles.len() == plan.titles.len() && plan.titles.iter().all(|t| titles.contains(t))
    };
    match (action, ui) {
        (Action::Open, Ui::Open { opened: true }) => true,
        (Action::Search, Ui::Search { titles }) => exact_titles(titles),
        (
            Action::Select,
            Ui::Select {
                title,
                stars: None,
                enabled: true,
            },
        ) => title == &plan.target,
        (Action::Rate, Ui::Rate { title, stars }) => title == &plan.target && *stars == plan.stars,
        (
            Action::Reopen,
            Ui::Reopen {
                titles,
                title,
                stars,
                neighbor_title,
                neighbor_stars: None,
            },
        ) => {
            exact_titles(titles)
                && title == &plan.target
                && *stars == plan.stars
                && neighbor_title == &plan.neighbor
        }
        _ => false,
    }
}

fn check_facts(
    plan: &Plan,
    fixture: &Fixture,
    action: Action,
    facts: &Facts,
) -> Result<(), &'static str> {
    if !facts.ready {
        return Err("view not ready");
    }
    let target = &fixture.works[&plan.target];
    let rating = i64::from(plan.stars) * 20;
    if action == Action::Rate {
        let [command] = facts.commands.as_slice() else {
            return Err("expected exactly one rating command");
        };
        if command.id.trim().is_empty()
            || &command.work_id != target
            || command.status != "succeeded"
            || command.reason.is_some()
            || command.rating100 != Some(rating)
            || !command.confirmed
        {
            return Err("unconfirmed or mismatched rating");
        }
    } else if !facts.commands.is_empty() {
        return Err("unexpected rating command");
    }
    if action == Action::Open {
        let mut seen = BTreeSet::new();
        if !facts.query.is_empty()
            || facts.rows.iter().any(|row| {
                !seen.insert(&row.work_id)
                    || row.rating100.is_some()
                    || fixture.works.get(&row.title) != Some(&row.work_id)
            })
        {
            return Err("unexpected initial library");
        }
        return Ok(());
    }
    if facts.query != plan.query || facts.rows.len() != plan.titles.len() {
        return Err("unexpected search results");
    }
    for title in &plan.titles {
        let expected = (matches!(action, Action::Rate | Action::Reopen) && title == &plan.target)
            .then_some(rating);
        if !facts.rows.iter().any(|row| {
            &row.title == title && row.work_id == fixture.works[title] && row.rating100 == expected
        }) {
            return Err("work identity or rating mismatch");
        }
    }
    if action != Action::Search
        && (facts.selected.as_ref() != Some(target) || facts.inspected.as_ref() != Some(target))
    {
        return Err("selection or inspector mismatch");
    }
    Ok(())
}

fn check_step(
    plan: &Plan,
    fixture: &Fixture,
    step: &Step,
    actual: &Observation,
    pid: u32,
) -> Result<(), &'static str> {
    if actual.step != step.step
        || actual.launch != step.launch
        || actual.action != step.action
        || actual.pid != pid
        || pid == 0
    {
        return Err("step or process mismatch");
    }
    match (&actual.rust, &actual.ui, &actual.close) {
        (None, None, Some(close)) if step.action == Action::Quit => {
            if !(close.ui_clean && close.library_clean && close.ack && close.exited) {
                return Err("incomplete shutdown");
            }
        }
        (Some(facts), Some(ui), None) if step.action != Action::Quit => {
            check_facts(plan, fixture, step.action, facts)?;
            if !check_ui(plan, step.action, ui) {
                return Err("UI mismatch");
            }
        }
        _ => return Err("missing or unexpected evidence"),
    }
    Ok(())
}

/// Reject altered plans, mixed runs, incomplete evidence and unexpected writes.
pub fn validate(plan_json: &str, fixture_json: &str, report_json: &str) -> Result<(), String> {
    let plan: Plan = decode(plan_json, "plan")?;
    if plan != Plan::new(&plan.run_id, &plan.platform, &plan.workspace_id)? {
        return Err("unexpected smoke plan".into());
    }
    let fixture: Fixture = decode(fixture_json, "fixture")?;
    let ids: BTreeSet<_> = fixture.works.values().collect();
    if fixture.works.len() != 4
        || ids.len() != 4
        || ids.iter().any(|id| id.trim().is_empty())
        || !fixture.works.contains_key(CONTROL)
        || !plan
            .titles
            .iter()
            .all(|title| fixture.works.contains_key(title))
    {
        return Err("invalid smoke works".into());
    }
    let report: Report = decode(report_json, "report")?;
    if report.scenario != plan.scenario
        || report.run_id != plan.run_id
        || report.platform != plan.platform
        || report.workspace_id != plan.workspace_id
    {
        return Err("smoke report identity mismatch".into());
    }
    let first = report.steps[0].pid;
    let second = report.steps[5].pid;
    for (step, actual) in plan.steps.iter().zip(&report.steps) {
        if step.action == Action::Reopen && first == second {
            return Err("step 6: reused process".into());
        }
        let pid = if step.launch == 1 { first } else { second };
        check_step(&plan, &fixture, step, actual, pid)
            .map_err(|reason| format!("step {}: {reason}", step.step))?;
    }
    Ok(())
}

/// Compare the recorded terminal action state with the separately captured live command.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn match_recording(
    report: &str,
    launch: u8,
    workspace: &str,
    standalone: bool,
    actions: ActionCenterSnapshot,
) -> Result<(), String> {
    let report: Report = decode(report, "report")?;
    // A clean second launch has no rating command to distinguish unrelated reports.
    if report.workspace_id != workspace {
        return Err("recording belongs to a different workspace".into());
    }
    if !matches!(
        (report.platform.as_str(), standalone),
        ("mac", true) | ("web" | "electron", false)
    ) {
        return Err("recording format does not match the host".into());
    }
    let step = match launch {
        1 => &report.steps[3],
        2 => &report.steps[5],
        _ => return Err("unknown recording launch".into()),
    };
    let facts = step.rust.as_ref().ok_or("no live command evidence")?;
    if commands(actions)? != facts.commands {
        return Err("recorded commands differ from the live receipt".into());
    }
    Ok(())
}

/// Compare recorded terminal action state for an `RSB1` coordinator bundle on any platform
/// (including Mac Catalyst after migration off standalone `RST4`).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn match_bundle_recording(
    report: &str,
    launch: u8,
    workspace: &str,
    actions: ActionCenterSnapshot,
) -> Result<(), String> {
    let report: Report = decode(report, "report")?;
    if report.workspace_id != workspace {
        return Err("recording belongs to a different workspace".into());
    }
    if !matches!(report.platform.as_str(), "web" | "electron" | "mac") {
        return Err("unknown smoke platform".into());
    }
    let step = match launch {
        1 => &report.steps[3],
        2 => &report.steps[5],
        _ => return Err("unknown recording launch".into()),
    };
    let facts = step.rust.as_ref().ok_or("no live command evidence")?;
    if commands(actions)? != facts.commands {
        return Err("recorded commands differ from the live receipt".into());
    }
    Ok(())
}

/// All 6 cross-platform executable UI smoke scenarios defined in the acceptance contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SmokeScenario {
    /// Scenario 1: 4 synthetic works (`Sunset 01..03`, `Forest 01`), search, single rating, reopen.
    SearchAndRate,
    /// Scenario 2: real PNG + H.264/AAC MP4 media, out-of-order rejection, seek, adjacent images, dual-pane audio.
    PublishAndMedia,
    /// Scenario 3: split panes with shared thumbnails, delayed release, stale-instance rejection, close drain.
    SplitAndClose,
    /// Scenario 4: rating/clear/undo, Save-As conflict, and structured 3-point SQLite crash-injection recovery.
    RateUndoSaveAs,
    /// Scenario 5: isolated authorized loopback management observation, pagination, retry, cancel & live revocation.
    ManagementObserveCancel,
    /// Scenario 6: multi-page grouped works, deep nested directory restore, quick filters, keyboard & screenshots.
    ListAndInteractions,
}

impl SmokeScenario {
    pub const ALL: [Self; 6] = [
        Self::SearchAndRate,
        Self::PublishAndMedia,
        Self::SplitAndClose,
        Self::RateUndoSaveAs,
        Self::ManagementObserveCancel,
        Self::ListAndInteractions,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SearchAndRate => "search_and_rate",
            Self::PublishAndMedia => "publish_and_media",
            Self::SplitAndClose => "split_and_close",
            Self::RateUndoSaveAs => "rate_undo_save_as",
            Self::ManagementObserveCancel => "management_observe_cancel",
            Self::ListAndInteractions => "list_and_interactions",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "search_and_rate" => Ok(Self::SearchAndRate),
            "publish_and_media" => Ok(Self::PublishAndMedia),
            "split_and_close" => Ok(Self::SplitAndClose),
            "rate_undo_save_as" => Ok(Self::RateUndoSaveAs),
            "management_observe_cancel" => Ok(Self::ManagementObserveCancel),
            "list_and_interactions" => Ok(Self::ListAndInteractions),
            other => Err(format!("unknown smoke scenario `{other}`")),
        }
    }

    /// Required session roles that MUST be present and `integrity_verified == true` in `RSB1`.
    pub const fn required_roles(self, launch: u8) -> &'static [&'static str] {
        match (self, launch) {
            (Self::SearchAndRate, 1) => &[
                "connection",
                "workspace",
                "action_center",
                "thumbnails",
                "view",
                "inspector",
            ],
            (Self::SearchAndRate, _) => &[
                "connection",
                "workspace",
                "action_center",
                "thumbnails",
                "view",
            ],
            (Self::PublishAndMedia, _) | (Self::SplitAndClose, _) => &[
                "connection",
                "workspace",
                "action_center",
                "thumbnails",
                "view",
                "media_stage",
            ],
            (Self::RateUndoSaveAs, 1) => &[
                "connection",
                "workspace",
                "action_center",
                "thumbnails",
                "view",
                "inspector",
            ],
            (Self::RateUndoSaveAs, _) => &[
                "connection",
                "workspace",
                "action_center",
                "thumbnails",
                "view",
            ],
            (Self::ManagementObserveCancel, _) | (Self::ListAndInteractions, _) => &[
                "connection",
                "workspace",
                "action_center",
                "thumbnails",
                "view",
            ],
        }
    }

    /// Required A1 user-action groups; at least one action from every group MUST appear in `Origin::User`.
    pub const fn required_user_action_groups(self, launch: u8) -> &'static [&'static [&'static str]] {
        match (self, launch) {
            (Self::SearchAndRate, 1) => &[
                &["search", "submit_search"],
                &["select", "select_row"],
                &["work.rate"],
            ],
            (Self::SearchAndRate, 2) => &[&["search", "submit_search"]],
            (Self::SearchAndRate, _) => &[],
            (Self::PublishAndMedia, 1) => &[&["open_media"]],
            (Self::PublishAndMedia, _) => &[],
            (Self::SplitAndClose, 1) => &[&["open_media", "split_pane", "close_tab"]],
            (Self::SplitAndClose, _) => &[],
            (Self::RateUndoSaveAs, 1) => &[&["work.rate"], &["work.undo_rating"]],
            (Self::RateUndoSaveAs, _) => &[],
            (Self::ManagementObserveCancel, _) => &[],
            (Self::ListAndInteractions, 1) => &[&[
                "search",
                "submit_search",
                "select",
                "select_row",
                "sort",
                "request_page",
                "work.rate",
            ]],
            (Self::ListAndInteractions, _) => &[],
        }
    }

    /// User actions that MUST NOT appear on the given launch (e.g., no duplicate write on reopen).
    pub const fn forbidden_user_actions(self, launch: u8) -> &'static [&'static str] {
        match (self, launch) {
            (Self::SearchAndRate, 2) => &["work.rate", "work.clearRating"],
            _ => &[],
        }
    }

    /// Required `CausalLink::BridgeEdge` rules that MUST be applied inside the cut.
    pub const fn required_causal_edges(self, launch: u8) -> &'static [&'static str] {
        match (self, launch) {
            (Self::SearchAndRate, 1) => &["action_center->views"],
            (Self::PublishAndMedia, 1) | (Self::SplitAndClose, 1) => &["workspace->media_panes"],
            (Self::RateUndoSaveAs, 1) => &["action_center->views", "action_center->inspectors"],
            _ => &[],
        }
    }

    pub const fn supports_crash_injection(self) -> bool {
        matches!(self, Self::RateUndoSaveAs)
    }

    pub const fn requires_management_proof(self) -> bool {
        matches!(self, Self::ManagementObserveCancel)
    }
}

/// Structured crash-injection points for Scenario 4 (`rate_undo_save_as`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrashInjectionPoint {
    /// Process interrupted before SQLite command journal commit completes.
    PrePersist,
    /// Process interrupted after SQLite journal commits `pending` but before service write executes.
    PostPersist,
    /// Process interrupted after service write succeeded durably but before receipt persisted to journal.
    ServiceSucceededWithoutReceipt,
}

impl CrashInjectionPoint {
    pub const ALL: [Self; 3] = [
        Self::PrePersist,
        Self::PostPersist,
        Self::ServiceSucceededWithoutReceipt,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrePersist => "pre_persist",
            Self::PostPersist => "post_persist",
            Self::ServiceSucceededWithoutReceipt => "service_succeeded_without_receipt",
        }
    }
}

/// Explicit exit mode distinguishing normal-exit runs from crash-injection runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunExitMode {
    NormalExit,
    CrashInjection { point: CrashInjectionPoint },
}

/// Normal-exit close report evidence required for every non-crash run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloseReportEvidence {
    pub ui_clean: bool,
    pub library_clean: bool,
    pub ack: bool,
    pub exited: bool,
}

impl CloseReportEvidence {
    pub const fn is_clean(&self) -> bool {
        self.ui_clean && self.library_clean && self.ack && self.exited
    }
}

/// Durable pre-crash + post-reopen reconciliation proof for crash-injection runs.
/// Never fabricates a normal-exit close report or normal-exit `RSB1` tape for the crashed process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CrashInjectionEvidence {
    pub point: CrashInjectionPoint,
    pub command_id: String,
    pub work_id: String,
    pub pre_crash_journal_status: String,
    pub post_reopen_reconciled_status: String,
    #[serde(default)]
    pub reconciled_command_id: Option<String>,
    pub duplicate_writes_detected: u32,
    pub post_reopen_close: CloseReportEvidence,
    pub fabricated_normal_exit_tape_present: bool,
}

impl CrashInjectionEvidence {
    pub fn validate(&self) -> Result<(), String> {
        if self.command_id.trim().is_empty() || self.work_id.trim().is_empty() {
            return Err("crash injection evidence missing command_id or work_id".into());
        }
        if self.fabricated_normal_exit_tape_present {
            return Err(
                "crash-injection run MUST NOT fabricate a normal-exit tape for a crashed process"
                    .into(),
            );
        }
        if self.duplicate_writes_detected != 0 {
            return Err("crash-injection reopen triggered duplicate writes".into());
        }
        if !self.post_reopen_close.is_clean() {
            return Err("crash-injection post-reopen process did not close cleanly".into());
        }
        match self.point {
            CrashInjectionPoint::PrePersist => {
                if self.pre_crash_journal_status != "absent"
                    || self.post_reopen_reconciled_status != "absent"
                    || self.reconciled_command_id.is_some()
                {
                    return Err(
                        "pre_persist crash must have absent pre-crash journal and no reconciled write"
                            .into(),
                    );
                }
            }
            CrashInjectionPoint::PostPersist => {
                if self.pre_crash_journal_status != "pending"
                    || !matches!(
                        self.post_reopen_reconciled_status.as_str(),
                        "confirmed_failed" | "unknown_awaiting_reconcile" | "not_applied"
                    )
                    || self.reconciled_command_id.as_deref() != Some(self.command_id.as_str())
                {
                    return Err(
                        "post_persist crash must reconcile strictly by original command_id without auto-resend"
                            .into(),
                    );
                }
            }
            CrashInjectionPoint::ServiceSucceededWithoutReceipt => {
                if self.pre_crash_journal_status != "pending"
                    || self.post_reopen_reconciled_status != "confirmed_succeeded"
                    || self.reconciled_command_id.as_deref() != Some(self.command_id.as_str())
                {
                    return Err(
                        "service_succeeded_without_receipt crash must reconcile original command_id to confirmed_succeeded"
                            .into(),
                    );
                }
            }
        }
        Ok(())
    }
}

/// Strict bidirectional correlation envelope binding run, round, platform, launch,
/// workspace, library, exit mode, canonical `U64String` versions, and close report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorrelationEnvelope {
    pub scenario: SmokeScenario,
    pub run_id: String,
    pub round: u32,
    pub platform: String,
    pub launch: u8,
    pub workspace_id: String,
    pub library_id: String,
    pub exit_mode: RunExitMode,
    #[serde(with = "crate::u64_decimal_serde")]
    pub change_head: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub revision: u64,
    #[serde(
        default,
        with = "crate::u64_decimal_serde::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub media_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_report: Option<CloseReportEvidence>,
}

pub fn validate_smoke_workspace_id(workspace_id: &str) -> Result<(), String> {
    let valid_chars = workspace_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if !valid_chars
        || workspace_id.len() > 128
        || !workspace_id
            .strip_prefix("ui-smoke-")
            .is_some_and(|suffix| !suffix.trim().is_empty())
    {
        return Err(
            "smoke workspace_id must be a valid isolated `ui-smoke-<id>` scope (production workspaces rejected)"
                .into(),
        );
    }
    Ok(())
}

impl CorrelationEnvelope {
    pub fn validate_identity(&self) -> Result<(), String> {
        if self.run_id.trim().is_empty() {
            return Err("missing smoke run_id".into());
        }
        if self.round == 0 {
            return Err("smoke round must be >= 1".into());
        }
        if !matches!(self.platform.as_str(), "web" | "electron" | "mac") {
            return Err("invalid smoke platform".into());
        }
        if self.launch == 0 {
            return Err("smoke launch must be >= 1".into());
        }
        validate_smoke_workspace_id(&self.workspace_id)?;
        if self.library_id.trim().is_empty() {
            return Err("missing smoke library_id".into());
        }
        match self.exit_mode {
            RunExitMode::NormalExit => {
                let close = self
                    .close_report
                    .as_ref()
                    .ok_or("normal-exit smoke run missing required close_report")?;
                if !close.is_clean() {
                    return Err("normal-exit smoke run has incomplete close_report".into());
                }
            }
            RunExitMode::CrashInjection { .. } => {
                if !self.scenario.supports_crash_injection() {
                    return Err(format!(
                        "scenario `{}` does not permit crash-injection exit mode",
                        self.scenario.as_str()
                    ));
                }
                if self.close_report.is_some() {
                    return Err(
                        "crash-injection run MUST NOT report a fabricated normal-exit close_report"
                            .into(),
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScenarioStep {
    step: u8,
    launch: u8,
    action: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MultiScenarioPlan {
    scenario: SmokeScenario,
    run_id: String,
    round: u32,
    platform: String,
    workspace_id: String,
    required_roles: Vec<String>,
    required_causal_edges: Vec<String>,
    supports_crash_injection: bool,
    requires_management_proof: bool,
    steps: Vec<ScenarioStep>,
    expected: serde_json::Value,
}

fn validate_plan_identity(
    run_id: &str,
    platform: &str,
    workspace_id: &str,
) -> Result<(), String> {
    if run_id.trim().is_empty() || !matches!(platform, "web" | "electron" | "mac") {
        return Err("invalid smoke run identity".into());
    }
    validate_smoke_workspace_id(workspace_id)
}

fn build_multi_scenario_plan(
    scenario: SmokeScenario,
    run_id: &str,
    platform: &str,
    workspace_id: &str,
) -> Result<MultiScenarioPlan, String> {
    validate_plan_identity(run_id, platform, workspace_id)?;
    let (steps, expected) = match scenario {
        SmokeScenario::SearchAndRate => {
            unreachable!("search_and_rate delegates directly to Plan::new")
        }
        SmokeScenario::PublishAndMedia => (
            vec![
                ScenarioStep {
                    step: 1,
                    launch: 1,
                    action: "open_workspace".into(),
                },
                ScenarioStep {
                    step: 2,
                    launch: 1,
                    action: "open_playable_clip_a".into(),
                },
                ScenarioStep {
                    step: 3,
                    launch: 1,
                    action: "verify_out_of_order_seek_and_restore".into(),
                },
                ScenarioStep {
                    step: 4,
                    launch: 1,
                    action: "open_dual_pane_exclusive_audio".into(),
                },
                ScenarioStep {
                    step: 5,
                    launch: 1,
                    action: "open_multi_member_still_adjacent_images".into(),
                },
                ScenarioStep {
                    step: 6,
                    launch: 1,
                    action: "quit_clean".into(),
                },
            ],
            serde_json::json!({
                "playable_clips": ["Playable Clip A", "Playable Clip B"],
                "multi_member_album": "Gallery Album 01",
                "still_reference": "Still Reference 01",
                "seek_sequence_ms": [0, 300, 100],
                "exclusive_audio": true,
                "still_hides_playback_controls": true
            }),
        ),
        SmokeScenario::SplitAndClose => (
            vec![
                ScenarioStep {
                    step: 1,
                    launch: 1,
                    action: "open_workspace".into(),
                },
                ScenarioStep {
                    step: 2,
                    launch: 1,
                    action: "split_two_panes_shared_thumbnails".into(),
                },
                ScenarioStep {
                    step: 3,
                    launch: 1,
                    action: "close_first_pane_keep_sibling_lease".into(),
                },
                ScenarioStep {
                    step: 4,
                    launch: 1,
                    action: "reject_stale_instance_late_ack".into(),
                },
                ScenarioStep {
                    step: 5,
                    launch: 1,
                    action: "delay_final_release_until_settled".into(),
                },
                ScenarioStep {
                    step: 6,
                    launch: 1,
                    action: "quit_clean".into(),
                },
            ],
            serde_json::json!({
                "shared_posters": ["Split Poster 01", "Split Poster 02", "Split Poster 03", "Split Poster 04"],
                "split_clips": ["Split Clip 01", "Split Clip 02"],
                "rejects_stale_ack": true,
                "delayed_release_blocks_close": true
            }),
        ),
        SmokeScenario::RateUndoSaveAs => (
            vec![
                ScenarioStep {
                    step: 1,
                    launch: 1,
                    action: "open_workspace".into(),
                },
                ScenarioStep {
                    step: 2,
                    launch: 1,
                    action: "rate_and_clear_across_surfaces".into(),
                },
                ScenarioStep {
                    step: 3,
                    launch: 1,
                    action: "consume_undo_once".into(),
                },
                ScenarioStep {
                    step: 4,
                    launch: 1,
                    action: "save_as_conflict_resolution".into(),
                },
                ScenarioStep {
                    step: 5,
                    launch: 1,
                    action: "quit_clean".into(),
                },
                ScenarioStep {
                    step: 6,
                    launch: 2,
                    action: "reopen_reconcile_original_command_id".into(),
                },
            ],
            serde_json::json!({
                "rate_targets": ["Rate Target 01", "Rate Target 02", "Rate Target 03"],
                "control_work": "Rate Control 01",
                "conflicting_view_name": "Existing Saved View",
                "crash_injection_points": ["pre_persist", "post_persist", "service_succeeded_without_receipt"]
            }),
        ),
        SmokeScenario::ManagementObserveCancel => (
            vec![
                ScenarioStep {
                    step: 1,
                    launch: 1,
                    action: "connect_isolated_loopback_management".into(),
                },
                ScenarioStep {
                    step: 2,
                    launch: 1,
                    action: "verify_redirect_and_no_ambient_credentials".into(),
                },
                ScenarioStep {
                    step: 3,
                    launch: 1,
                    action: "observe_pending_zero_targets_and_pagination".into(),
                },
                ScenarioStep {
                    step: 4,
                    launch: 1,
                    action: "verify_unknown_enum_replacement_and_late_progress".into(),
                },
                ScenarioStep {
                    step: 5,
                    launch: 1,
                    action: "cancel_and_live_revoke".into(),
                },
                ScenarioStep {
                    step: 6,
                    launch: 1,
                    action: "quit_clean".into(),
                },
            ],
            serde_json::json!({
                "fixture_works": ["Mgmt Fixture 01", "Mgmt Fixture 02"],
                "jobs": [
                    "job-pending-zero",
                    "job-paged",
                    "job-unknown-enum",
                    "job-replaced",
                    "job-replacement",
                    "job-live-stream"
                ],
                "requires_r3_sanitized_proof": true
            }),
        ),
        SmokeScenario::ListAndInteractions => (
            vec![
                ScenarioStep {
                    step: 1,
                    launch: 1,
                    action: "open_multi_page_grouped_list".into(),
                },
                ScenarioStep {
                    step: 2,
                    launch: 1,
                    action: "toggle_wide_compact_and_quick_filters".into(),
                },
                ScenarioStep {
                    step: 3,
                    launch: 1,
                    action: "navigate_and_restore_deep_directory".into(),
                },
                ScenarioStep {
                    step: 4,
                    launch: 1,
                    action: "verify_keyboard_contract_and_focus_suppression".into(),
                },
                ScenarioStep {
                    step: 5,
                    launch: 1,
                    action: "capture_visible_window_screenshots".into(),
                },
                ScenarioStep {
                    step: 6,
                    launch: 1,
                    action: "quit_clean".into(),
                },
            ],
            serde_json::json!({
                "total_works": 36,
                "date_groups": 3,
                "deep_directory_path": ["Archive Root", "2025 Trips", "Coastal", "Dusk Frames"],
                "screenshot_matrix": [
                    "wide-light-list",
                    "compact-light-gallery",
                    "wide-dark-inspector-undo",
                    "stage-still-hud-visible",
                    "stage-video-hud-hidden"
                ]
            }),
        ),
    };
    Ok(MultiScenarioPlan {
        scenario,
        run_id: run_id.into(),
        round: 1,
        platform: platform.into(),
        workspace_id: workspace_id.into(),
        required_roles: scenario
            .required_roles(1)
            .iter()
            .map(|r| (*r).to_owned())
            .collect(),
        required_causal_edges: scenario
            .required_causal_edges(1)
            .iter()
            .map(|r| (*r).to_owned())
            .collect(),
        supports_crash_injection: scenario.supports_crash_injection(),
        requires_management_proof: scenario.requires_management_proof(),
        steps,
        expected,
    })
}

/// Generate the deterministic plan JSON for any of the 6 supported UI smoke scenarios.
/// For `"search_and_rate"`, output is 100% identical to [`plan`].
pub fn plan_for_scenario(
    scenario: &str,
    run_id: &str,
    platform: &str,
    workspace_id: &str,
) -> Result<String, String> {
    match SmokeScenario::parse(scenario)? {
        SmokeScenario::SearchAndRate => plan(run_id, platform, workspace_id),
        other => encode(&build_multi_scenario_plan(
            other,
            run_id,
            platform,
            workspace_id,
        )?),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MultiScenarioReport {
    correlation: CorrelationEnvelope,
    #[serde(default)]
    crash_injection: Option<CrashInjectionEvidence>,
    #[serde(default)]
    steps_completed: Vec<String>,
    #[serde(default)]
    assertions_passed: bool,
}

/// Validate a report JSON for ANY of the 6 scenarios.
/// For `search_and_rate`, delegates to [`validate`] with zero format change.
pub fn validate_scenario_report(
    plan_json: &str,
    fixture_json: &str,
    report_json: &str,
) -> Result<(), String> {
    let probe: serde_json::Value = decode(plan_json, "plan")?;
    let scenario_str = probe
        .get("scenario")
        .and_then(serde_json::Value::as_str)
        .ok_or("plan missing scenario")?;
    let scenario = SmokeScenario::parse(scenario_str)?;
    if scenario == SmokeScenario::SearchAndRate {
        return validate(plan_json, fixture_json, report_json);
    }

    let expected_plan: MultiScenarioPlan = decode(plan_json, "plan")?;
    let canonical = build_multi_scenario_plan(
        expected_plan.scenario,
        &expected_plan.run_id,
        &expected_plan.platform,
        &expected_plan.workspace_id,
    )?;
    if expected_plan != canonical {
        return Err("unexpected multi-scenario smoke plan".into());
    }

    let fixture: serde_json::Value = decode(fixture_json, "fixture")?;
    if fixture.get("scenario").and_then(serde_json::Value::as_str) != Some(scenario.as_str()) {
        return Err("fixture scenario mismatch".into());
    }
    let works = fixture
        .get("works")
        .and_then(serde_json::Value::as_object)
        .ok_or("fixture missing works map")?;
    if works.is_empty() {
        return Err("fixture works map cannot be empty".into());
    }

    let report: MultiScenarioReport = decode(report_json, "report")?;
    report.correlation.validate_identity()?;
    if report.correlation.scenario != expected_plan.scenario
        || report.correlation.run_id != expected_plan.run_id
        || report.correlation.platform != expected_plan.platform
        || report.correlation.workspace_id != expected_plan.workspace_id
    {
        return Err("scenario report correlation mismatch".into());
    }
    match report.correlation.exit_mode {
        RunExitMode::NormalExit => {
            if report.crash_injection.is_some() {
                return Err("normal-exit report must not carry crash_injection evidence".into());
            }
            if !report.assertions_passed || report.steps_completed.is_empty() {
                return Err("normal-exit scenario report incomplete".into());
            }
        }
        RunExitMode::CrashInjection { point } => {
            let crash = report
                .crash_injection
                .as_ref()
                .ok_or("crash-injection report missing crash_injection evidence")?;
            if crash.point != point {
                return Err("crash-injection point mismatch".into());
            }
            crash.validate()?;
        }
    }
    Ok(())
}

// Note: inline unit tests replace external `smoke/tests.rs` (which still carries a pre-CCB
// numeric `"generation": 1` literal outside this track's exclusive write domain) while keeping
// strict canonical `U64String` enforcement on `InspectorSnapshot::generation`.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        action_center::ActionCenter,
        view_session::{ViewSession, build_batch_works_view_spec},
    };
    use rust_state::Feature;
    use serde_json::{Value, json};

    fn sample() -> (String, Value, Value) {
        let plan = plan("trial", "web", "ui-smoke-test").unwrap();
        let spec: Value = serde_json::from_str(&plan).unwrap();
        let fixture = json!({"works": {
            "Sunset 01": "a", "Sunset 02": "b", "Sunset 03": "c", "Forest 01": "d"
        }});
        let mut report = json!({
            "scenario": "search_and_rate", "run_id": "trial", "workspace_id": "ui-smoke-test",
            "platform": "web", "steps": spec["steps"]
        });
        for (i, step) in report["steps"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            step["pid"] = json!(if i < 5 { 77 } else { 88 });
            if i == 4 || i == 6 {
                step["close"] =
                    json!({"ui_clean": true, "library_clean": true, "ack": true, "exited": true});
                continue;
            }
            let mut rows = vec![];
            for title in TITLES
                .into_iter()
                .rev()
                .chain([CONTROL])
                .take(if i == 0 { 4 } else { 3 })
            {
                rows.push(json!({"title": title, "work_id": fixture["works"][title],
                    "rating100": (i >= 3 && title == TITLES[0]).then_some(80)}));
            }
            let selected = (i >= 2).then_some("a");
            step["rust"] = json!({
                "ready": true, "query": if i == 0 { "" } else { "sunset" },
                "selected": selected, "inspected": selected, "rows": rows, "commands": []
            });
            step["ui"] = match i {
                0 => json!({"opened": true}),
                1 => json!({"titles": ["Sunset 03", "Sunset 01", "Sunset 02"]}),
                2 => json!({"title": "Sunset 01", "stars": null, "enabled": true}),
                3 => {
                    step["rust"]["commands"] = json!([{"id": "cmd", "work_id": "a",
                        "rating100": 80, "confirmed": true, "status": "succeeded", "reason": null}]);
                    json!({"title": "Sunset 01", "stars": 4})
                }
                5 => json!({"titles": TITLES, "title": "Sunset 01", "stars": 4,
                    "neighbor_title": "Sunset 02", "neighbor_stars": null}),
                _ => unreachable!(),
            };
        }
        (plan, fixture, report)
    }

    #[test]
    fn accepts_reordered_hits_and_rejects_mixed_or_incomplete_runs() {
        let (plan, mut fixture, report) = sample();
        validate(&plan, &fixture.to_string(), &report.to_string()).unwrap();
        for (path, wrong) in [
            ("/run_id", json!("other")),
            ("/platform", json!("mac")),
            ("/workspace_id", json!("ui-smoke-other")),
            ("/steps/0/ui/opened", json!(false)),
            ("/steps/1/action", json!("select")),
            ("/steps/1/step", json!(1)),
            ("/steps/1/launch", json!(2)),
            ("/steps/3/pid", json!(99)),
            ("/steps/4/close/ack", json!(false)),
            ("/steps/6/close/ui_clean", json!(false)),
            ("/steps/6/close/library_clean", json!(false)),
            ("/steps/6/close/exited", json!(false)),
        ] {
            let mut bad = report.clone();
            *bad.pointer_mut(path).unwrap() = wrong;
            assert!(
                validate(&plan, &fixture.to_string(), &bad.to_string()).is_err(),
                "{path}"
            );
        }
        let mut bad = report.clone();
        bad["steps"][5]["pid"] = json!(77);
        bad["steps"][6]["pid"] = json!(77);
        assert!(validate(&plan, &fixture.to_string(), &bad.to_string()).is_err());
        bad["steps"].as_array_mut().unwrap().pop();
        assert!(validate(&plan, &fixture.to_string(), &bad.to_string()).is_err());
        let mut altered: Value = serde_json::from_str(&plan).unwrap();
        altered["stars"] = json!(3);
        assert!(
            validate(
                &altered.to_string(),
                &fixture.to_string(),
                &report.to_string()
            )
            .is_err()
        );
        fixture["works"]["Forest 01"] = json!("a");
        assert!(validate(&plan, &fixture.to_string(), &report.to_string()).is_err());
    }

    #[test]
    fn rejects_stale_ui_missing_nulls_wrong_targets_and_retries() {
        let (plan, fixture, report) = sample();
        let commands = &report["steps"][3]["rust"]["commands"];
        for (path, wrong) in [
            ("/1/rust/query", json!("sun")),
            ("/1/rust/ready", json!(false)),
            (
                "/1/rust/rows/0",
                report["steps"][1]["rust"]["rows"][1].clone(),
            ),
            ("/1/ui/titles/0", json!("Forest 01")),
            ("/2/rust/selected", json!("b")),
            ("/2/rust/inspected", Value::Null),
            ("/2/rust/rows/2/rating100", json!(0)),
            ("/2/rust/commands", commands.clone()),
            ("/2/ui/enabled", json!(false)),
            ("/3/rust/commands", json!([])),
            ("/3/rust/commands", json!([commands[0], commands[0]])),
            ("/3/rust/commands/0/work_id", json!("b")),
            (
                "/3/rust/commands/0/status",
                json!("unknown_awaiting_reconcile"),
            ),
            ("/3/rust/commands/0/reason", json!("rejected")),
            ("/3/rust/commands/0/confirmed", json!(false)),
            ("/3/rust/commands/0/rating100", json!(60)),
            ("/3/ui/stars", json!(3)),
            ("/5/rust/commands", commands.clone()),
            ("/5/rust/rows/2/work_id", json!("other")),
            ("/5/rust/rows/2/rating100", Value::Null),
            ("/5/rust/rows/1/rating100", json!(80)),
            ("/5/ui/neighbor_stars", json!(4)),
        ] {
            let mut bad = report.clone();
            *bad["steps"].pointer_mut(path).unwrap() = wrong;
            assert!(
                validate(&plan, &fixture.to_string(), &bad.to_string()).is_err(),
                "{path}"
            );
        }
        for (path, key) in [
            ("/2/ui", "stars"),
            ("/5/ui", "neighbor_stars"),
            ("/5/rust/rows/1", "rating100"),
        ] {
            let mut bad = report.clone();
            bad["steps"]
                .pointer_mut(path)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(key);
            assert!(
                validate(&plan, &fixture.to_string(), &bad.to_string()).is_err(),
                "{key}"
            );
        }
    }

    #[test]
    fn observes_real_snapshot_types_and_checks_receipt_identity() {
        let spec = build_batch_works_view_spec("trial", &["a".into()]).unwrap();
        let mut view = ViewSession::new("session", "view", spec).view();
        view.phase = ViewPhase::Ready;
        view.source_kind = ViewSourceKind::Search;
        view.search.is_active = true;
        view.search.query_text = "sunset".into();
        view.selection = Some("row-a".into());
        view.total_rows = 1;
        view.rows.push(serde_json::from_value(json!({
            "row_id":"row-a", "work_id":"a", "title":"Sunset 01", "current_rating100":80,
            "fields":[{"key":"search.rating100","format":"rating","value":{"kind":"rating100","value":80}}]
        })).unwrap());
        let inspector = json!({
            "generation":"1", "phase":{"phase":"ready"}, "target":{"row_id":"row-a","work_id":"a"},
            "resolved_work_id":"a","can_preview":true,"can_rate":true,
            "detail":{"title":"Sunset 01","media_count":1,"rating100":80,"locked_fields":[],
                "fields":[],"relations":[],"members":[],
                "disambiguation":{"kind":"single_work","work_id":"a","work_title":"Sunset 01","rating100":80}}
        });
        let mut actions = serde_json::to_value(ActionCenter::new().view()).unwrap();
        actions["commands"]["cmd"] = json!({
            "command_id":"cmd","category":"work_write","action_key":"work.rate","target_entity_id":"a",
            "frozen":{"target_entity_id":"a","params":{"action":"set","value":80}},
            "idempotent_reconcilable":true,"created_at_ms":1,"updated_at_ms":2,
            "status":{"status":"succeeded","receipt":{"command_id":"cmd","new_rating100":80,
                "confirmed_version":[{"peer_id":"1","counter":1}],"detail":"private"}}
        });
        let project = |view: &ViewSnapshot, inspector: &Value, actions: &Value| {
            let text = observe(
                &encode(view).unwrap(),
                &inspector.to_string(),
                &actions.to_string(),
            )
            .unwrap();
            assert!(!text.contains("private"));
            serde_json::from_str::<Value>(&text).unwrap()
        };
        let facts = project(&view, &inspector, &actions);
        assert!(facts["commands"][0].get("reason").is_none());
        assert_eq!(facts["ready"], true);
        assert_eq!(facts["selected"], "a");
        assert_eq!(facts["inspected"], "a");
        assert_eq!(facts["commands"][0]["confirmed"], true);
        // Non-canonical numeric generation MUST be rejected on the wire.
        let mut numeric_gen = inspector.clone();
        numeric_gen["generation"] = json!(1);
        assert!(
            observe(
                &encode(&view).unwrap(),
                &numeric_gen.to_string(),
                &actions.to_string()
            )
            .is_err()
        );
        actions["commands"]["cmd"]["status"]["receipt"]["command_id"] = json!("old");
        view.search.readiness = SearchReadinessPhase::CatchingUp;
        let stale = project(&view, &Value::Null, &actions);
        assert_eq!(stale["ready"], false);
        assert!(stale["inspected"].is_null());
        assert_eq!(stale["commands"][0]["confirmed"], false);
        assert!(
            !observe(r#"{"private":1}"#, "null", "{}")
                .unwrap_err()
                .contains("private")
        );
    }

    #[test]
    fn lost_rating_receipt_reconciles_original_command_without_resending() {
        use crate::action_center::{
            ActionIntent, ActionReply, ActionWork, ReconcileOutcome, WorkRatingInput,
        };
        use rust_state::{Effect, Store};

        for outcome in [
            ReconcileOutcome::ConfirmedSucceeded {
                receipt: serde_json::from_value(json!({
                    "command_id":"cmd","new_rating100":80,
                    "confirmed_version":[{"peer_id":"1","counter":1}]
                }))
                .unwrap(),
            },
            ReconcileOutcome::ConfirmedFailed {
                error: crate::error::UiError::conflict("version changed"),
            },
        ] {
            let mut store = Store::new(ActionCenter::new());
            let rate = store.send(ActionIntent::RateWork {
                command_id: "cmd".into(),
                work_id: "a".into(),
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 4 },
                active_filter_may_exclude: true,
            });
            let Effect::Run {
                id,
                work: ActionWork::ExecuteWorkRating { .. },
            } = &rate.step.effects[0]
            else {
                panic!("expected a rating write")
            };
            let lost = store.receive(
                *id,
                ActionReply::OutcomeUnknown {
                    command_id: "cmd".into(),
                    reason: "receipt lost".into(),
                },
            );
            let pending = commands(lost.view).unwrap();
            assert_eq!(pending[0].status, "unknown_awaiting_reconcile");
            assert_eq!(pending[0].reason.as_deref(), Some("receipt lost"));

            let check = store.send(ActionIntent::ReconcilePending);
            let [
                Effect::Run {
                    id,
                    work:
                        ActionWork::ReconcileCommand {
                            command_id,
                            target_entity_id,
                            ..
                        },
                },
            ] = check.step.effects.as_slice()
            else {
                panic!("expected only a receipt query")
            };
            assert_eq!(command_id, &pending[0].id);
            assert_eq!(target_entity_id, &pending[0].work_id);
            let success = matches!(&outcome, ReconcileOutcome::ConfirmedSucceeded { .. });
            let done = store.receive(
                *id,
                ActionReply::Reconciled {
                    command_id: command_id.clone(),
                    outcome,
                },
            );
            let result = commands(done.view).unwrap();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].id, pending[0].id);
            assert_eq!(result[0].confirmed, success);
            if success {
                assert_eq!(result[0].rating100, Some(80));
                assert!(result[0].reason.is_none());
            } else {
                assert_eq!(result[0].status, "failed");
                assert_eq!(
                    result[0].reason.as_deref(),
                    Some("Conflict: version changed")
                );
            }
        }
    }
}

#[cfg(test)]
mod six_scenarios_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn all_six_scenarios_generate_deterministic_plans() {
        for scenario in SmokeScenario::ALL {
            let p1 = plan_for_scenario(scenario.as_str(), "run-6", "web", "ui-smoke-s6").unwrap();
            let p2 = plan_for_scenario(scenario.as_str(), "run-6", "web", "ui-smoke-s6").unwrap();
            assert_eq!(p1, p2);
            let parsed: serde_json::Value = serde_json::from_str(&p1).unwrap();
            assert_eq!(parsed["scenario"], scenario.as_str());
            assert_eq!(parsed["run_id"], "run-6");
            assert_eq!(parsed["workspace_id"], "ui-smoke-s6");
        }
        assert!(plan_for_scenario("search_and_rate", "run-6", "web", "personal").is_err());
        assert!(plan_for_scenario("unknown_scenario", "run-6", "web", "ui-smoke-s6").is_err());
    }

    #[test]
    fn validates_crash_injection_and_rejects_fabricated_normal_exit() {
        let plan_json =
            plan_for_scenario("rate_undo_save_as", "run-c4", "electron", "ui-smoke-c4").unwrap();
        let fixture_json = json!({
            "scenario": "rate_undo_save_as",
            "works": { "Rate Target 01": "w1" }
        })
        .to_string();

        // Valid post-persist crash injection report
        let valid_crash = json!({
            "correlation": {
                "scenario": "rate_undo_save_as",
                "run_id": "run-c4",
                "round": 1,
                "platform": "electron",
                "launch": 1,
                "workspace_id": "ui-smoke-c4",
                "library_id": "lib-1",
                "exit_mode": { "kind": "crash_injection", "point": "post_persist" },
                "change_head": "9007199254740993",
                "revision": "18446744073709551615"
            },
            "crash_injection": {
                "point": "post_persist",
                "command_id": "cmd-orig-1",
                "work_id": "w1",
                "pre_crash_journal_status": "pending",
                "post_reopen_reconciled_status": "confirmed_failed",
                "reconciled_command_id": "cmd-orig-1",
                "duplicate_writes_detected": 0,
                "post_reopen_close": { "ui_clean": true, "library_clean": true, "ack": true, "exited": true },
                "fabricated_normal_exit_tape_present": false
            }
        });
        validate_scenario_report(&plan_json, &fixture_json, &valid_crash.to_string()).unwrap();

        // Reject fabricated normal-exit close report on crash-injection run
        let mut with_fake_close = valid_crash.clone();
        with_fake_close["correlation"]["close_report"] =
            json!({ "ui_clean": true, "library_clean": true, "ack": true, "exited": true });
        assert!(
            validate_scenario_report(&plan_json, &fixture_json, &with_fake_close.to_string())
                .is_err()
        );

        // Reject fabricated normal-exit tape on crash-injection run
        let mut with_fake_tape = valid_crash.clone();
        with_fake_tape["crash_injection"]["fabricated_normal_exit_tape_present"] = json!(true);
        assert!(
            validate_scenario_report(&plan_json, &fixture_json, &with_fake_tape.to_string())
                .is_err()
        );

        // Reject non-canonical U64String and overflow U64String
        for bad_u64 in [json!("01"), json!("+5"), json!("18446744073709551616"), json!(42)] {
            let mut bad = valid_crash.clone();
            bad["correlation"]["change_head"] = bad_u64;
            assert!(validate_scenario_report(&plan_json, &fixture_json, &bad.to_string()).is_err());
        }
    }
}
