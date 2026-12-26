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

#[cfg(test)]
mod tests;
