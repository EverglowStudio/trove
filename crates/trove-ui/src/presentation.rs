//! Pure, deterministic, `wasm32`-compatible UI presentation and interaction projections
//! owned by Rust so Web, Electron, and Mac Catalyst consume identical business copy,
//! column sizing, pagination & directory-restore plans, quick-filter predicates,
//! media-kind stage controls, frozen rating targets, and `⌘K` command catalogs.

use crate::{
    action_center::{ActionIntent, WorkRatingInput},
    connection::Capabilities,
    error::{MediaItemKind, UiError},
    inspector::{FrozenWriteTarget, InspectorSnapshot},
    management_ops::default_portable_unix_ms,
    view_session::{ListColumnPreferences, ListColumnSpec, RowFieldValue, ViewRow},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    ItemVersion,
    views::{
        AppPredicate, FieldFormat, FieldOp, TimeBound, TimeRangePredicate, ViewSourceKind, ViewSpec,
    },
};

/// Safe fallback copy used whenever an entity title is missing, blank, or a raw UUID.
pub const FALLBACK_ENTITY_LABEL: &str = "this item";

/// Default auto-dismiss duration (ms) for rating Undo toasts.
pub const DEFAULT_UNDO_TOAST_DISMISS_MS: u32 = 5_000;

/// Default HUD auto-hide timeout (ms) for immersive media viewing and playback.
pub const DEFAULT_HUD_AUTO_HIDE_MS: u32 = 1_800;

/// Hard upper bound on bounded directory restoration depth (matches `MAX_SUBROOT_COMPONENTS`).
pub const MAX_DIRECTORY_RESTORE_DEPTH: usize = 64;

/// Minimum sane column width floor (pt) used during preference normalization.
const MIN_COLUMN_WIDTH_FLOOR_PT: f64 = 48.0;

/// Seven days in milliseconds (`7 * 24 * 60 * 60 * 1000`).
const SEVEN_DAYS_MS: i64 = 604_800_000;

const fn default_true() -> bool {
    true
}

// ============================================================================
// 1. Semantic Keys & Human-Readable Labels
// ============================================================================

/// Human-readable presentation metadata for an executable UI action key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActionLabel {
    pub label: String,
    pub short_label: String,
    pub icon_token: String,
    pub destructive: bool,
}

/// Display format hint for rendering a metadata field value across platforms.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldFormatHint {
    Text,
    Number,
    Bytes,
    Rating,
    Date,
    Duration,
    Toggle,
    Progress,
    Badge,
    Path,
    StringList,
}

impl FieldFormatHint {
    /// Map a core `FieldFormat` to its default `FieldFormatHint`.
    pub const fn from_field_format(format: FieldFormat) -> Self {
        match format {
            FieldFormat::Text => Self::Text,
            FieldFormat::Number => Self::Number,
            FieldFormat::Rating => Self::Rating,
            FieldFormat::Date => Self::Date,
            FieldFormat::Duration => Self::Duration,
            FieldFormat::Toggle => Self::Toggle,
            FieldFormat::Progress => Self::Progress,
            FieldFormat::Badge => Self::Badge,
        }
    }
}

/// Human-readable presentation metadata for a dotted field key (e.g. `work.rating100`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldPresentation {
    pub label: String,
    /// True when dedicated UI chrome (such as the Inspector header, star control,
    /// cover preview, or member list) already presents this field prominently.
    pub hidden_when_redundant: bool,
    pub format_hint: FieldFormatHint,
}

/// Convert an internal dotted or snake/camel-case action key (e.g. `work.rate`,
/// `work.clearRating`) into clean user-facing presentation metadata.
pub fn humanize_action_label(action_key: &str) -> ActionLabel {
    let trimmed = action_key.trim();
    match trimmed {
        "work.rate" | "rate_work" => ActionLabel {
            label: "Rate Work".into(),
            short_label: "Rate".into(),
            icon_token: "star".into(),
            destructive: false,
        },
        "work.clearRating" | "work.clear_rating" => ActionLabel {
            label: "Clear Rating".into(),
            short_label: "Clear".into(),
            icon_token: "star_slash".into(),
            destructive: true,
        },
        "work.undoRating" | "work.undo_rating" => ActionLabel {
            label: "Undo Rating".into(),
            short_label: "Undo".into(),
            icon_token: "arrow_uturn_backward".into(),
            destructive: false,
        },
        "item.open" | "work.open" => ActionLabel {
            label: "Open".into(),
            short_label: "Open".into(),
            icon_token: "arrow_up_right_square".into(),
            destructive: false,
        },
        "work.openMedia" | "work.open_media" | "media.open" => ActionLabel {
            label: "Open Media".into(),
            short_label: "Open".into(),
            icon_token: "play_rectangle".into(),
            destructive: false,
        },
        "item.preview" | "work.preview" | "media.preview" => ActionLabel {
            label: "Quick Preview".into(),
            short_label: "Preview".into(),
            icon_token: "eye".into(),
            destructive: false,
        },
        "item.inspect" | "work.inspect" => ActionLabel {
            label: "Inspect".into(),
            short_label: "Inspect".into(),
            icon_token: "info_circle".into(),
            destructive: false,
        },
        "work.delete" | "item.delete" => ActionLabel {
            label: "Delete".into(),
            short_label: "Delete".into(),
            icon_token: "trash".into(),
            destructive: true,
        },
        "work.tag" => ActionLabel {
            label: "Edit Tags".into(),
            short_label: "Tags".into(),
            icon_token: "tag".into(),
            destructive: false,
        },
        "view.open" => ActionLabel {
            label: "Open View".into(),
            short_label: "Open".into(),
            icon_token: "rectangle_grid".into(),
            destructive: false,
        },
        "view.refresh" => ActionLabel {
            label: "Refresh".into(),
            short_label: "Refresh".into(),
            icon_token: "arrow_clockwise".into(),
            destructive: false,
        },
        "view.save" | "view.write" => ActionLabel {
            label: "Save View".into(),
            short_label: "Save".into(),
            icon_token: "checkmark_circle".into(),
            destructive: false,
        },
        "view.delete" => ActionLabel {
            label: "Delete View".into(),
            short_label: "Delete".into(),
            icon_token: "trash".into(),
            destructive: true,
        },
        "view.rerandomize" => ActionLabel {
            label: "Shuffle Order".into(),
            short_label: "Shuffle".into(),
            icon_token: "shuffle".into(),
            destructive: false,
        },
        "mount.publish" => ActionLabel {
            label: "Publish Mount".into(),
            short_label: "Publish".into(),
            icon_token: "folder_badge_plus".into(),
            destructive: false,
        },
        "daemon.manage" => ActionLabel {
            label: "Manage Daemon".into(),
            short_label: "Daemon".into(),
            icon_token: "server_rack".into(),
            destructive: false,
        },
        "remote.manage" => ActionLabel {
            label: "Manage Remote".into(),
            short_label: "Remote".into(),
            icon_token: "network".into(),
            destructive: false,
        },
        "subscription.add" => ActionLabel {
            label: "Add Subscription".into(),
            short_label: "Add".into(),
            icon_token: "plus_circle".into(),
            destructive: false,
        },
        "subscription.edit" => ActionLabel {
            label: "Edit Subscription".into(),
            short_label: "Edit".into(),
            icon_token: "pencil".into(),
            destructive: false,
        },
        "subscription.toggleEnabled" | "subscription.toggle_enabled" => ActionLabel {
            label: "Toggle Schedule".into(),
            short_label: "Toggle".into(),
            icon_token: "switch".into(),
            destructive: false,
        },
        "subscription.syncPaid" | "subscription.sync_paid" => ActionLabel {
            label: "Sync Paid Subscriptions".into(),
            short_label: "Sync".into(),
            icon_token: "arrow_triangle_2_circlepath".into(),
            destructive: false,
        },
        "subscription.runNow" | "subscription.run_now" => ActionLabel {
            label: "Run Now".into(),
            short_label: "Run".into(),
            icon_token: "play_fill".into(),
            destructive: false,
        },
        "subscription.viewRuns" | "subscription.view_runs" => ActionLabel {
            label: "View Runs".into(),
            short_label: "Runs".into(),
            icon_token: "clock_arrow".into(),
            destructive: false,
        },
        "route.refresh" => ActionLabel {
            label: "Refresh Routes".into(),
            short_label: "Refresh".into(),
            icon_token: "arrow_clockwise".into(),
            destructive: false,
        },
        "job.viewResults" | "job.view_results" => ActionLabel {
            label: "View Batch Results".into(),
            short_label: "Results".into(),
            icon_token: "list_bullet".into(),
            destructive: false,
        },
        "job.pause" => ActionLabel {
            label: "Pause Job".into(),
            short_label: "Pause".into(),
            icon_token: "pause_fill".into(),
            destructive: false,
        },
        "job.resume" => ActionLabel {
            label: "Resume Job".into(),
            short_label: "Resume".into(),
            icon_token: "play_fill".into(),
            destructive: false,
        },
        "job.cancel" => ActionLabel {
            label: "Cancel Job".into(),
            short_label: "Cancel".into(),
            icon_token: "xmark_circle".into(),
            destructive: true,
        },
        "job.retry" => ActionLabel {
            label: "Retry Job".into(),
            short_label: "Retry".into(),
            icon_token: "arrow_counterclockwise".into(),
            destructive: false,
        },
        _ => {
            let tail = trimmed
                .rsplit_once('.')
                .map_or(trimmed, |(_, suffix)| suffix);
            let sanitized_tail = sanitize_display_text(tail);
            let label = title_case_identifier(&sanitized_tail);
            let label = if label.is_empty() {
                "Action".to_owned()
            } else {
                label
            };
            let short_label = label
                .split_whitespace()
                .next()
                .unwrap_or("Action")
                .to_owned();
            let lower = label.to_ascii_lowercase();
            let destructive = lower.contains("delete")
                || lower.contains("remove")
                || lower.contains("clear")
                || lower.contains("cancel")
                || lower.contains("revoke")
                || lower.contains("purge");
            let icon_token = if destructive {
                "trash".into()
            } else {
                "bolt".into()
            };
            ActionLabel {
                label,
                short_label,
                icon_token,
                destructive,
            }
        }
    }
}

/// Convert an internal dotted metadata field key (e.g. `work.rating100`, `work.source`,
/// `dir.fileSize`) into clean presentation metadata.
pub fn humanize_field_label(field_key: &str) -> FieldPresentation {
    let trimmed = field_key.trim();
    let fp = |label: &str, hidden_when_redundant: bool, format_hint: FieldFormatHint| {
        FieldPresentation {
            label: label.to_owned(),
            hidden_when_redundant,
            format_hint,
        }
    };
    match trimmed {
        // Primary identity & rating fields (redundant with Inspector header/star widget)
        "work.rating100" | "work.rating" | "rating100" | "dir.rating100" | "search.rating100"
        | "rating" => fp("Rating", true, FieldFormatHint::Rating),
        "work.title" | "item.title" | "file.title" | "search.title" | "title" => {
            fp("Title", true, FieldFormatHint::Text)
        }
        "work.id" | "item.id" => fp("ID", true, FieldFormatHint::Text),
        "work.cover" => fp("Cover", true, FieldFormatHint::Text),
        "work.members" => fp("Members", true, FieldFormatHint::StringList),

        // Works metadata
        "work.source" | "work.sourceProvider" | "item.sourceProvider" | "search.sourceProvider" => {
            fp("Source", false, FieldFormatHint::Badge)
        }
        "work.latestImport" | "work.importedAt" | "work.imported_at" | "file.latestImport" => {
            fp("Imported", false, FieldFormatHint::Date)
        }
        "work.importDay" => fp("Import Date", false, FieldFormatHint::Date),
        "work.publishedAt" => fp("Published", false, FieldFormatHint::Date),
        "work.contentCreated" | "work.createdAt" => fp("Created", false, FieldFormatHint::Date),
        "work.updatedAt" => fp("Updated", false, FieldFormatHint::Date),
        "work.hasVideo" => fp("Has Video", false, FieldFormatHint::Toggle),
        "work.hasImage" => fp("Has Image", false, FieldFormatHint::Toggle),
        "work.mediaCount" => fp("Items", false, FieldFormatHint::Number),
        "work.durationMs" | "file.durationMs" => fp("Duration", false, FieldFormatHint::Duration),
        "work.authors" | "work.author" => fp("Creators", false, FieldFormatHint::StringList),
        "work.tags" => fp("Tags", false, FieldFormatHint::StringList),
        "work.collection" => fp("Collection", false, FieldFormatHint::Badge),
        "work.isPaid" => fp("Paid", false, FieldFormatHint::Toggle),
        "work.visibility" => fp("Visibility", false, FieldFormatHint::Badge),
        "work.summary" => fp("Summary", false, FieldFormatHint::Text),
        "work.userNote" => fp("Notes", false, FieldFormatHint::Text),
        "work.size" => fp("Size", false, FieldFormatHint::Bytes),

        // Items & Files
        "item.kind" | "dir.kind" | "search.kind" => fp("Kind", false, FieldFormatHint::Badge),
        "item.types" => fp("Types", false, FieldFormatHint::StringList),
        "item.fileSize" | "dir.fileSize" | "file.size" | "fileSize" => {
            fp("File Size", false, FieldFormatHint::Bytes)
        }
        "item.fileHash" => fp("File Hash", false, FieldFormatHint::Text),
        "item.mime" | "dir.mime" | "file.mimeType" | "file.mediaType" => {
            fp("Format", false, FieldFormatHint::Badge)
        }
        "item.recordModified" | "dir.mtime" => fp("Modified", false, FieldFormatHint::Date),

        // Directory
        "dir.name" => fp("Name", true, FieldFormatHint::Text),
        "dir.path" => fp("Path", false, FieldFormatHint::Path),
        "dir.mediaKind" | "search.mediaKind" | "mediaKind" | "target.mediaKind" => {
            fp("Media Type", false, FieldFormatHint::Badge)
        }
        "dir.workTitle" | "search.workTitle" => fp("Work", false, FieldFormatHint::Text),

        // Search
        "search.field" => fp("Matched Field", false, FieldFormatHint::Badge),
        "search.match" => fp("Match", false, FieldFormatHint::Badge),
        "search.snippet" => fp("Snippet", false, FieldFormatHint::Text),
        "search.relevance" => fp("Relevance", false, FieldFormatHint::Number),

        // Similar clusters
        "similarity" => fp("Similarity Tier", false, FieldFormatHint::Badge),
        "tierOrder" => fp("Tier Order", false, FieldFormatHint::Number),
        "savingsBand" => fp("Savings Band", false, FieldFormatHint::Badge),
        "savingsBandOrder" => fp("Savings Order", false, FieldFormatHint::Number),
        "cluster" | "clusterKey" => fp("Cluster", false, FieldFormatHint::Badge),
        "clusterNum" => fp("Cluster Number", false, FieldFormatHint::Number),
        "reclaimableBytes" => fp("Reclaimable Size", false, FieldFormatHint::Bytes),
        "memberCount" => fp("Members", false, FieldFormatHint::Number),
        "clarityRank" => fp("Clarity Rank", false, FieldFormatHint::Number),
        "clarityScore" => fp("Clarity Score", false, FieldFormatHint::Number),
        "clarityGrade" => fp("Clarity Grade", false, FieldFormatHint::Badge),
        "effectiveResolution" => fp("Resolution", false, FieldFormatHint::Number),
        "bitrateBps" => fp("Bitrate", false, FieldFormatHint::Number),
        "similarityBps" => fp("Similarity Score", false, FieldFormatHint::Number),
        "overlapMs" => fp("Overlap", false, FieldFormatHint::Duration),
        "algoVersion" => fp("Algorithm", false, FieldFormatHint::Badge),

        // Subscriptions, routes, schedules & history
        "subscription.id" => fp("Subscription ID", true, FieldFormatHint::Text),
        "subscription.provider" => fp("Provider", false, FieldFormatHint::Badge),
        "subscription.name" => fp("Name", true, FieldFormatHint::Text),
        "subscription.enabled" => fp("Enabled", false, FieldFormatHint::Toggle),
        "subscription.interval" => fp("Interval", false, FieldFormatHint::Duration),
        "subscription.kind" => fp("Subscription Type", false, FieldFormatHint::Badge),
        "schedule.nextRun" => fp("Next Run", false, FieldFormatHint::Date),
        "schedule.blockedReason" => fp("Blocked Reason", false, FieldFormatHint::Badge),
        "route.configured" => fp("Configured Route", false, FieldFormatHint::Badge),
        "route.effective" => fp("Effective Route", false, FieldFormatHint::Badge),
        "history.lastRunAt" => fp("Last Run", false, FieldFormatHint::Date),
        "history.lastImported" => fp("Last Imported", false, FieldFormatHint::Number),
        "history.lastStatus" => fp("Last Status", false, FieldFormatHint::Badge),

        // Jobs, targets & live observation
        "job.id" => fp("Job ID", true, FieldFormatHint::Text),
        "job.name" => fp("Job", true, FieldFormatHint::Text),
        "job.workspace" => fp("Workspace", false, FieldFormatHint::Badge),
        "job.node" => fp("Node", false, FieldFormatHint::Badge),
        "job.status" | "target.status" => fp("Status", false, FieldFormatHint::Badge),
        "job.stage" | "target.stage" | "run.stage" => fp("Stage", false, FieldFormatHint::Badge),
        "job.createdAt" => fp("Started", false, FieldFormatHint::Date),
        "job.finishedAt" => fp("Finished", false, FieldFormatHint::Date),
        "job.processedCount" => fp("Processed", false, FieldFormatHint::Number),
        "job.importedCount" => fp("Imported", false, FieldFormatHint::Number),
        "target.key" => fp("Target Key", false, FieldFormatHint::Text),
        "target.name" => fp("Target", true, FieldFormatHint::Text),
        "target.attempt" => fp("Attempt", false, FieldFormatHint::Number),
        "target.outcome" => fp("Outcome", false, FieldFormatHint::Badge),
        "run.progress" => fp("Progress", false, FieldFormatHint::Progress),
        "run.rate" => fp("Rate", false, FieldFormatHint::Number),
        "run.eta" => fp("ETA", false, FieldFormatHint::Duration),

        // Relation names commonly surfaced in Inspector
        "authored" | "author" | "creator" => fp("Creator", false, FieldFormatHint::Badge),
        "in_collection" | "collection" => fp("Collection", false, FieldFormatHint::Badge),
        "tagged" | "tag" => fp("Tag", false, FieldFormatHint::Badge),

        _ => {
            let tail = trimmed
                .rsplit_once('.')
                .map_or(trimmed, |(_, suffix)| suffix);
            let sanitized_tail = sanitize_display_text(tail);
            let label = title_case_identifier(&sanitized_tail);
            let label = if label.is_empty() {
                "Field".to_owned()
            } else {
                label
            };
            let format_hint = infer_field_format_hint(trimmed);
            fp(&label, false, format_hint)
        }
    }
}

fn infer_field_format_hint(field_key: &str) -> FieldFormatHint {
    let lower = field_key.to_ascii_lowercase();
    if lower.contains("rating") {
        FieldFormatHint::Rating
    } else if lower.ends_with("bytes") || lower.contains("filesize") {
        FieldFormatHint::Bytes
    } else if lower.ends_with("ms") || lower.contains("duration") || lower.contains("interval") {
        FieldFormatHint::Duration
    } else if lower.ends_with("at")
        || lower.contains("date")
        || lower.contains("day")
        || lower.contains("mtime")
        || lower.contains("import")
    {
        FieldFormatHint::Date
    } else if lower.starts_with("has")
        || lower.contains(".has")
        || lower.contains(".is")
        || lower.ends_with("enabled")
    {
        FieldFormatHint::Toggle
    } else if lower.contains("progress") {
        FieldFormatHint::Progress
    } else if lower.contains("path") {
        FieldFormatHint::Path
    } else if lower.contains("count") || lower.contains("score") || lower.contains("rank") {
        FieldFormatHint::Number
    } else {
        FieldFormatHint::Text
    }
}

/// Convert a wire/state status key into a concise, consistent human-readable status label.
pub fn humanize_status_label(status_key: &str) -> &'static str {
    let normalized = status_key.trim().to_ascii_lowercase();
    match normalized.as_str() {
        // Connection phases
        "connecting" => "Connecting",
        "connected" => "Connected",
        "reconnecting" => "Reconnecting",
        "offline" => "Offline",
        "disconnected" => "Disconnected",
        "daemon_unavailable" | "daemonunavailable" => "Daemon Unavailable",
        "unauthorized" => "Unauthorized",

        // Sync durability states
        "local_saved" | "localsaved" => "Saved Locally",
        "pending_sync" | "pendingsync" => "Pending Sync",
        "remote_confirmed" | "remoteconfirmed" => "Remote Confirmed",
        "conflict" => "Sync Conflict",

        // View & search readiness phases
        "idle" => "Idle",
        "loading" => "Loading",
        "ready" => "Ready",
        "empty" => "Empty",
        "index_preparing" | "indexpreparing" => "Preparing Index",
        "index_catching_up" | "indexcatchingup" => "Updating Index",
        "stale" => "Out of Date",
        "permission_denied" | "permissiondenied" => "Permission Denied",
        "error" => "Error",
        "closed" => "Closed",

        // Command, journal & job states
        "queued" => "Queued",
        "pending" => "Pending",
        "running" | "in_progress" | "inprogress" | "in_flight" | "inflight" => "Running",
        "paused" => "Paused",
        "succeeded" | "completed" => "Completed",
        "failed" => "Failed",
        "cancelled" | "canceled" => "Cancelled",
        "skipped" => "Skipped",
        "unknown_awaiting_reconcile"
        | "unknownawaitingreconcile"
        | "awaiting_reconcile"
        | "awaitingreconcile" => "Awaiting Verification",
        "version_changed" | "versionchanged" => "Changed Elsewhere",
        "outcome_unknown" | "outcomeunknown" => "Outcome Unknown",
        "read_only" | "readonly" => "Read-Only",

        // Activity observation & waiting states
        "unavailable" => "Unavailable",
        "stalled" => "Stalled",
        "unobserved" => "Not Observed",
        "watching" | "live" => "Live",
        "rate_limited" | "ratelimited" => "Rate Limited",
        "waiting_route" | "waitingroute" => "Waiting for Route",
        "waiting_retry" | "waitingretry" => "Waiting to Retry",
        "blocked" => "Blocked",

        // Playback states
        "playing" => "Playing",
        "buffering" => "Buffering",
        "ended" => "Ended",

        _ => "Unknown",
    }
}

/// Natural-language label for a `FieldOp` in the View Editor and filter summaries.
pub const fn humanize_operator_label(op: FieldOp) -> &'static str {
    match op {
        FieldOp::Eq => "is",
        FieldOp::Ne => "is not",
        FieldOp::Gt => "is greater than",
        FieldOp::Gte => "is at least",
        FieldOp::Lt => "is less than",
        FieldOp::Lte => "is at most",
        FieldOp::In => "is one of",
        FieldOp::Contains => "contains",
        FieldOp::Missing => "is empty",
        FieldOp::Present => "is set",
    }
}

/// Human-readable explanation for a rating disabled reason code emitted by `InspectorSession`.
pub fn humanize_rating_disabled_reason(reason_code: &str) -> &'static str {
    match reason_code.trim() {
        "select_work_to_disambiguate" => "Select a specific Work below before rating",
        "orphan_file_no_work" => "Preview-only file without a Work binding cannot be rated",
        "rating100_locked" => "Rating field is locked",
        "not_a_work" => "Selected item cannot be rated",
        "no_selection" => "Select a Work to rate",
        "read_only" | "read_only_ceiling" => "Read-only mode active",
        _ => "Rating is currently unavailable",
    }
}

/// Format an optional `rating100` (`0..=100`) into concise user-facing text,
/// preserving exact historical non-star values (e.g. `0` or `79`) without rounding.
pub fn format_rating100_label(rating100: Option<i64>) -> String {
    match rating100 {
        None => "Unrated".to_owned(),
        Some(value) if (20..=100).contains(&value) && value % 20 == 0 => {
            format!("{}★", value / 20)
        }
        Some(value) => format!("{value}/100"),
    }
}

fn title_case_identifier(raw: &str) -> String {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut prev_lower_or_digit = false;
    for ch in raw.chars() {
        if ch == '_' || ch == '-' || ch == '.' || ch.is_whitespace() {
            if !current.is_empty() {
                words.push(std::mem::take(&mut current));
            }
            prev_lower_or_digit = false;
            continue;
        }
        if ch.is_ascii_uppercase() && prev_lower_or_digit && !current.is_empty() {
            words.push(std::mem::take(&mut current));
        }
        current.push(ch);
        prev_lower_or_digit = ch.is_ascii_lowercase() || ch.is_ascii_digit();
    }
    if !current.is_empty() {
        words.push(current);
    }

    words
        .into_iter()
        .filter(|w| !w.is_empty())
        .map(|w| {
            let mut chars = w.chars();
            match chars.next() {
                Some(first) => {
                    let mut out = String::new();
                    for upper in first.to_uppercase() {
                        out.push(upper);
                    }
                    out.push_str(chars.as_str());
                    out
                }
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

// ============================================================================
// 2. UUID Sanitization, Titled Undo Toasts & Conflict Banners
// ============================================================================

/// Returns true if the entire trimmed string is a raw UUID (36-char hyphenated,
/// braced, URN, or bare 32-hex UUID).
pub fn is_raw_uuid(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    is_hyphenated_uuid_bytes(trimmed.as_bytes()) || uuid::Uuid::parse_str(trimmed).is_ok()
}

/// Returns true if `value` contains any embedded 36-character raw hyphenated UUID.
pub fn contains_raw_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < 36 {
        return false;
    }
    for start in 0..=(bytes.len() - 36) {
        if is_hyphenated_uuid_bytes(&bytes[start..start + 36])
            && !is_uuid_boundary_continuation(bytes, start, start + 36)
        {
            return true;
        }
    }
    false
}

fn is_hyphenated_uuid_bytes(slice: &[u8]) -> bool {
    if slice.len() != 36 {
        return false;
    }
    for (idx, &byte) in slice.iter().enumerate() {
        if matches!(idx, 8 | 13 | 18 | 23) {
            if byte != b'-' {
                return false;
            }
        } else if !byte.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

fn is_uuid_boundary_continuation(bytes: &[u8], start: usize, end: usize) -> bool {
    let before = start > 0 && (bytes[start - 1].is_ascii_hexdigit() || bytes[start - 1] == b'-');
    let after = end < bytes.len() && (bytes[end].is_ascii_hexdigit() || bytes[end] == b'-');
    before || after
}

/// Strip control characters and replace any embedded raw UUID tokens (including
/// `urn:uuid:<uuid>` and `{<uuid>}`) with `"this item"`.
pub fn sanitize_display_text(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if is_raw_uuid(trimmed) {
        return FALLBACK_ENTITY_LABEL.to_owned();
    }

    let bytes = trimmed.as_bytes();
    let mut out = String::with_capacity(trimmed.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(span_len) = match_uuid_token_at(bytes, i) {
            if !out.ends_with(FALLBACK_ENTITY_LABEL) {
                out.push_str(FALLBACK_ENTITY_LABEL);
            }
            i += span_len;
            continue;
        }
        let ch = trimmed[i..].chars().next().expect("valid char boundary");
        out.push(ch);
        i += ch.len_utf8();
    }

    collapse_whitespace(&out)
}

fn match_uuid_token_at(bytes: &[u8], start: usize) -> Option<usize> {
    // Match `urn:uuid:<36-char-uuid>`
    if start + 45 <= bytes.len()
        && bytes[start..start + 9].eq_ignore_ascii_case(b"urn:uuid:")
        && is_hyphenated_uuid_bytes(&bytes[start + 9..start + 45])
        && !is_uuid_boundary_continuation(bytes, start + 9, start + 45)
    {
        return Some(45);
    }
    // Match `{<36-char-uuid>}`
    if start + 38 <= bytes.len()
        && bytes[start] == b'{'
        && bytes[start + 37] == b'}'
        && is_hyphenated_uuid_bytes(&bytes[start + 1..start + 37])
    {
        return Some(38);
    }
    // Match bare `<36-char-uuid>`
    if start + 36 <= bytes.len()
        && is_hyphenated_uuid_bytes(&bytes[start..start + 36])
        && !is_uuid_boundary_continuation(bytes, start, start + 36)
    {
        return Some(36);
    }
    None
}

fn collapse_whitespace(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_space = false;
    for ch in input.trim().chars() {
        if ch.is_whitespace() {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out
}

/// Sanitize an optional entity title, replacing missing/blank/raw-UUID values
/// with `"this item"` and scrubbing any embedded UUIDs.
pub fn sanitize_entity_title(title: Option<&str>) -> String {
    let Some(raw) = title else {
        return FALLBACK_ENTITY_LABEL.to_owned();
    };
    let clean = sanitize_display_text(raw);
    if clean.is_empty() {
        FALLBACK_ENTITY_LABEL.to_owned()
    } else {
        clean
    }
}

fn format_quoted_or_fallback(target_label: &str) -> String {
    if target_label == FALLBACK_ENTITY_LABEL {
        FALLBACK_ENTITY_LABEL.to_owned()
    } else {
        format!("\"{target_label}\"")
    }
}

/// Presentation payload for floating Undo toasts across Web, Electron, and Mac Catalyst.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoToastPresentation {
    pub message: String,
    pub target_label: String,
    pub undo_button_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating_badge: Option<String>,
    pub auto_dismiss_ms: u32,
}

/// Format a titled Undo toast summary without ever exposing raw action keys or raw UUIDs.
pub fn format_undo_summary(
    action_key: &str,
    work_title: Option<&str>,
    new_rating100: Option<i64>,
) -> UndoToastPresentation {
    let target_label = sanitize_entity_title(work_title);
    let display_target = format_quoted_or_fallback(&target_label);
    let trimmed_action = action_key.trim();

    let (message, rating_badge) = match trimmed_action {
        "work.clearRating" | "work.clear_rating" => (
            format!("Cleared rating for {display_target}"),
            Some("Unrated".to_owned()),
        ),
        "work.rate" | "rate_work" => match new_rating100 {
            Some(rating) => {
                let badge = format_rating100_label(Some(rating));
                (format!("Rated {display_target} {badge}"), Some(badge))
            }
            None => (
                format!("Cleared rating for {display_target}"),
                Some("Unrated".to_owned()),
            ),
        },
        "work.undoRating" | "work.undo_rating" => {
            let badge = format_rating100_label(new_rating100);
            let msg = match new_rating100 {
                Some(_) => format!("Restored rating for {display_target} to {badge}"),
                None => format!("Restored {display_target} to unrated"),
            };
            (msg, Some(badge))
        }
        _ => {
            let action = humanize_action_label(trimmed_action);
            let badge = new_rating100.map(|r| format_rating100_label(Some(r)));
            (format!("{} — {display_target}", action.label), badge)
        }
    };

    UndoToastPresentation {
        message,
        target_label,
        undo_button_label: "Undo".to_owned(),
        rating_badge,
        auto_dismiss_ms: DEFAULT_UNDO_TOAST_DISMISS_MS,
    }
}

/// Presentation payload for deduplicated conflict banners across platforms.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConflictBannerPresentation {
    pub title: String,
    pub message: String,
    pub target_label: String,
    pub reload_action_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub technical_detail: Option<String>,
}

/// Format a titled OCC / sync conflict banner without exposing raw UUIDs.
pub fn format_conflict_summary(
    entity_title: Option<&str>,
    reason: &str,
) -> ConflictBannerPresentation {
    let target_label = sanitize_entity_title(entity_title);
    let display_target = format_quoted_or_fallback(&target_label);
    let clean_reason = sanitize_display_text(reason);
    let lower = clean_reason.to_ascii_lowercase();

    let friendly_reason = if clean_reason.is_empty()
        || lower == "conflict"
        || lower == "version_changed"
        || lower == "aborted"
        || lower.contains("version mismatch")
        || lower.contains("stale version")
        || lower.contains("concurrent modification")
    {
        "Changed elsewhere — reload to see the latest version.".to_owned()
    } else if lower.contains("locked") {
        "This field is locked and cannot be modified.".to_owned()
    } else if lower.contains("not_found") || lower.contains("not found") {
        "This item is no longer available — reload to refresh.".to_owned()
    } else if lower.contains("permission") || lower.contains("unauthorized") {
        "Permissions changed — reload to verify access.".to_owned()
    } else {
        clean_reason.clone()
    };

    let technical_detail =
        (!clean_reason.is_empty() && clean_reason != friendly_reason).then_some(clean_reason);

    ConflictBannerPresentation {
        title: format!("Update conflict on {display_target}"),
        message: format!("Could not save changes to {display_target}. {friendly_reason}"),
        target_label,
        reload_action_label: "Reload".to_owned(),
        technical_detail,
    }
}

// ============================================================================
// 3. Cross-Platform List Column Width Fitter & Preference Normalization
// ============================================================================

/// Returns true if `key` identifies a primary title/name column (replaces Swift
/// `ListColumnWidthFitter.isTitleFieldKey`).
pub fn is_title_field_key(key: &str) -> bool {
    matches!(
        key.trim(),
        "work.title"
            | "file.title"
            | "dir.name"
            | "item.title"
            | "search.title"
            | "subscription.name"
            | "job.name"
            | "target.name"
            | "title"
    )
}

/// Returns true if `key` identifies a rating column (replaces Swift
/// `ListColumnWidthFitter.ratingValue` field lookup).
pub fn is_rating_field_key(key: &str) -> bool {
    matches!(
        key.trim(),
        "work.rating100"
            | "dir.rating100"
            | "search.rating100"
            | "work.rating"
            | "rating100"
            | "rating"
    )
}

/// Locate the primary rating field inside a row's field list, honoring canonical key precedence.
pub fn find_rating_field(fields: &[RowFieldValue]) -> Option<&RowFieldValue> {
    const PRIORITY_KEYS: &[&str] = &[
        "work.rating100",
        "dir.rating100",
        "search.rating100",
        "work.rating",
        "rating100",
        "rating",
    ];
    for wanted in PRIORITY_KEYS {
        if let Some(found) = fields.iter().find(|f| f.key == *wanted) {
            return Some(found);
        }
    }
    None
}

/// Cross-platform list column specification for width fitting.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnSpec {
    pub field_key: String,
    pub label: String,
    pub preferred_width_pt: f64,
    pub min_width_pt: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_width_pt: Option<f64>,
    #[serde(default)]
    pub flex_weight: f64,
    #[serde(default)]
    pub sortable: bool,
    /// Lower priority stays visible longer in compact mode (0 = title, 1 = rating, ...).
    #[serde(default)]
    pub compact_priority: u8,
}

impl ColumnSpec {
    /// Convert a persisted `ListColumnSpec` into a `ColumnSpec` with humanized label
    /// and default title flex weighting.
    pub fn from_list_column_spec(spec: &ListColumnSpec) -> Self {
        let is_title = is_title_field_key(&spec.field_key);
        let label = if spec.label.trim().is_empty() || spec.label.contains('.') {
            humanize_field_label(&spec.field_key).label
        } else {
            spec.label.clone()
        };
        Self {
            field_key: spec.field_key.clone(),
            label,
            preferred_width_pt: spec.width,
            min_width_pt: spec.min_width,
            max_width_pt: None,
            flex_weight: if is_title { 1.0 } else { 0.0 },
            sortable: spec.sortable,
            compact_priority: spec.compact_priority,
        }
    }
}

/// Width budget parameters reserving space for leading thumbnails, trailing action slots,
/// and inter-column gutters around the fitted columns.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnWidthBudget {
    pub viewport_width_pt: f64,
    #[serde(default)]
    pub leading_reserved_pt: f64,
    #[serde(default)]
    pub trailing_reserved_pt: f64,
    #[serde(default)]
    pub column_gap_pt: f64,
    pub compact_breakpoint_pt: f64,
}

impl ColumnWidthBudget {
    pub const fn simple(viewport_width_pt: f64, compact_breakpoint_pt: f64) -> Self {
        Self {
            viewport_width_pt,
            leading_reserved_pt: 0.0,
            trailing_reserved_pt: 0.0,
            column_gap_pt: 0.0,
            compact_breakpoint_pt,
        }
    }
}

/// One fitted visible column returned by `fit_list_columns`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FittedListColumn {
    pub field_key: String,
    pub label: String,
    pub width_pt: f64,
    pub min_width_pt: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_width_pt: Option<f64>,
    pub sortable: bool,
    pub is_title: bool,
    pub compact_priority: u8,
}

/// Complete deterministic output of cross-platform list column width fitting.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnWidthResult {
    pub is_compact: bool,
    pub show_sticky_header: bool,
    pub viewport_width_pt: f64,
    pub available_width_pt: f64,
    pub min_wide_width_pt: f64,
    pub total_fitted_width_pt: f64,
    pub visible_columns: Vec<FittedListColumn>,
    pub overflow_to_inspector: Vec<String>,
}

struct NormalizedColumn<'a> {
    spec: &'a ColumnSpec,
    label: String,
    min_w: f64,
    max_w: Option<f64>,
    pref_w: f64,
    flex_weight: f64,
    is_title: bool,
}

fn sanitize_non_negative_f64(value: f64) -> f64 {
    if value.is_finite() && value > 0.0 {
        value
    } else {
        0.0
    }
}

fn clamp_column_width(width: f64, min_w: f64, max_w: Option<f64>) -> f64 {
    let base = if width.is_finite() { width } else { min_w };
    let clamped_min = base.max(min_w);
    match max_w {
        Some(max_bound) => clamped_min.min(max_bound),
        None => clamped_min,
    }
}

fn normalize_column<'a>(
    spec: &'a ColumnSpec,
    saved_widths: &BTreeMap<String, f64>,
) -> NormalizedColumn<'a> {
    let min_w = if spec.min_width_pt.is_finite() && spec.min_width_pt > 0.0 {
        spec.min_width_pt
    } else {
        MIN_COLUMN_WIDTH_FLOOR_PT
    };
    let max_w = spec
        .max_width_pt
        .filter(|v| v.is_finite() && *v > 0.0)
        .map(|v| v.max(min_w));
    let raw_pref = saved_widths
        .get(&spec.field_key)
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(spec.preferred_width_pt);
    let pref_w = clamp_column_width(raw_pref, min_w, max_w);
    let flex_weight = if spec.flex_weight.is_finite() && spec.flex_weight > 0.0 {
        spec.flex_weight
    } else {
        0.0
    };
    let label = if spec.label.trim().is_empty() || spec.label.contains('.') {
        humanize_field_label(&spec.field_key).label
    } else {
        spec.label.clone()
    };
    NormalizedColumn {
        spec,
        label,
        min_w,
        max_w,
        pref_w,
        flex_weight,
        is_title: is_title_field_key(&spec.field_key),
    }
}

/// Fit list columns deterministically across wide and compact breakpoints,
/// applying saved width overrides, min/max clamping, and proportional slack distribution.
pub fn fit_list_columns(
    viewport_width_pt: f64,
    columns: &[ColumnSpec],
    saved_widths: &BTreeMap<String, f64>,
    compact_breakpoint_pt: f64,
) -> ColumnWidthResult {
    fit_list_columns_with_budget(
        &ColumnWidthBudget::simple(viewport_width_pt, compact_breakpoint_pt),
        columns,
        saved_widths,
    )
}

/// Fit list columns using an explicit `ColumnWidthBudget` (accounting for leading
/// thumbnails, trailing row actions, and inter-column gaps).
pub fn fit_list_columns_with_budget(
    budget: &ColumnWidthBudget,
    columns: &[ColumnSpec],
    saved_widths: &BTreeMap<String, f64>,
) -> ColumnWidthResult {
    let viewport = sanitize_non_negative_f64(budget.viewport_width_pt);
    let leading = sanitize_non_negative_f64(budget.leading_reserved_pt);
    let trailing = sanitize_non_negative_f64(budget.trailing_reserved_pt);
    let gap = sanitize_non_negative_f64(budget.column_gap_pt);
    let breakpoint = sanitize_non_negative_f64(budget.compact_breakpoint_pt);
    let available = (viewport - leading - trailing).max(0.0);

    if columns.is_empty() {
        let is_compact = viewport + 1e-6 < breakpoint || available <= 0.0;
        return ColumnWidthResult {
            is_compact,
            show_sticky_header: !is_compact,
            viewport_width_pt: viewport,
            available_width_pt: available,
            min_wide_width_pt: 0.0,
            total_fitted_width_pt: 0.0,
            visible_columns: Vec::new(),
            overflow_to_inspector: Vec::new(),
        };
    }

    let normalized: Vec<NormalizedColumn<'_>> = columns
        .iter()
        .map(|col| normalize_column(col, saved_widths))
        .collect();

    let wide_gaps = gap * (normalized.len().saturating_sub(1) as f64);
    let min_wide_width_pt = normalized.iter().map(|c| c.min_w).sum::<f64>() + wide_gaps;
    let is_compact =
        viewport + 1e-6 < breakpoint || viewport + 1e-6 < min_wide_width_pt || available < 1.0;

    if !is_compact {
        let content_budget = (available - wide_gaps).max(0.0);
        let pane_content = (viewport - wide_gaps).max(0.0);
        let widths = solve_fitted_widths(&normalized, pane_content, content_budget);
        let visible_columns = build_fitted_columns(&normalized, &widths);
        let total_fitted_width_pt =
            widths.iter().sum::<f64>() + gap * (visible_columns.len().saturating_sub(1) as f64);
        return ColumnWidthResult {
            is_compact: false,
            show_sticky_header: true,
            viewport_width_pt: viewport,
            available_width_pt: available,
            min_wide_width_pt,
            total_fitted_width_pt,
            visible_columns,
            overflow_to_inspector: Vec::new(),
        };
    }

    // Compact mode: retain highest-priority columns first (title + rating always first).
    let mut by_priority: Vec<(usize, &NormalizedColumn<'_>)> =
        normalized.iter().enumerate().collect();
    by_priority.sort_by_key(|(idx, col)| (col.spec.compact_priority, *idx));

    let mut used = 0.0;
    let mut chosen_indices = Vec::new();
    let mut overflow = Vec::new();
    for (idx, col) in by_priority {
        let extra_gap = if chosen_indices.is_empty() { 0.0 } else { gap };
        let must_keep = col.spec.compact_priority <= 1 || chosen_indices.is_empty();
        if must_keep || used + extra_gap + col.min_w <= available + 1e-6 {
            used += extra_gap + col.min_w;
            chosen_indices.push(idx);
        } else {
            overflow.push(col.spec.field_key.clone());
        }
    }
    chosen_indices.sort_unstable();

    let chosen_cols: Vec<&NormalizedColumn<'_>> =
        chosen_indices.iter().map(|&idx| &normalized[idx]).collect();
    let compact_gaps = gap * (chosen_cols.len().saturating_sub(1) as f64);
    let content_budget = (available - compact_gaps).max(0.0);
    let widths = solve_fitted_widths_refs(&chosen_cols, content_budget, content_budget);
    let visible_columns = build_fitted_columns_refs(&chosen_cols, &widths);
    let total_fitted_width_pt =
        widths.iter().sum::<f64>() + gap * (visible_columns.len().saturating_sub(1) as f64);

    ColumnWidthResult {
        is_compact: true,
        show_sticky_header: false,
        viewport_width_pt: viewport,
        available_width_pt: available,
        min_wide_width_pt,
        total_fitted_width_pt,
        visible_columns,
        overflow_to_inspector: overflow,
    }
}

fn solve_fitted_widths(
    cols: &[NormalizedColumn<'_>],
    pane_content_pt: f64,
    content_budget_pt: f64,
) -> Vec<f64> {
    let refs: Vec<&NormalizedColumn<'_>> = cols.iter().collect();
    solve_fitted_widths_refs(&refs, pane_content_pt, content_budget_pt)
}

fn solve_fitted_widths_refs(
    cols: &[&NormalizedColumn<'_>],
    pane_content_pt: f64,
    content_budget_pt: f64,
) -> Vec<f64> {
    if cols.is_empty() {
        return Vec::new();
    }
    if content_budget_pt <= 0.0 {
        return vec![0.0; cols.len()];
    }

    let total_pref: f64 = cols.iter().map(|c| c.pref_w).sum();
    let total_min: f64 = cols.iter().map(|c| c.min_w).sum();

    // Case 1: Extra horizontal space -> distribute slack proportionally respecting max_width_pt.
    if content_budget_pt + 1e-6 >= total_pref {
        let mut widths: Vec<f64> = cols.iter().map(|c| c.pref_w).collect();
        let mut remaining = (content_budget_pt - total_pref).max(0.0);
        if remaining <= 1e-6 {
            return widths;
        }

        // Primary weight pass: explicit flex weights, or title columns if none specified.
        let has_explicit_flex = cols.iter().any(|c| c.flex_weight > 0.0);
        let has_title = cols.iter().any(|c| c.is_title);
        let primary_weights: Vec<f64> = cols
            .iter()
            .map(|c| {
                if has_explicit_flex {
                    c.flex_weight
                } else if has_title {
                    if c.is_title { 1.0 } else { 0.0 }
                } else {
                    c.pref_w
                }
            })
            .collect();
        remaining = distribute_slack_waterfill(cols, &mut widths, &primary_weights, remaining);

        // Fallback pass: if primary flex columns hit their max bounds, distribute leftover
        // slack proportionally to preferred widths among remaining uncapped columns.
        if remaining > 1e-6 && (has_explicit_flex || has_title) {
            let fallback_weights: Vec<f64> = cols.iter().map(|c| c.pref_w).collect();
            let _ = distribute_slack_waterfill(cols, &mut widths, &fallback_weights, remaining);
        }
        return widths;
    }

    // Case 2: Tight fit between total_min and total_pref -> interpolate linearly.
    if content_budget_pt + 1e-6 >= total_min {
        let fraction = if total_pref > total_min {
            ((content_budget_pt - total_min) / (total_pref - total_min)).clamp(0.0, 1.0)
        } else {
            0.0
        };
        return cols
            .iter()
            .map(|c| c.min_w + (c.pref_w - c.min_w) * fraction)
            .collect();
    }

    // Case 3: Available content budget fell below total_min (e.g. wide pane minus trailing actions,
    // or ultra-narrow compact viewport). Fit against pane_content first, then scale smoothly
    // so horizontal overflow is impossible (exact Swift `ListColumnWidthFitter` parity).
    let fitted = total_pref.min(total_min.max(pane_content_pt));
    if fitted <= 0.0 {
        return vec![0.0; cols.len()];
    }
    let scale = content_budget_pt / fitted;
    let fraction = if total_pref > total_min {
        ((fitted - total_min) / (total_pref - total_min)).clamp(0.0, 1.0)
    } else {
        0.0
    };
    cols.iter()
        .map(|c| (c.min_w + (c.pref_w - c.min_w) * fraction) * scale)
        .collect()
}

fn distribute_slack_waterfill(
    cols: &[&NormalizedColumn<'_>],
    widths: &mut [f64],
    weights: &[f64],
    mut remaining: f64,
) -> f64 {
    for _ in 0..cols.len() {
        if remaining <= 1e-6 {
            break;
        }
        let mut active_weight = 0.0;
        for (idx, col) in cols.iter().enumerate() {
            let has_room = col.max_w.is_none_or(|max_w| widths[idx] + 1e-6 < max_w);
            if has_room && weights[idx] > 0.0 {
                active_weight += weights[idx];
            }
        }
        if active_weight <= 0.0 {
            break;
        }
        let mut consumed = 0.0;
        let mut capped_any = false;
        for (idx, col) in cols.iter().enumerate() {
            let has_room = col.max_w.is_none_or(|max_w| widths[idx] + 1e-6 < max_w);
            if !has_room || weights[idx] <= 0.0 {
                continue;
            }
            let share = remaining * (weights[idx] / active_weight);
            if let Some(max_w) = col.max_w {
                let headroom = (max_w - widths[idx]).max(0.0);
                if share >= headroom {
                    widths[idx] = max_w;
                    consumed += headroom;
                    capped_any = true;
                    continue;
                }
            }
            widths[idx] += share;
            consumed += share;
        }
        remaining = (remaining - consumed).max(0.0);
        if !capped_any {
            break;
        }
    }
    remaining
}

fn build_fitted_columns(cols: &[NormalizedColumn<'_>], widths: &[f64]) -> Vec<FittedListColumn> {
    let refs: Vec<&NormalizedColumn<'_>> = cols.iter().collect();
    build_fitted_columns_refs(&refs, widths)
}

fn build_fitted_columns_refs(
    cols: &[&NormalizedColumn<'_>],
    widths: &[f64],
) -> Vec<FittedListColumn> {
    cols.iter()
        .zip(widths.iter())
        .map(|(col, &width_pt)| FittedListColumn {
            field_key: col.spec.field_key.clone(),
            label: col.label.clone(),
            width_pt,
            min_width_pt: col.min_w,
            max_width_pt: col.max_w,
            sortable: col.spec.sortable,
            is_title: col.is_title,
            compact_priority: col.spec.compact_priority,
        })
        .collect()
}

/// Direct drop-in Rust equivalent of Swift's `ListColumnWidthFitter.fittedWidths(for:paneWidth:availableWidth:)`.
/// Fits `columns` inside `available_width_pt` without discarding user-resized ratios on narrow panes.
pub fn fitted_widths_for_list_columns(
    columns: &[ListColumnSpec],
    pane_width_pt: f64,
    available_width_pt: f64,
) -> Vec<f64> {
    if columns.is_empty() {
        return Vec::new();
    }
    let available = sanitize_non_negative_f64(available_width_pt);
    let pane = sanitize_non_negative_f64(pane_width_pt);
    let mins: Vec<f64> = columns
        .iter()
        .map(|c| {
            if c.min_width.is_finite() && c.min_width > 0.0 {
                c.min_width
            } else {
                MIN_COLUMN_WIDTH_FLOOR_PT
            }
        })
        .collect();
    let preferred: Vec<f64> = columns
        .iter()
        .zip(mins.iter())
        .map(|(c, &min_w)| {
            if c.width.is_finite() {
                c.width.max(min_w)
            } else {
                min_w
            }
        })
        .collect();
    let total_preferred: f64 = preferred.iter().sum();
    if total_preferred <= available || available <= 0.0 {
        return preferred;
    }

    let total_min: f64 = mins.iter().sum();
    let fitted = total_preferred.min(total_min.max(pane));
    if fitted <= 0.0 {
        return vec![0.0; columns.len()];
    }
    let scale = available / fitted;
    let fraction = if total_preferred > total_min {
        ((fitted - total_min) / (total_preferred - total_min)).clamp(0.0, 1.0)
    } else {
        0.0
    };
    mins.iter()
        .zip(preferred.iter())
        .map(|(&min_w, &pref_w)| (min_w + (pref_w - min_w) * fraction) * scale)
        .collect()
}

/// Normalize and validate saved per-column width overrides against `columns`:
/// drops unknown keys, rejects non-finite/non-positive values, and clamps to `[min, max]`.
pub fn normalize_saved_column_widths(
    columns: &[ColumnSpec],
    saved_widths: &BTreeMap<String, f64>,
) -> BTreeMap<String, f64> {
    let mut normalized = BTreeMap::new();
    for col in columns {
        let Some(&raw) = saved_widths.get(&col.field_key) else {
            continue;
        };
        if !raw.is_finite() || raw <= 0.0 {
            continue;
        }
        let min_w = if col.min_width_pt.is_finite() && col.min_width_pt > 0.0 {
            col.min_width_pt
        } else {
            MIN_COLUMN_WIDTH_FLOOR_PT
        };
        let max_w = col
            .max_width_pt
            .filter(|v| v.is_finite() && *v > 0.0)
            .map(|v| v.max(min_w));
        normalized.insert(col.field_key.clone(), clamp_column_width(raw, min_w, max_w));
    }
    normalized
}

/// Normalize persisted `ListColumnPreferences`: deduplicate keys, sanitize widths,
/// humanize raw/blank labels, and optionally filter to an allowlist of field keys.
pub fn normalize_list_column_preferences(
    prefs: &ListColumnPreferences,
    allowed_fields: Option<&[String]>,
) -> ListColumnPreferences {
    let allowed: Option<BTreeSet<&str>> =
        allowed_fields.map(|fields| fields.iter().map(String::as_str).collect());
    let mut seen = BTreeSet::new();
    let mut columns = Vec::with_capacity(prefs.columns.len());

    for col in &prefs.columns {
        let key = col.field_key.trim();
        if key.is_empty() {
            continue;
        }
        if let Some(allow) = &allowed
            && !allow.contains(key)
        {
            continue;
        }
        if !seen.insert(key.to_owned()) {
            continue;
        }
        let min_width = if col.min_width.is_finite() && col.min_width >= MIN_COLUMN_WIDTH_FLOOR_PT {
            col.min_width
        } else {
            MIN_COLUMN_WIDTH_FLOOR_PT
        };
        let width = if col.width.is_finite() {
            col.width.max(min_width)
        } else {
            min_width
        };
        let label = if col.label.trim().is_empty() || col.label.contains('.') {
            humanize_field_label(key).label
        } else {
            col.label.trim().to_owned()
        };
        columns.push(ListColumnSpec {
            field_key: key.to_owned(),
            label,
            width,
            min_width,
            sortable: col.sortable,
            compact_priority: col.compact_priority,
        });
    }

    ListColumnPreferences { columns }
}

/// Merge visible column resizes and reorderings back into the full `ListColumnPreferences`
/// so editing in compact mode NEVER deletes hidden/overflowed columns.
pub fn merge_visible_column_edits(
    base: &ListColumnPreferences,
    visible_order: &[String],
    resized_widths: &BTreeMap<String, f64>,
) -> ListColumnPreferences {
    let normalized_base = normalize_list_column_preferences(base, None);
    let mut by_key: BTreeMap<String, ListColumnSpec> = normalized_base
        .columns
        .iter()
        .cloned()
        .map(|mut col| {
            if let Some(&next_w) = resized_widths.get(&col.field_key)
                && next_w.is_finite()
                && next_w > 0.0
            {
                col.width = next_w.max(col.min_width);
            }
            (col.field_key.clone(), col)
        })
        .collect();

    let mut merged = Vec::with_capacity(normalized_base.columns.len());
    for key in visible_order {
        if let Some(col) = by_key.remove(key) {
            merged.push(col);
        }
    }
    // Preserve overflowed/hidden columns in their original relative order.
    for col in &normalized_base.columns {
        if let Some(remaining) = by_key.remove(&col.field_key) {
            merged.push(remaining);
        }
    }
    ListColumnPreferences { columns: merged }
}

// ============================================================================
// 4. Pagination & Bounded Deep-Directory Restore Helpers
// ============================================================================

/// Decide whether the virtualized list/gallery viewport should prefetch the next page.
///
/// `viewport_end_index` is the trailing visible row index in the currently resident
/// slice of length `loaded_count`. Returns `true` when not already in flight, more
/// pages remain, `total_hint` (if known) has not already been reached, and
/// `viewport_end_index + prefetch_threshold >= loaded_count`.
pub fn should_fetch_next_page(
    loaded_count: usize,
    total_hint: Option<u64>,
    viewport_end_index: usize,
    prefetch_threshold: usize,
    in_flight: bool,
    has_more: bool,
) -> bool {
    if in_flight || !has_more || loaded_count == 0 {
        return false;
    }
    if let Some(total) = total_hint
        && (total == 0 || (loaded_count as u64) >= total)
    {
        return false;
    }
    viewport_end_index.saturating_add(prefetch_threshold) >= loaded_count
}

/// Decide whether the virtualized list/gallery viewport should prefetch the previous
/// evicted page in a bounded sliding window.
pub fn should_fetch_prev_page(
    viewport_start_index: usize,
    prefetch_threshold: usize,
    in_flight: bool,
    has_previous: bool,
) -> bool {
    if in_flight || !has_previous {
        return false;
    }
    viewport_start_index <= prefetch_threshold
}

/// Outcome classification for `plan_bounded_directory_restore`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectoryRestoreOutcome {
    /// Every requested segment was valid and fit within `max_depth`.
    Exact,
    /// Every requested segment was valid, but depth exceeded `max_depth` and was clamped.
    TruncatedToDepth,
    /// An empty, traversal (`..`/`.`), separator, or control-char segment was rejected;
    /// restoration stops deterministically at the deepest valid ancestor before it.
    RejectedInvalidSegment,
}

/// Deterministic, bounded plan for progressively restoring a deep directory path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryRestorePlan {
    pub outcome: DirectoryRestoreOutcome,
    /// Validated, depth-bounded segments to open sequentially from the mount root.
    pub resolved_segments: Vec<String>,
    /// Cumulative ancestor prefix steps (`[[s0], [s0, s1], ...]`) to hydrate in order.
    pub restore_steps: Vec<Vec<String>>,
    /// Deterministic fallback ancestor path to land on if the deepest segment fails
    /// or was truncated/rejected (`[]` denotes mount root).
    pub fallback_ancestor: Vec<String>,
    /// Effective depth cap applied (`min(max_depth, MAX_DIRECTORY_RESTORE_DEPTH)`).
    pub max_depth_applied: usize,
    /// Count of trailing input segments not restored due to depth truncation or rejection.
    pub dropped_segment_count: usize,
    /// Human-readable reason for the first rejected segment, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejected_reason: Option<String>,
}

impl DirectoryRestorePlan {
    /// Compute the deterministic surviving ancestor if directory hydration fails
    /// at zero-based step `failed_depth` (e.g. a previously saved subfolder was deleted).
    pub fn fallback_after_missing(&self, failed_depth: usize) -> Vec<String> {
        let keep = failed_depth.min(self.resolved_segments.len());
        self.resolved_segments[..keep].to_vec()
    }
}

fn validate_directory_segment(segment: &str) -> Result<(), &'static str> {
    if segment.is_empty() || segment.trim().is_empty() {
        return Err("empty directory segment is not allowed");
    }
    if segment == ".." {
        return Err("parent traversal segment `..` is not allowed");
    }
    if segment == "." {
        return Err("current-directory segment `.` is not allowed");
    }
    if segment.contains('/') || segment.contains('\\') {
        return Err("path separator inside directory segment is not allowed");
    }
    if segment.contains('\0') || segment.chars().any(char::is_control) {
        return Err("control character inside directory segment is not allowed");
    }
    Ok(())
}

/// Build a bounded, traversal-safe directory restore plan with deterministic ancestor fallback.
pub fn plan_bounded_directory_restore(
    target_segments: &[String],
    max_depth: usize,
) -> DirectoryRestorePlan {
    let max_depth_applied = max_depth.min(MAX_DIRECTORY_RESTORE_DEPTH);
    let mut resolved_segments = Vec::new();
    let mut rejected_reason: Option<String> = None;
    let mut truncated = false;

    for segment in target_segments {
        if let Err(reason) = validate_directory_segment(segment) {
            rejected_reason = Some(reason.to_owned());
            break;
        }
        if resolved_segments.len() < max_depth_applied {
            resolved_segments.push(segment.clone());
        } else {
            truncated = true;
        }
    }

    let restore_steps: Vec<Vec<String>> = (1..=resolved_segments.len())
        .map(|len| resolved_segments[..len].to_vec())
        .collect();
    let dropped_segment_count = target_segments
        .len()
        .saturating_sub(resolved_segments.len());

    let outcome = if rejected_reason.is_some() {
        DirectoryRestoreOutcome::RejectedInvalidSegment
    } else if truncated {
        DirectoryRestoreOutcome::TruncatedToDepth
    } else {
        DirectoryRestoreOutcome::Exact
    };

    let fallback_ancestor = match outcome {
        DirectoryRestoreOutcome::Exact => {
            if resolved_segments.len() > 1 {
                resolved_segments[..resolved_segments.len() - 1].to_vec()
            } else {
                Vec::new()
            }
        }
        DirectoryRestoreOutcome::TruncatedToDepth
        | DirectoryRestoreOutcome::RejectedInvalidSegment => resolved_segments.clone(),
    };

    DirectoryRestorePlan {
        outcome,
        resolved_segments,
        restore_steps,
        fallback_ancestor,
        max_depth_applied,
        dropped_segment_count,
        rejected_reason,
    }
}

// ============================================================================
// 5. Quick Filter Presets & Save-As ViewSpec Builder
// ============================================================================

/// Built-in quick filter predicate kinds offered alongside the view search bar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuickFilterPredicateKind {
    Unrated,
    Rated4Plus,
    Rated5,
    VideosOnly,
    ImagesOnly,
    ComicsOnly,
    Recent7Days,
}

/// Quick filter chip descriptor rendered identically across Web, Electron, and Mac Catalyst.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuickFilterChip {
    pub id: String,
    pub label: String,
    pub predicate_kind: QuickFilterPredicateKind,
}

/// Canonical ordered list of built-in quick filter chips.
pub fn default_quick_filter_chips() -> Vec<QuickFilterChip> {
    vec![
        QuickFilterChip {
            id: "unrated".into(),
            label: "Unrated".into(),
            predicate_kind: QuickFilterPredicateKind::Unrated,
        },
        QuickFilterChip {
            id: "rated_4_plus".into(),
            label: "4★ & Up".into(),
            predicate_kind: QuickFilterPredicateKind::Rated4Plus,
        },
        QuickFilterChip {
            id: "rated_5".into(),
            label: "5★ Only".into(),
            predicate_kind: QuickFilterPredicateKind::Rated5,
        },
        QuickFilterChip {
            id: "videos_only".into(),
            label: "Videos".into(),
            predicate_kind: QuickFilterPredicateKind::VideosOnly,
        },
        QuickFilterChip {
            id: "images_only".into(),
            label: "Images".into(),
            predicate_kind: QuickFilterPredicateKind::ImagesOnly,
        },
        QuickFilterChip {
            id: "comics_only".into(),
            label: "Comics".into(),
            predicate_kind: QuickFilterPredicateKind::ComicsOnly,
        },
        QuickFilterChip {
            id: "recent_7_days".into(),
            label: "Last 7 Days".into(),
            predicate_kind: QuickFilterPredicateKind::Recent7Days,
        },
    ]
}

/// Return only the quick filter chips whose predicates are valid for `source`.
pub fn quick_filter_chips_for_source(source: ViewSourceKind) -> Vec<QuickFilterChip> {
    default_quick_filter_chips()
        .into_iter()
        .filter(|chip| {
            quick_filter_predicate_for_source(chip.predicate_kind, source, "UTC", SEVEN_DAYS_MS)
                .is_some()
        })
        .collect()
}

fn quick_filter_predicate_for_source(
    kind: QuickFilterPredicateKind,
    source: ViewSourceKind,
    timezone: &str,
    now_ms: i64,
) -> Option<AppPredicate> {
    let rating_field = match source {
        ViewSourceKind::Works | ViewSourceKind::Similar => Some("work.rating100"),
        ViewSourceKind::Directory => Some("dir.rating100"),
        ViewSourceKind::Search => Some("search.rating100"),
        _ => None,
    };

    match kind {
        QuickFilterPredicateKind::Unrated => rating_field.map(AppPredicate::missing),
        QuickFilterPredicateKind::Rated4Plus => rating_field
            .map(|field| AppPredicate::field(field, FieldOp::Gte, serde_json::Value::from(80_i64))),
        QuickFilterPredicateKind::Rated5 => rating_field.map(|field| {
            AppPredicate::field(field, FieldOp::Gte, serde_json::Value::from(100_i64))
        }),
        QuickFilterPredicateKind::VideosOnly => match source {
            ViewSourceKind::Works => Some(AppPredicate::field(
                "work.hasVideo",
                FieldOp::Eq,
                serde_json::Value::Bool(true),
            )),
            ViewSourceKind::Directory => Some(AppPredicate::field(
                "dir.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("video".into()),
            )),
            ViewSourceKind::Similar => Some(AppPredicate::field(
                "mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("video".into()),
            )),
            ViewSourceKind::Search => Some(AppPredicate::field(
                "search.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("video".into()),
            )),
            ViewSourceKind::JobTargets => Some(AppPredicate::field(
                "target.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("video".into()),
            )),
            _ => None,
        },
        QuickFilterPredicateKind::ImagesOnly => match source {
            ViewSourceKind::Works => Some(AppPredicate::all(vec![
                AppPredicate::field("work.hasImage", FieldOp::Eq, serde_json::Value::Bool(true)),
                AppPredicate::field("work.hasVideo", FieldOp::Eq, serde_json::Value::Bool(false)),
            ])),
            ViewSourceKind::Directory => Some(AppPredicate::field(
                "dir.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("image".into()),
            )),
            ViewSourceKind::Similar => Some(AppPredicate::field(
                "mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("image".into()),
            )),
            ViewSourceKind::Search => Some(AppPredicate::field(
                "search.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("image".into()),
            )),
            ViewSourceKind::JobTargets => Some(AppPredicate::field(
                "target.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("image".into()),
            )),
            _ => None,
        },
        QuickFilterPredicateKind::ComicsOnly => match source {
            ViewSourceKind::Works => Some(AppPredicate::any(vec![
                AppPredicate::field(
                    "work.tags",
                    FieldOp::Contains,
                    serde_json::Value::String("comic".into()),
                ),
                AppPredicate::all(vec![
                    AppPredicate::field(
                        "work.hasImage",
                        FieldOp::Eq,
                        serde_json::Value::Bool(true),
                    ),
                    AppPredicate::field(
                        "work.hasVideo",
                        FieldOp::Eq,
                        serde_json::Value::Bool(false),
                    ),
                    AppPredicate::field(
                        "work.mediaCount",
                        FieldOp::Gte,
                        serde_json::Value::from(2_i64),
                    ),
                ]),
            ])),
            ViewSourceKind::Directory => Some(AppPredicate::field(
                "dir.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("comic".into()),
            )),
            ViewSourceKind::Similar => Some(AppPredicate::field(
                "mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("comic".into()),
            )),
            ViewSourceKind::Search => Some(AppPredicate::field(
                "search.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("comic".into()),
            )),
            ViewSourceKind::JobTargets => Some(AppPredicate::field(
                "target.mediaKind",
                FieldOp::Eq,
                serde_json::Value::String("comic".into()),
            )),
            _ => None,
        },
        QuickFilterPredicateKind::Recent7Days => {
            let timestamp_field = match source {
                ViewSourceKind::Works => Some("work.latestImport"),
                ViewSourceKind::Directory => Some("dir.mtime"),
                ViewSourceKind::Similar => Some("file.latestImport"),
                ViewSourceKind::Items => Some("item.recordModified"),
                ViewSourceKind::Jobs => Some("job.createdAt"),
                ViewSourceKind::Subscriptions => Some("history.lastRunAt"),
                _ => None,
            }?;
            let cutoff_ms = now_ms.saturating_sub(SEVEN_DAYS_MS);
            let candidate = TimeRangePredicate {
                field: timestamp_field.to_owned(),
                timezone: timezone.to_owned(),
                start: Some(TimeBound::InstantMs { value: cutoff_ms }),
                end: None,
            };
            let resolved = if candidate.resolve_bounds().is_ok() {
                candidate
            } else {
                TimeRangePredicate {
                    field: timestamp_field.to_owned(),
                    timezone: "UTC".to_owned(),
                    start: Some(TimeBound::InstantMs { value: cutoff_ms }),
                    end: None,
                }
            };
            Some(AppPredicate::time_range(resolved))
        }
    }
}

/// Apply active quick filter chips to `base`, optionally preparing a mount-stripped
/// Save-As `ViewSpec` with `save_as_title`. Uses the portable wall clock for `Recent7Days`.
pub fn apply_quick_filters_to_view_spec(
    base: &ViewSpec,
    active_chip_ids: &[String],
    save_as_title: Option<&str>,
) -> ViewSpec {
    let now_ms = default_portable_unix_ms()
        .and_then(|ms| i64::try_from(ms).ok())
        .unwrap_or(SEVEN_DAYS_MS);
    apply_quick_filters_to_view_spec_at(base, active_chip_ids, save_as_title, now_ms)
}

/// Deterministic variant of [`apply_quick_filters_to_view_spec`] taking an explicit
/// `now_ms` UTC epoch timestamp for `Recent7Days` calculations.
pub fn apply_quick_filters_to_view_spec_at(
    base: &ViewSpec,
    active_chip_ids: &[String],
    save_as_title: Option<&str>,
    now_ms: i64,
) -> ViewSpec {
    let mut spec = base.clone();
    let source = spec.source.kind();
    let timezone = spec
        .query
        .group_tz
        .as_deref()
        .filter(|tz| !tz.trim().is_empty())
        .unwrap_or("UTC");

    let catalog = default_quick_filter_chips();
    let mut seen_ids = BTreeSet::new();
    let mut clauses = Vec::new();

    if let Some(existing) = spec.query.predicate.take() {
        push_flattened_all(&mut clauses, existing);
    }

    for raw_id in active_chip_ids {
        let id = raw_id.trim();
        if id.is_empty() || !seen_ids.insert(id.to_owned()) {
            continue;
        }
        let Some(chip) = catalog.iter().find(|c| c.id == id) else {
            continue;
        };
        if let Some(pred) =
            quick_filter_predicate_for_source(chip.predicate_kind, source, timezone, now_ms)
        {
            push_flattened_all(&mut clauses, pred);
        }
    }

    spec.query.predicate = match clauses.len() {
        0 => None,
        1 => clauses.pop(),
        _ => Some(AppPredicate::all(clauses)),
    };

    if let Some(raw_title) = save_as_title {
        let clean: String = raw_title
            .chars()
            .filter(|ch| !ch.is_control() && *ch != '\0')
            .collect();
        let trimmed = clean.trim();
        if !trimmed.is_empty() {
            spec.name = truncate_utf8_bytes(trimmed, 256);
        }
        // Save-As ALWAYS strips directory mounts so filtered copies never republish mounts.
        spec.mount = None;
    }

    spec
}

fn push_flattened_all(out: &mut Vec<AppPredicate>, pred: AppPredicate) {
    match pred {
        AppPredicate::All(all) => {
            for child in all.all {
                push_flattened_all(out, child);
            }
        }
        single => {
            if !out.contains(&single) {
                out.push(single);
            }
        }
    }
}

fn truncate_utf8_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].trim_end().to_owned()
}

// ============================================================================
// 6. Media-Kind Adaptive Stage Action Set
// ============================================================================

/// Available still-image and page zoom controls on the Media Stage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StillZoomAction {
    FitToWindow,
    ActualSize100,
    ZoomIn,
    ZoomOut,
    ResetZoom,
}

/// Available page navigation and reading-mode controls for comics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComicControlAction {
    PreviousPage,
    NextPage,
    ToggleSpreadMode,
    ToggleReadingDirection,
}

/// Authoritative control visibility and HUD behavior for the Media Stage by `MediaItemKind`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaStageControlsSpec {
    pub media_kind: MediaItemKind,
    pub is_fullscreen: bool,
    pub show_playback_transport: bool,
    pub show_timeline_scrubber: bool,
    pub show_audio_controls: bool,
    pub show_still_zoom_controls: bool,
    pub show_comic_page_controls: bool,
    pub show_top_rating_stars: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hud_auto_hide_ms: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub still_zoom_actions: Vec<StillZoomAction>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub comic_actions: Vec<ComicControlAction>,
    pub supports_double_click_maximize: bool,
}

/// Compute the media-kind adaptive stage control matrix shared across Web, Electron, and Mac.
pub fn media_stage_controls_for_kind(
    kind: MediaItemKind,
    is_fullscreen: bool,
    can_rate: bool,
) -> MediaStageControlsSpec {
    let default_zoom = || {
        vec![
            StillZoomAction::FitToWindow,
            StillZoomAction::ActualSize100,
            StillZoomAction::ZoomIn,
            StillZoomAction::ZoomOut,
            StillZoomAction::ResetZoom,
        ]
    };
    let default_comic = || {
        vec![
            ComicControlAction::PreviousPage,
            ComicControlAction::NextPage,
            ComicControlAction::ToggleSpreadMode,
            ComicControlAction::ToggleReadingDirection,
        ]
    };

    match kind {
        MediaItemKind::Video | MediaItemKind::Audio => MediaStageControlsSpec {
            media_kind: kind,
            is_fullscreen,
            show_playback_transport: true,
            show_timeline_scrubber: true,
            show_audio_controls: true,
            show_still_zoom_controls: false,
            show_comic_page_controls: false,
            show_top_rating_stars: can_rate,
            hud_auto_hide_ms: Some(DEFAULT_HUD_AUTO_HIDE_MS),
            still_zoom_actions: Vec::new(),
            comic_actions: Vec::new(),
            supports_double_click_maximize: true,
        },
        MediaItemKind::Image => MediaStageControlsSpec {
            media_kind: kind,
            is_fullscreen,
            show_playback_transport: false,
            show_timeline_scrubber: false,
            show_audio_controls: false,
            show_still_zoom_controls: true,
            show_comic_page_controls: false,
            show_top_rating_stars: can_rate,
            hud_auto_hide_ms: Some(DEFAULT_HUD_AUTO_HIDE_MS),
            still_zoom_actions: default_zoom(),
            comic_actions: Vec::new(),
            supports_double_click_maximize: true,
        },
        MediaItemKind::Comic => MediaStageControlsSpec {
            media_kind: kind,
            is_fullscreen,
            show_playback_transport: false,
            show_timeline_scrubber: false,
            show_audio_controls: false,
            show_still_zoom_controls: true,
            show_comic_page_controls: true,
            show_top_rating_stars: can_rate,
            hud_auto_hide_ms: is_fullscreen.then_some(DEFAULT_HUD_AUTO_HIDE_MS),
            still_zoom_actions: default_zoom(),
            comic_actions: default_comic(),
            supports_double_click_maximize: true,
        },
        MediaItemKind::Other => MediaStageControlsSpec {
            media_kind: kind,
            is_fullscreen,
            show_playback_transport: false,
            show_timeline_scrubber: false,
            show_audio_controls: false,
            show_still_zoom_controls: false,
            show_comic_page_controls: false,
            show_top_rating_stars: can_rate,
            hud_auto_hide_ms: is_fullscreen.then_some(DEFAULT_HUD_AUTO_HIDE_MS),
            still_zoom_actions: Vec::new(),
            comic_actions: Vec::new(),
            supports_double_click_maximize: true,
        },
    }
}

// ============================================================================
// 7. Unified Rating Target Freeze Helper
// ============================================================================

/// Inputs captured at the moment a user initiates a rating action (before any async
/// dispatch or subsequent selection change).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RatingTargetFreezeRequest {
    pub work_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::item_version_serde::option"
    )]
    pub expected_version: Option<ItemVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_rating100: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_title: Option<String>,
    pub input: WorkRatingInput,
    /// When true, clicking the already-selected star toggles to `Clear`.
    #[serde(default)]
    pub toggle_clear_on_same_star: bool,
    #[serde(default)]
    pub active_filter_may_exclude: bool,
    #[serde(default = "default_true")]
    pub can_write_rating: bool,
    #[serde(default)]
    pub read_only_ceiling: bool,
    #[serde(default)]
    pub rating_locked: bool,
}

/// Authoritative frozen rating target owned by Rust so changing selection mid-flight
/// can NEVER redirect a rating mutation or Undo banner to a newly selected Work.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenRatingTarget {
    pub work_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_id: Option<String>,
    #[serde(with = "crate::item_version_serde")]
    pub expected_version: ItemVersion,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_rating100: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_rating100: Option<i64>,
    pub work_title: String,
    pub action_key: String,
    pub effective_input: WorkRatingInput,
    pub active_filter_may_exclude: bool,
    pub is_noop: bool,
}

impl FrozenRatingTarget {
    /// Convert this frozen target into an authoritative `ActionIntent::RateWork`.
    pub fn to_action_intent(&self, command_id: impl Into<String>) -> ActionIntent {
        ActionIntent::RateWork {
            command_id: command_id.into(),
            work_id: self.work_id.clone(),
            binding_id: self.binding_id.clone(),
            expected_version: Some(self.expected_version.clone()),
            previous_rating100: self.previous_rating100,
            input: self.effective_input,
            active_filter_may_exclude: self.active_filter_may_exclude,
        }
    }

    /// Convert this frozen target into an `InspectorSession`-compatible `FrozenWriteTarget`.
    pub fn to_frozen_write_target(&self) -> FrozenWriteTarget {
        let params = match self.effective_input {
            WorkRatingInput::Stars { stars } => serde_json::json!({
                "stars": stars,
                "active_filter_may_exclude": self.active_filter_may_exclude,
            }),
            WorkRatingInput::Clear => serde_json::json!({
                "clear": true,
                "active_filter_may_exclude": self.active_filter_may_exclude,
            }),
            WorkRatingInput::Exact { rating100 } => serde_json::json!({
                "rating100": rating100,
                "active_filter_may_exclude": self.active_filter_may_exclude,
            }),
        };
        FrozenWriteTarget {
            previous_rating100: self.previous_rating100,
            target_id: self.work_id.clone(),
            binding_id: self.binding_id.clone(),
            expected_version: Some(self.expected_version.clone()),
            action_key: self.action_key.clone(),
            params,
        }
    }

    /// Build the titled Undo toast presentation bound to this frozen Work.
    pub fn undo_preview(&self) -> UndoToastPresentation {
        format_undo_summary(
            &self.action_key,
            Some(&self.work_title),
            self.target_rating100,
        )
    }
}

/// Validate permissions, OCC version presence, and rating bounds, then freeze the
/// target Work identity, version, previous rating, sanitized title, and action key.
pub fn freeze_rating_target(
    request: &RatingTargetFreezeRequest,
) -> Result<FrozenRatingTarget, UiError> {
    if request.read_only_ceiling {
        return Err(UiError::permission_denied(
            "read-only mode: rating writes are disabled",
        ));
    }
    if !request.can_write_rating {
        return Err(UiError::permission_denied(
            "rating writes are unavailable in this session",
        ));
    }
    if request.rating_locked {
        return Err(UiError::failed_precondition("rating field is locked"));
    }

    let work_id = request.work_id.trim();
    if work_id.is_empty() {
        return Err(UiError::failed_precondition("no Work target selected"));
    }

    let expected_version = match &request.expected_version {
        Some(version) if !version.is_empty() => version.clone(),
        _ => {
            return Err(UiError::failed_precondition(
                "authoritative item version is not loaded for rating write",
            ));
        }
    };

    let mut effective_input = match request.input {
        WorkRatingInput::Stars { stars: 0 } => WorkRatingInput::Clear,
        other => other,
    };

    // Validate bounds strictly via `WorkRatingInput::target_rating100`.
    let initial_target = effective_input.target_rating100()?;

    if request.toggle_clear_on_same_star
        && matches!(effective_input, WorkRatingInput::Stars { .. })
        && request.previous_rating100 == initial_target
    {
        effective_input = WorkRatingInput::Clear;
    }

    let target_rating100 = effective_input.target_rating100()?;
    let action_key = match effective_input {
        WorkRatingInput::Clear => "work.clearRating".to_owned(),
        WorkRatingInput::Stars { .. } | WorkRatingInput::Exact { .. } => "work.rate".to_owned(),
    };
    let work_title = sanitize_entity_title(request.work_title.as_deref());
    let binding_id = request
        .binding_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let is_noop = target_rating100 == request.previous_rating100;

    Ok(FrozenRatingTarget {
        work_id: work_id.to_owned(),
        binding_id,
        expected_version,
        previous_rating100: request.previous_rating100,
        target_rating100,
        work_title,
        action_key,
        effective_input,
        active_filter_may_exclude: request.active_filter_may_exclude,
        is_noop,
    })
}

/// Convenience helper freezing the currently resolved Work in an `InspectorSnapshot`.
pub fn freeze_rating_target_from_inspector(
    snapshot: &InspectorSnapshot,
    input: WorkRatingInput,
    can_write_rating: bool,
    read_only_ceiling: bool,
    toggle_clear_on_same_star: bool,
    active_filter_may_exclude: bool,
) -> Result<FrozenRatingTarget, UiError> {
    let Some(detail) = &snapshot.detail else {
        return Err(UiError::failed_precondition(
            "inspector detail is not loaded",
        ));
    };
    if !snapshot.can_rate {
        let reason = snapshot
            .rating_disabled_reason
            .as_deref()
            .map(humanize_rating_disabled_reason)
            .unwrap_or("selected item cannot be rated");
        return Err(UiError::failed_precondition(reason));
    }
    let work_id = snapshot
        .resolved_work_id
        .as_deref()
        .or_else(|| detail.disambiguation.resolved_work_id())
        .unwrap_or_default()
        .to_owned();
    let rating_locked = detail.locked_fields.iter().any(|f| f == "rating100");
    let request = RatingTargetFreezeRequest {
        work_id,
        binding_id: snapshot.resolved_binding_id.clone().or_else(|| {
            detail
                .disambiguation
                .resolved_binding_id()
                .map(str::to_owned)
        }),
        expected_version: detail.expected_version.clone(),
        previous_rating100: detail.rating100,
        work_title: Some(detail.title.clone()),
        input,
        toggle_clear_on_same_star,
        active_filter_may_exclude,
        can_write_rating,
        read_only_ceiling,
        rating_locked,
    };
    freeze_rating_target(&request)
}

/// Convenience helper freezing a `ViewRow`'s Work target at the moment of an inline
/// list or gallery star click.
pub fn freeze_rating_target_from_view_row(
    row: &ViewRow,
    input: WorkRatingInput,
    can_write_rating: bool,
    read_only_ceiling: bool,
    toggle_clear_on_same_star: bool,
    active_filter_may_exclude: bool,
) -> Result<FrozenRatingTarget, UiError> {
    let Some(work_id) = row.work_id.clone() else {
        return Err(UiError::failed_precondition(
            "row is not bound to a rateable Work",
        ));
    };
    let request = RatingTargetFreezeRequest {
        work_id,
        binding_id: row.binding.as_ref().and_then(|b| b.binding_id.clone()),
        expected_version: row.work_version.clone(),
        previous_rating100: row.current_rating100,
        work_title: Some(row.title.clone()),
        input,
        toggle_clear_on_same_star,
        active_filter_may_exclude,
        can_write_rating,
        read_only_ceiling,
        rating_locked: false,
    };
    freeze_rating_target(&request)
}

// ============================================================================
// 8. `⌘K` Command Palette Catalog & Fuzzy Filter
// ============================================================================

/// Display section grouping for `⌘K` command palette entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandPaletteCategory {
    Views,
    Tabs,
    QuickFilters,
    Layout,
    Rating,
    Media,
    Editing,
    Management,
}

impl CommandPaletteCategory {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Views => "Views",
            Self::Tabs => "Tabs",
            Self::QuickFilters => "Quick Filters",
            Self::Layout => "Layout",
            Self::Rating => "Rating",
            Self::Media => "Media",
            Self::Editing => "View Editor",
            Self::Management => "Management",
        }
    }
}

/// Top-level operational/management destinations navigable from `⌘K`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagementSurfaceKind {
    Subscriptions,
    Routes,
    Jobs,
    ConnectionStatus,
}

/// Typed command payload dispatched when the user activates a palette entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandPaletteActionKind {
    OpenView { view_id: String },
    SwitchTab { tab_id: String },
    ToggleQuickFilter { chip_id: String },
    ClearQuickFilters,
    ToggleInspector,
    SplitPane,
    ClosePane,
    CloseTab,
    UndoLastRating,
    RateSelectedWork { stars: u8 },
    ClearSelectedWorkRating,
    MediaPlayPause,
    MediaToggleMute,
    MediaNextItem,
    MediaPreviousItem,
    MediaToggleFullscreen,
    OpenViewEditor,
    CreateNewView,
    SaveFilteredViewAs,
    OpenManagementSurface { surface: ManagementSurfaceKind },
}

/// One searchable, capability-gated command surfaced in the `⌘K` palette.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandPaletteEntry {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
    pub category: CommandPaletteCategory,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shortcut_hint: Option<String>,
    pub action_kind: CommandPaletteActionKind,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disabled_reason: Option<String>,
}

/// Lightweight view descriptor passed into `CommandPaletteContext`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandPaletteViewItem {
    pub view_id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subtitle: Option<String>,
}

/// Lightweight tab descriptor passed into `CommandPaletteContext`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandPaletteTabItem {
    pub tab_id: String,
    pub title: String,
    #[serde(default)]
    pub is_active: bool,
    #[serde(default)]
    pub is_pinned: bool,
}

/// Live workspace snapshot inputs driving `build_command_palette`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommandPaletteContext {
    pub capabilities: Capabilities,
    #[serde(default)]
    pub read_only_ceiling: bool,
    #[serde(default)]
    pub views: Vec<CommandPaletteViewItem>,
    #[serde(default)]
    pub tabs: Vec<CommandPaletteTabItem>,
    #[serde(default)]
    pub active_quick_filter_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_view_source: Option<ViewSourceKind>,
    #[serde(default)]
    pub inspector_open: bool,
    #[serde(default)]
    pub can_split_pane: bool,
    #[serde(default)]
    pub can_close_pane: bool,
    #[serde(default)]
    pub can_close_active_tab: bool,
    #[serde(default)]
    pub has_undo_available: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_target_title: Option<String>,
    #[serde(default)]
    pub has_selected_rateable_work: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_work_title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rating_disabled_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_media_kind: Option<MediaItemKind>,
    #[serde(default)]
    pub media_is_playing: bool,
    #[serde(default)]
    pub media_is_muted: bool,
    #[serde(default)]
    pub can_edit_active_view: bool,
}

/// Build the capability-gated `⌘K` command palette catalog and rank entries
/// deterministically against `query` using multi-token fuzzy matching.
pub fn build_command_palette(ctx: &CommandPaletteContext, query: &str) -> Vec<CommandPaletteEntry> {
    let entries = build_full_palette_catalog(ctx);
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return entries;
    }

    let tokens: Vec<String> = trimmed
        .split_whitespace()
        .map(|tok| tok.to_ascii_lowercase())
        .collect();
    let full_query_lower = trimmed.to_ascii_lowercase();

    let mut scored: Vec<(i32, usize, CommandPaletteEntry)> = entries
        .into_iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let score = score_palette_entry(&entry, &full_query_lower, &tokens)?;
            Some((score, index, entry))
        })
        .collect();

    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    scored.into_iter().map(|(_, _, entry)| entry).collect()
}

fn build_full_palette_catalog(ctx: &CommandPaletteContext) -> Vec<CommandPaletteEntry> {
    let mut entries = Vec::new();
    let has_library_read = ctx.capabilities.local_library || ctx.capabilities.remote_media;
    let has_library_write = ctx.capabilities.local_library && !ctx.read_only_ceiling;
    let has_management = ctx.capabilities.local_management || ctx.capabilities.remote_management;

    let write_disabled_reason = || -> String {
        if ctx.read_only_ceiling {
            "Read-only mode active".to_owned()
        } else {
            "Library writes are unavailable".to_owned()
        }
    };

    // 1. Views
    for view in &ctx.views {
        let title = sanitize_entity_title(Some(&view.title));
        entries.push(CommandPaletteEntry {
            id: format!("view:{}", view.view_id),
            title: format!("Open View: {title}"),
            subtitle: view
                .subtitle
                .as_deref()
                .map(sanitize_display_text)
                .filter(|s| !s.is_empty())
                .or_else(|| Some("Library view".to_owned())),
            category: CommandPaletteCategory::Views,
            shortcut_hint: None,
            action_kind: CommandPaletteActionKind::OpenView {
                view_id: view.view_id.clone(),
            },
            enabled: has_library_read,
            disabled_reason: (!has_library_read).then(|| "Library is not connected".to_owned()),
        });
    }

    // 2. Tabs
    for tab in &ctx.tabs {
        let title = sanitize_entity_title(Some(&tab.title));
        let subtitle = if tab.is_active {
            "Current active tab"
        } else if tab.is_pinned {
            "Pinned workspace tab"
        } else {
            "Switch workspace tab"
        };
        entries.push(CommandPaletteEntry {
            id: format!("tab:{}", tab.tab_id),
            title: format!("Switch to Tab: {title}"),
            subtitle: Some(subtitle.to_owned()),
            category: CommandPaletteCategory::Tabs,
            shortcut_hint: None,
            action_kind: CommandPaletteActionKind::SwitchTab {
                tab_id: tab.tab_id.clone(),
            },
            enabled: true,
            disabled_reason: None,
        });
    }

    // 3. Quick filters
    let chips = match ctx.active_view_source {
        Some(source) => quick_filter_chips_for_source(source),
        None => default_quick_filter_chips(),
    };
    let active_chips: BTreeSet<&str> = ctx
        .active_quick_filter_ids
        .iter()
        .map(String::as_str)
        .collect();
    for chip in chips {
        let is_active = active_chips.contains(chip.id.as_str());
        entries.push(CommandPaletteEntry {
            id: format!("filter:{}", chip.id),
            title: format!("Filter: {}", chip.label),
            subtitle: Some(if is_active {
                "Active quick filter — select to remove".to_owned()
            } else {
                "Apply temporary quick filter".to_owned()
            }),
            category: CommandPaletteCategory::QuickFilters,
            shortcut_hint: None,
            action_kind: CommandPaletteActionKind::ToggleQuickFilter { chip_id: chip.id },
            enabled: has_library_read,
            disabled_reason: (!has_library_read).then(|| "Library is not connected".to_owned()),
        });
    }
    if !ctx.active_quick_filter_ids.is_empty() {
        entries.push(CommandPaletteEntry {
            id: "filter:clear".into(),
            title: "Clear Quick Filters".into(),
            subtitle: Some("Remove all temporary filter chips".into()),
            category: CommandPaletteCategory::QuickFilters,
            shortcut_hint: None,
            action_kind: CommandPaletteActionKind::ClearQuickFilters,
            enabled: true,
            disabled_reason: None,
        });
    }

    // 4. Layout (Inspector toggle, Split / Close Pane, Close Tab)
    entries.push(CommandPaletteEntry {
        id: "layout:toggle_inspector".into(),
        title: if ctx.inspector_open {
            "Hide Inspector".into()
        } else {
            "Show Inspector".into()
        },
        subtitle: Some("Toggle metadata and rating inspector panel".into()),
        category: CommandPaletteCategory::Layout,
        shortcut_hint: Some("⌘I".into()),
        action_kind: CommandPaletteActionKind::ToggleInspector,
        enabled: true,
        disabled_reason: None,
    });
    entries.push(CommandPaletteEntry {
        id: "layout:split_pane".into(),
        title: "Split Pane".into(),
        subtitle: Some("Open a side-by-side workspace pane".into()),
        category: CommandPaletteCategory::Layout,
        shortcut_hint: Some("⌘\\".into()),
        action_kind: CommandPaletteActionKind::SplitPane,
        enabled: ctx.can_split_pane,
        disabled_reason: (!ctx.can_split_pane).then(|| "Cannot split the current pane".to_owned()),
    });
    entries.push(CommandPaletteEntry {
        id: "layout:close_pane".into(),
        title: "Close Active Pane".into(),
        subtitle: Some("Close the focused split pane".into()),
        category: CommandPaletteCategory::Layout,
        shortcut_hint: Some("⇧⌘W".into()),
        action_kind: CommandPaletteActionKind::ClosePane,
        enabled: ctx.can_close_pane,
        disabled_reason: (!ctx.can_close_pane).then(|| "No split pane to close".to_owned()),
    });
    entries.push(CommandPaletteEntry {
        id: "layout:close_tab".into(),
        title: "Close Active Tab".into(),
        subtitle: Some("Close the current unpinned tab".into()),
        category: CommandPaletteCategory::Layout,
        shortcut_hint: Some("⌘W".into()),
        action_kind: CommandPaletteActionKind::CloseTab,
        enabled: ctx.can_close_active_tab,
        disabled_reason: (!ctx.can_close_active_tab)
            .then(|| "Pinned tabs cannot be closed".to_owned()),
    });

    // 5. Undo & Rating shortcuts (1..=5 and Clear)
    let undo_enabled = ctx.has_undo_available && has_library_write;
    let undo_disabled_reason = if !has_library_write {
        Some(write_disabled_reason())
    } else if !ctx.has_undo_available {
        Some("No recent rating to undo".to_owned())
    } else {
        None
    };
    let undo_title = ctx
        .undo_target_title
        .as_deref()
        .map(|raw| sanitize_entity_title(Some(raw)))
        .filter(|clean| clean != FALLBACK_ENTITY_LABEL)
        .map_or_else(
            || "Undo Last Rating".to_owned(),
            |clean| format!("Undo Rating — {clean}"),
        );
    entries.push(CommandPaletteEntry {
        id: "rating:undo".into(),
        title: undo_title,
        subtitle: Some("Restore the previous rating".into()),
        category: CommandPaletteCategory::Rating,
        shortcut_hint: Some("⌘Z".into()),
        action_kind: CommandPaletteActionKind::UndoLastRating,
        enabled: undo_enabled,
        disabled_reason: undo_disabled_reason,
    });

    let rate_enabled = ctx.has_selected_rateable_work && has_library_write;
    let rate_disabled_reason = if !has_library_write {
        Some(write_disabled_reason())
    } else if !ctx.has_selected_rateable_work {
        Some(
            ctx.rating_disabled_reason
                .as_deref()
                .map(humanize_rating_disabled_reason)
                .unwrap_or("Select a Work to rate")
                .to_owned(),
        )
    } else {
        None
    };
    let selected_label = ctx
        .selected_work_title
        .as_deref()
        .map(|raw| sanitize_entity_title(Some(raw)))
        .filter(|clean| clean != FALLBACK_ENTITY_LABEL);

    for stars in 1..=5_u8 {
        let subtitle = match &selected_label {
            Some(title) => format!("Set {stars}★ on \"{title}\""),
            None => format!("Set {stars}★ on the selected Work"),
        };
        entries.push(CommandPaletteEntry {
            id: format!("rating:stars_{stars}"),
            title: format!("Rate {stars} Star{}", if stars == 1 { "" } else { "s" }),
            subtitle: Some(subtitle),
            category: CommandPaletteCategory::Rating,
            shortcut_hint: Some(stars.to_string()),
            action_kind: CommandPaletteActionKind::RateSelectedWork { stars },
            enabled: rate_enabled,
            disabled_reason: rate_disabled_reason.clone(),
        });
    }
    let clear_subtitle = match &selected_label {
        Some(title) => format!("Clear rating on \"{title}\""),
        None => "Clear rating on the selected Work".to_owned(),
    };
    entries.push(CommandPaletteEntry {
        id: "rating:clear".into(),
        title: "Clear Rating".into(),
        subtitle: Some(clear_subtitle),
        category: CommandPaletteCategory::Rating,
        shortcut_hint: Some("0".into()),
        action_kind: CommandPaletteActionKind::ClearSelectedWorkRating,
        enabled: rate_enabled,
        disabled_reason: rate_disabled_reason,
    });

    // 6. Media stage controls (adaptive to active_media_kind)
    let has_media = ctx.active_media_kind.is_some();
    let supports_playback = ctx
        .active_media_kind
        .is_some_and(MediaItemKind::supports_audio);
    let playback_disabled_reason = if !has_media {
        Some("No media is open".to_owned())
    } else if !supports_playback {
        Some("Playback controls apply to video and audio".to_owned())
    } else {
        None
    };
    let no_media_reason = (!has_media).then(|| "No media is open".to_owned());

    entries.push(CommandPaletteEntry {
        id: "media:play_pause".into(),
        title: if ctx.media_is_playing {
            "Pause Media".into()
        } else {
            "Play Media".into()
        },
        subtitle: Some("Toggle playback in the active media stage".into()),
        category: CommandPaletteCategory::Media,
        shortcut_hint: Some("Space".into()),
        action_kind: CommandPaletteActionKind::MediaPlayPause,
        enabled: supports_playback,
        disabled_reason: playback_disabled_reason.clone(),
    });
    entries.push(CommandPaletteEntry {
        id: "media:toggle_mute".into(),
        title: if ctx.media_is_muted {
            "Unmute Media".into()
        } else {
            "Mute Media".into()
        },
        subtitle: Some("Toggle audio mute on the active media stage".into()),
        category: CommandPaletteCategory::Media,
        shortcut_hint: Some("M".into()),
        action_kind: CommandPaletteActionKind::MediaToggleMute,
        enabled: supports_playback,
        disabled_reason: playback_disabled_reason,
    });
    entries.push(CommandPaletteEntry {
        id: "media:next".into(),
        title: "Next Media Item".into(),
        subtitle: Some("Step forward in the active media sequence".into()),
        category: CommandPaletteCategory::Media,
        shortcut_hint: Some("→".into()),
        action_kind: CommandPaletteActionKind::MediaNextItem,
        enabled: has_media,
        disabled_reason: no_media_reason.clone(),
    });
    entries.push(CommandPaletteEntry {
        id: "media:previous".into(),
        title: "Previous Media Item".into(),
        subtitle: Some("Step backward in the active media sequence".into()),
        category: CommandPaletteCategory::Media,
        shortcut_hint: Some("←".into()),
        action_kind: CommandPaletteActionKind::MediaPreviousItem,
        enabled: has_media,
        disabled_reason: no_media_reason.clone(),
    });
    entries.push(CommandPaletteEntry {
        id: "media:fullscreen".into(),
        title: "Toggle Full Stage".into(),
        subtitle: Some("Maximize or restore the active media stage".into()),
        category: CommandPaletteCategory::Media,
        shortcut_hint: Some("F".into()),
        action_kind: CommandPaletteActionKind::MediaToggleFullscreen,
        enabled: has_media,
        disabled_reason: no_media_reason,
    });

    // 7. View editor & Save-As
    let edit_view_enabled = ctx.can_edit_active_view && has_library_write;
    let edit_view_reason = if !has_library_write {
        Some(write_disabled_reason())
    } else if !ctx.can_edit_active_view {
        Some("Current view cannot be edited".to_owned())
    } else {
        None
    };
    entries.push(CommandPaletteEntry {
        id: "editor:edit_view".into(),
        title: "Edit Current View".into(),
        subtitle: Some("Customize filters, grouping, sorting, and columns".into()),
        category: CommandPaletteCategory::Editing,
        shortcut_hint: Some("⌘E".into()),
        action_kind: CommandPaletteActionKind::OpenViewEditor,
        enabled: edit_view_enabled,
        disabled_reason: edit_view_reason,
    });
    entries.push(CommandPaletteEntry {
        id: "editor:new_view".into(),
        title: "New View…".into(),
        subtitle: Some("Create a custom saved library view".into()),
        category: CommandPaletteCategory::Editing,
        shortcut_hint: Some("⇧⌘N".into()),
        action_kind: CommandPaletteActionKind::CreateNewView,
        enabled: has_library_write,
        disabled_reason: (!has_library_write).then(write_disabled_reason),
    });
    let save_filtered_enabled = !ctx.active_quick_filter_ids.is_empty() && has_library_write;
    let save_filtered_reason = if !has_library_write {
        Some(write_disabled_reason())
    } else if ctx.active_quick_filter_ids.is_empty() {
        Some("Apply at least one quick filter first".to_owned())
    } else {
        None
    };
    entries.push(CommandPaletteEntry {
        id: "editor:save_filtered_as".into(),
        title: "Save Filtered View As…".into(),
        subtitle: Some("Save the active quick filters as a new view".into()),
        category: CommandPaletteCategory::Editing,
        shortcut_hint: None,
        action_kind: CommandPaletteActionKind::SaveFilteredViewAs,
        enabled: save_filtered_enabled,
        disabled_reason: save_filtered_reason,
    });

    // 8. Management surfaces
    let mgmt_disabled = (!has_management).then(|| "Management access required".to_owned());
    entries.push(CommandPaletteEntry {
        id: "management:subscriptions".into(),
        title: "Open Subscriptions".into(),
        subtitle: Some("Manage scheduled imports and sources".into()),
        category: CommandPaletteCategory::Management,
        shortcut_hint: None,
        action_kind: CommandPaletteActionKind::OpenManagementSurface {
            surface: ManagementSurfaceKind::Subscriptions,
        },
        enabled: has_management,
        disabled_reason: mgmt_disabled.clone(),
    });
    entries.push(CommandPaletteEntry {
        id: "management:routes".into(),
        title: "Open Routes".into(),
        subtitle: Some("Inspect and configure network routes".into()),
        category: CommandPaletteCategory::Management,
        shortcut_hint: None,
        action_kind: CommandPaletteActionKind::OpenManagementSurface {
            surface: ManagementSurfaceKind::Routes,
        },
        enabled: has_management,
        disabled_reason: mgmt_disabled.clone(),
    });
    entries.push(CommandPaletteEntry {
        id: "management:jobs".into(),
        title: "Open Jobs & Activity".into(),
        subtitle: Some("Inspect active and completed import runs".into()),
        category: CommandPaletteCategory::Management,
        shortcut_hint: None,
        action_kind: CommandPaletteActionKind::OpenManagementSurface {
            surface: ManagementSurfaceKind::Jobs,
        },
        enabled: has_management,
        disabled_reason: mgmt_disabled,
    });
    entries.push(CommandPaletteEntry {
        id: "management:connection".into(),
        title: "Connection & Capabilities".into(),
        subtitle: Some("View node connection state and workspace permissions".into()),
        category: CommandPaletteCategory::Management,
        shortcut_hint: None,
        action_kind: CommandPaletteActionKind::OpenManagementSurface {
            surface: ManagementSurfaceKind::ConnectionStatus,
        },
        enabled: true,
        disabled_reason: None,
    });

    entries
}

fn score_palette_entry(
    entry: &CommandPaletteEntry,
    full_query_lower: &str,
    tokens: &[String],
) -> Option<i32> {
    let title_lower = entry.title.to_ascii_lowercase();
    let subtitle_lower = entry
        .subtitle
        .as_deref()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let category_lower = entry.category.label().to_ascii_lowercase();
    let shortcut_lower = entry
        .shortcut_hint
        .as_deref()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let id_lower = entry.id.to_ascii_lowercase();

    let combined = format!("{title_lower} {subtitle_lower} {category_lower} {shortcut_lower}");

    let mut total_score: i32 = 0;

    if title_lower == full_query_lower {
        total_score += 1_000;
    } else if title_lower.starts_with(full_query_lower) {
        total_score += 600;
    } else if title_lower.contains(full_query_lower) {
        total_score += 320;
    }

    for token in tokens {
        let token_score = score_token_in_fields(
            token,
            &title_lower,
            &subtitle_lower,
            &category_lower,
            &shortcut_lower,
            &id_lower,
            &combined,
        )?;
        total_score += token_score;
    }

    if entry.enabled {
        total_score += 15;
    }
    Some(total_score)
}

fn score_token_in_fields(
    token: &str,
    title: &str,
    subtitle: &str,
    category: &str,
    shortcut: &str,
    id: &str,
    combined: &str,
) -> Option<i32> {
    if title == token {
        return Some(500);
    }
    if title.starts_with(token) {
        return Some(350);
    }
    if let Some(pos) = title.find(token) {
        let at_boundary = pos == 0
            || title.as_bytes()[pos - 1].is_ascii_whitespace()
            || matches!(title.as_bytes()[pos - 1], b':' | b'-' | b'/');
        return Some(if at_boundary { 260 } else { 180 });
    }
    if shortcut == token || (!shortcut.is_empty() && shortcut.contains(token)) {
        return Some(160);
    }
    if category.contains(token) {
        return Some(130);
    }
    if subtitle.contains(token) {
        return Some(110);
    }
    if id.contains(token) {
        return Some(80);
    }
    if let Some(fuzzy) = fuzzy_subsequence_score(token, title) {
        return Some(60 + fuzzy);
    }
    if let Some(fuzzy) = fuzzy_subsequence_score(token, combined) {
        return Some(20 + (fuzzy / 2));
    }
    None
}

/// Ordered character subsequence fuzzy matcher returning a positive score on match.
fn fuzzy_subsequence_score(needle: &str, haystack: &str) -> Option<i32> {
    let mut needle_chars = needle.chars();
    let mut current = needle_chars.next()?;
    let mut score: i32 = 0;
    let mut consecutive: i32 = 0;
    let mut prev_was_separator = true;

    for ch in haystack.chars() {
        if ch == current {
            consecutive += 1;
            score += 10 + consecutive * 4;
            if prev_was_separator {
                score += 12;
            }
            match needle_chars.next() {
                Some(next) => current = next,
                None => return Some(score),
            }
        } else {
            consecutive = 0;
        }
        prev_was_separator = ch.is_whitespace() || matches!(ch, ':' | '-' | '_' | '/');
    }
    None
}
