use super::super::{facts::MediaKind, nonempty};
use chrono::{DateTime, Datelike, NaiveDate, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;
use weft_core::{ConnectError, items::MAX_ITEM_PROPERTIES_BYTES};

/// Reserved top-level key in provider `context_json` for host-injected
/// subscription run selectors. Account credentials must never use this key.
pub const SUBSCRIPTION_RUN_CONTEXT_KEY: &str = "subscription_run";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IncludeTagMode {
    All,
    Any,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TagMatch {
    Exact,
    Contains,
    Partial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionRating {
    Exclude,
    Include,
    Only,
    R18gOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionPrice {
    Include,
    FreeOnly,
    PaidOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionVideoQuality {
    All,
    Best,
}

/// Public discovery criteria. Provider contexts, headers and local paths stay
/// with the executor. An omitted criterion keeps the provider's discovery default.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscriptionFilters {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub include_tags: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub exclude_tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title_include: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title_exclude: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_tag_mode: Option<IncludeTagMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tag_match: Option<TagMatch>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub media_kinds: Vec<MediaKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r18: Option<SubscriptionRating>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accessible_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paid: Option<SubscriptionPrice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_attachments: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video_quality: Option<SubscriptionVideoQuality>,
}

impl SubscriptionFilters {
    /// Normalize and deduplicate tag lists and media kinds for semantic comparison.
    pub fn normalized(&self) -> Self {
        let mut normalized = self.clone();
        for tags in [&mut normalized.include_tags, &mut normalized.exclude_tags] {
            for tag in tags.iter_mut() {
                let mut canonical: String = tag.trim().nfc().collect();
                canonical.make_ascii_lowercase();
                *tag = canonical;
            }
            tags.sort_unstable();
            tags.dedup();
        }
        normalized.media_kinds.sort_unstable();
        normalized.media_kinds.dedup();
        normalized
    }

    /// Whether all normalized differences between `self` and `other` are confined
    /// to tag criteria (`include_tags`, `exclude_tags`, `include_tag_mode`, `tag_match`).
    pub fn same_non_tag_criteria(&self, other: &Self) -> bool {
        let a = self.normalized();
        let b = other.normalized();
        a.title_include == b.title_include
            && a.title_exclude == b.title_exclude
            && a.media_kinds == b.media_kinds
            && a.r18 == b.r18
            && a.accessible_only == b.accessible_only
            && a.paid == b.paid
            && a.include_attachments == b.include_attachments
            && a.video_quality == b.video_quality
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionInitialWindowKind {
    CurrentMonth,
    CurrentYear,
    Since,
    All,
    HeadOnly,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionInitialWindow {
    CurrentMonth,
    CurrentYear,
    Since(String),
    All,
    HeadOnly,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedInitialWindow {
    After(String),
    HeadOnly,
    All,
}

impl SubscriptionInitialWindow {
    pub fn kind(&self) -> SubscriptionInitialWindowKind {
        match self {
            Self::CurrentMonth => SubscriptionInitialWindowKind::CurrentMonth,
            Self::CurrentYear => SubscriptionInitialWindowKind::CurrentYear,
            Self::Since(_) => SubscriptionInitialWindowKind::Since,
            Self::All => SubscriptionInitialWindowKind::All,
            Self::HeadOnly => SubscriptionInitialWindowKind::HeadOnly,
        }
    }

    pub fn validate(&self) -> Result<(), ConnectError> {
        if let Self::Since(value) = self {
            canonical_rfc3339_utc(value)?;
        }
        Ok(())
    }

    /// Resolve the window against a UTC epoch-millisecond timestamp.
    pub fn resolve_utc(&self, now_ms: i64) -> Result<ResolvedInitialWindow, ConnectError> {
        match self {
            Self::CurrentMonth => {
                let dt = DateTime::<Utc>::from_timestamp_millis(now_ms)
                    .ok_or_else(|| ConnectError::invalid_argument("invalid admission timestamp"))?;
                let start = NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| ConnectError::invalid_argument("invalid UTC month start"))?;
                Ok(ResolvedInitialWindow::After(format_utc(start.and_utc())?))
            }
            Self::CurrentYear => {
                let dt = DateTime::<Utc>::from_timestamp_millis(now_ms)
                    .ok_or_else(|| ConnectError::invalid_argument("invalid admission timestamp"))?;
                let start = NaiveDate::from_ymd_opt(dt.year(), 1, 1)
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .ok_or_else(|| ConnectError::invalid_argument("invalid UTC year start"))?;
                Ok(ResolvedInitialWindow::After(format_utc(start.and_utc())?))
            }
            Self::Since(value) => Ok(ResolvedInitialWindow::After(canonical_rfc3339_utc(value)?)),
            Self::All => Ok(ResolvedInitialWindow::All),
            Self::HeadOnly => Ok(ResolvedInitialWindow::HeadOnly),
        }
    }
}

pub fn canonical_rfc3339_utc(value: &str) -> Result<String, ConnectError> {
    if value.is_empty() || value.len() > 64 || value.chars().any(char::is_control) {
        return Err(ConnectError::invalid_argument(
            "invalid initial_window RFC3339 timestamp",
        ));
    }
    let parsed = DateTime::parse_from_rfc3339(value)
        .map_err(|_| ConnectError::invalid_argument("invalid initial_window RFC3339 timestamp"))?;
    format_utc(parsed.with_timezone(&Utc))
}

fn format_utc(dt: DateTime<Utc>) -> Result<String, ConnectError> {
    if !(0..=9999).contains(&dt.year()) {
        return Err(ConnectError::invalid_argument(
            "initial_window timestamp year out of range",
        ));
    }
    Ok(dt.to_rfc3339_opts(SecondsFormat::AutoSi, true))
}

/// Host-injected subscription run selectors nested under `context_json["subscription_run"]`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionRunContext {
    /// Original subscription target, only on history jobs for providers that require it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_after: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub head_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_filters: Option<SubscriptionFilters>,
}

impl SubscriptionRunContext {
    pub fn is_empty(&self) -> bool {
        self.history_target.is_none()
            && self.initial_after.is_none()
            && !self.head_only
            && self.author_username.is_none()
            && self.previous_filters.is_none()
    }
}

/// References the same route choices as ingest. Endpoints and credentials are local.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionRoute {
    #[default]
    Inherit,
    Local,
    Direct,
    Node(String),
    Pool(String),
}

impl SubscriptionRoute {
    fn is_inherit(&self) -> bool {
        *self == Self::Inherit
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionConfig {
    pub enabled: bool,
    pub interval_secs: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub manual_only: bool,
    #[serde(default)]
    pub filters: SubscriptionFilters,
    #[serde(default, skip_serializing_if = "SubscriptionRoute::is_inherit")]
    pub route_policy: SubscriptionRoute,
    pub execution_node_id: String,
    pub parent_item_id: Option<String>,
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_window: Option<SubscriptionInitialWindow>,
}

#[derive(Serialize)]
pub(super) struct CanonicalSecurityConfig<'a> {
    pub enabled: bool,
    pub manual_only: bool,
    pub filters: SubscriptionFilters,
    pub route_policy: &'a SubscriptionRoute,
    pub execution_node_id: &'a str,
    pub parent_item_id: Option<&'a str>,
    pub account_ref: Option<&'a str>,
    pub initial_window: Option<SubscriptionInitialWindow>,
}

impl SubscriptionConfig {
    /// Canonical projection of all security-critical configuration fields, excluding only
    /// polling cadence (`interval_secs`). Uses exhaustive struct and enum matching so any
    /// newly added field or window variant must be explicitly classified.
    pub(super) fn canonical_security_config(
        &self,
    ) -> Result<CanonicalSecurityConfig<'_>, ConnectError> {
        let Self {
            enabled,
            interval_secs: _,
            manual_only,
            filters,
            route_policy,
            execution_node_id,
            parent_item_id,
            account_ref,
            initial_window,
        } = self;
        let SubscriptionFilters {
            include_tags,
            exclude_tags,
            title_include,
            title_exclude,
            include_tag_mode,
            tag_match,
            media_kinds,
            r18,
            accessible_only,
            paid,
            include_attachments,
            video_quality,
        } = filters.normalized();
        let filters = SubscriptionFilters {
            include_tags,
            exclude_tags,
            title_include,
            title_exclude,
            include_tag_mode,
            tag_match,
            media_kinds,
            r18,
            accessible_only,
            paid,
            include_attachments,
            video_quality,
        };
        let initial_window = match initial_window {
            None => None,
            Some(SubscriptionInitialWindow::CurrentMonth) => {
                Some(SubscriptionInitialWindow::CurrentMonth)
            }
            Some(SubscriptionInitialWindow::CurrentYear) => {
                Some(SubscriptionInitialWindow::CurrentYear)
            }
            Some(SubscriptionInitialWindow::Since(ts)) => {
                Some(SubscriptionInitialWindow::Since(canonical_rfc3339_utc(ts)?))
            }
            Some(SubscriptionInitialWindow::All) => Some(SubscriptionInitialWindow::All),
            Some(SubscriptionInitialWindow::HeadOnly) => Some(SubscriptionInitialWindow::HeadOnly),
        };
        Ok(CanonicalSecurityConfig {
            enabled: *enabled,
            manual_only: *manual_only,
            filters,
            route_policy,
            execution_node_id: execution_node_id.as_str(),
            parent_item_id: parent_item_id.as_deref(),
            account_ref: account_ref.as_deref(),
            initial_window,
        })
    }

    pub fn validate(&self) -> Result<(), ConnectError> {
        if self.interval_secs == 0 {
            return Err(ConnectError::invalid_argument(
                "subscription interval must be positive",
            ));
        }
        component(&self.execution_node_id, b"-_.", "execution node")?;
        if let SubscriptionRoute::Node(id) | SubscriptionRoute::Pool(id) = &self.route_policy {
            component(id, b"-_.:", "route identifier")?;
        }
        for value in self.parent_item_id.iter().chain(&self.account_ref) {
            if !uuid::Uuid::parse_str(value)
                .is_ok_and(|id| !id.is_nil() && id.to_string() == *value)
            {
                return Err(ConnectError::invalid_argument(
                    "subscription references require canonical nonnil UUIDs",
                ));
            }
        }
        if let Some(window) = &self.initial_window {
            window.validate()?;
        }
        for tag in self
            .filters
            .include_tags
            .iter()
            .chain(&self.filters.exclude_tags)
        {
            filter_text(tag, 256, "subscription tag filter")?;
        }
        for title in self
            .filters
            .title_include
            .iter()
            .chain(&self.filters.title_exclude)
        {
            filter_text(title, 1024, "subscription title filter")?;
        }
        check_size(self)
    }
}

pub(super) fn component(value: &str, punctuation: &[u8], field: &str) -> Result<(), ConnectError> {
    nonempty(value, 128, field)?;
    if matches!(value, "." | "..")
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || punctuation.contains(&b))
    {
        return Err(ConnectError::invalid_argument(format!("invalid {field}")));
    }
    Ok(())
}

// Only match path syntax at the start of a term or an assigned value. Slashes
// within public names and identifiers such as "channel/42" are ordinary text.
fn has_local_path(value: &str) -> bool {
    value
        .split(|c: char| c.is_whitespace() || matches!(c, '=' | '"' | '\'' | '(' | '['))
        .any(|word| {
            let bytes = word.as_bytes();
            word.starts_with('/') && (word.len() > 1 || value.trim() == "/")
                || ["~/", "./", "../", r"\\", r"~\", r".\", r"..\"]
                    .iter()
                    .any(|prefix| word.starts_with(prefix))
                || word
                    .get(..5)
                    .is_some_and(|s| s.eq_ignore_ascii_case("file:"))
                || matches!(bytes, [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic())
        })
}

fn filter_text(value: &str, max: usize, field: &str) -> Result<(), ConnectError> {
    nonempty(value, max, field)?;
    // A complete credential header or assignment has an explicit field name.
    let header = value
        .trim_start()
        .split_once([':', '='])
        .is_some_and(|(name, _)| {
            name.eq_ignore_ascii_case("authorization") || name.eq_ignore_ascii_case("cookie")
        });
    let private_url = value.split_whitespace().any(|term| {
        let target = term
            .split_once('=')
            .filter(|(key, _)| !key.contains("://"))
            .map_or(term, |(_, target)| target);
        target.contains("://") && !public_https_url(target)
    });
    if has_local_path(value) || value.chars().any(char::is_control) || header || private_url {
        return Err(ConnectError::invalid_argument(format!(
            "invalid public {field}"
        )));
    }
    Ok(())
}

fn public_https_url(value: &str) -> bool {
    let Some((scheme, rest)) = value.split_once("://") else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    scheme.eq_ignore_ascii_case("https")
        && !authority.is_empty()
        && !authority.contains('@')
        && !value.contains('\\')
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
        && url::Url::parse(value).is_ok_and(|url| {
            url.has_host()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
        })
}

pub(super) fn identifier(value: &str, max: usize, field: &str) -> Result<(), ConnectError> {
    nonempty(value, max, field)?;
    let invalid = || ConnectError::invalid_argument(format!("invalid public {field}"));
    if value.contains("://")
        || value
            .get(..6)
            .is_some_and(|s| s.eq_ignore_ascii_case("https:"))
    {
        if !public_https_url(value) {
            return Err(invalid());
        }
    } else if value.chars().any(char::is_control) || has_local_path(value) {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn new_title(value: &str) -> Result<(), ConnectError> {
    if value.len() > weft_core::items::MAX_ITEM_TITLE_BYTES
        || value.contains('\0')
        || has_local_path(value)
    {
        return Err(ConnectError::invalid_argument(
            "invalid subscription display title",
        ));
    }
    Ok(())
}

pub(super) fn check_size(value: &impl Serialize) -> Result<(), ConnectError> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| ConnectError::invalid_argument("invalid subscription properties"))?;
    if bytes.len() > MAX_ITEM_PROPERTIES_BYTES {
        return Err(ConnectError::resource_exhausted(
            "subscription properties exceed 16 KiB",
        ));
    }
    Ok(())
}
