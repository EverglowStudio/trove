use super::super::{facts::MediaKind, nonempty};
use serde::{Deserialize, Serialize};
use weft_core::{ConnectError, items::MAX_ITEM_PROPERTIES_BYTES};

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
    #[serde(default)]
    pub filters: SubscriptionFilters,
    #[serde(default, skip_serializing_if = "SubscriptionRoute::is_inherit")]
    pub route_policy: SubscriptionRoute,
    pub execution_node_id: String,
    pub parent_item_id: Option<String>,
    pub account_ref: Option<String>,
}

impl SubscriptionConfig {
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
