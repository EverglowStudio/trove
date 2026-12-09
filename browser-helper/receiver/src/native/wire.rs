use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use trove_browser_contract::rules::{CollectionRule, RuleRef};
use trove_browser_contract::{
    Capture, CredentialRefresh, CredentialTarget, MAX_LIFETIME_MS, http_url, unix_ms,
};
use uuid::Uuid;

use super::{
    CredentialTab, CredentialWatchBinding, CredentialWatchSnapshot, MediaSelection,
    credential_watch,
};

pub(super) const JS_MAX: u64 = (1_u64 << 53) - 1;

/// Only these fixed, non-secret codes cross either transport or stderr.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum Error {
    #[error("invalid_request")]
    InvalidRequest,
    #[error("permission_required")]
    PermissionRequired,
    #[error("page_not_found")]
    PageNotFound,
    #[error("page_changed")]
    PageChanged,
    #[error("no_media")]
    NoMedia,
    #[error("unsupported_page")]
    UnsupportedPage,
    #[error("capture_failed")]
    CaptureFailed,
    #[error("resource_exhausted")]
    ResourceExhausted,
    #[error("cancelled")]
    Cancelled,
    #[error("busy")]
    Busy,
    #[error("disconnected")]
    Disconnected,
    #[error("protocol")]
    Protocol,
    #[error("expired")]
    Expired,
}

pub(super) fn now() -> Result<u64, Error> {
    unix_ms().map_err(|_| Error::Expired)
}

pub(super) fn uuid(value: &str) -> Result<(), Error> {
    let id = Uuid::parse_str(value).map_err(|_| Error::InvalidRequest)?;
    if id.hyphenated().to_string() != value {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

pub(super) fn deadline(expires: u64, now: u64) -> Result<(), Error> {
    if expires > JS_MAX || expires <= now || expires - now > MAX_LIFETIME_MS {
        return Err(Error::Expired);
    }
    Ok(())
}

pub(super) fn page(value: &str) -> Result<(), Error> {
    // Credential and network scopes retain their original fragment-free rule.
    if value.contains('#') {
        return Err(Error::InvalidRequest);
    }
    http_url(value).map_err(|_| Error::InvalidRequest)?;
    Ok(())
}

pub(super) fn capture_page(value: &str) -> Result<(), Error> {
    let mut url = http_url(value).map_err(|_| Error::InvalidRequest)?;
    url.set_fragment(value.split_once('#').map(|(_, fragment)| fragment));
    if url.as_str() != value {
        return Err(Error::InvalidRequest);
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Hello {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: HelloKind,
    pub browser_id: String,
}

#[derive(Deserialize, Serialize)]
pub(super) enum HelloKind {
    #[serde(rename = "hello")]
    Hello,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Connected {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: ConnectedKind,
    pub browser_id: String,
    pub extension_origin: String,
}

#[derive(Deserialize, Serialize)]
pub(super) enum ConnectedKind {
    #[serde(rename = "connected")]
    Connected,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Request {
    Probe {
        version: u32,
        request_id: String,
        page_url: String,
        expires_at_ms: u64,
    },
    Capture {
        version: u32,
        request_id: String,
        page_url: String,
        tab_id: u64,
        #[serde(default)]
        include_session: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        media_selection: Option<MediaSelection>,
        expires_at_ms: u64,
    },
    Credentials {
        version: u32,
        request_id: String,
        page_url: String,
        tab_id: u64,
        target: Box<CredentialTarget>,
        expires_at_ms: u64,
    },
    CredentialTabs {
        version: u32,
        request_id: String,
        rule_ref: RuleRef,
        collection: Box<CollectionRule>,
        expires_at_ms: u64,
    },
    WatchCredentials {
        version: u32,
        request_id: String,
        bindings: Vec<CredentialWatchBinding>,
        /// Bounds setup only. The live local connection owns the subscription.
        expires_at_ms: u64,
    },
    Cancel {
        version: u32,
        request_id: String,
    },
}

impl Request {
    pub fn id(&self) -> &str {
        match self {
            Self::Probe { request_id, .. }
            | Self::Capture { request_id, .. }
            | Self::Credentials { request_id, .. }
            | Self::CredentialTabs { request_id, .. }
            | Self::WatchCredentials { request_id, .. }
            | Self::Cancel { request_id, .. } => request_id,
        }
    }

    pub fn expiry(&self) -> Option<u64> {
        match self {
            Self::Probe { expires_at_ms, .. }
            | Self::Capture { expires_at_ms, .. }
            | Self::Credentials { expires_at_ms, .. } => Some(*expires_at_ms),
            Self::CredentialTabs { expires_at_ms, .. } => Some(*expires_at_ms),
            Self::WatchCredentials { expires_at_ms, .. } => Some(*expires_at_ms),
            Self::Cancel { .. } => None,
        }
    }

    pub fn reply_limit(&self) -> usize {
        if matches!(self, Self::CredentialTabs { .. }) {
            super::MAX_CONTROL_BYTES
        } else {
            super::MAX_FRAME_BYTES
        }
    }

    pub fn validate(&self, time: u64) -> Result<(), Error> {
        let version = match self {
            Self::Probe { version, .. }
            | Self::Capture { version, .. }
            | Self::Credentials { version, .. }
            | Self::CredentialTabs { version, .. }
            | Self::WatchCredentials { version, .. }
            | Self::Cancel { version, .. } => *version,
        };
        if version != 1 {
            return Err(Error::InvalidRequest);
        }
        uuid(self.id())?;
        if serde_json::to_vec(self)
            .map_err(|_| Error::InvalidRequest)?
            .len()
            > super::MAX_CONTROL_BYTES
        {
            return Err(Error::ResourceExhausted);
        }
        match self {
            Self::Probe {
                page_url,
                expires_at_ms,
                ..
            } => {
                capture_page(page_url)?;
                deadline(*expires_at_ms, time)
            }
            Self::Capture {
                page_url,
                tab_id,
                media_selection,
                expires_at_ms,
                ..
            } => {
                capture_page(page_url)?;
                if let Some(selection) = media_selection {
                    selection.validate()?;
                }
                if *tab_id > JS_MAX {
                    return Err(Error::InvalidRequest);
                }
                deadline(*expires_at_ms, time)
            }
            Self::Credentials {
                page_url,
                tab_id,
                target,
                expires_at_ms,
                ..
            } => {
                page(page_url)?;
                target.validate(time).map_err(|_| Error::InvalidRequest)?;
                let origin = http_url(page_url)
                    .map_err(|_| Error::InvalidRequest)?
                    .origin()
                    .ascii_serialization();
                target
                    .collection
                    .validate_origin(&origin)
                    .map_err(|_| Error::InvalidRequest)?;
                if *tab_id > JS_MAX || *expires_at_ms > target.expires_at_ms {
                    return Err(Error::InvalidRequest);
                }
                deadline(*expires_at_ms, time)
            }
            Self::Cancel { .. } => Ok(()),
            Self::CredentialTabs {
                rule_ref,
                collection,
                expires_at_ms,
                ..
            } => {
                rule_ref.validate().map_err(|_| Error::InvalidRequest)?;
                collection.validate().map_err(|_| Error::InvalidRequest)?;
                deadline(*expires_at_ms, time)
            }
            Self::WatchCredentials {
                bindings,
                expires_at_ms,
                ..
            } => {
                credential_watch::validate_bindings(bindings)?;
                deadline(*expires_at_ms, time)
            }
        }
    }

    pub fn cancel(&self) -> Self {
        Self::Cancel {
            version: 1,
            request_id: self.id().to_owned(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Tab {
    pub id: u64,
    pub window_id: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Outcome {
    Tabs { tabs: Vec<Tab> },
    CredentialTabs { tabs: Vec<CredentialTab> },
    Capture { capture: Box<Capture> },
    Credentials { refresh: Box<CredentialRefresh> },
    Watching,
    Error { code: Error },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reply {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: ReplyKind,
    pub request_id: String,
    pub result: Outcome,
}

#[derive(Deserialize, Serialize)]
pub(super) enum ReplyKind {
    #[serde(rename = "result")]
    Result,
}

impl Reply {
    pub fn error(id: &str, code: Error) -> Self {
        Self {
            version: 1,
            kind: ReplyKind::Result,
            request_id: id.to_owned(),
            result: Outcome::Error { code },
        }
    }

    pub fn validate(&self, request: &Request, time: u64) -> Result<(), Error> {
        if self.version != 1 || self.request_id != request.id() {
            return Err(Error::Protocol);
        }
        if matches!(request, Request::CredentialTabs { .. })
            && serde_json::to_vec(self).map_err(|_| Error::Protocol)?.len() > request.reply_limit()
        {
            return Err(Error::Protocol);
        }
        // A terminal error still accounts for the chain after its deadline.
        if matches!(self.result, Outcome::Error { .. }) {
            return Ok(());
        }
        if request.expiry().is_none_or(|expiry| expiry <= time) {
            return Err(Error::Expired);
        }
        match (&self.result, request) {
            (Outcome::Watching, Request::WatchCredentials { .. }) => Ok(()),
            (Outcome::CredentialTabs { tabs }, Request::CredentialTabs { collection, .. }) => {
                if tabs.len() > super::MAX_TABS
                    || tabs.iter().filter(|tab| tab.selected).count() > 1
                {
                    return Err(Error::Protocol);
                }
                let mut ids = HashSet::new();
                for tab in tabs {
                    page(&tab.page_url).map_err(|_| Error::Protocol)?;
                    let url = http_url(&tab.page_url).map_err(|_| Error::Protocol)?;
                    if tab.tab_id > JS_MAX
                        || !ids.insert(tab.tab_id)
                        || url.as_str() != tab.page_url
                        || url.scheme() != "https"
                        || url.port().is_some()
                    {
                        return Err(Error::Protocol);
                    }
                    collection
                        .validate_origin(&url.origin().ascii_serialization())
                        .map_err(|_| Error::Protocol)?;
                }
                Ok(())
            }
            (Outcome::Tabs { tabs }, Request::Probe { .. }) => {
                let mut ids = HashSet::new();
                if tabs.len() > super::MAX_TABS
                    || tabs
                        .iter()
                        .any(|tab| tab.id > JS_MAX || tab.window_id > JS_MAX || !ids.insert(tab.id))
                {
                    return Err(Error::Protocol);
                }
                Ok(())
            }
            (
                Outcome::Capture { capture },
                Request::Capture {
                    page_url,
                    include_session,
                    media_selection,
                    expires_at_ms,
                    ..
                },
            ) => {
                if capture.capture_id != request.id()
                    || capture.page.url != *page_url
                    || capture.expires_at_ms > *expires_at_ms
                    || capture.captured_at_ms > JS_MAX
                    || capture.expires_at_ms > JS_MAX
                    || (!*include_session
                        && capture
                            .page
                            .headers
                            .iter()
                            .chain(capture.media.iter().map(|media| &media.headers))
                            .flat_map(|headers| &headers.values)
                            .any(|header| !header.name.eq_ignore_ascii_case("user-agent")))
                {
                    return Err(Error::Protocol);
                }
                if let Some(selection) = media_selection {
                    selection.validate_capture(capture, time)?;
                } else {
                    // The unselected multi-media path keeps its original bound.
                    capture.encode(time).map_err(|_| Error::Protocol)?;
                }
                Ok(())
            }
            (
                Outcome::Credentials { refresh },
                Request::Credentials {
                    page_url,
                    target,
                    expires_at_ms,
                    ..
                },
            ) => {
                let origin = http_url(page_url)
                    .map_err(|_| Error::Protocol)?
                    .origin()
                    .ascii_serialization();
                if refresh.request_id != request.id()
                    || refresh.session_id != target.session_id
                    || refresh.provider != target.provider
                    || refresh.origin != origin
                    || refresh.expires_at_ms > *expires_at_ms
                    || refresh.expires_at_ms > target.expires_at_ms
                {
                    return Err(Error::Protocol);
                }
                refresh
                    .validate_for(target, time)
                    .map_err(|_| Error::Protocol)?;
                refresh.encode(time).map_err(|_| Error::Protocol)?;
                Ok(())
            }
            _ => Err(Error::Protocol),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct WatchFrame {
    pub version: u32,
    #[serde(rename = "type")]
    pub kind: WatchKind,
    pub snapshot: CredentialWatchSnapshot,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) enum WatchKind {
    #[serde(rename = "credential_watch")]
    CredentialWatch,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum BrowserFrame {
    Result(Reply),
    Watch(WatchFrame),
    BridgeRequest(Box<super::BridgeRequestFrame>),
}

/// The public status stream shares framing only; it is not a browser operation.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum NativeMessage {
    Request(Request),
    Status(super::CredentialStatusFrame),
    BridgeState(super::BridgeStateFrame),
    BridgeAttach(super::BridgeAttachFrame),
    BridgeResponse(Box<super::BridgeResponseFrame>),
}
