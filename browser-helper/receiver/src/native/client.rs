use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::net::{
    UnixStream,
    unix::{OwnedReadHalf, OwnedWriteHalf},
};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::rules::{CollectionRule, RuleRef};
use trove_browser_contract::{Capture, CredentialRefresh, CredentialTarget};
use uuid::Uuid;

use super::{
    Config, Error, MAX_CONTROL_BYTES, MAX_FRAME_BYTES, MediaSelection, framing, local,
    wire::{self, Connected, Outcome, Reply, Request},
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TabMatch {
    pub browser_id: String,
    pub tab_id: u64,
    pub window_id: u64,
}

/// Eligible metadata in the explicitly selected browser profile. The caller
/// decides whether zero or multiple candidates permit an account binding.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialTab {
    pub tab_id: u64,
    pub page_url: String,
    pub selected: bool,
}

#[derive(Clone, Debug)]
pub struct Selection {
    pub browser_id: String,
    pub tab_id: u64,
}

#[derive(Clone, Default)]
pub struct CaptureOptions {
    pub include_session: bool,
    /// None retains the generic multi-media capture path. Some selects exactly
    /// one original candidate before header collection and site preparation.
    pub media_selection: Option<MediaSelection>,
}

pub struct Client {
    config: Config,
}

impl Client {
    pub fn new(config: Config) -> Result<Self, Error> {
        config.validate()?;
        Ok(Self { config })
    }

    /// Safely list active, ownership- and permission-validated `<uuid>.sock`
    /// Chrome profile IDs in `self.config.directory`. Returns an empty list if
    /// the directory does not exist yet or contains no sockets.
    pub fn discover_profiles(&self) -> Result<Vec<String>, Error> {
        local::discover_profiles(&self.config)
    }

    /// Probe IDs only, across all profiles or one explicitly selected UUID.
    /// An all-profile error never becomes a partial automatic selection.
    pub async fn list(
        &self,
        page_url: &str,
        expires_at_ms: u64,
        browser_id: Option<&str>,
    ) -> Result<Vec<TabMatch>, Error> {
        wire::capture_page(page_url)?;
        wire::deadline(expires_at_ms, wire::now()?)?;
        let mut matches = Vec::new();
        let profiles = match browser_id {
            Some(id) => {
                wire::uuid(id)?;
                vec![id.to_owned()]
            }
            None => local::profiles(&self.config)?,
        };
        for browser_id in profiles {
            let request = Request::Probe {
                version: 1,
                request_id: Uuid::now_v7().to_string(),
                page_url: page_url.to_owned(),
                expires_at_ms,
            };
            let response = self
                .exchange(&browser_id, &request, &CancellationToken::new())
                .await?;
            match response {
                Outcome::Tabs { tabs } => matches.extend(tabs.into_iter().map(|tab| TabMatch {
                    browser_id: browser_id.clone(),
                    tab_id: tab.id,
                    window_id: tab.window_id,
                })),
                Outcome::Error { code } => return Err(code),
                _ => return Err(Error::Protocol),
            }
        }
        Ok(matches)
    }

    /// Explicit profile/tab or exactly one observed match; never retries a
    /// capture, switches profiles, extends its deadline or requests permission.
    pub async fn capture(
        &self,
        request_id: &str,
        page_url: &str,
        expires_at_ms: u64,
        options: CaptureOptions,
        selected: Option<&Selection>,
        stop: &CancellationToken,
    ) -> Result<Capture, Error> {
        wire::uuid(request_id)?;
        wire::capture_page(page_url)?;
        if let Some(selection) = &options.media_selection {
            selection.validate()?;
        }
        wire::deadline(expires_at_ms, wire::now()?)?;
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let automatic;
        let selected = match selected {
            Some(selected) => selected,
            None => {
                // Dropping this observer still leaves its host responsible for
                // cancellation and the matching worker terminal.
                let matches = tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Err(Error::Cancelled),
                    result = self.list(page_url, expires_at_ms, None) => result?,
                };
                if matches.len() != 1 {
                    return Err(if matches.is_empty() {
                        Error::PageNotFound
                    } else {
                        Error::InvalidRequest
                    });
                }
                automatic = Selection {
                    browser_id: matches[0].browser_id.clone(),
                    tab_id: matches[0].tab_id,
                };
                &automatic
            }
        };
        wire::uuid(&selected.browser_id)?;
        let request = Request::Capture {
            version: 1,
            request_id: request_id.to_owned(),
            page_url: page_url.to_owned(),
            tab_id: selected.tab_id,
            include_session: options.include_session,
            media_selection: options.media_selection,
            expires_at_ms,
        };
        request.validate(wire::now()?)?;
        match self.exchange(&selected.browser_id, &request, stop).await? {
            Outcome::Capture { capture } => Ok(*capture),
            Outcome::Error { code } => Err(code),
            _ => Err(Error::Protocol),
        }
    }

    /// Collect one authorized account's session from an explicit profile/tab.
    /// The result is private transport material, never proof of authentication.
    pub async fn credentials(
        &self,
        request_id: &str,
        page_url: &str,
        expires_at_ms: u64,
        target: CredentialTarget,
        selected: &Selection,
        stop: &CancellationToken,
    ) -> Result<CredentialRefresh, Error> {
        let request = Request::Credentials {
            version: 1,
            request_id: request_id.to_owned(),
            page_url: page_url.to_owned(),
            tab_id: selected.tab_id,
            target: Box::new(target),
            expires_at_ms,
        };
        match self.exchange(&selected.browser_id, &request, stop).await? {
            Outcome::Credentials { refresh } => Ok(*refresh),
            Outcome::Error { code } => Err(code),
            _ => Err(Error::Protocol),
        }
    }

    /// Discover authorized matching tabs without collecting session material.
    pub async fn credential_tabs(
        &self,
        browser_id: &str,
        rule_ref: RuleRef,
        collection: CollectionRule,
        expires_at_ms: u64,
        stop: &CancellationToken,
    ) -> Result<Vec<CredentialTab>, Error> {
        let request = Request::CredentialTabs {
            version: 1,
            request_id: Uuid::now_v7().to_string(),
            rule_ref,
            collection: Box::new(collection),
            expires_at_ms,
        };
        match self.exchange(browser_id, &request, stop).await? {
            Outcome::CredentialTabs { tabs } => Ok(tabs),
            Outcome::Error { code } => Err(code),
            _ => Err(Error::Protocol),
        }
    }

    async fn exchange(
        &self,
        browser_id: &str,
        request: &Request,
        stop: &CancellationToken,
    ) -> Result<Outcome, Error> {
        wire::uuid(browser_id)?;
        request.validate(wire::now()?)?;
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let expires = request.expiry().ok_or(Error::InvalidRequest)?;
        let (mut reader, mut writer) = self.connect(browser_id, expires).await?;
        let remaining = || -> Result<Duration, Error> {
            let time = wire::now()?;
            if expires <= time {
                return Err(Error::Expired);
            }
            Ok(Duration::from_millis(expires - time))
        };
        tokio::time::timeout(
            remaining()?,
            framing::write(&mut writer, request, MAX_CONTROL_BYTES),
        )
        .await
        .map_err(|_| Error::Expired)??;
        let read = framing::read::<_, Reply>(&mut reader, request.reply_limit());
        tokio::pin!(read);
        let reason = tokio::select! {
            biased;
            _ = stop.cancelled() => Error::Cancelled,
            response = &mut read => {
                let reply = response?.ok_or(Error::Disconnected)?;
                reply.validate(request, wire::now()?)?;
                return Ok(reply.result);
            }
            _ = tokio::time::sleep(Duration::from_millis(expires.saturating_sub(wire::now()?))) => Error::Expired,
        };
        // After cancellation, keep observing until the matching terminal or
        // transport EOF. A timeout is not a worker join and cannot free busy.
        framing::write(&mut writer, &request.cancel(), MAX_CONTROL_BYTES).await?;
        let reply = read.await?.ok_or(Error::Disconnected)?;
        reply.validate(request, wire::now()?)?;
        Err(reason)
    }

    pub(super) async fn connect(
        &self,
        browser_id: &str,
        expires: u64,
    ) -> Result<(OwnedReadHalf, OwnedWriteHalf), Error> {
        wire::uuid(browser_id)?;
        local::directory(&self.config, false)?;
        let path = self.config.directory.join(format!("{browser_id}.sock"));
        let before = local::socket(&path)?;
        let remaining = || -> Result<Duration, Error> {
            let time = wire::now()?;
            if expires <= time {
                return Err(Error::Expired);
            }
            Ok(Duration::from_millis(expires - time))
        };
        let stream = tokio::time::timeout(remaining()?, UnixStream::connect(&path))
            .await
            .map_err(|_| Error::Expired)?
            .map_err(|_| Error::Disconnected)?;
        local::peer(&stream)?;
        if !local::same(&before, &local::socket(&path)?) {
            return Err(Error::Protocol);
        }
        let (mut reader, writer) = stream.into_split();
        let connected: Connected =
            tokio::time::timeout(remaining()?, framing::read(&mut reader, MAX_FRAME_BYTES))
                .await
                .map_err(|_| Error::Expired)??
                .ok_or(Error::Disconnected)?;
        if connected.version != 1
            || connected.browser_id != browser_id
            || connected.extension_origin != self.config.extension_origin
        {
            return Err(Error::Protocol);
        }
        Ok((reader, writer))
    }
}
