//! A synced Catalog item alone never grants permission to contact a feed.
//! Only the approving node stores the stable, credential-free endpoint.
use super::{
    MediaSchedule, State, SubscriptionItem,
    http::{HttpFeed, safe_url},
    refresh::RefreshReport,
};
use crate::{
    Error, ManagementStore, Result,
    media_schedule::{Preferences, Scope, id},
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use trove_core::library::catalog::{
    ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
    SubscriptionRoute,
};
use weft_core::CancellationToken;

pub(super) const SOURCE: &str = "media-rss";

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub enum RssScope {
    Paused,
    All,
    Season(u32),
}

#[derive(Serialize, Deserialize)]
pub(in crate::media_schedule) struct Grant {
    pub(super) url: String,
    scope: RssScope,
}

pub struct LocalRss {
    pub id: String,
    pub title: String,
    pub origin: String,
    pub scope: RssScope,
}

fn catalog(e: weft_core::ConnectError) -> Error {
    Error::Catalog(e.into())
}

fn endpoint(raw: &str) -> Result<Url> {
    let invalid = Error::Invalid("expected a stable RSS endpoint");
    let url = Url::parse(raw).map_err(|_| invalid.clone())?;
    if raw.len() > 2048
        || !safe_url(&url)
        || url.query().is_some()
        || raw.chars().any(char::is_control)
    {
        return Err(invalid);
    }
    Ok(url)
}

fn identity(title: &str, url: &str) -> ExternalId {
    ExternalId {
        namespace: "media-rss:collection".into(),
        value: blake3::hash(format!("{title}\0{url}").as_bytes())
            .to_hex()
            .to_string(),
    }
}

fn binding<'a>(state: &'a State, item: &SubscriptionItem) -> Result<&'a Grant> {
    let grant = state.rss.as_ref().ok_or(Error::Disabled)?;
    let draft = &item.subscription;
    if state.revision != item.revision
        || draft.source_provider != SOURCE
        || draft.external_id != identity(&draft.title, &grant.url)
    {
        return Err(Error::Disabled);
    }
    Ok(grant)
}

pub(super) fn authorized(state: &State, item: &SubscriptionItem) -> Result<()> {
    if binding(state, item)?.scope == RssScope::Paused {
        return Err(Error::Disabled);
    }
    Ok(())
}

impl RssScope {
    fn preferences(self) -> Result<Preferences> {
        let mut p = Preferences::online_only();
        match self {
            Self::Paused => {}
            Self::All => p.set_scope(None, Scope::All, &[]),
            Self::Season(n @ 1..=999) => p.set_scope(Some(n), Scope::All, &[]),
            _ => return Err(Error::Invalid("invalid season")),
        }
        Ok(p)
    }
}

impl LocalRss {
    /// Explicit local action. Repeating approval never resumes a paused feed.
    pub async fn approve(
        store: &ManagementStore,
        workspace: &str,
        title: String,
        url: String,
        scope: RssScope,
    ) -> Result<String> {
        if cfg!(target_os = "tvos") {
            return Err(Error::Disabled);
        }
        let title = title.trim().to_owned();
        if title.is_empty() || title.len() > 256 || title.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid series title"));
        }
        let url = endpoint(&url)?.to_string();
        let prefs = scope.preferences()?;
        let library = store.library(workspace)?;
        library.catalog().initialize().await.map_err(catalog)?;
        let draft = SubscriptionDraft {
            kind: SubscriptionKind::Collection,
            external_id: identity(&title, &url),
            title,
            source_provider: SOURCE.into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: 3600,
                manual_only: true,
                filters: SubscriptionFilters::default(),
                route_policy: SubscriptionRoute::Direct,
                execution_node_id: store.node_id.clone(),
                parent_item_id: None,
                account_ref: None,
                initial_window: None,
            },
        };
        let created = library
            .catalog()
            .ensure_subscription(id(), draft.clone())
            .await
            .map_err(catalog)?;
        let s = MediaSchedule::open(store, workspace, &created.item_id).await?;
        s.change(|state, item, _| {
            s.local_executor(item)?;
            if item.subscription != draft || state.retired == Some(item.revision) {
                return Err(Error::Conflict);
            }
            if state.rss.is_some() {
                binding(state, item)?;
            } else {
                state.revision = item.revision;
                state.rss = Some(Grant { url, scope });
                state.preferences = Some(prefs);
            }
            Ok(item.item_id.clone())
        })
        .await
    }

    pub async fn list(store: &ManagementStore, workspace: &str) -> Result<Vec<Self>> {
        let library = store.library(workspace)?;
        library.catalog().initialize().await.map_err(catalog)?;
        let mut result = vec![];
        let mut after = String::new();
        loop {
            let page = library
                .catalog()
                .subscription_page(after, 100)
                .await
                .map_err(catalog)?;
            for entry in page.entries {
                if entry.subscription.source_provider != SOURCE {
                    continue;
                }
                let s = MediaSchedule::open(store, workspace, &entry.item_id).await?;
                let row = s
                    .change(|state, item, _| {
                        if s.local_executor(item).is_err() {
                            return Ok(None);
                        }
                        let Ok(grant) = binding(state, item) else {
                            return Ok(None);
                        };
                        Ok(Some(Self {
                            id: item.item_id.clone(),
                            title: item.subscription.title.clone(),
                            origin: endpoint(&grant.url)?.origin().ascii_serialization(),
                            scope: grant.scope,
                        }))
                    })
                    .await?;
                result.extend(row);
            }
            if !page.has_more {
                return Ok(result);
            }
            after = page.through;
        }
    }
}

impl MediaSchedule {
    pub async fn set_rss_scope(&self, scope: RssScope) -> Result<()> {
        let prefs = scope.preferences()?;
        self.change(|state, item, _| {
            self.local_executor(item)?;
            binding(state, item)?;
            state.rss.as_mut().ok_or(Error::Disabled)?.scope = scope;
            state.preferences = Some(prefs);
            Ok(())
        })
        .await
    }

    pub async fn refresh_rss(
        &self,
        staging: PathBuf,
        probe: impl Into<crate::media_schedule::VideoProbe>,
        stop: &CancellationToken,
    ) -> Result<RefreshReport> {
        let url = self
            .change(|state, item, _| {
                self.authorize_source(SOURCE, state, item)?;
                endpoint(&binding(state, item)?.url)
            })
            .await?;
        self.store
            .library(&self.workspace)?
            .media()
            .initialize()
            .await
            .map_err(catalog)?;
        HttpFeed::new(self, SOURCE, url, staging, probe)?
            .refresh(self, None, stop)
            .await
    }
}
