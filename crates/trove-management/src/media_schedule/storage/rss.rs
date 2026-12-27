//! A synced Catalog item alone never grants permission to contact a feed.
//! Only the approving node stores the stable, credential-free endpoint.
use super::{
    MediaSchedule, State, SubscriptionItem, directory,
    http::{HttpFeed, safe_url},
    refresh::RefreshReport,
};
use crate::{
    Error, ManagementStore, Result,
    media_schedule::{Episode, NasRefresh, Preferences, Scope, id},
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};
use tokio::sync::Notify;

use trove_core::library::catalog::{
    ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionFilters, SubscriptionKind,
    SubscriptionRoute,
};
use weft_core::CancellationToken;

mod imports;
mod sources;
pub use imports::{ImportCandidate, ImportState};
pub(super) use sources::source_key;
pub use sources::{RssSource, RssSourceEdit};

// Leave one full feed-response timeout inside the 15-minute discovery
// budget. The manual import approval lifetime is independent of this timer.
pub const RSS_INTERVAL_MS: i64 = 15 * 60 * 1000 - super::http::REQUEST_TIMEOUT.as_millis() as i64;
const CALENDAR_LIMIT: usize = 256;
pub(super) const SOURCE: &str = "media-rss";

/// A replacement command. The resolved rules live only in Preferences.
#[derive(Clone, PartialEq, Eq)]
pub enum RssScope {
    Paused,
    All,
    Season(u32),
    NewEpisodes,
    NewSeason(u32),
    Episodes { season: u32, numbers: Vec<u32> },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::media_schedule) struct Grant {
    anchor: String,
    feeds: BTreeMap<String, String>,
    pub(super) retired_claims: BTreeSet<String>,
    // None is an explicit absence of local scheduling consent.
    next_poll_ms: Option<i64>,
    // An empty completed scan is still a baseline. A later selection
    // must not re-arm it or reuse an earlier check's local authority.
    catalog_seen: bool,
    epoch: String,
    highest: BTreeMap<u32, u32>,
    calendar: Vec<RssEpisode>,
    manual_imports: Option<String>,
    imports: Vec<imports::Choice>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct RssEpisode {
    pub episode: Episode,
    pub first_seen_ms: i64,
    pub published_at_ms: Option<i64>,
    #[serde(skip)]
    pub published: bool,
}

pub struct LocalRss {
    pub id: String,
    pub title: String,
    pub feeds: Vec<RssSource>,
    pub series: Scope,
    pub seasons: Vec<(u32, Scope)>,
    pub can_check: bool,
    pub next_poll_ms: Option<i64>,
    pub manual_imports: bool,
    pub height: Option<u16>,
    pub subtitle_group: Option<String>,
    pub simplified_chinese: bool,
    pub calendar: Vec<RssEpisode>,
    pub selected: Vec<Episode>,
}

fn catalog(e: weft_core::ConnectError) -> Error {
    Error::Catalog(e.into())
}

pub(super) fn endpoint(raw: &str) -> Result<Url> {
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
        || draft.external_id != identity(&draft.title, &grant.anchor)
    {
        return Err(Error::Disabled);
    }
    Ok(grant)
}

pub(super) fn authorized(
    schedule: &MediaSchedule,
    state: &State,
    item: &SubscriptionItem,
) -> Result<()> {
    let grant = binding(state, item)?;
    if schedule
        .rss_epoch
        .as_ref()
        .is_some_and(|epoch| *epoch != grant.epoch)
    {
        return Err(Error::Disabled);
    }
    if !state
        .preferences
        .as_ref()
        .is_some_and(Preferences::can_check)
    {
        return Err(Error::Disabled);
    }
    Ok(())
}

impl RssScope {
    fn selected(&self) -> Result<BTreeSet<Episode>> {
        let Self::Episodes { season, numbers } = self else {
            return Ok(BTreeSet::new());
        };
        if !(1..=999).contains(season)
            || numbers.is_empty()
            || numbers.len() > CALENDAR_LIMIT
            || numbers.iter().any(|n| !(1..=99_999).contains(n))
        {
            return Err(Error::Invalid("invalid episode selection"));
        }
        let selected = numbers
            .iter()
            .map(|&number| Episode {
                season: *season,
                number,
            })
            .collect::<BTreeSet<_>>();
        if selected.len() != numbers.len() {
            return Err(Error::Invalid("duplicate episode selection"));
        }
        Ok(selected)
    }

    fn apply(&self, p: &mut Preferences, known: &[Episode]) -> Result<()> {
        p.set_scope(None, Scope::Off, &[]);
        match *self {
            Self::Paused => {}
            Self::All => p.set_scope(None, Scope::All, &[]),
            Self::Season(n @ 1..=999) => p.set_scope(Some(n), Scope::All, &[]),
            Self::NewEpisodes => p.set_scope(None, Scope::New, known),
            Self::NewSeason(n @ 1..=999) => p.set_scope(Some(n), Scope::New, known),
            Self::Episodes { .. } => p.pick(self.selected()?),
            _ => return Err(Error::Invalid("invalid season")),
        }
        Ok(())
    }
}

impl LocalRss {
    pub(crate) fn preview(title: &str, url: &str) -> Result<String> {
        if title.trim().is_empty() || title.len() > 256 || title.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid series title"));
        }
        Ok(endpoint(url)?.origin().ascii_serialization())
    }

    /// Explicit local action. Repeating approval never resumes a paused feed.
    pub async fn approve(
        store: &ManagementStore,
        workspace: &str,
        title: String,
        url: String,
        scope: RssScope,
    ) -> Result<String> {
        Self::install(store, workspace, title, url, scope, false).await
    }

    /// This grant is created once. Reapproving a disabled grant must never
    /// reinstate its manual authority, even across concurrent socket calls.
    pub(crate) async fn approve_imports(
        store: &ManagementStore,
        workspace: &str,
        title: String,
        url: String,
    ) -> Result<String> {
        Self::install(store, workspace, title, url, RssScope::All, true).await
    }

    async fn install(
        store: &ManagementStore,
        workspace: &str,
        title: String,
        url: String,
        scope: RssScope,
        manual: bool,
    ) -> Result<String> {
        if cfg!(target_os = "tvos") {
            return Err(Error::Disabled);
        }
        Self::preview(&title, &url)?;
        let title = title.trim().to_owned();
        let url = endpoint(&url)?.to_string();
        let mut prefs = Preferences::online_only();
        scope.apply(&mut prefs, &[])?;
        let anchor = source_key(&url);
        prefs.sources.push(anchor.clone());
        let external_id = identity(&title, &anchor);
        let (s, draft) = collection(store, workspace, SOURCE, title, external_id).await?;
        s.change(|state, item, _| {
            s.local_executor(item)?;
            if item.subscription != draft || state.retired == Some(item.revision) {
                return Err(Error::Conflict);
            }
            if state.rss.is_some() {
                binding(state, item)?;
                if manual {
                    return Err(Error::Conflict);
                }
            } else {
                state.revision = item.revision;
                state.rss = Some(Grant {
                    feeds: BTreeMap::from([(anchor.clone(), url)]),
                    anchor,
                    retired_claims: BTreeSet::new(),
                    catalog_seen: false,
                    epoch: id(),
                    next_poll_ms: None,
                    highest: Default::default(),
                    calendar: vec![],
                    manual_imports: manual.then(id),
                    imports: vec![],
                });
                state.preferences = Some(prefs);
            }
            Ok(item.item_id.clone())
        })
        .await
    }

    pub async fn list(store: &ManagementStore, workspace: &str) -> Result<Vec<Self>> {
        let mut result = vec![];
        Self::visit(store, workspace, |s, state, item, grant, _| {
            let prefs = state.preferences.as_ref().ok_or(Error::Schema)?;
            let mut calendar = grant.calendar.clone();
            for row in &mut calendar {
                let prefix = format!("{}:{}:", row.episode.season, row.episode.number);
                row.published = state
                    .slots
                    .range(prefix.clone()..)
                    .take_while(|(key, _)| key.starts_with(&prefix))
                    .any(|(_, slot)| slot.published.is_some());
            }
            result.push(Self {
                id: s.subscription.clone(),
                title: item.subscription.title.clone(),
                feeds: grant.public_sources(state)?,
                series: prefs.series_scope(),
                seasons: prefs.season_scopes().collect(),
                can_check: prefs.can_check(),
                selected: prefs.picks.iter().copied().collect(),
                next_poll_ms: grant.next_poll_ms,
                manual_imports: grant.manual_imports.is_some(),
                height: prefs.height,
                subtitle_group: prefs.subtitle_group.clone(),
                simplified_chinese: prefs.simplified_chinese,
                calendar,
            });
            Ok(())
        })
        .await?;
        Ok(result)
    }

    async fn visit(
        store: &ManagementStore,
        workspace: &str,
        mut visit: impl FnMut(&MediaSchedule, &State, &SubscriptionItem, &Grant, i64) -> Result<()>,
    ) -> Result<()> {
        MediaSchedule::visit_local(store, workspace, SOURCE, |s, state, item, now| {
            if let Ok(grant) = binding(state, item) {
                visit(s, state, item, grant, now)?;
            }
            Ok(())
        })
        .await
    }
}

pub(super) async fn collection(
    store: &ManagementStore,
    workspace: &str,
    provider: &str,
    title: String,
    external_id: ExternalId,
) -> Result<(MediaSchedule, SubscriptionDraft)> {
    if cfg!(target_os = "tvos") {
        return Err(Error::Disabled);
    }
    let library = store.library(workspace)?;
    library.catalog().initialize().await.map_err(catalog)?;
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::Collection,
        external_id,
        title,
        source_provider: provider.into(),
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
    Ok((s, draft))
}

impl MediaSchedule {
    pub(super) async fn visit_local(
        store: &ManagementStore,
        workspace: &str,
        provider: &str,
        mut visit: impl FnMut(&MediaSchedule, &State, &SubscriptionItem, i64) -> Result<()>,
    ) -> Result<()> {
        let library = store.library(workspace)?;
        library.catalog().initialize().await.map_err(catalog)?;
        let mut after = String::new();
        loop {
            let page = library
                .catalog()
                .subscription_page(after, 100)
                .await
                .map_err(catalog)?;
            for entry in page.entries {
                if entry.subscription.source_provider != provider {
                    continue;
                }
                let s = MediaSchedule::open(store, workspace, &entry.item_id).await?;
                s.change(|state, item, now| {
                    if s.local_executor(item).is_ok() {
                        visit(&s, state, item, now)?;
                    }
                    Ok(())
                })
                .await?;
            }
            if !page.has_more {
                return Ok(());
            }
            after = page.through;
        }
    }
}

/// Update the local calendar and freeze the first successful scan before selection.
/// Retain season maxima independently of the bounded UI history.
pub(super) fn record(
    state: &mut State,
    episodes: impl Iterator<Item = (Episode, Option<i64>)>,
    now: i64,
) -> Result<()> {
    let Some(grant) = state.rss.as_mut() else {
        return Ok(());
    };
    for (episode, published_at_ms) in episodes {
        if published_at_ms.is_none_or(|date| date <= now) {
            let high = grant.highest.entry(episode.season).or_default();
            *high = (*high).max(episode.number);
        }
        if let Some(row) = grant.calendar.iter_mut().find(|r| r.episode == episode) {
            if let Some(date) = published_at_ms {
                row.published_at_ms = Some(row.published_at_ms.map_or(date, |old| old.min(date)));
            }
        } else {
            grant.calendar.push(RssEpisode {
                episode,
                first_seen_ms: now,
                published_at_ms,
                published: false,
            });
        }
    }
    // Keep the newest episode numbers. An old entry on a long feed must not
    // repeatedly reappear as newly discovered after it leaves the window.
    grant.calendar.sort_by_key(|r| std::cmp::Reverse(r.episode));
    grant.calendar.truncate(CALENDAR_LIMIT);
    grant
        .calendar
        .sort_by_key(|r| std::cmp::Reverse(r.published_at_ms.unwrap_or(r.first_seen_ms)));
    if !grant.catalog_seen {
        state
            .preferences
            .as_mut()
            .ok_or(Error::Schema)?
            .set_baselines(&grant.highest);
        grant.catalog_seen = true;
    }
    Ok(())
}

impl Grant {
    fn known(&self) -> Vec<Episode> {
        self.highest
            .iter()
            .map(|(&season, &number)| Episode { season, number })
            .collect()
    }
}

impl LocalRss {
    /// Run one serial foreground loop per host workspace. The callback must use
    /// refresh_due_rss, which claims a deadline atomically across observers.
    pub async fn run<F, Fut>(
        store: &ManagementStore,
        workspace: &str,
        stop: &CancellationToken,
        wake: &Notify,
        mut refresh: F,
    ) -> Result<()>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = ()>,
    {
        MediaSchedule::drive(store, workspace, stop, Some(wake), |id, _| refresh(id)).await
    }
}

impl MediaSchedule {
    /// The exclusive NAS owner serializes explicit requests, feeds and directory scans.
    pub async fn run_nas<F, Fut>(
        store: &ManagementStore,
        workspace: &str,
        stop: &CancellationToken,
        refresh: F,
    ) -> Result<()>
    where
        F: FnMut(String, NasRefresh) -> Fut,
        Fut: Future<Output = ()>,
    {
        Self::drive(store, workspace, stop, None, refresh).await
    }

    async fn drive<F, Fut>(
        store: &ManagementStore,
        workspace: &str,
        stop: &CancellationToken,
        foreground: Option<&Notify>,
        mut refresh: F,
    ) -> Result<()>
    where
        F: FnMut(String, NasRefresh) -> Fut,
        Fut: Future<Output = ()>,
    {
        if cfg!(target_os = "tvos") {
            return Err(Error::Disabled);
        }
        if foreground.is_none() {
            MediaSchedule::ensure_table(store).await?;
        }
        let mut next_scan = i64::MIN;
        let mut next_directory = i64::MIN;
        while !stop.is_cancelled() {
            if foreground.is_none() {
                for (subscription, ticket) in LocalRss::pending_imports(store, workspace).await? {
                    if stop.is_cancelled() {
                        return Ok(());
                    }
                    refresh(subscription, NasRefresh::Import(ticket)).await;
                }
            }
            if store.now_ms() >= next_scan {
                let rows = LocalRss::list(store, workspace).await?;
                let mut deadline = store.now_ms().saturating_add(RSS_INTERVAL_MS);
                for row in rows {
                    if stop.is_cancelled() {
                        return Ok(());
                    }
                    if !row.can_check {
                        continue;
                    }
                    let Some(due) = row.next_poll_ms else {
                        continue;
                    };
                    let now = store.now_ms();
                    if due <= now {
                        refresh(row.id, NasRefresh::Feed).await;
                        deadline = deadline.min(now.saturating_add(RSS_INTERVAL_MS));
                    } else {
                        deadline = deadline.min(due)
                    }
                }
                next_scan = deadline;
            }
            if foreground.is_none() && store.now_ms() >= next_directory {
                next_directory = store.now_ms().saturating_add(directory::PERIOD_MS);
                for (id, due) in directory::LocalDirectory::deadlines(store, workspace).await? {
                    if stop.is_cancelled() {
                        return Ok(());
                    }
                    let now = store.now_ms();
                    if due <= now {
                        refresh(id, NasRefresh::Directory).await;
                        next_directory =
                            next_directory.min(now.saturating_add(directory::RETRY_MS));
                    } else {
                        next_directory = next_directory.min(due);
                    }
                }
            }
            let deadline = if foreground.is_some() {
                next_scan
            } else {
                next_scan.min(next_directory)
            };
            let wait = deadline
                .saturating_sub(store.now_ms())
                .clamp(1, RSS_INTERVAL_MS) as u64;
            if let Some(wake) = foreground {
                tokio::select! {biased;
                    _=stop.cancelled()=>break,
                    _=wake.notified()=>{},
                    _=tokio::time::sleep(Duration::from_millis(wait))=>{},
                }
                next_scan = i64::MIN;
            } else {
                tokio::select! {biased;
                    _=stop.cancelled()=>break,
                    _=store.directory_reads.changed.notified()=>next_directory=i64::MIN,
                    _=tokio::time::sleep(Duration::from_millis(wait.min(10_000)))=>{},
                }
            }
        }
        Ok(())
    }
}

impl MediaSchedule {
    pub async fn set_rss_scope(&self, scope: RssScope) -> Result<()> {
        self.edit_rss_rules(|prefs, known| scope.apply(prefs, known))
            .await
    }

    /// Set just this season, or clear its override to inherit the series.
    pub async fn set_rss_season(&self, season: u32, scope: Option<Scope>) -> Result<()> {
        if !(1..=999).contains(&season) {
            return Err(Error::Invalid("invalid season"));
        }
        self.edit_rss_rules(|prefs, known| {
            match scope {
                Some(scope) => prefs.set_scope(Some(season), scope, known),
                None => prefs.inherit_season(season),
            }
            Ok(())
        })
        .await
    }

    /// Add specific installments without expanding the automatic grant.
    pub async fn add_rss_episodes(&self, season: u32, numbers: Vec<u32>) -> Result<()> {
        let selection = RssScope::Episodes { season, numbers }.selected()?;
        self.edit_rss_rules(|prefs, _| {
            prefs.pick(selection);
            if prefs.picks.len() > CALENDAR_LIMIT {
                return Err(Error::Invalid("too many selected episodes"));
            }
            Ok(())
        })
        .await
    }

    async fn edit_rss_rules(
        &self,
        edit: impl FnOnce(&mut Preferences, &[Episode]) -> Result<()>,
    ) -> Result<()> {
        self.change(|state, item, _| {
            self.local_executor(item)?;
            binding(state, item)?;
            let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
            let prefs = state.preferences.as_mut().ok_or(Error::Schema)?;
            let old = prefs.clone();
            edit(prefs, &grant.known())?;
            prefs.keep_watermarks(&old);
            if *prefs != old {
                grant.next_poll_ms = None;
                grant.reset_requests();
            }
            Ok(())
        })
        .await
    }

    pub async fn set_rss_automatic(&self, enabled: bool) -> Result<()> {
        self.change(|state, item, now| {
            self.local_executor(item)?;
            binding(state, item)?;
            let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
            if enabled {
                if !state
                    .preferences
                    .as_ref()
                    .is_some_and(Preferences::can_check)
                {
                    return Err(Error::Disabled);
                }
                if grant.next_poll_ms.is_none() {
                    grant.reset_requests();
                    grant.next_poll_ms = Some(now);
                }
            } else if grant.next_poll_ms.is_some() {
                grant.reset_requests();
                grant.next_poll_ms = None;
            }
            Ok(())
        })
        .await
    }

    pub async fn set_rss_filters(
        &self,
        height: Option<u16>,
        subtitle_group: Option<String>,
        simplified_chinese: bool,
    ) -> Result<()> {
        if !matches!(height, None | Some(480 | 720 | 1080 | 2160)) {
            return Err(Error::Invalid("unsupported RSS height"));
        }
        self.change(|state, item, _| {
            self.local_executor(item)?;
            binding(state, item)?;
            let prefs = state.preferences.as_mut().ok_or(Error::Schema)?;
            let previous = prefs.clone();
            prefs.height = height;
            prefs.subtitle_group = subtitle_group
                .map(|g| g.trim().to_owned())
                .filter(|g| !g.is_empty());
            prefs.simplified_chinese = simplified_chinese;
            prefs.validate()?;
            if *prefs != previous {
                state.rss.as_mut().ok_or(Error::Disabled)?.reset_requests();
            }
            Ok(())
        })
        .await
    }

    pub async fn refresh_due_rss(
        &self,
        staging: PathBuf,
        probe: impl Into<crate::media_schedule::VideoProbe>,
        stop: &CancellationToken,
    ) -> Result<RefreshReport> {
        self.check_rss(staging, probe, stop, true).await
    }

    pub async fn refresh_rss(
        &self,
        staging: PathBuf,
        probe: impl Into<crate::media_schedule::VideoProbe>,
        stop: &CancellationToken,
    ) -> Result<RefreshReport> {
        self.check_rss(staging, probe, stop, false).await
    }

    async fn check_rss(
        &self,
        staging: PathBuf,
        probe: impl Into<crate::media_schedule::VideoProbe>,
        stop: &CancellationToken,
        scheduled: bool,
    ) -> Result<RefreshReport> {
        let (url, epoch) = self
            .change(|state, item, now| {
                self.authorize_source(SOURCE, state, item)?;
                super::publication::stopped(stop)?;
                let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
                if scheduled && grant.next_poll_ms.is_none_or(|due| due > now) {
                    return Err(Error::Disabled);
                }
                if grant.next_poll_ms.is_some() {
                    grant.next_poll_ms = Some(now.saturating_add(RSS_INTERVAL_MS));
                }
                let key = state
                    .preferences
                    .as_ref()
                    .and_then(|p| p.sources.first())
                    .ok_or(Error::Disabled)?;
                Ok((grant.endpoint_for(key)?, grant.epoch.clone()))
            })
            .await?;
        self.store
            .library(&self.workspace)?
            .media()
            .initialize()
            .await
            .map_err(catalog)?;
        let mut check = self.clone();
        check.rss_epoch = Some(epoch);
        let feed = HttpFeed::new(&check, SOURCE, url, staging, probe)?;
        let transfer = CancellationToken::new();
        check
            .run_granted(stop, &transfer, feed.refresh(&check, None, &transfer))
            .await
    }
}
