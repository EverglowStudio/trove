//! A local grant allows a NAS owner to list one collection. A synchronized
//! subscription, an RSS grant and a matching filename grant no read authority.
mod imports;
mod mapping;
mod transfer;
use super::{MediaSchedule, State, SubscriptionItem, rss};
use crate::media_schedule::valid_edition;
use crate::{
    Error, ManagementStore, Result,
    media_schedule::{Episode, EpisodeMatch, LocalRss, id},
};
pub(super) use imports::{candidates, collect_pending, request};
pub(crate) use mapping::{Correction, Segment};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::Notify;
pub use transfer::{DirectoryContent, DirectoryLocator};
use trove_core::library::catalog::ExternalId;
use weft_core::CancellationToken;

pub(super) const SOURCE: &str = "media-directory";
pub(super) const PERIOD_MS: i64 = 178 * 60 * 1000;
// A crashed claimant leaves a short retry deadline, never a full poll period.
pub(super) const RETRY_MS: i64 = 60_000;

#[derive(Default, Clone)]
pub(crate) struct DirectoryReads {
    active: Arc<Mutex<BTreeMap<String, Weak<Read>>>>,
    pub(crate) changed: Arc<Notify>,
}

struct Read {
    ticket: Option<String>,
    stop: CancellationToken,
    done: CancellationToken,
}

impl Drop for Read {
    fn drop(&mut self) {
        self.done.cancel();
    }
}

impl DirectoryReads {
    fn begin(&self, id: &str, ticket: Option<&str>) -> Result<Arc<Read>> {
        let mut active = self.active.lock().expect("directory reads");
        active.retain(|_, read| read.strong_count() > 0);
        if active.contains_key(id) {
            return Err(Error::Disabled);
        }
        let read = Arc::new(Read {
            ticket: ticket.map(str::to_owned),
            stop: CancellationToken::new(),
            done: CancellationToken::new(),
        });
        active.insert(id.to_owned(), Arc::downgrade(&read));
        Ok(read)
    }

    pub(super) async fn drain(&self, id: &str) {
        self.drain_matching(id, |_| true).await;
    }

    async fn drain_matching(&self, id: &str, matches: impl FnOnce(Option<&str>) -> bool) {
        let read = self
            .active
            .lock()
            .expect("directory reads")
            .get(id)
            .and_then(Weak::upgrade);
        if let Some(read) = read.filter(|r| matches(r.ticket.as_deref())) {
            read.stop.cancel();
            let done = read.done.clone();
            drop(read);
            done.cancelled().await;
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalDirectory {
    pub base: String,
    pub allow_local: bool,
    season: Option<u32>,
}

#[derive(Serialize, Deserialize)]
pub(in crate::media_schedule) struct Grant {
    source: LocalDirectory,
    next_ms: Option<i64>,
    attempt: Option<String>,
    scan: Option<mapping::Scan>,
    corrections: BTreeMap<String, Correction>,
    imports: imports::Imports,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryIndex {
    pub indexed_at_ms: i64,
    pub matched_at_ms: i64,
    pub scanned: u32,
    pub hits: Vec<DirectoryHit>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryHit {
    pub episode: Episode,
    pub edition: String,
    // Opaque identity of a listing revision. It cannot be used as a stream.
    pub source_id: String,
    pub(crate) annotation: Option<mapping::Annotation>,
}

pub struct DirectoryFile {
    pub leaf: String,
    pub length: Option<u64>,
    pub validator: Option<String>,
}

impl LocalDirectory {
    fn parse(title: &str, url: &str, season: Option<u32>, allow_local: bool) -> Result<Self> {
        LocalRss::preview(title, url)?;
        let endpoint = rss::endpoint(url)?;
        if season == Some(0)
            || !endpoint.path().ends_with('/')
            || (endpoint.scheme() == "http" && !allow_local)
            || url.trim() != url
            || url.contains('\\')
        {
            return Err(Error::Invalid("invalid directory scope"));
        }
        Ok(Self {
            base: endpoint.to_string(),
            season,
            allow_local,
        })
    }

    pub(crate) fn preview(
        title: &str,
        url: &str,
        season: Option<u32>,
        allow_local: bool,
    ) -> Result<String> {
        let source = Self::parse(title, url, season, allow_local)?;
        Ok(rss::endpoint(&source.base)?.origin().ascii_serialization())
    }

    fn identity(&self, title: &str) -> Result<ExternalId> {
        Ok(ExternalId {
            namespace: "media-directory:collection".into(),
            value: digest(&(title, self))?,
        })
    }

    pub async fn approve(
        store: &ManagementStore,
        workspace: &str,
        title: String,
        url: String,
        season: Option<u32>,
        allow_local: bool,
    ) -> Result<String> {
        let source = Self::parse(&title, &url, season, allow_local)?;
        let title = title.trim().to_owned();
        let key = source.identity(&title)?;
        let (schedule, draft) = rss::collection(store, workspace, SOURCE, title, key).await?;
        schedule
            .change(|state, item, now| {
                schedule.local_executor(item)?;
                if item.subscription != draft
                    || state.retired == Some(item.revision)
                    || state.directory.is_some()
                    || state.rss.is_some()
                    || state.revision != 0
                {
                    return Err(Error::Conflict);
                }
                state.revision = item.revision;
                state.directory = Some(Grant {
                    source,
                    next_ms: Some(now),
                    attempt: None,
                    scan: None,
                    corrections: BTreeMap::new(),
                    imports: Default::default(),
                });
                Ok(())
            })
            .await?;
        store.directory_reads.changed.notify_one();
        Ok(schedule.subscription)
    }

    pub(super) async fn deadlines(
        store: &ManagementStore,
        workspace: &str,
    ) -> Result<Vec<(String, i64)>> {
        let mut result = Vec::new();
        MediaSchedule::visit_local(store, workspace, SOURCE, |schedule, state, item, _| {
            if let Ok(grant) = binding(state, item)
                && let Some(next) = grant.next_ms
            {
                result.push((schedule.subscription.clone(), next));
            }
            Ok(())
        })
        .await?;
        Ok(result)
    }
}

fn digest(value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

fn binding<'a>(state: &'a State, item: &SubscriptionItem) -> Result<&'a Grant> {
    let grant = state.directory.as_ref().ok_or(Error::Disabled)?;
    let sub = &item.subscription;
    if state.revision != item.revision
        || sub.source_provider != SOURCE
        || sub.external_id != grant.source.identity(&sub.title)?
    {
        return Err(Error::Disabled);
    }
    Ok(grant)
}

impl MediaSchedule {
    pub async fn directory_index(&self) -> Result<Option<DirectoryIndex>> {
        self.inspect_directory(None).await.map(|(index, _)| index)
    }

    pub async fn set_directory_automatic(&self, enabled: bool) -> Result<()> {
        self.change(|state, item, now| {
            self.local_executor(item)?;
            binding(state, item)?;
            let grant = state.directory.as_mut().ok_or(Error::Disabled)?;
            if enabled != grant.next_ms.is_some() {
                grant.next_ms = enabled.then_some(now);
                grant.attempt = None;
                grant.scan = None;
                grant.imports.disable(&state.slots)?;
            }
            Ok(())
        })
        .await?;
        if !enabled {
            self.store.directory_reads.drain(&self.subscription).await;
        }
        self.store.directory_reads.changed.notify_one();
        Ok(())
    }

    /// The NAS host supplies its bounded listing transport, never a content reader.
    pub async fn refresh_due_directory<F, Fut>(
        &self,
        stop: &CancellationToken,
        list: F,
    ) -> Result<DirectoryIndex>
    where
        F: FnOnce(LocalDirectory, CancellationToken) -> Fut,
        Fut: Future<Output = Result<Vec<DirectoryFile>>>,
    {
        let read = self.store.directory_reads.begin(&self.subscription, None)?;
        let attempt = id();
        let (source, title, started) = self
            .change(|state, item, now| {
                self.local_executor(item)?;
                let grant = binding(state, item)?;
                if grant.next_ms.is_none_or(|due| due > now)
                    || stop.is_cancelled()
                    || read.stop.is_cancelled()
                {
                    return Err(Error::Disabled);
                }
                let grant = state.directory.as_mut().ok_or(Error::Disabled)?;
                grant.attempt = Some(attempt.clone());
                grant.next_ms = Some(now.saturating_add(RETRY_MS));
                Ok((grant.source.clone(), item.subscription.title.clone(), now))
            })
            .await?;
        let work = list(source.clone(), read.stop.clone());
        tokio::pin!(work);
        let files = tokio::select! {
            biased;
            _ = stop.cancelled() => Err(Error::Closed),
            _ = read.stop.cancelled() => Err(Error::Disabled),
            _ = tokio::time::sleep(std::time::Duration::from_millis(RETRY_MS as u64)) => Err(Error::Evidence("directory listing deadline")),
            files = &mut work => Ok(files),
        };
        let files = match files {
            Ok(result) => result?,
            Err(error) => {
                read.stop.cancel();
                let _ = work.await;
                return Err(error);
            }
        };
        let indexed_at_ms = self.store.now_ms();
        if files.len() > 2048 {
            return Err(Error::Capacity);
        }
        let mut scan = mapping::Scan::new(indexed_at_ms, files.len() as u32);
        for file in files {
            if stop.is_cancelled() || read.stop.is_cancelled() {
                return Err(Error::Disabled);
            }
            scan.add(&self.subscription, &attempt, &title, source.season, file)?;
        }
        self.change(|state, item, now| {
            self.local_executor(item)?;
            let grant = binding(state, item)?;
            if stop.is_cancelled()
                || read.stop.is_cancelled()
                || grant.attempt.as_ref() != Some(&attempt)
            {
                return Err(Error::Disabled);
            }
            let grant = state.directory.as_mut().ok_or(Error::Disabled)?;
            scan.match_at(now);
            let index = scan.resolve(&grant.corrections)?;
            grant.next_ms = Some(started.saturating_add(PERIOD_MS));
            grant.attempt = None;
            grant.scan = Some(scan);
            grant.refresh_imports(&index, &state.slots, None)?;
            Ok(index)
        })
        .await
    }
}
