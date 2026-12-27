//! A local source grant belongs to one subscription and one approving node.
//! The catalog keeps only the digest of its original identity. Priority is
//! recorded once, in Preferences, independently of the active URL map.
use super::*;
use crate::media_schedule::{EpisodeMatch, FeedEntry};
use weft_core::CancellationToken;

const MAX_SOURCES: usize = 8;

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RssSource {
    pub key: String,
    pub origin: String,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RssSourceEdit {
    Add { url: String },
    Prefer { key: String },
    Remove { key: String },
}

pub(in crate::media_schedule::storage) fn source_key(url: &str) -> String {
    blake3::hash(url.as_bytes()).to_hex().to_string()
}

impl Grant {
    pub(in crate::media_schedule::storage) fn contains(&self, url: &Url) -> bool {
        self.feeds
            .get(&source_key(url.as_str()))
            .is_some_and(|v| v == url.as_str())
    }

    pub(in crate::media_schedule::storage) fn endpoint_for(&self, key: &str) -> Result<Url> {
        let url = endpoint(self.feeds.get(key).ok_or(Error::Disabled)?)?;
        if key != source_key(url.as_str()) {
            return Err(Error::Disabled);
        }
        Ok(url)
    }

    pub(super) fn ordered(&self, state: &State) -> Result<Vec<Url>> {
        let order = &state.preferences.as_ref().ok_or(Error::Disabled)?.sources;
        if !(1..=MAX_SOURCES).contains(&order.len())
            || self.feeds.len() != order.len()
            || order.iter().collect::<BTreeSet<_>>().len() != order.len()
        {
            return Err(Error::Disabled);
        }
        order.iter().map(|key| self.endpoint_for(key)).collect()
    }

    pub(super) fn public_sources(&self, state: &State) -> Result<Vec<RssSource>> {
        Ok(self
            .ordered(state)?
            .into_iter()
            .map(|url| RssSource {
                key: source_key(url.as_str()),
                origin: url.origin().ascii_serialization(),
            })
            .collect())
    }
}

impl MediaSchedule {
    pub async fn rss_sources(&self) -> Result<Vec<RssSource>> {
        self.change(|state, item, _| {
            self.local_executor(item)?;
            binding(state, item)?.public_sources(state)
        })
        .await
    }

    /// The editor sends the ordered keys it actually displayed. Never let
    /// an older snapshot remove a newly approved endpoint by row number.
    pub async fn edit_rss_source(&self, expected: Vec<String>, edit: RssSourceEdit) -> Result<()> {
        self.change(|state, item, _| {
            self.local_executor(item)?;
            let grant = binding(state, item)?;
            grant.ordered(state)?;
            if grant.awaiting_receipt() {
                return Err(Error::Conflict);
            }
            let order = &mut state.preferences.as_mut().ok_or(Error::Disabled)?.sources;
            if order != &expected {
                return Err(Error::Conflict);
            }
            let grant = state.rss.as_mut().ok_or(Error::Disabled)?;
            match edit {
                RssSourceEdit::Add { url } => {
                    if url.trim() != url || url.contains('\\') {
                        return Err(Error::Invalid("invalid feed URL"));
                    }
                    let url = endpoint(&url)?.to_string();
                    let key = source_key(&url);
                    if grant.feeds.contains_key(&key) {
                        return Err(Error::Conflict);
                    }
                    if order.len() >= MAX_SOURCES {
                        return Err(Error::Capacity);
                    }
                    grant.feeds.insert(key.clone(), url);
                    order.push(key);
                }
                RssSourceEdit::Prefer { key } => {
                    let index = order
                        .iter()
                        .position(|v| v == &key)
                        .ok_or(Error::Conflict)?;
                    if index == 0 {
                        return Ok(());
                    }
                    order[..=index].rotate_right(1);
                }
                RssSourceEdit::Remove { key } => {
                    if order.len() == 1 || grant.feeds.remove(&key).is_none() {
                        return Err(Error::Conflict);
                    }
                    order.retain(|v| v != &key);
                }
            }
            // Keep old commands until the owner checks the original receipts
            // under the writer gate. A different feed must never adopt a partial.
            grant.retired_claims = state
                .slots
                .values()
                .filter_map(|s| s.pending.as_ref())
                .filter(|c| c.release.source == SOURCE && !c.release.object.starts_with("bt-"))
                .map(|c| c.command.clone())
                .collect();
            grant.next_poll_ms = None;
            grant.reset_requests();
            grant.imports.clear();
            Ok(())
        })
        .await
    }
}

impl HttpFeed {
    /// Poll all approved metadata endpoints in one bounded request window.
    /// A missing feed cannot silently lower the initial new-only watermark.
    pub(in crate::media_schedule::storage) async fn read_sources(
        client: &reqwest::Client,
        urls: &[Url],
        instance: &str,
        accepts_size: impl Fn(u64) -> bool + Copy,
        stop: &CancellationToken,
    ) -> Result<Vec<FeedEntry>> {
        if !(1..=MAX_SOURCES).contains(&urls.len()) {
            return Err(Error::Disabled);
        }
        let work = futures::future::try_join_all(
            urls.iter()
                .map(|url| Self::read_feed(client, url, instance, accepts_size)),
        );
        tokio::select! {
            biased;
            _=stop.cancelled()=> Err(Error::Closed),
            rows=work=>Ok(rows?.into_iter().flatten().collect()),
        }
    }

    pub(in crate::media_schedule::storage) async fn poll_releases(
        &self,
        schedule: &MediaSchedule,
        stop: &CancellationToken,
    ) -> Result<Vec<FeedEntry>> {
        if self.source != SOURCE {
            return self.poll(schedule, stop).await;
        }
        let urls = schedule
            .change(|state, item, _| {
                self.authorized(schedule, state, item)?;
                binding(state, item)?.ordered(state)
            })
            .await?;
        self.poll_sources(&urls, stop).await
    }
}

// Keep every release on the highest eligible feed. Both the automatic
// selector and manual tickets must still reject ambiguity within that feed.
pub(super) fn prefer_sources(
    prefs: &Preferences,
    entries: &mut Vec<(FeedEntry, EpisodeMatch)>,
    now: i64,
) -> Result<()> {
    let mut selected = BTreeMap::<String, (usize, Vec<_>)>::new();
    for (entry, m) in entries.drain(..) {
        if entry.published_at_ms.is_some_and(|v| v > now)
            || prefs
                .select(&[HttpFeed::candidate(SOURCE, &entry, &m)])
                .is_none()
        {
            continue;
        }
        let rank = prefs.source_rank(&entry.feed_key).ok_or(Error::Disabled)?;
        let (best, candidates) = selected
            .entry(m.target.key()?)
            .or_insert_with(|| (rank, Vec::new()));
        if rank < *best {
            *best = rank;
            candidates.clear();
        }
        if rank == *best {
            candidates.push((entry, m));
        }
    }
    entries.extend(selected.into_values().flat_map(|(_, v)| v));
    Ok(())
}
