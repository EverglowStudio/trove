//! RSS 2.0 MP4 enclosures. A host authorizes one feed on one subscription.
//! Network locations are ephemeral and never enter the catalog or ledger.
use super::publication::{Publication, reserve, stopped, stream_error};
use super::{MediaSchedule, State, SubscriptionItem};
use crate::media_schedule::{
    Claim, Error, Release, ReleaseKind, Result, Target, Transfer, check_key, id,
};
use reqwest::{Client, Response, Url, header};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};
use weft_core::CancellationToken;

mod partial;
use partial::Partial;

async fn blocking<T: Send + 'static>(
    gate: tokio::sync::OwnedMutexGuard<()>,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let context = weft_core::diagnostics::file_io::current();
    tokio::task::spawn_blocking(move || {
        let _gate = gate;
        context.scope_sync(work)
    })
    .await?
}

const MAX_FEED: usize = 1024 * 1024;
const CHUNK: u64 = weft_core::files::CHECKPOINT_BYTES;
const _: () = assert!(CHUNK.is_multiple_of(weft_core::files::CHUNK_SIZE as u64));

#[derive(Deserialize)]
struct Rss {
    channel: Channel,
}
#[derive(Deserialize)]
struct Channel {
    #[serde(default)]
    item: Vec<Entry>,
}
#[derive(Deserialize)]
struct Entry {
    #[serde(rename = "pubDate")]
    pub_date: Option<String>,
    guid: Option<String>,
    title: String,
    enclosure: Option<Enclosure>,
}
#[derive(Deserialize)]
struct Enclosure {
    #[serde(rename = "@url")]
    url: String,
    #[serde(rename = "@type")]
    mime: String,
    #[serde(rename = "@length")]
    length: u64,
}

pub struct HttpFeed {
    client: Client,
    url: Url,
    subscription: String,
    pub(super) source: String,
    staging: PathBuf,
    verifier: crate::media_schedule::VideoProbe,
    instance: String,
}

pub struct FeedEntry {
    pub(super) published_at_ms: Option<i64>,
    pub title: String,
    pub guid: String,
    url: Url,
    length: u64,
    instance: String,
    pub(super) feed_key: String,
    object: String,
}

impl FeedEntry {
    // Keep only a digest of the full enclosure, including any query string.
    pub(super) fn fingerprint(&self) -> Result<String> {
        let bytes = serde_json::to_vec(&(
            &self.feed_key,
            &self.guid,
            &self.title,
            self.url.as_str(),
            self.length,
            self.published_at_ms,
        ))
        .map_err(|_| Error::Schema)?;
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }
}

/// Resolved by the host after an unambiguous series and installment match.
/// Only pass fresh primary RSS releases without competing transfers here.
/// Replacements must go through observe/confirm and the transfer owner's gate.
pub struct EpisodeMatch {
    pub target: Target,
    pub kind: ReleaseKind,
    pub height: u16,
    pub simplified_chinese: bool,
    pub subtitle_group: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Download {
    Skipped,
    Published { file_id: String, clip_id: String },
}

fn network(_: reqwest::Error) -> Error {
    Error::Evidence("media HTTP transfer failed")
}
pub(super) fn safe_url(url: &Url) -> bool {
    url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https"
            || (url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))))
}

pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

impl HttpFeed {
    /// Host-supplied paths must be private to this runtime. The executable
    /// is a trusted absolute local path, never supplied by the feed.
    pub fn new(
        schedule: &MediaSchedule,
        source: &str,
        url: Url,
        staging: PathBuf,
        verifier: impl Into<crate::media_schedule::VideoProbe>,
    ) -> Result<Self> {
        let verifier = verifier.into();
        check_key(source)?;
        if !safe_url(&url) || !staging.is_absolute() || !verifier.valid() {
            return Err(Error::Invalid("unauthorized media feed or host path"));
        }
        let client = Self::client()?;
        Ok(Self {
            client,
            url,
            subscription: schedule.subscription.clone(),
            source: source.into(),
            staging,
            verifier,
            instance: id(),
        })
    }

    pub(super) fn client() -> Result<Client> {
        Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(network)
    }

    pub(super) fn authorized(
        &self,
        s: &MediaSchedule,
        state: &State,
        item: &SubscriptionItem,
    ) -> Result<()> {
        if self.subscription != item.item_id
            || (self.source == super::rss::SOURCE
                && (s.rss_epoch.is_none()
                    || state
                        .rss
                        .as_ref()
                        .is_none_or(|grant| !grant.contains(&self.url))))
        {
            return Err(Error::Disabled);
        }
        s.authorize_source(&self.source, state, item)
    }

    /// Full scans intentionally revisit unfinished entries after interruption.
    /// Published IDs are filtered before issuing any enclosure requests.
    pub async fn poll(
        &self,
        s: &MediaSchedule,
        stop: &CancellationToken,
    ) -> Result<Vec<FeedEntry>> {
        s.change(|state, item, _| self.authorized(s, state, item))
            .await?;
        self.poll_sources(std::slice::from_ref(&self.url), stop)
            .await
    }

    pub(super) async fn poll_sources(
        &self,
        urls: &[Url],
        stop: &CancellationToken,
    ) -> Result<Vec<FeedEntry>> {
        Self::read_sources(
            &self.client,
            urls,
            &self.instance,
            |n| self.verifier.accepts_size(n),
            stop,
        )
        .await
    }

    pub(super) async fn read_feed(
        client: &Client,
        feed: &Url,
        instance: &str,
        accepts_size: impl Fn(u64) -> bool,
    ) -> Result<Vec<FeedEntry>> {
        let mut response = client.get(feed.clone()).send().await.map_err(network)?;
        if response.status() != 200 {
            return Err(Error::Evidence("RSS response rejected"));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(network)? {
            if body.len() + chunk.len() > MAX_FEED {
                return Err(Error::Capacity);
            }
            body.extend_from_slice(&chunk);
        }
        let rss: Rss = quick_xml::de::from_reader(body.as_slice())
            .map_err(|_| Error::Invalid("invalid RSS feed"))?;
        if rss.channel.item.len() > 1024 {
            return Err(Error::Capacity);
        }
        let feed_key = super::rss::source_key(feed.as_str());
        let mut seen = BTreeMap::new();
        let mut entries = Vec::new();
        for entry in rss.channel.item {
            let (Some(guid), Some(enc)) = (entry.guid, entry.enclosure) else {
                continue;
            };
            if enc.mime != "video/mp4"
                || enc.length == 0
                || !accepts_size(enc.length)
                || guid.trim().is_empty()
            {
                continue;
            }
            let url = Url::parse(&enc.url).map_err(|_| Error::Invalid("invalid enclosure URL"))?;
            if !safe_url(&url) || url.origin() != feed.origin() {
                return Err(Error::Disabled);
            }
            let object = blake3::hash(
                format!(
                    "{feed_key}\0{}\0{}\0{}",
                    url.origin().ascii_serialization(),
                    url.path(),
                    guid
                )
                .as_bytes(),
            )
            .to_hex()
            .to_string();
            let published_at_ms = entry
                .pub_date
                .as_deref()
                .and_then(|date| rc_zip::chrono::DateTime::parse_from_rfc2822(date.trim()).ok())
                .map(|date| date.timestamp_millis());
            let parsed = FeedEntry {
                feed_key: feed_key.clone(),
                published_at_ms,
                title: entry.title,
                guid,
                url,
                length: enc.length,
                instance: instance.to_owned(),
                object,
            };
            let fingerprint = parsed.fingerprint()?;
            if let Some(previous) = seen.insert(parsed.object.clone(), fingerprint.clone()) {
                if previous != fingerprint {
                    return Err(Error::Conflict);
                }
            } else {
                entries.push(parsed);
            }
        }
        Ok(entries)
    }

    async fn range(
        &self,
        e: &FeedEntry,
        start: u64,
        end: u64,
        tag: Option<&str>,
    ) -> Result<(Response, String)> {
        let mut request = self
            .client
            .get(e.url.clone())
            .header(header::RANGE, format!("bytes={start}-{end}"))
            .header(header::ACCEPT_ENCODING, "identity");
        if let Some(tag) = tag {
            request = request.header(header::IF_MATCH, tag);
        }
        let response = request.send().await.map_err(network)?;
        let headers = response.headers();
        let single = |key| {
            let mut values = headers.get_all(key).iter();
            let value = values.next()?.to_str().ok()?;
            values.next().is_none().then_some(value)
        };
        let actual = single(header::ETAG)
            .filter(|tag| trove_core::library::media::is_strong_media_etag(tag))
            .ok_or(Error::Evidence("missing strong validator"))?;
        if response.status() != 206
            || headers.contains_key(header::CONTENT_ENCODING)
            || single(header::CONTENT_RANGE) != Some(&format!("bytes {start}-{end}/{}", e.length))
            || response.content_length() != Some(end - start + 1)
            || tag.is_some_and(|t| t != actual)
        {
            return Err(Error::Evidence("enclosure range or revision changed"));
        }
        let actual = actual.to_owned();
        Ok((response, actual))
    }

    async fn probe(&self, e: &FeedEntry) -> Result<String> {
        let (r, tag) = self.range(e, 0, e.length.min(4096) - 1, None).await?;
        let bytes = r.bytes().await.map_err(network)?;
        if bytes.get(4..8) != Some(b"ftyp") {
            return Err(Error::Evidence("expected MP4 header"));
        }
        Ok(tag)
    }

    pub(super) fn candidate(source: &str, e: &FeedEntry, m: &EpisodeMatch) -> Release {
        Release {
            source: source.to_owned(),
            object: e.object.clone(),
            revision: String::new(),
            length: e.length,
            kind: m.kind,
            height: m.height,
            simplified_chinese: m.simplified_chinese,
            subtitle_group: m.subtitle_group.clone(),
        }
    }

    pub(super) fn lock_partial(&self, claim: &Claim) -> Result<(PathBuf, Partial)> {
        Self::lock_staged(&self.staging, claim)
    }

    pub(super) fn lock_staged(staging: &Path, claim: &Claim) -> Result<(PathBuf, Partial)> {
        let path = staging.join(format!("{}.part", claim.command));
        let lock = Partial::lock(&path)?;
        Ok((path, lock))
    }

    pub(super) fn retire(path: &Path) -> Result<()> {
        partial::remove(path)?;
        partial::remove(&path.with_extension("previous"))?;
        partial::remove(&path.with_extension("chunks"))
    }

    // A filter edit can hide the original enclosure completely. Resolve its
    // command before polling so even an absent release can be reconciled.
    pub(super) async fn recover_rss(
        &self,
        s: &MediaSchedule,
        stop: &CancellationToken,
        target: Option<&Target>,
        superseded: Option<&str>,
    ) -> Result<Vec<Download>> {
        let mut recovered = Vec::new();
        if self.source != super::rss::SOURCE {
            return Ok(recovered);
        }
        let pending = s
            .change(|state, item, _| {
                self.authorized(s, state, item)?;
                Ok(state
                    .slots
                    .values()
                    .filter_map(|slot| slot.pending.as_ref())
                    .filter(|c| {
                        c.release.source == self.source
                            && c.expected == Transfer::Missing
                            && !c.release.object.starts_with("bt-")
                            && target.is_none_or(|t| t == &c.target)
                            && superseded.is_none_or(|id| id == c.command)
                    })
                    .cloned()
                    .collect::<Vec<_>>())
            })
            .await?;
        for claim in pending {
            stopped(stop)?;
            let (path, partial) = self.lock_partial(&claim)?;
            // Serialize a negative receipt and retirement with apply_intent,
            // even when another caller supplied a different staging directory.
            let gate = s.store.subscription_gate.lock().await;
            if let Some(receipt) = s.publication_receipt(&claim).await? {
                drop(gate);
                recovered.push(s.complete_publication(&claim, &path, receipt, None).await?);
                Self::retire(&path)?;
                continue;
            }
            // A crash can leave private CAS names even if a new filter
            // retires this claim without ever starting a replacement writer.
            s.change_locked(|state, item, _| {
                stopped(stop)?;
                self.authorized(s, state, item)
            })
            .await?;
            let owner = s.store.maintenance_owner()?;
            let files = owner.files().map_err(|e| Error::Catalog(e.into()))?;
            let recovery = path.clone();
            let _lock = tokio::task::spawn_blocking(move || {
                files.discard_owned_file(recovery).map_err(stream_error)?;
                Ok::<_, Error>(partial)
            })
            .await??;
            let key = claim.target.key()?;
            let aborted = s
                .change_locked(|state, item, _| {
                    stopped(stop)?;
                    self.authorized(s, state, item)?;
                    let prefs = state.preferences.as_ref().ok_or(Error::Disabled)?;
                    let slot = state.slots.get_mut(&key).ok_or(Error::Conflict)?;
                    if slot.pending.as_ref() != Some(&claim) {
                        return Err(Error::Conflict);
                    }
                    if superseded.is_none()
                        && !state
                            .rss
                            .as_ref()
                            .is_some_and(|g| g.retired_claims.contains(&claim.command))
                        && prefs.includes(claim.target.episode)
                        && prefs.select(std::slice::from_ref(&claim.release)).is_some()
                    {
                        return Ok(false);
                    }
                    slot.pending = None;
                    slot.aborted = Some(claim.command.clone());
                    Ok(true)
                })
                .await?;
            drop(gate);
            if aborted {
                Self::retire(&path)?;
            }
        }
        Ok(recovered)
    }

    pub async fn download(
        &self,
        s: &MediaSchedule,
        e: &FeedEntry,
        m: &EpisodeMatch,
        stop: &CancellationToken,
    ) -> Result<Download> {
        stopped(stop)?;
        if e.instance != self.instance || self.subscription != s.subscription {
            return Err(Error::Disabled);
        }
        if let Some(done) = self
            .recover_rss(s, stop, Some(&m.target), None)
            .await?
            .pop()
        {
            return Ok(done);
        }
        self.download_selected(s, e, m, stop).await
    }

    pub(super) async fn download_selected(
        &self,
        s: &MediaSchedule,
        e: &FeedEntry,
        m: &EpisodeMatch,
        stop: &CancellationToken,
    ) -> Result<Download> {
        stopped(stop)?;
        if e.instance != self.instance || self.subscription != s.subscription {
            return Err(Error::Disabled);
        }
        let prior = if self.source == super::rss::SOURCE {
            s.change(|state, item, _| {
                self.authorized(s, state, item)?;
                let grant = state.rss.as_ref().ok_or(Error::Disabled)?;
                if grant.endpoint_for(&e.feed_key)?.origin() != e.url.origin() {
                    return Err(Error::Disabled);
                }
                Ok(state
                    .slots
                    .get(&m.target.key()?)
                    .and_then(|slot| slot.pending.clone())
                    .filter(|c| c.expected == Transfer::Missing && c.release.source == self.source))
            })
            .await?
        } else {
            None
        };
        let mut release = Self::candidate(&self.source, e, m);
        let eligible = s.eligible(m, &release).await?;
        if !eligible {
            return Ok(Download::Skipped);
        }
        let tag = tokio::select! {biased; _=stop.cancelled()=>return Err(Error::Closed),r=self.probe(e)=>r?};
        release.revision = blake3::hash(tag.as_bytes()).to_hex().to_string();
        // A higher priority release can become eligible without an explicit
        // edit. Retire only the observed command, after the new probe and a
        // serialized receipt lookup. A prior commit wins without a second write.
        if let Some(previous) = prior
            && previous.release != release
            && let Some(done) = self
                .recover_rss(s, stop, Some(&m.target), Some(&previous.command))
                .await?
                .pop()
        {
            return Ok(done);
        }
        let Some(claim) = s.claim_primary(m, release).await? else {
            return Ok(Download::Skipped);
        };
        // Keep the transfer and the CAS/catalog transaction out of each
        // scheduler poll frame. Await in place so revocation still drains it.
        let mut reader = EnclosureReader {
            feed: self,
            entry: e,
            tag: &tag,
        };
        Box::pin(Self::transfer(
            s,
            &self.staging,
            &self.verifier,
            &claim,
            &mut reader,
            stop,
        ))
        .await
    }

    /// Both authenticated DAV sessions and RSS enclosures use the same
    /// checkpoint writer, recovery lock, quota and atomic publication.
    pub(super) async fn transfer(
        s: &MediaSchedule,
        staging: &Path,
        verifier: &crate::media_schedule::VideoProbe,
        claim: &Claim,
        reader: &mut impl RangeReader,
        stop: &CancellationToken,
    ) -> Result<Download> {
        let (path, partial) = Self::lock_staged(staging, claim)?;
        if let Some(done) = s.reconcile(claim, &path).await? {
            Self::retire(&path)?;
            return Ok(done);
        }
        let key = claim.target.key()?;
        let owner = s.store.maintenance_owner()?;
        let files = owner.files().map_err(|e| Error::Catalog(e.into()))?;
        let gate = || s.import_write_gate(claim, &key, stop);
        let size = claim.release.length;
        let recovery = path.clone();
        let mut stream = blocking(gate().await?, move || {
            Ok(Box::new(partial.start(&files, recovery, size)?))
        })
        .await?;
        while stream.recovering() {
            let token = stop.clone();
            stream = blocking(gate().await?, move || {
                stream.replay(&token)?;
                Ok(stream)
            })
            .await?;
        }
        let mut next = next_chunk(reader, stream.offset, size, stop).await?;
        while let Some(bytes) = next {
            // Admission of this write also authorizes the next request.
            // Never hold the gate waiting for a socket. On network failure
            // join the admitted writer before releasing the recovery lock.
            let admission = gate().await?;
            let end = stream.offset + bytes.len() as u64;
            let token = stop.clone();
            let write = blocking(admission, move || {
                stream.write(&bytes, &token)?;
                Ok(stream)
            });
            let receive = next_chunk(reader, end, size, stop);
            tokio::pin!(write, receive);
            (stream, next) = tokio::select! {
                biased;
                result = &mut write => (result?, receive.await?),
                result = &mut receive => (write.await?, result?),
            };
            #[cfg(test)]
            if stream.offset == CHUNK && stream.offset < size {
                super::restart::checkpoint(super::restart::Point::FirstRange);
            }
        }
        let token = stop.clone();
        let (owned, _lock) = blocking(gate().await?, move || {
            let (owned, lock) = stream.finish(&token)?;
            Ok((Box::new(owned), lock))
        })
        .await?;
        let done =
            Box::pin(s.publish_candidate(claim, &path, verifier, stop, Publication::Stream(owned)))
                .await?;
        Self::retire(&path)?;
        Ok(done)
    }
}

pub(super) trait RangeReader: Send {
    fn read(
        &mut self,
        start: u64,
        length: usize,
        stop: &CancellationToken,
    ) -> impl Future<Output = Result<Vec<u8>>> + Send;
}

async fn next_chunk(
    reader: &mut impl RangeReader,
    start: u64,
    size: u64,
    stop: &CancellationToken,
) -> Result<Option<Vec<u8>>> {
    stopped(stop)?;
    let remaining = size.checked_sub(start).ok_or(Error::Conflict)?;
    if remaining == 0 {
        return Ok(None);
    }
    let length = remaining.min(CHUNK) as usize;
    let bytes = reader.read(start, length, stop).await?;
    if bytes.len() != length {
        return Err(Error::Evidence("short media range"));
    }
    Ok(Some(bytes))
}

struct EnclosureReader<'a> {
    feed: &'a HttpFeed,
    entry: &'a FeedEntry,
    tag: &'a str,
}

impl RangeReader for EnclosureReader<'_> {
    async fn read(
        &mut self,
        start: u64,
        length: usize,
        stop: &CancellationToken,
    ) -> Result<Vec<u8>> {
        let end = start + length as u64 - 1;
        let bytes = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(Error::Closed),
            result = async {
                let (mut response, _) = self.feed.range(self.entry, start, end, Some(self.tag)).await?;
                // Copy into the bounded write buffer as each chunk arrives.
                // Never pass an unfinished conditional range to the writer.
                let mut bytes = Vec::with_capacity(length);
                while let Some(part) = response.chunk().await.map_err(network)? {
                    stopped(stop)?;
                    if part.len() > length - bytes.len() {
                        return Err(Error::Evidence("oversized enclosure range"));
                    }
                    bytes.extend_from_slice(&part);
                }
                Ok::<_, Error>(bytes)
            } => result?,
        };
        Ok(bytes)
    }
}
