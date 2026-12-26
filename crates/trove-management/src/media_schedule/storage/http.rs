//! RSS 2.0 MP4 enclosures. A host authorizes one feed on one subscription.
//! Network locations are ephemeral and never enter the catalog or ledger.
use super::{MediaSchedule, State, SubscriptionItem};
use crate::media_schedule::{
    Claim, Decision, Error, Observation, Outcome, Release, ReleaseKind, Result, Target, Transfer,
    check_key, id,
};
use reqwest::{Client, Response, Url, header};
use serde::Deserialize;
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::AsyncWriteExt;
use trove_core::library::{
    ItemCommandIntent, ItemContentKind, ItemFile, ItemMutation, ItemRef, catalog::*,
    media::MediaSource,
};
use weft_core::CancellationToken;

const MAX_FEED: usize = 1024 * 1024;
const CHUNK: u64 = 4 * 1024 * 1024;
const RESERVE: u64 = 40 * 1024 * 1024 * 1024;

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
    source: String,
    staging: PathBuf,
    ffprobe: PathBuf,
    instance: String,
}

pub struct FeedEntry {
    pub title: String,
    pub guid: String,
    url: Url,
    length: u64,
    instance: String,
    object: String,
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

#[derive(Debug, PartialEq, Eq)]
pub enum Download {
    Skipped,
    Published { file_id: String, clip_id: String },
}

fn catalog(e: weft_core::ConnectError) -> Error {
    Error::Catalog(e.into())
}
fn network(_: reqwest::Error) -> Error {
    Error::Evidence("media HTTP transfer failed")
}
fn stopped(stop: &CancellationToken) -> Result<()> {
    if stop.is_cancelled() {
        Err(Error::Closed)
    } else {
        Ok(())
    }
}

fn safe_url(url: &Url) -> bool {
    url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https"
            || (url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))))
}

impl HttpFeed {
    /// Host-supplied paths must be private to this runtime. The executable
    /// is a trusted absolute local path, never supplied by the feed.
    pub fn new(
        schedule: &MediaSchedule,
        source: &str,
        url: Url,
        staging: PathBuf,
        ffprobe: PathBuf,
    ) -> Result<Self> {
        check_key(source)?;
        if !safe_url(&url) || !staging.is_absolute() || !ffprobe.is_absolute() {
            return Err(Error::Invalid("unauthorized media feed or host path"));
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(network)?;
        Ok(Self {
            client,
            url,
            subscription: schedule.subscription.clone(),
            source: source.into(),
            staging,
            ffprobe,
            instance: id(),
        })
    }

    fn authorized(&self, s: &MediaSchedule, state: &State, item: &SubscriptionItem) -> Result<()> {
        s.executor(item)?;
        if self.subscription != item.item_id
            || self.source != item.subscription.source_provider
            || state.revision != item.revision
        {
            return Err(Error::Disabled);
        }
        Ok(())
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
        tokio::select! {
            biased;
            _=stop.cancelled()=>Err(Error::Closed),
            result=self.read_feed()=>result,
        }
    }

    async fn read_feed(&self) -> Result<Vec<FeedEntry>> {
        let mut response = self
            .client
            .get(self.url.clone())
            .send()
            .await
            .map_err(network)?;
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
        let mut seen = BTreeSet::new();
        let mut entries = Vec::new();
        for entry in rss.channel.item {
            let (Some(guid), Some(enc)) = (entry.guid, entry.enclosure) else {
                continue;
            };
            if enc.mime != "video/mp4"
                || enc.length == 0
                || enc.length > weft_core::files::MAX_FILE_SIZE
                || guid.trim().is_empty()
            {
                continue;
            }
            let url = Url::parse(&enc.url).map_err(|_| Error::Invalid("invalid enclosure URL"))?;
            if !safe_url(&url) || url.origin() != self.url.origin() {
                return Err(Error::Disabled);
            }
            let object = blake3::hash(
                format!(
                    "{}\0{}\0{}",
                    url.origin().ascii_serialization(),
                    url.path(),
                    guid
                )
                .as_bytes(),
            )
            .to_hex()
            .to_string();
            if seen.insert(object.clone()) {
                entries.push(FeedEntry {
                    title: entry.title,
                    guid,
                    url,
                    length: enc.length,
                    instance: self.instance.clone(),
                    object,
                });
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
        let actual = headers
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .ok_or(Error::Evidence("missing strong validator"))?;
        if response.status() != 206
            || headers.contains_key(header::CONTENT_ENCODING)
            || headers
                .get(header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                != Some(&format!("bytes {start}-{end}/{}", e.length))
            || response.content_length() != Some(end - start + 1)
            || actual.len() < 3
            || !actual.starts_with('"')
            || !actual.ends_with('"')
            || actual[1..actual.len() - 1].contains('"')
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

    pub async fn download(
        &self,
        s: &MediaSchedule,
        e: &FeedEntry,
        m: &EpisodeMatch,
        stop: &CancellationToken,
    ) -> Result<Download> {
        stopped(stop)?;
        if e.instance != self.instance {
            return Err(Error::Disabled);
        }
        let key = m.target.key()?;
        let mut release = Release {
            source: self.source.clone(),
            object: e.object.clone(),
            revision: String::new(),
            length: e.length,
            kind: m.kind,
            height: m.height,
            simplified_chinese: m.simplified_chinese,
            subtitle_group: m.subtitle_group.clone(),
        };
        let eligible = s
            .change(|state, item, _| {
                self.authorized(s, state, item)?;
                let prefs = state.preferences.as_ref().ok_or(Error::Disabled)?;
                Ok(prefs.includes(m.target.episode)
                    && prefs.select(std::slice::from_ref(&release)).is_some()
                    && state.slots.get(&key).is_none_or(|slot| {
                        !slot.primary_blocked
                            && slot.published.is_none()
                            && slot.hold.is_none()
                            && slot
                                .watch
                                .as_ref()
                                .is_none_or(|watch| watch.transfer == Transfer::Missing)
                    }))
            })
            .await?;
        if !eligible {
            return Ok(Download::Skipped);
        }
        let tag = tokio::select! {biased; _=stop.cancelled()=>return Err(Error::Closed),r=self.probe(e)=>r?};
        release.revision = blake3::hash(tag.as_bytes()).to_hex().to_string();
        let obs = Observation {
            target: m.target.clone(),
            transfer: Transfer::Missing,
            unidentified_pending: false,
            online_mapping: true,
            releases: vec![release.clone()],
        };
        let decision = s
            .change(|state, item, now| {
                self.authorized(s, state, item)?;
                let slot = state.slots.entry(key.clone()).or_default();
                if slot.primary_blocked
                    || slot.hold.is_some()
                    || slot
                        .watch
                        .as_ref()
                        .is_some_and(|watch| watch.transfer != Transfer::Missing)
                {
                    return Err(Error::Conflict);
                }
                let decision = slot.observe(
                    state.preferences.as_ref().ok_or(Error::Disabled)?,
                    &obs,
                    now,
                )?;
                if let Decision::Probe(probe) = decision {
                    return Ok(slot.confirm(&probe));
                }
                Ok(decision)
            })
            .await?;
        let claim = match decision {
            Decision::Claimed(c) | Decision::Pending(c)
                if c.expected == Transfer::Missing && c.release == release =>
            {
                c
            }
            Decision::Pending(_) => return Err(Error::Conflict),
            _ => return Ok(Download::Skipped),
        };
        self.transfer(s, e, &claim, &tag, stop).await
    }
}

fn reserve(path: &Path, bytes: u64) -> Result<()> {
    let fs = nix::sys::statvfs::statvfs(path).map_err(std::io::Error::from)?;
    if u128::from(fs.blocks_available()) * u128::from(fs.fragment_size())
        < u128::from(RESERVE.saturating_add(bytes))
    {
        return Err(Error::Capacity);
    }
    Ok(())
}

impl HttpFeed {
    async fn transfer(
        &self,
        s: &MediaSchedule,
        e: &FeedEntry,
        claim: &Claim,
        tag: &str,
        stop: &CancellationToken,
    ) -> Result<Download> {
        use std::os::unix::fs::OpenOptionsExt;
        let key = claim.target.key()?;
        let path = self.staging.join(format!("{}.part", claim.command));
        let mut options = std::fs::OpenOptions::new();
        options
            .create(true)
            .read(true)
            .append(true)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW);
        let file = options.open(&path)?;
        file.try_lock().map_err(|_| Error::Conflict)?;
        let mut file = tokio::fs::File::from_std(file);
        let library = s.store.library(&s.workspace)?;
        let intent = ItemCommandIntent {
            operation: "media-download".into(),
            content_digest: *blake3::hash(
                &serde_json::to_vec(&(s.subscription.as_str(), claim))
                    .map_err(|_| Error::Schema)?,
            )
            .as_bytes(),
        };
        if let Some(receipt) = library
            .command_intent_receipt(claim.command.clone(), intent.clone())
            .await
            .map_err(catalog)?
        {
            s.finish(claim, Outcome::Published).await?;
            tokio::fs::remove_file(&path).await?;
            return Ok(Download::Published {
                file_id: receipt
                    .mutation
                    .created_items
                    .get("file")
                    .ok_or(Error::Schema)?
                    .clone(),
                clip_id: String::from_utf8(receipt.outcome).map_err(|_| Error::Schema)?,
            });
        }
        let owner = s.store.maintenance_owner()?;
        let files = owner.files().map_err(catalog)?;
        let store = files.store();
        let cas = store.root();
        let mut offset = file.metadata().await?.len();
        if offset > e.length {
            return Err(Error::Conflict);
        }
        reserve(&self.staging, e.length - offset)?;
        reserve(cas, e.length)?;
        while offset < e.length {
            let end = (offset + CHUNK - 1).min(e.length - 1);
            let bytes = tokio::select! {
                biased;
                _=stop.cancelled()=>return Err(Error::Closed),
                result=async{
                    let (r,_)=self.range(e,offset,end,Some(tag)).await?;
                    r.bytes().await.map_err(network)
                }=>result?,
            };
            if bytes.len() as u64 != end - offset + 1 {
                return Err(Error::Evidence("short enclosure range"));
            }
            reserve(&self.staging, bytes.len() as u64)?;
            file.write_all(&bytes).await?;
            file.flush().await?;
            offset = end + 1;
        }
        file.sync_all().await?;
        if file.metadata().await?.len() != e.length {
            return Err(Error::Conflict);
        }
        stopped(stop)?;
        self.validate_video(&path, stop).await?;
        reserve(cas, e.length)?;
        let _guard = files.acquire_use().await.map_err(|_| Error::Closed)?;
        let manifest = files
            .import_file_cancellable(&path, stop.clone())
            .await
            .map_err(|_| Error::Evidence("CAS import interrupted"))?;
        if manifest.size != e.length {
            return Err(Error::Conflict);
        }
        let _gate = s.store.subscription_gate.lock().await;
        let authorize = |state: &mut State, item: &SubscriptionItem, _: i64| {
            stopped(stop)?;
            self.authorized(s, state, item)?;
            if state
                .slots
                .get(&key)
                .filter(|slot| !slot.primary_blocked)
                .and_then(|slot| slot.pending.as_ref())
                != Some(claim)
            {
                return Err(Error::Conflict);
            }
            Ok((
                item.subscription.title.clone(),
                item.subscription.external_id.value.clone(),
            ))
        };
        let (title, work) = s.change_locked(authorize).await?;
        let clip = library
            .media()
            .register(
                &MediaSource {
                    instance: self.source.clone(),
                    work,
                    season: claim.target.episode.season.to_string(),
                    episode: claim.target.episode.number.to_string(),
                    cut: claim.target.edition.clone(),
                    source: e.object.clone(),
                    revision: claim.release.revision.clone(),
                },
                &title,
            )
            .await
            .map_err(catalog)?
            .clip_id;
        let version = library.state().await.map_err(catalog)?.applied_version;
        s.change_locked(authorize).await?;
        let create = ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: format!(
                "S{:02}E{:02}.mp4",
                claim.target.episode.season, claim.target.episode.number
            ),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: manifest.hash,
                size: manifest.size,
                media_type: "video/mp4".into(),
            }),
        };
        let link = assertion_mutation(
            "representation".into(),
            ARTIFACT_FILE_RELATION.into(),
            ItemRef::Id(clip.clone()),
            ItemRef::Temp("file".into()),
            Assertion {
                source: "trove:media".into(),
                confirmed: true,
                role: None,
                properties: Default::default(),
            },
        )
        .map_err(catalog)?;
        stopped(stop)?;
        // Once submitted, await the durable receipt even if cancellation arrives.
        let receipt = library
            .apply_intent(
                claim.command.clone(),
                Some(version),
                vec![create, link],
                intent,
                clip.as_bytes().to_vec(),
            )
            .await
            .map_err(catalog)?;
        let file_id = receipt
            .mutation
            .created_items
            .get("file")
            .ok_or(Error::Schema)?
            .clone();
        drop(_gate);
        s.finish(claim, Outcome::Published).await?;
        tokio::fs::remove_file(&path).await?;
        Ok(Download::Published {
            file_id,
            clip_id: clip,
        })
    }

    async fn validate_video(&self, path: &Path, stop: &CancellationToken) -> Result<()> {
        use std::process::Stdio;
        use tokio::io::AsyncReadExt;
        let mut child = tokio::process::Command::new(&self.ffprobe)
            .args([
                "-v",
                "error",
                "-protocol_whitelist",
                "file",
                "-f",
                "mov",
                "-select_streams",
                "v:0",
                "-show_entries",
                "stream=codec_type:format=duration",
                "-of",
                "json",
            ])
            .arg(path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let mut stdout = child.stdout.take().ok_or(Error::Closed)?.take(16384);
        let mut data = Vec::new();
        let status = tokio::select! {
            biased;
            _=stop.cancelled()=>{child.kill().await?;return Err(Error::Closed);}
            _=tokio::time::sleep(Duration::from_secs(30))=>{child.kill().await?;return Err(Error::Evidence("video probe timeout"));}
            result=async{stdout.read_to_end(&mut data).await?;child.wait().await}=>result?,
        };
        let v: serde_json::Value =
            serde_json::from_slice(&data).map_err(|_| Error::Evidence("video probe failed"))?;
        if !status.success()
            || v["streams"][0]["codec_type"] != "video"
            || !v["format"]["duration"]
                .as_str()
                .and_then(|s| s.parse::<f64>().ok())
                .is_some_and(|d| d.is_finite() && d > 0.0)
        {
            return Err(Error::Evidence("expected video with positive duration"));
        }
        Ok(())
    }
}
