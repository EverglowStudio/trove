use super::http::{Download, EpisodeMatch};
use super::{MediaSchedule, State, SubscriptionItem};
use crate::media_schedule::{
    Claim, Decision, Error, Observation, Outcome, Release, Result, Transfer,
};
use std::path::Path;
#[cfg(not(target_os = "ios"))]
use std::time::Duration;
use trove_core::library::{
    ItemCommandIntent, ItemContentKind, ItemFile, ItemMutation, ItemRef, catalog::*,
    media::MediaSource,
};
use weft_core::CancellationToken;
#[cfg(target_os = "ios")]
const RESERVE: u64 = crate::scratch::DEFAULT_SAFETY_MARGIN_BYTES;
#[cfg(not(target_os = "ios"))]
const RESERVE: u64 = 40 * 1024 * 1024 * 1024;

fn catalog(e: weft_core::ConnectError) -> Error {
    Error::Catalog(e.into())
}
pub(super) fn stopped(stop: &CancellationToken) -> Result<()> {
    if stop.is_cancelled() {
        Err(Error::Closed)
    } else {
        Ok(())
    }
}

pub(super) fn reserve(path: &Path, bytes: u64) -> Result<()> {
    let fs = nix::sys::statvfs::statvfs(path).map_err(std::io::Error::from)?;
    if u128::from(fs.blocks_available()) * u128::from(fs.fragment_size())
        < u128::from(RESERVE.saturating_add(bytes))
    {
        return Err(Error::Capacity);
    }
    Ok(())
}

fn intent(s: &MediaSchedule, claim: &Claim) -> Result<ItemCommandIntent> {
    let intent = ItemCommandIntent {
        operation: "media-download".into(),
        content_digest: *blake3::hash(
            &serde_json::to_vec(&(s.subscription.as_str(), claim)).map_err(|_| Error::Schema)?,
        )
        .as_bytes(),
    };
    Ok(intent)
}

impl MediaSchedule {
    pub(super) fn authorize_source(
        &self,
        source: &str,
        state: &State,
        item: &SubscriptionItem,
    ) -> Result<()> {
        self.local_executor(item)?;
        if source == super::rss::SOURCE {
            super::rss::authorized(state, item)?;
        }
        if source != item.subscription.source_provider || state.revision != item.revision {
            return Err(Error::Disabled);
        }
        Ok(())
    }

    pub(super) async fn eligible(&self, m: &EpisodeMatch, release: &Release) -> Result<bool> {
        let key = m.target.key()?;
        self.change(|state, item, _| {
            self.authorize_source(&release.source, state, item)?;
            let prefs = state.preferences.as_ref().ok_or(Error::Disabled)?;
            Ok(prefs.includes(m.target.episode)
                && prefs.select(std::slice::from_ref(release)).is_some()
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
        .await
    }

    pub(super) async fn claim_primary(
        &self,
        m: &EpisodeMatch,
        release: Release,
    ) -> Result<Option<Claim>> {
        let key = m.target.key()?;
        let obs = Observation {
            target: m.target.clone(),
            transfer: Transfer::Missing,
            unidentified_pending: false,
            online_mapping: true,
            releases: vec![release.clone()],
        };
        let decision = self
            .change(|state, item, now| {
                self.authorize_source(&release.source, state, item)?;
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
            _ => return Ok(None),
        };

        Ok(Some(claim))
    }

    pub(super) async fn reconcile(&self, claim: &Claim, path: &Path) -> Result<Option<Download>> {
        let library = self.store.library(&self.workspace)?;
        let intent = intent(self, claim)?;
        if let Some(receipt) = library
            .command_intent_receipt(claim.command.clone(), intent)
            .await
            .map_err(catalog)?
        {
            self.finish(claim, Outcome::Published).await?;
            if path.try_exists()? {
                tokio::fs::remove_file(path).await?;
            }
            return Ok(Some(Download::Published {
                file_id: receipt
                    .mutation
                    .created_items
                    .get("file")
                    .ok_or(Error::Schema)?
                    .clone(),
                clip_id: String::from_utf8(receipt.outcome).map_err(|_| Error::Schema)?,
            }));
        }

        Ok(None)
    }

    pub(super) async fn publish(
        &self,
        claim: &Claim,
        path: &Path,
        verifier: &crate::media_schedule::VideoProbe,
        stop: &CancellationToken,
    ) -> Result<Download> {
        let key = claim.target.key()?;
        let library = self.store.library(&self.workspace)?;
        let intent = intent(self, claim)?;
        let owner = self.store.maintenance_owner()?;
        let files = owner.files().map_err(catalog)?;
        let store = files.store();
        let cas = store.root();
        stopped(stop)?;
        use crate::media_schedule::VideoProbe;
        match verifier {
            #[cfg(not(target_os = "ios"))]
            VideoProbe::External(ffprobe) => Self::validate_video(ffprobe, path, stop).await?,
            #[cfg(any(target_os = "ios", test))]
            VideoProbe::Portable => {
                crate::media_schedule::mp4::validate(path, claim.release.length, stop).await?
            }
        }
        reserve(cas, claim.release.length)?;
        let _guard = files.acquire_use().await.map_err(|_| Error::Closed)?;
        let manifest = files
            .import_file_cancellable(path, stop.clone())
            .await
            .map_err(|_| Error::Evidence("CAS import interrupted"))?;
        if manifest.size != claim.release.length {
            return Err(Error::Conflict);
        }
        let _gate = self.store.subscription_gate.lock().await;
        let authorize = |state: &mut State, item: &SubscriptionItem, _: i64| {
            stopped(stop)?;
            self.authorize_source(&claim.release.source, state, item)?;
            if !state.preferences.as_ref().is_some_and(|p| {
                p.includes(claim.target.episode)
                    && p.select(std::slice::from_ref(&claim.release)).is_some()
            }) {
                return Err(Error::Disabled);
            }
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
        let (title, work) = self.change_locked(authorize).await?;
        let clip = library
            .media()
            .register(
                &MediaSource {
                    instance: claim.release.source.clone(),
                    work,
                    season: claim.target.episode.season.to_string(),
                    episode: claim.target.episode.number.to_string(),
                    cut: claim.target.edition.clone(),
                    source: claim.release.object.clone(),
                    revision: claim.release.revision.clone(),
                },
                &title,
            )
            .await
            .map_err(catalog)?
            .clip_id;
        let version = library.state().await.map_err(catalog)?.applied_version;
        self.change_locked(authorize).await?;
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
        self.finish(claim, Outcome::Published).await?;
        tokio::fs::remove_file(path).await?;
        Ok(Download::Published {
            file_id,
            clip_id: clip,
        })
    }

    #[cfg(not(target_os = "ios"))]
    async fn validate_video(ffprobe: &Path, path: &Path, stop: &CancellationToken) -> Result<()> {
        use std::process::Stdio;
        use tokio::io::AsyncReadExt;
        let mut child = tokio::process::Command::new(ffprobe)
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
