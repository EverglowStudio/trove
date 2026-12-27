use super::http::{Download, EpisodeMatch};
use super::{MediaSchedule, State, SubscriptionItem};
use crate::media_schedule::{
    Claim, Decision, Error, Observation, Outcome, Release, Result, Transfer,
};
use std::path::Path;
#[cfg(not(target_os = "ios"))]
use std::time::Duration;
use trove_core::library::{
    ItemCommandIntent, ItemContentKind, ItemFile, ItemIntentResult, ItemMutation, ItemRef,
    catalog::*, media::MediaSource,
};
use weft_core::{CancellationToken, items::LocalFileStatus};
#[cfg(target_os = "ios")]
const RESERVE: u64 = crate::scratch::DEFAULT_SAFETY_MARGIN_BYTES;
#[cfg(not(target_os = "ios"))]
const RESERVE: u64 = 40 * 1024 * 1024 * 1024;

pub(super) enum Publication {
    Stream(Box<weft_core::files::OwnedFile>),
    #[cfg(feature = "media-bt")]
    File,
}

pub(super) fn stream_error(error: impl Into<weft_core::managed_files::ManagedFileError>) -> Error {
    use weft_core::{files::FileError, managed_files::ManagedFileError};
    match error.into() {
        ManagedFileError::Closed | ManagedFileError::File(FileError::Cancelled) => Error::Closed,
        ManagedFileError::File(FileError::Fenced) => Error::Fenced,
        ManagedFileError::Capacity => Error::Capacity,
        ManagedFileError::File(FileError::Io(e)) => e.into(),
        _ => Error::Evidence("CAS stream interrupted"),
    }
}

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
        if item.subscription.source_provider == super::directory::SOURCE {
            self.authorized_directory(state, item)?;
        }
        if source == super::rss::SOURCE {
            super::rss::authorized(self, state, item)?;
            if let Some(ticket) = &self.import_ticket {
                self.check_import(state, item, ticket)?;
            }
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
                let directory_policy;
                let prefs = if release.source == super::directory::SOURCE {
                    let pick = self.authorized_directory(state, item)?;
                    if pick.target != m.target || pick.release() != release {
                        return Err(Error::Disabled);
                    }
                    // A manual ticket grants one exact release. It never turns
                    // the listing into an automatic series subscription.
                    let mut explicit = crate::media_schedule::Preferences::online_only();
                    explicit.pick([m.target.episode]);
                    directory_policy = explicit;
                    &directory_policy
                } else {
                    state.preferences.as_ref().ok_or(Error::Disabled)?
                };
                if !prefs.includes(m.target.episode)
                    || prefs.select(std::slice::from_ref(&release)).is_none()
                {
                    return Err(Error::Disabled);
                }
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
                let decision = slot.observe(prefs, &obs, now)?;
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

    pub(super) fn authorize_primary(
        &self,
        state: &State,
        item: &SubscriptionItem,
        key: &str,
        claim: &Claim,
    ) -> Result<()> {
        self.authorize_source(&claim.release.source, state, item)?;
        if claim.release.source == super::directory::SOURCE {
            if !self.authorized_directory(state, item)?.matches(claim) {
                return Err(Error::Disabled);
            }
        } else if !state.preferences.as_ref().is_some_and(|p| {
            p.includes(claim.target.episode)
                && p.select(std::slice::from_ref(&claim.release)).is_some()
        }) {
            return Err(Error::Disabled);
        }
        if state
            .slots
            .get(key)
            .filter(|slot| !slot.primary_blocked)
            .and_then(|slot| slot.pending.as_ref())
            != Some(claim)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) async fn publication_receipt(
        &self,
        claim: &Claim,
    ) -> Result<Option<ItemIntentResult>> {
        self.store
            .library(&self.workspace)?
            .command_intent_receipt(claim.command.clone(), intent(self, claim)?)
            .await
            .map_err(catalog)
    }

    pub(super) async fn reconcile(&self, claim: &Claim, path: &Path) -> Result<Option<Download>> {
        if let Some(receipt) = self.publication_receipt(claim).await? {
            return self
                .complete_publication(claim, path, receipt, None)
                .await
                .map(Some);
        }
        Ok(None)
    }

    // The Item receipt survives a crash between the catalog commit and local
    // verification. Both paths must establish the same readable primary file.
    pub(super) async fn complete_publication(
        &self,
        claim: &Claim,
        path: &Path,
        receipt: ItemIntentResult,
        imported_hash: Option<&str>,
    ) -> Result<Download> {
        if !receipt.mutation.receipt.durable || !receipt.mutation.receipt.applied {
            return Err(Error::Conflict);
        }
        let file_id = receipt
            .mutation
            .created_items
            .get("file")
            .ok_or(Error::Schema)?
            .clone();
        let clip_id = String::from_utf8(receipt.outcome).map_err(|_| Error::Schema)?;
        let library = self.store.library(&self.workspace)?;
        let owner = self.store.maintenance_owner()?;
        let ready = owner
            .item_mark_local_ready(library.space(), file_id.clone())
            .await
            .map_err(catalog)?;
        if ready.item_id != file_id
            || ready.status != LocalFileStatus::Ready
            || ready.verified_bytes != claim.release.length
            || imported_hash.is_some_and(|hash| hash != ready.hash)
            || !library
                .media()
                .clip_files(&clip_id)
                .await
                .map_err(catalog)?
                .iter()
                .any(|file| {
                    file.item_id == file_id
                        && file.role == trove_core::library::media::MediaFileRole::Primary
                        && file.local_ready
                        && file.file.hash == ready.hash
                        && file.file.size == ready.verified_bytes
                })
        {
            return Err(Error::Evidence("published file is not locally readable"));
        }
        // A directory order has no background scan of abandoned files.
        // The confirmed receipt can complete again if cleanup is interrupted.
        let directory = claim.release.source == super::directory::SOURCE;
        if directory {
            super::http::HttpFeed::retire(path)?;
        }
        self.finish(claim, Outcome::Published).await?;
        if !directory && path.try_exists()? {
            tokio::fs::remove_file(path).await?;
        }
        Ok(Download::Published { file_id, clip_id })
    }

    // A manual grant can be withdrawn while waiting on the network or
    // verifier. Serialize each durable write with grant edits, so disable
    // either wins admission or waits for the admitted write to drain.
    pub(super) async fn import_write_gate(
        &self,
        claim: &Claim,
        key: &str,
        stop: &CancellationToken,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>> {
        let gate = self.store.subscription_gate.clone().lock_owned().await;
        self.change_locked(|state, item, _| {
            stopped(stop)?;
            self.authorize_primary(state, item, key, claim)
        })
        .await?;
        Ok(gate)
    }

    #[cfg(feature = "media-bt")]
    pub(super) async fn publish(
        &self,
        claim: &Claim,
        path: &Path,
        verifier: &crate::media_schedule::VideoProbe,
        stop: &CancellationToken,
    ) -> Result<Download> {
        self.publish_candidate(claim, path, verifier, stop, Publication::File)
            .await
    }

    pub(super) async fn publish_candidate(
        &self,
        claim: &Claim,
        path: &Path,
        verifier: &crate::media_schedule::VideoProbe,
        stop: &CancellationToken,
        candidate: Publication,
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
            #[cfg(target_os = "macos")]
            VideoProbe::MacRss(ffprobe) => {
                use crate::media_schedule::mp4;
                if matches!(
                    mp4::probe(path, claim.release.length, stop, true).await?,
                    mp4::Probe::External
                ) {
                    stopped(stop)?;
                    Self::validate_video(ffprobe, path, stop).await?;
                }
            }
            #[cfg(any(target_os = "ios", test))]
            VideoProbe::Portable => {
                crate::media_schedule::mp4::validate(path, claim.release.length, stop).await?
            }
        }
        #[cfg(test)]
        super::restart::checkpoint(super::restart::Point::Verified);
        let _guard = files.acquire_use().await.map_err(|_| Error::Closed)?;
        let (manifest, _gate) = match candidate {
            Publication::Stream(owned) => {
                let gate = self.import_write_gate(claim, &key, stop).await?;
                reserve(cas, 0)?;
                let manifest = files
                    .seal_owned_stream_cancellable(*owned, stop.clone())
                    .await
                    .map_err(stream_error)?;
                (manifest, gate)
            }
            #[cfg(feature = "media-bt")]
            Publication::File => {
                reserve(cas, claim.release.length)?;
                let gate = if self.import_ticket.is_some() {
                    Some(self.import_write_gate(claim, &key, stop).await?)
                } else {
                    None
                };
                let manifest = files
                    .import_file_cancellable(path, stop.clone())
                    .await
                    .map_err(|_| Error::Evidence("CAS import interrupted"))?;
                let gate = match gate {
                    Some(gate) => gate,
                    None => self.store.subscription_gate.clone().lock_owned().await,
                };
                (manifest, gate)
            }
        };
        if manifest.size != claim.release.length {
            return Err(Error::Conflict);
        }
        #[cfg(test)]
        super::restart::checkpoint(super::restart::Point::Sealed);
        let authorize = |state: &mut State, item: &SubscriptionItem, _: i64| {
            stopped(stop)?;
            self.authorize_primary(state, item, &key, claim)?;
            Ok((
                item.subscription.title.clone(),
                item.subscription.external_id.value.clone(),
            ))
        };
        let (title, work) = self.change_locked(authorize).await?;
        let clip = Box::pin(library.media().register(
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
        ))
        .await
        .map_err(catalog)?
        .clip_id;
        let version = library.state().await.map_err(catalog)?.applied_version;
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
                hash: manifest.hash.clone(),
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
        self.change_locked(|state, item, now| {
            authorize(state, item, now)?;
            self.submitting_import(state, claim)
        })
        .await?;
        #[cfg(test)]
        if let Some(interrupt) = self.after_import_marker {
            interrupt(stop)?;
        }
        // The manual marker admits this command under the subscription gate.
        // Drain it even if cancellation arrived while committing that marker.
        if self.import_ticket.is_none() {
            stopped(stop)?;
        }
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
        #[cfg(test)]
        super::restart::checkpoint(super::restart::Point::Committed);
        drop(_gate);
        #[cfg(test)]
        if let Some(held) = &self.hold_blob_after_commit {
            let path = store.ready_path(&manifest.hash).unwrap();
            std::fs::rename(&path, path.with_extension("held")).unwrap();
            held.set(path).unwrap();
        }
        self.complete_publication(claim, path, receipt, Some(&manifest.hash))
            .await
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
