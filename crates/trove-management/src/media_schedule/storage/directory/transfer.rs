//! The host owns the approved DAV session. The schedule owns each decision,
//! partial, publication command and receipt, including after a handoff.
use super::super::{
    http::{HttpFeed, RangeReader},
    publication::{stopped, stream_error},
};
use super::imports::Pick;
use super::*;
use crate::media_schedule::{Claim, Download, RefreshReport, ReleaseKind, VideoProbe};
use std::path::{Path, PathBuf};

/// A capability for exactly one file. Recompute the complete match so a
/// newly ambiguous listing cannot turn an old selection into a different cut.
pub struct DirectoryLocator {
    source: LocalDirectory,
    subscription: String,
    title: String,
    corrections: BTreeMap<String, Correction>,
    pick: Pick,
}

impl DirectoryLocator {
    pub fn scope(&self) -> &LocalDirectory {
        &self.source
    }

    pub fn select(&self, files: Vec<DirectoryFile>) -> Result<usize> {
        if files.len() > 2048 {
            return Err(Error::Capacity);
        }
        let mut scan = mapping::Scan::new(0, files.len() as u32);
        let attempt = id();
        let mut selected = None;
        for (i, file) in files.into_iter().enumerate() {
            let key = mapping::name_key(&file.leaf)?;
            scan.add(
                &self.subscription,
                &attempt,
                &self.title,
                self.source.season,
                file,
            )?;
            if scan
                .source(&key)
                .is_ok_and(|source| source == self.pick.identity)
            {
                if selected.is_some() {
                    return Err(Error::Conflict);
                }
                selected = Some(i);
            }
        }
        let index = scan.resolve(&self.corrections)?;
        if !index.hits.iter().any(|hit| {
            hit.source_id == self.pick.identity
                && hit.episode == self.pick.target.episode
                && hit.edition == self.pick.target.edition
        }) || scan.whole_files().get(self.pick.identity.as_str()) != Some(&self.pick.length)
        {
            return Err(Error::Conflict);
        }
        selected.ok_or(Error::Conflict)
    }
}

/// Each read must drain on cancellation. A successful open always transfers
/// ownership of the session to this driver until close completes.
pub trait DirectoryContent: Send {
    fn read(
        &mut self,
        offset: u64,
        length: usize,
        stop: CancellationToken,
    ) -> impl Future<Output = Result<Vec<u8>>> + Send;
    fn close(self) -> impl Future<Output = Result<()>> + Send;
}

struct Reader<'a, C>(&'a mut C);

impl<C: DirectoryContent> RangeReader for Reader<'_, C> {
    async fn read(
        &mut self,
        start: u64,
        length: usize,
        stop: &CancellationToken,
    ) -> Result<Vec<u8>> {
        let bytes = self.0.read(start, length, stop.clone()).await?;
        if start == 0 && bytes.get(4..8) != Some(b"ftyp") {
            return Err(Error::Evidence("expected MP4 header"));
        }
        Ok(bytes)
    }
}

impl MediaSchedule {
    async fn retire_directory_transfer(
        &self,
        ticket: &str,
        claim: &Claim,
        staging: &Path,
    ) -> Result<Option<Download>> {
        let (path, lock) = HttpFeed::lock_staged(staging, claim)?;
        let gate = self.store.subscription_gate.lock().await;
        if let Some(receipt) = self.publication_receipt(claim).await? {
            drop(gate);
            let done = self
                .complete_publication(claim, &path, receipt, None)
                .await?;
            return Ok(Some(done));
        }
        // No durable catalog command. Keep the recovery lock across private
        // alias cleanup. Never transfer a partial to another revision.
        let owner = self.store.maintenance_owner()?;
        let files = owner.files().map_err(|e| Error::Catalog(e.into()))?;
        let alias = path.clone();
        let _lock = tokio::task::spawn_blocking(move || {
            files.discard_owned_file(alias).map_err(stream_error)?;
            Ok::<_, Error>(lock)
        })
        .await??;
        self.change_locked(|state, item, _| {
            let (pick, _) = binding(state, item)?.imports.pending(ticket)?;
            if !pick.matches(claim) {
                return Err(Error::Conflict);
            }
            let slot = state
                .slots
                .get_mut(&claim.target.key()?)
                .ok_or(Error::Conflict)?;
            if slot.pending.as_ref() != Some(claim) {
                return Err(Error::Conflict);
            }
            // Keep the recovery command durable until all names are gone.
            // A failed unlink or transaction leaves an idempotent retry.
            HttpFeed::retire(&path)?;
            slot.pending = None;
            slot.aborted = Some(claim.command.clone());
            state
                .directory
                .as_mut()
                .ok_or(Error::Disabled)?
                .imports
                .abort(ticket)
        })
        .await?;
        drop(gate);
        Ok(None)
    }

    /// Only the active NAS consumer supplies the opener. Retired orders and
    /// submitted commands never need a new DAV session.
    pub async fn refresh_requested_directory<F, Fut, C>(
        mut self,
        ticket: String,
        staging: PathBuf,
        probe: impl Into<VideoProbe>,
        stop: &CancellationToken,
        open: F,
    ) -> Result<RefreshReport>
    where
        F: FnOnce(DirectoryLocator, CancellationToken) -> Fut,
        Fut: Future<Output = Result<C>>,
        C: DirectoryContent,
    {
        let probe = probe.into();
        if !probe.valid() || !staging.is_absolute() {
            return Err(Error::Invalid("expected absolute media paths"));
        }
        let read = self
            .store
            .directory_reads
            .begin(&self.subscription, Some(&ticket))?;
        self.import_ticket = Some(ticket.clone());
        let (locator, recovery) = self
            .change(|state, item, _| {
                self.local_executor(item)?;
                let grant = binding(state, item)?;
                let (pick, retired) = grant.imports.pending(&ticket)?;
                let reconcile = retired || pick.order.publication.is_some();
                let recovery = if reconcile {
                    let claim = state
                        .slots
                        .get(&pick.target.key()?)
                        .and_then(|s| s.pending.as_ref())
                        .filter(|claim| pick.matches(claim))
                        .ok_or(Error::Conflict)?;
                    Some(claim.clone())
                } else {
                    stopped(stop)?;
                    stopped(&read.stop)?;
                    self.authorized_directory(state, item)?;
                    if !probe.accepts_size(pick.length) {
                        return Err(Error::Capacity);
                    }
                    None
                };
                Ok((
                    DirectoryLocator {
                        source: grant.source.clone(),
                        subscription: self.subscription.clone(),
                        title: item.subscription.title.clone(),
                        corrections: grant.corrections.clone(),
                        pick: pick.clone(),
                    },
                    recovery,
                ))
            })
            .await?;
        if let Some(claim) = recovery {
            let receipt = self
                .retire_directory_transfer(&ticket, &claim, &staging)
                .await?;
            return Ok(RefreshReport {
                published: receipt.into_iter().collect(),
                ..Default::default()
            });
        }

        let pick = locator.pick.clone();
        let drive = async {
            let cancel = &read.stop;
            self.store
                .library(&self.workspace)?
                .media()
                .initialize()
                .await
                .map_err(|e| Error::Catalog(e.into()))?;
            stopped(cancel)?;
            let mut content = open(locator, cancel.clone()).await?;
            let result = async {
                stopped(cancel)?;
                let m = EpisodeMatch {
                    target: pick.target.clone(),
                    kind: ReleaseKind::Single,
                    height: 0,
                    simplified_chinese: false,
                    subtitle_group: None,
                };
                let claim = self
                    .claim_primary(&m, pick.release())
                    .await?
                    .ok_or(Error::Conflict)?;
                Box::pin(HttpFeed::transfer(
                    &self,
                    &staging,
                    &probe,
                    &claim,
                    &mut Reader(&mut content),
                    cancel,
                ))
                .await
            }
            .await;
            content.close().await?;
            let download = result?;
            Ok::<_, Error>(RefreshReport {
                discovered: 1,
                published: vec![download],
                ..Default::default()
            })
        };
        tokio::pin!(drive);
        let result = tokio::select! {
            biased;
            _=stop.cancelled()=>{read.stop.cancel();drive.await}
            result=&mut drive=>result,
        };
        if stop.is_cancelled()
            || matches!(result, Err(Error::Fenced))
            || (!read.stop.is_cancelled() && matches!(result, Err(Error::Closed)))
        {
            return result;
        }
        if result.is_err() {
            // A failed read is visible and cannot retry itself forever. A
            // cancellation by the owner instead leaves the exact order pending.
            let cleanup = self
                .change(|state, item, _| {
                    let grant = binding(state, item)?;
                    let Ok((pick, retired)) = grant.imports.pending(&ticket) else {
                        return Ok(None);
                    };
                    if pick.order.publication.is_some() {
                        return Ok(None);
                    }
                    if let Some(claim) = state
                        .slots
                        .get(&pick.target.key()?)
                        .and_then(|s| s.pending.as_ref())
                    {
                        if !pick.matches(claim) {
                            return Err(Error::Conflict);
                        }
                        // An interrupted cleanup is a receipt check only, even
                        // when the failure predates publication admission.
                        if !retired {
                            state
                                .directory
                                .as_mut()
                                .ok_or(Error::Disabled)?
                                .mark_submitting(&ticket, claim)?;
                        }
                        return Ok(Some(claim.clone()));
                    }
                    state
                        .directory
                        .as_mut()
                        .ok_or(Error::Disabled)?
                        .imports
                        .abort(&ticket)?;
                    Ok(None)
                })
                .await?;
            if let Some(claim) = cleanup
                && let Some(receipt) = self
                    .retire_directory_transfer(&ticket, &claim, &staging)
                    .await?
            {
                return Ok(RefreshReport {
                    published: vec![receipt],
                    ..Default::default()
                });
            }
            if read.stop.is_cancelled() {
                return Err(Error::Disabled);
            }
        }
        result
    }
}
