//! Local media decisions for a Catalog subscription. The transfer owner must
//! reconcile durable commands by ID before starting or resuming any I/O.
#[cfg(any(target_os = "ios", target_os = "macos", test))]
mod mp4;
mod policy;
mod storage;
#[cfg(test)]
mod tests;

use crate::{Error, ManagementStore, Result, store};
pub use policy::*;
pub(crate) use storage::directory::{
    Correction as DirectoryCorrection, DirectoryReads, Segment as DirectorySegment,
};
pub use storage::directory::{
    DirectoryContent, DirectoryFile, DirectoryHit, DirectoryIndex, DirectoryLocator, LocalDirectory,
};
pub(crate) use storage::rss::RssEdit;

pub enum NasRefresh {
    Feed,
    Import(String),
    DirectoryImport(String),
    Directory,
}
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
#[cfg(feature = "media-bt")]
pub use storage::bt::{BtProgress, LoopbackTorrent};
pub use storage::{
    MediaSchedule,
    http::{Download, EpisodeMatch, FeedEntry, HttpFeed},
    refresh::RefreshReport,
    rss::{
        ImportCandidate, ImportState, LocalRss, RSS_INTERVAL_MS, RssEpisode, RssScope, RssSource,
        RssSourceEdit,
    },
};

/// Native verifier selected by the Host. External commands are unavailable on iOS.
pub enum VideoProbe {
    #[cfg(not(target_os = "ios"))]
    External(std::path::PathBuf),
    /// Local RSS only. Other desktop callers retain their explicit verifier.
    #[cfg(target_os = "macos")]
    MacRss(std::path::PathBuf),
    #[cfg(any(target_os = "ios", test))]
    Portable,
}

impl From<std::path::PathBuf> for VideoProbe {
    fn from(path: std::path::PathBuf) -> Self {
        #[cfg(not(target_os = "ios"))]
        {
            Self::External(path)
        }
        #[cfg(target_os = "ios")]
        {
            let _ = path;
            Self::Portable
        }
    }
}

impl VideoProbe {
    fn accepts_size(&self, size: u64) -> bool {
        match self {
            #[cfg(not(target_os = "ios"))]
            Self::External(_) => size <= weft_core::files::MAX_FILE_SIZE,
            #[cfg(target_os = "macos")]
            Self::MacRss(_) => size <= weft_core::files::MAX_FILE_SIZE,
            #[cfg(any(target_os = "ios", test))]
            Self::Portable => size <= mp4::MAX_BYTES,
        }
    }
    fn valid(&self) -> bool {
        match self {
            #[cfg(not(target_os = "ios"))]
            Self::External(path) => path.is_absolute(),
            #[cfg(target_os = "macos")]
            Self::MacRss(path) => path.is_absolute(),
            #[cfg(any(target_os = "ios", test))]
            Self::Portable => true,
        }
    }
}

const WAIT_MS: i64 = 30 * 60 * 1000;

/// The same editorial edition across competing transports. New cuts and V2
/// have their own edition keys. A subscription identifies one series.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Target {
    pub episode: Episode,
    pub edition: String,
}

impl Target {
    fn key(&self) -> Result<String> {
        check_key(&self.edition)?;
        if self.episode.number == 0 {
            return Err(Error::Invalid("unresolved installment"));
        }
        Ok(format!(
            "{}:{}:{}",
            self.episode.season, self.episode.number, self.edition
        ))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Transfer {
    Missing,
    /// Generation changes on restart, requeue, pause/resume or any other
    /// interruption. Byte and speed samples must come from the live engine.
    Downloading {
        task: String,
        generation: u64,
        bytes: u64,
        bytes_per_second: u64,
    },
    RulePaused {
        task: String,
        command: String,
    },
    ManualPause,
    Queued,
    Local,
}

/// Complete snapshot for this target, taken under the transfer owner's gate.
/// Unidentified unfinished transfers block the entire subscription.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Observation {
    pub target: Target,
    pub transfer: Transfer,
    pub unidentified_pending: bool,
    pub online_mapping: bool,
    pub releases: Vec<Release>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Skip,
    WaitUntil(i64),
    Probe(Probe),
    /// Apply only if the engine still matches the expected transfer.
    Pause {
        task: String,
        command: String,
    },
    Resume {
        task: String,
        command: String,
    },
    Claimed(Claim),
    /// Reconcile by command ID. Never submit a second download on replay.
    Pending(Claim),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Probe {
    pub target: Target,
    pub release: Release,
    expected: Transfer,
    watch_id: String,
}

/// Evidence from the host's range read starting at offset zero.
pub struct RangeProof {
    pub source: String,
    pub object: String,
    pub revision: String,
    pub status: u16,
    pub start: u64,
    pub end_inclusive: u64,
    pub total: u64,
    pub bytes_read: u64,
    pub valid_header: bool,
}

impl RangeProof {
    fn matches(&self, release: &Release) -> bool {
        self.source == release.source
            && self.object == release.object
            && self.revision == release.revision
            && self.status == 206
            && self.start == 0
            && self.end_inclusive < self.total
            && self.total == release.length
            && self.bytes_read == self.end_inclusive + 1
            && self.valid_header
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Claim {
    pub command: String,
    pub target: Target,
    pub release: Release,
    /// Compare-and-pause this exact task generation and byte count before
    /// starting replacement I/O. A manual pause always supersedes the claim.
    pub expected: Transfer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Published,
    Aborted,
}

#[derive(Serialize, Deserialize, Default)]
struct Slot {
    primary_blocked: bool,
    watch: Option<Watch>,
    hold: Option<Hold>,
    pending: Option<Claim>,
    published: Option<String>,
    aborted: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Watch {
    id: String,
    since: i64,
    transfer: Transfer,
}

#[derive(Serialize, Deserialize)]
struct Hold {
    task: String,
    command: String,
}

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

impl Slot {
    fn observe(
        &mut self,
        preferences: &Preferences,
        sample: &Observation,
        now: i64,
    ) -> Result<Decision> {
        use Decision::*;
        use Transfer::*;
        self.primary_blocked = sample.unidentified_pending || sample.transfer != Missing;
        if let Some(claim) = &self.pending {
            return Ok(Pending(claim.clone()));
        }
        let wanted = preferences.includes(sample.target.episode) && self.published.is_none();
        if sample.unidentified_pending {
            self.watch = None;
            return Ok(Skip);
        }
        if matches!(sample.transfer, ManualPause | Queued | Local) {
            self.watch = None;
            self.hold = None;
            return Ok(Skip);
        }
        if let RulePaused { task, command } = &sample.transfer {
            self.watch = None;
            return Ok(
                if wanted
                    && self
                        .hold
                        .as_ref()
                        .is_some_and(|h| h.task == *task && h.command == *command)
                {
                    Resume {
                        task: task.clone(),
                        command: command.clone(),
                    }
                } else {
                    Skip
                },
            );
        }
        if !wanted {
            self.watch = None;
            if let Downloading { task, .. } = &sample.transfer {
                check_key(task)?;
                if self.hold.as_ref().is_none_or(|h| h.task != *task) {
                    self.hold = Some(Hold {
                        task: task.clone(),
                        command: id(),
                    });
                }
                let hold = self.hold.as_ref().ok_or(Error::Schema)?;
                return Ok(Pause {
                    task: task.clone(),
                    command: hold.command.clone(),
                });
            }
            return Ok(Skip);
        }
        self.hold = None;
        if let Downloading {
            task,
            bytes_per_second,
            ..
        } = &sample.transfer
        {
            check_key(task)?;
            if *bytes_per_second != 0 {
                self.watch = None;
                return Ok(Skip);
            }
        }
        if self
            .watch
            .as_ref()
            .is_none_or(|w| w.transfer != sample.transfer || now < w.since)
        {
            self.watch = Some(Watch {
                id: id(),
                since: now,
                transfer: sample.transfer.clone(),
            });
        }
        let watch = self.watch.as_ref().ok_or(Error::Schema)?;
        let due = watch.since.saturating_add(WAIT_MS);
        if now < due && !(sample.online_mapping && sample.transfer == Missing) {
            return Ok(WaitUntil(due));
        }
        let Some(release) = preferences.select(&sample.releases) else {
            return Ok(Skip);
        };
        release.validate()?;
        Ok(Probe(self::Probe {
            target: sample.target.clone(),
            release: release.clone(),
            expected: sample.transfer.clone(),
            watch_id: watch.id.clone(),
        }))
    }

    fn confirm(&mut self, probe: &Probe) -> Decision {
        let claim = Claim {
            command: id(),
            target: probe.target.clone(),
            release: probe.release.clone(),
            expected: probe.expected.clone(),
        };
        self.watch = None;
        if let Transfer::Downloading { task, .. } = &claim.expected {
            self.hold = Some(Hold {
                task: task.clone(),
                command: claim.command.clone(),
            });
        }
        self.pending = Some(claim.clone());
        Decision::Claimed(claim)
    }
}

#[derive(Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct State {
    rss: Option<storage::rss::Grant>,
    directory: Option<storage::directory::Grant>,
    revision: u64,
    retired: Option<u64>,
    preferences: Option<Preferences>,
    slots: BTreeMap<String, Slot>,
}
