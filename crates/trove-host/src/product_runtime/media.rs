//! One active NAS owner for feed imports and approved directory scans.
use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
};
use tracing::instrument::WithSubscriber;
use trove_management::{
    Error, Management, Result,
    media_schedule::{DirectoryFile, LocalDirectory, MediaSchedule, NasRefresh, RefreshReport},
};
use weft_core::{CancellationToken, task::Owned};

pub struct NasMedia {
    done: Owned<Result<()>>,
    first_failure: Arc<OnceLock<Error>>,
}

struct Driver {
    management: Arc<Management>,
    admission: weft_ingest::DownloadAdmission,
    workspace: String,
    staging: PathBuf,
    probe: PathBuf,
    stop: CancellationToken,
    first_failure: Arc<OnceLock<Error>>,
}

impl Driver {
    fn record(&self, error: Error) {
        let diagnostic = error.diagnostic();
        tracing::warn!(target: "trove::nas", operation = "refresh_media",
            kind = %diagnostic.primary, cleanup = %diagnostic.cleanup,
            "automatic media refresh failed");
        let _ = self.first_failure.set(error);
    }

    async fn refresh(&self, id: String, task: NasRefresh) {
        let Ok(_work) = self.management.admit_work() else {
            // Draining or paused. Leave the deadline available for a later round.
            return;
        };
        let result = async {
            let admission = self.admission.clone();
            tokio::task::spawn_blocking(move || admission())
                .await?
                .map_err(|error| Error::Catalog(error.into()))?;
            let schedule =
                MediaSchedule::open(&self.management.store, &self.workspace, &id).await?;
            match task {
                NasRefresh::Import(ticket) => {
                    schedule
                        .refresh_requested_rss(
                            ticket,
                            self.staging.clone(),
                            self.probe.clone(),
                            &self.stop,
                        )
                        .await
                }
                NasRefresh::Feed => {
                    schedule
                        .refresh_due_rss(self.staging.clone(), self.probe.clone(), &self.stop)
                        .await
                }
                NasRefresh::Directory => {
                    let index = schedule
                        .refresh_due_directory(&self.stop, list_collection)
                        .await?;
                    Ok(RefreshReport {
                        discovered: index.scanned as usize,
                        unmatched: index.unmatched_files(),
                        ..Default::default()
                    })
                }
            }
        }
        .await;
        // One failed feed must not stop other subscriptions.
        match result {
            Ok(report) => {
                if let Some(error) = report.failed.into_iter().next() {
                    self.record(error);
                }
            }
            // Another observer claimed the deadline or consent changed.
            Err(Error::Disabled) => {}
            Err(Error::Closed) if self.stop.is_cancelled() => {}
            Err(error) => self.record(error),
        }
    }

    async fn run(self) -> Result<()> {
        let epoch = self.management.owner_epoch_token();
        let run = MediaSchedule::run_nas(
            &self.management.store,
            &self.workspace,
            &self.stop,
            |id, task| self.refresh(id, task),
        );
        tokio::pin!(run);
        tokio::select! {
            biased;
            _ = epoch.cancelled() => {
                self.stop.cancel();
                run.await
            }
            result = &mut run => result,
        }
        .inspect_err(|error| self.record(error.clone()))
    }
}

impl NasMedia {
    /// Start once after exclusive admission. The caller supplies the active
    /// workspace, private staging directory and operator-approved verifier.
    pub fn start(
        management: Arc<Management>,
        admission: weft_ingest::DownloadAdmission,
        workspace: String,
        staging: PathBuf,
        probe: PathBuf,
        dispatch: tracing::Dispatch,
    ) -> Result<Self> {
        if !staging.is_absolute() || !probe.is_absolute() {
            return Err(Error::Invalid("expected absolute media paths"));
        }
        let first_failure = Arc::new(OnceLock::new());
        let driver = Driver {
            management,
            admission,
            workspace,
            staging,
            probe,
            stop: CancellationToken::new(),
            first_failure: first_failure.clone(),
        };
        let done = Owned::spawn(
            driver.stop.clone(),
            driver.run().with_subscriber(dispatch),
            || Err(Error::WorkerLost),
        );
        Ok(Self {
            done,
            first_failure,
        })
    }

    pub fn first_failure(&self) -> Option<&Error> {
        self.first_failure.get()
    }

    /// Request cancellation and join the in-flight refresh before Management closes.
    pub async fn close(&self) -> Result<()> {
        self.done.close().await
    }
}

impl Drop for NasMedia {
    fn drop(&mut self) {
        self.done.shutdown();
    }
}

// The admin grant is restricted to one depth-one listing. Reuse the same
// transport, redirect checks and path validation as the mobile browser.
async fn list_collection(
    scope: LocalDirectory,
    cancel: CancellationToken,
) -> Result<Vec<DirectoryFile>> {
    use trove_media_library::{Approval, Package};
    let manifest = serde_json::json!({
        "type":"webdav", "id":"directory", "version":"1", "base":scope.base
    })
    .to_string();
    let package =
        Package::parse(&manifest, None).map_err(|_| Error::Invalid("invalid directory source"))?;
    let grant = Approval {
        digest: package.preview().digest.clone(),
        instance: "directory".into(),
        base: scope.base,
        allow_local: scope.allow_local,
        allow_post: false,
        scraper_id: None,
    };
    let source = package.approve(grant).map_err(|_| Error::Disabled)?;
    let result = tokio::select! {
        biased;
        _=cancel.cancelled()=>Err(Error::Closed),
        entries=source.dav_list("")=>entries.map_err(|_|Error::Evidence("directory listing failed")),
    };
    // End the listing future before awaiting the source's exclusive drain.
    source.disable().await;
    Ok(result?
        .into_iter()
        .filter(|entry| !entry.is_dir)
        .map(|entry| {
            let validator = entry.listing_etag().map(str::to_owned);
            DirectoryFile {
                leaf: entry.path,
                length: entry.size,
                validator,
            }
        })
        .collect())
}
