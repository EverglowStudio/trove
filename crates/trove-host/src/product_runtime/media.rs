//! Lifetime of the local RSS driver on the active NAS owner.
use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
};
use tokio::sync::Notify;
use tracing::instrument::WithSubscriber;
use trove_management::{
    Error, ManagementStore, Result,
    media_schedule::{LocalRss, MediaSchedule},
};
use weft_core::{CancellationToken, task::Owned};

pub struct NasMedia {
    done: Owned<Result<()>>,
    first_failure: Arc<OnceLock<Error>>,
}

struct Driver {
    store: ManagementStore,
    workspace: String,
    staging: PathBuf,
    probe: PathBuf,
    stop: CancellationToken,
    first_failure: Arc<OnceLock<Error>>,
}

impl Driver {
    fn record(&self, error: Error) {
        let diagnostic = error.diagnostic();
        tracing::warn!(target: "trove::nas", operation = "refresh_rss",
            kind = %diagnostic.primary, cleanup = %diagnostic.cleanup,
            "automatic media refresh failed");
        let _ = self.first_failure.set(error);
    }

    async fn refresh(&self, id: String) {
        let result = async {
            let schedule = MediaSchedule::open(&self.store, &self.workspace, &id).await?;
            schedule
                .refresh_due_rss(self.staging.clone(), self.probe.clone(), &self.stop)
                .await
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
        LocalRss::run(
            &self.store,
            &self.workspace,
            &self.stop,
            &Notify::new(),
            |id| self.refresh(id),
        )
        .await
        .inspect_err(|error| self.record(error.clone()))
    }
}

impl NasMedia {
    /// Start once after exclusive admission. The caller supplies the active
    /// workspace, private staging directory and operator-approved verifier.
    pub fn start(
        store: ManagementStore,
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
            store,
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
