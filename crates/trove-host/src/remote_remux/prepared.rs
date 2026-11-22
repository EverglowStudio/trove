use super::*;
use crate::processing_worker::Candidate;
use tokio_util::sync::CancellationToken;
use trove_core::library::remux::{ReadyRemux, RemuxRequest};
impl RemoteRemux {
    pub(crate) fn candidate_directory(&self, command: &str) -> PathBuf {
        self.scratch_root.with_extension("paired").join(command)
    }

    pub(crate) async fn publish_candidate(
        &self,
        candidate: &Candidate,
        request: &RemuxRequest,
        submitted: weft_ingest::SubmitJob,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<ReadyRemux> {
        let tools = self.startup.clone().await?;
        tools.revalidate().await?;
        let key = candidate
            .report
            .request
            .key()
            .map_err(failure::derivation)?;
        let root = candidate
            .directory
            .parent()
            .ok_or_else(|| failure(Code::InvalidInput))?;
        // The durable received candidate survives worker scratch cleanup and a restart.
        let scratch = tempfile::Builder::new()
            .prefix(".publish-")
            .tempdir_in(root)
            .map_err(|_| failure(Code::Io))?;
        let target = scratch.path().join(&key);
        tokio::fs::create_dir(&target)
            .await
            .map_err(|_| failure(Code::Io))?;
        for name in ["output.mp4", "report.json"] {
            tokio::fs::hard_link(candidate.directory.join(name), target.join(name))
                .await
                .map_err(|_| failure(Code::Io))?;
        }
        let run = weft_media_derive::publish_prepared(
            self.ingest.clone(),
            submitted.clone(),
            weft_media_derive::WorkerConfig {
                cas_root: self.cas_root.clone(),
                scratch_root: scratch.path().to_owned(),
                tools: tools.paths.clone(),
            },
            tools.executable.clone(),
            verify::acquire_use(&self.owner).await?,
        )
        .map_err(failure::derivation)?;
        let publication = async {
            let outcome = tokio::select! {
                biased;
                _ = cancel.cancelled() => run.cancel_and_wait().await,
                _ = shutdown.cancelled() => run.cancel_and_wait().await,
                result = run.wait() => result,
            }
            .map_err(failure::derivation)?;
            verify::publication(
                &self.owner,
                &self.ingest,
                request,
                candidate.report.request.clone(),
                submitted,
                outcome,
            )
            .await
        }
        .await;
        failure::combine(publication, tools.revalidate().await)
    }
}
