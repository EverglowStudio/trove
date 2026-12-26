mod publication;
mod remux;

use futures::{FutureExt, future::BoxFuture};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use trove_management::{
    Error, ManagementStore, Result,
    placement::{
        FixedArtifact, PlacementProcessor, PlacementSnapshot, Processing, ProcessingState,
    },
};
use weft_core::service::Owner;
use weft_ingest::IngestRuntime;

#[derive(Clone)]
pub(super) struct Processor {
    pub(super) owner: Arc<Owner>,
    pub(super) ingest: Arc<IngestRuntime>,
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub(super) processing_peer: Option<Arc<crate::processing_worker::ProcessingPeer>>,
    pub(super) remux: Option<Arc<crate::remote_remux::RemoteRemux>>,
}

impl PlacementProcessor for Processor {
    fn process(
        &self,
        store: ManagementStore,
        placement: PlacementSnapshot,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let this = self.clone();
        async move { this.execute(store, placement, cancel, shutdown).await }.boxed()
    }
}

impl Processor {
    pub(super) fn check_capability(&self, processing: &Processing) -> Result<()> {
        if matches!(processing, Processing::Mp4StreamCopy { .. })
            && (cfg!(any(target_os = "ios", target_os = "tvos")) || self.remux.is_none())
        {
            return Err(rpc(weft_core::ConnectError::unimplemented(
                "placement requires enabled single-input remux",
            )));
        }
        Ok(())
    }

    async fn execute(
        &self,
        store: ManagementStore,
        mut placement: PlacementSnapshot,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<()> {
        let key = placement.intent.key.clone();
        if key.execution_node_id != self.owner.identity() {
            return Err(Error::Conflict);
        }
        check_stop(&cancel, &shutdown)?;
        let cancelled_original = placement.intent.processing == Processing::Original;
        if let ProcessingState::Pending = &placement.processing {
            let job = self.ingest.jobs().query(&key.job).await?;
            let weft_ingest::JobRecord::Full(job) = job else {
                return Err(Error::Evidence(
                    "placement requires full original publication",
                ));
            };
            if job.request_digest != placement.p12_digest {
                return Err(Error::Conflict);
            }
            let original = self.publication(&job.request, cancelled_original).await?;
            if !same_pin(&original.target, &placement.intent.expected_root) {
                return Err(Error::Evidence(
                    "published original differs from inspected pin",
                ));
            }
            placement = store
                .record_processing(
                    &key,
                    &placement.processing,
                    ProcessingState::OriginalReady {
                        original: Box::new(original),
                    },
                )
                .await?;
        }
        let original = match &placement.processing {
            ProcessingState::OriginalReady { original } => original.as_ref(),
            ProcessingState::RemuxPrepared { prepared } => &prepared.original,
            ProcessingState::Fixed { artifact } => &artifact.original,
            ProcessingState::Pending => return Err(Error::Schema),
        };
        // Keep this shared-store pin through all child probe/remux work, weft-ingest
        // verification and durable recording, including cancellation and join.
        let original_pin = self.verify_file(original).await?;
        check_stop(&cancel, &shutdown)?;
        match &placement.processing {
            ProcessingState::Fixed { artifact } => {
                self.verify_published(&artifact.original, cancelled_original)
                    .await?;
                self.verify_published(&artifact.output, cancelled_original)
                    .await?;
            }
            ProcessingState::OriginalReady { original }
                if placement.intent.processing == Processing::Original =>
            {
                let artifact = FixedArtifact {
                    key: key.clone(),
                    original: original.as_ref().clone(),
                    output: original.as_ref().clone(),
                    remux: None,
                };
                store
                    .record_processing(
                        &key,
                        &placement.processing,
                        ProcessingState::Fixed {
                            artifact: Box::new(artifact),
                        },
                    )
                    .await?;
            }
            _ => {
                self.process_remux(&store, placement, &cancel, &shutdown)
                    .await?
            }
        }
        // A crash after recording Fixed may leave its received scratch candidate.
        // Reopening an already Fixed placement performs the same cleanup.
        #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
        if let Some(remux) = &self.remux {
            let path = remux.candidate_directory(&key.job.command_id);
            match tokio::fs::remove_dir_all(path).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        drop(original_pin);
        Ok(())
    }
}

fn check_stop(cancel: &CancellationToken, shutdown: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Error::Ingest(weft_ingest::Error::Cancelled));
    }
    if shutdown.is_cancelled() {
        return Err(Error::Closed);
    }
    Ok(())
}

fn rpc(error: weft_core::ConnectError) -> Error {
    Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(error)))
}

fn same_pin(a: &weft_ingest::jobs::SourceTarget, b: &weft_ingest::jobs::SourceTarget) -> bool {
    a.id == b.id && a.directory == b.directory && a.version == b.version && a.size == b.size
}
