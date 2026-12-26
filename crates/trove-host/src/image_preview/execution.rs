use std::{path::PathBuf, sync::Arc};
use weft_core::{CancellationToken, files::FileUse};
use weft_ingest::{IngestRuntime, SubmitJob};
use weft_media_derive::{DerivationOutcome, Error, Result, WorkerConfig};

/// Shared image execution barrier for image pipeline, Thumbnail and Tile, including actual image facts.
/// The caller owns this future until it settles, including after cancellation.
/// Resources and the publication request come from the existing host.
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
pub async fn run_derivation(
    ingest: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
    cancel: CancellationToken,
    file_use: FileUse,
) -> Result<DerivationOutcome> {
    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let run =
        weft_media_derive::start_image_attempt(ingest, submitted, config, executable, file_use)?;
    tokio::select! { biased;
        _ = cancel.cancelled() => {
            // A completed publication may win withdrawal. The cancelled product
            // request still cannot select it; all cleanup errors remain intact.
            match run.cancel_and_wait().await {
                Ok(_) | Err(Error::Cancelled) => Err(Error::Cancelled),
                Err(error) => Err(error),
            }
        },
        result = run.wait() => result,
    }
}

/// iOS never starts a media worker or an external image tool.
#[cfg(any(target_os = "ios", target_os = "tvos"))]
pub async fn run_derivation(
    _ingest: Arc<IngestRuntime>,
    _submitted: SubmitJob,
    _config: WorkerConfig,
    _executable: PathBuf,
    _cancel: CancellationToken,
    _file_use: FileUse,
) -> Result<DerivationOutcome> {
    Err(Error::Invalid("image workers are unsupported on iOS"))
}
