use super::{Result, failure, tools::CheckedTools, verify};
use std::sync::Arc;
use trove_core::library::remux::{
    PreviewFailureCode as Code, RemoteRemuxRequest, RemoteRemuxResult, VideoProbeReceipt,
};
#[cfg(any(not(any(target_os = "ios", target_os = "tvos")), test))]
use trove_core::library::remux::{VideoStreamInfo, VideoStreamKind};
use weft_core::{CancellationToken, service::Owner};
use weft_ingest::IngestRuntime;
use weft_media_derive::{Container, DerivationRequest, Operation};
#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
use weft_media_derive::{VideoSourceInfo, WorkerConfig};

pub(super) struct Input {
    pub owner: Arc<Owner>,
    pub ingest: Arc<IngestRuntime>,
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub config: WorkerConfig,
    pub tools: CheckedTools,
    pub request: RemoteRemuxRequest,
}

impl Input {
    pub async fn execute(self, stop: CancellationToken) -> Result<RemoteRemuxResult> {
        if let RemoteRemuxRequest::Remux(request) = &self.request
            && request.expected_producer != self.tools.producer
        {
            return Err(failure(Code::VersionChanged));
        }
        check_cancel(&stop)?;
        verify::original(&self.owner, self.request.source()).await?;
        self.tools.revalidate().await?;
        check_cancel(&stop)?;
        // No weft-ingest submission is allowed before fresh, joined media derivation probe validation.
        let probe = self.probe(&stop).await;
        let probe = self.after(probe).await?;
        check_cancel(&stop)?;
        let RemoteRemuxRequest::Remux(request) = &self.request else {
            return Ok(RemoteRemuxResult::Probed(probe));
        };
        request
            .validate_for(&probe)
            .map_err(|_| failure(Code::InvalidInput))?;
        let recipe = DerivationRequest {
            recipe_version: trove_core::library::remux::RECIPE_VERSION,
            source: verify::source(&request.source),
            tools: self.tools.identity.clone(),
            operation: Operation::Remux {
                container: Container::Mp4,
                streams: request.streams.clone(),
            },
        };
        let submitted = recipe
            .submit(
                self.owner.identity().to_owned(),
                verify::space(&request.source),
                None,
            )
            .map_err(failure::derivation)?;
        check_cancel(&stop)?;
        // Ordinary start preserves real Full(Completed) reuse and original weft-ingest.
        let outcome = self.derive(submitted.clone(), &stop).await;
        let result = match outcome {
            Ok(outcome) => verify::publication(
                &self.owner,
                &self.ingest,
                request,
                recipe,
                submitted,
                outcome,
            )
            .await
            .map(RemoteRemuxResult::Ready),
            Err(error) => Err(error),
        };
        let result = self.after(result).await?;
        check_cancel(&stop)?;
        Ok(result)
    }

    async fn after<T>(&self, result: Result<T>) -> Result<T> {
        // Still run both checks after a worker failure/cancellation; they cannot
        // replace its primary error or erase cleanup classifications.
        let tools = self.tools.revalidate().await;
        let original = verify::original(&self.owner, self.request.source()).await;
        failure::combine(failure::combine(result, tools), original)
    }

    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    async fn probe(&self, stop: &CancellationToken) -> Result<VideoProbeReceipt> {
        check_cancel(stop)?;
        let run = weft_media_derive::start_video_probe(
            verify::source(self.request.source()),
            self.tools.identity.clone(),
            self.config.clone(),
            self.tools.executable.clone(),
            verify::acquire_use(&self.owner).await?,
        )
        .map_err(failure::derivation)?;
        let result = tokio::select! { biased;
            _ = stop.cancelled() => cancelled(run.cancel_and_wait().await),
            result = run.wait() => result,
        }
        .map_err(failure::derivation)?;
        self.receipt(result)
    }

    #[cfg(any(target_os = "ios", target_os = "tvos"))]
    async fn probe(&self, _stop: &CancellationToken) -> Result<VideoProbeReceipt> {
        Err(failure(Code::Unsupported))
    }

    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    fn receipt(&self, info: VideoSourceInfo) -> Result<VideoProbeReceipt> {
        if info.source != verify::source(self.request.source()) || info.tools != self.tools.identity
        {
            return Err(failure(Code::VersionChanged));
        }
        let receipt = VideoProbeReceipt {
            source: self.request.source().clone(),
            producer: self.tools.producer.clone(),
            streams: info.streams.into_iter().map(stream).collect(),
        };
        // Exact facts only. Never sort, invent indices or truncate a large probe.
        receipt.validate().map_err(|_| failure(Code::Media))?;
        Ok(receipt)
    }

    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    async fn derive(
        &self,
        submitted: weft_ingest::SubmitJob,
        stop: &CancellationToken,
    ) -> Result<weft_media_derive::DerivationOutcome> {
        check_cancel(stop)?;
        let run = weft_media_derive::start(
            self.ingest.clone(),
            submitted,
            self.config.clone(),
            self.tools.executable.clone(),
            verify::acquire_use(&self.owner).await?,
        )
        .map_err(failure::derivation)?;
        tokio::select! { biased;
            _ = stop.cancelled() => cancelled(run.cancel_and_wait().await),
            result = run.wait() => result,
        }
        .map_err(failure::derivation)
    }

    #[cfg(any(target_os = "ios", target_os = "tvos"))]
    async fn derive(
        &self,
        _submitted: weft_ingest::SubmitJob,
        _stop: &CancellationToken,
    ) -> Result<weft_media_derive::DerivationOutcome> {
        Err(failure(Code::Unsupported))
    }
}

fn check_cancel(stop: &CancellationToken) -> Result<()> {
    if stop.is_cancelled() {
        Err(failure(Code::Cancelled))
    } else {
        Ok(())
    }
}

#[cfg(not(any(target_os = "ios", target_os = "tvos")))]
fn cancelled<T>(result: weft_media_derive::Result<T>) -> weft_media_derive::Result<T> {
    match result {
        Ok(_) => Err(weft_media_derive::Error::Cancelled),
        Err(error) => Err(error),
    }
}

#[cfg(any(not(any(target_os = "ios", target_os = "tvos")), test))]
fn stream(value: weft_media_derive::VideoStreamInfo) -> VideoStreamInfo {
    use weft_media_derive::VideoStreamKind as Kind;
    VideoStreamInfo {
        index: value.index,
        kind: match value.kind {
            Kind::Video => VideoStreamKind::Video,
            Kind::Audio => VideoStreamKind::Audio,
            Kind::Subtitle => VideoStreamKind::Subtitle,
            Kind::Other => VideoStreamKind::Other,
        },
        codec: value.codec,
        time_base: value.time_base,
        width: value.width,
        height: value.height,
        sample_rate: value.sample_rate,
        channels: value.channels,
    }
}

#[cfg(test)]
#[path = "tests/execution.rs"]
mod tests;
