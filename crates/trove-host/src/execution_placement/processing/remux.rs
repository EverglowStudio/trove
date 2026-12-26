use super::*;
use trove_core::library::remux::{
    PreviewFailure, PreviewFailureCode, RECIPE_VERSION, ReadyRemux, RemoteRemuxResult,
    RemuxRequest, VideoSourceRequest,
};
use trove_management::placement::{PreparedRemux, PublishedFile};
use weft_ingest::{JobRecord, JobState};
use weft_media_derive::{
    CasSource, Container, DerivationRequest, Operation, ToolFingerprint, ToolIdentity,
};

impl Processor {
    pub(super) async fn process_remux(
        &self,
        store: &ManagementStore,
        mut placement: PlacementSnapshot,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<()> {
        let key = placement.intent.key.clone();
        if let ProcessingState::OriginalReady { original } = &placement.processing {
            self.check_capability(&placement.intent.processing)?;
            store.require_placement_source(&key).await?;
            let Processing::Mp4StreamCopy { streams } = &placement.intent.processing else {
                return Err(Error::Schema);
            };
            let service = self.remux.as_ref().ok_or(Error::Schema)?;
            check_stop(cancel, shutdown)?;
            let source = VideoSourceRequest {
                workspace_id: original.space().workspace_id.clone(),
                source_item_id: original.item_id.clone(),
                expected: original.file.clone(),
            };
            #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
            let remote_request = {
                use crate::processing_worker::Candidate;
                let path = service.candidate_directory(&key.job.command_id);
                let existing = Candidate::load(&path, &source, streams)
                    .await
                    .map_err(rpc)?;
                let received = match (existing, &self.processing_peer) {
                    (Some(c), _) => Some(c),
                    (None, Some(peer)) => {
                        Candidate::receive(peer, &path, &source, streams, cancel, shutdown)
                            .await
                            .map_err(rpc)?
                    }
                    (None, None) => None,
                };
                received
                    .map(|c| {
                        crate::remote_remux::producer(&c.report.request.tools).map(|producer| {
                            RemuxRequest {
                                source: source.clone(),
                                expected_producer: producer,
                                streams: streams.clone(),
                            }
                        })
                    })
                    .transpose()
                    .map_err(media)?
            };
            #[cfg(any(target_os = "ios", target_os = "tvos"))]
            let remote_request: Option<RemuxRequest> = None;
            let request = match remote_request {
                Some(request) => request,
                None => {
                    check_stop(cancel, shutdown)?;
                    service
                        .local_request(source, streams.clone())
                        .await
                        .map_err(media)?
                }
            };
            let recipe = recipe(&request)?;
            let publication = recipe
                .submit(
                    key.execution_node_id.clone(),
                    original.space().clone(),
                    None,
                )
                .map_err(derive)?;
            let prepared = PreparedRemux {
                original: original.as_ref().clone(),
                request,
                publication,
                recipe_key: recipe.key().map_err(derive)?,
            };
            placement = store
                .record_processing(
                    &key,
                    &placement.processing,
                    ProcessingState::RemuxPrepared {
                        prepared: Box::new(prepared),
                    },
                )
                .await?;
        }
        let ProcessingState::RemuxPrepared { prepared } = &placement.processing else {
            return Err(Error::Schema);
        };
        check_stop(cancel, shutdown)?;
        let previous = self.ingest.jobs().query(&prepared.publication.key).await;
        let (ready, checked_output) = match previous {
            Ok(JobRecord::Full(job)) if job.state == JobState::Completed => {
                if job.request != prepared.publication {
                    return Err(Error::Conflict);
                }
                let output = self.publication(&prepared.publication, false).await?;
                // Build the recovery receipt from the same verified Job, Item and CAS
                // bytes that will be recorded in the fixed artifact.
                (recovered(prepared, &output), Some(output))
            }
            Ok(record) if record.state() == JobState::Cancelled => {
                return Err(Error::Ingest(weft_ingest::Error::Cancelled));
            }
            Ok(JobRecord::Full(_)) | Err(weft_ingest::jobs::JobError::NotFound) => {
                self.check_capability(&placement.intent.processing)?;
                store.require_placement_source(&key).await?;
                let recipe = recipe(&prepared.request)?;
                if recipe.key().map_err(derive)? != prepared.recipe_key
                    || recipe
                        .submit(
                            key.execution_node_id.clone(),
                            prepared.original.space().clone(),
                            None,
                        )
                        .map_err(derive)?
                        != prepared.publication
                {
                    return Err(Error::Conflict);
                }
                let service = self.remux.as_ref().ok_or(Error::Schema)?;
                #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
                let remote_ready = if let Some(candidate) =
                    crate::processing_worker::Candidate::load(
                        &service.candidate_directory(&key.job.command_id),
                        &prepared.request.source,
                        &prepared.request.streams,
                    )
                    .await
                    .map_err(rpc)?
                {
                    if candidate.report.request != recipe {
                        return Err(Error::Conflict);
                    }
                    Some(
                        service
                            .publish_candidate(
                                &candidate,
                                &prepared.request,
                                prepared.publication.clone(),
                                cancel,
                                shutdown,
                            )
                            .await
                            .map_err(media)?,
                    )
                } else {
                    None
                };
                #[cfg(any(target_os = "ios", target_os = "tvos"))]
                let remote_ready: Option<ReadyRemux> = None;
                let ready = match remote_ready {
                    Some(ready) => ready,
                    None => {
                        let run = service
                            .remux(prepared.request.clone())
                            .await
                            .map_err(media)?;
                        let RemoteRemuxResult::Ready(ready) = wait(run, cancel, shutdown).await?
                        else {
                            return Err(Error::Schema);
                        };
                        ready
                    }
                };
                (ready, None)
            }
            Ok(_) => {
                return Err(Error::Evidence(
                    "remux publication details are no longer retained",
                ));
            }
            Err(error) => return Err(error.into()),
        };
        ready.validate().map_err(rpc)?;
        let output = match checked_output {
            Some(output) => output,
            None => self.publication(&prepared.publication, false).await?,
        };
        if ready.output_item_id != output.item_id
            || ready.published_file != output.file
            || ready.producer != prepared.request.expected_producer
            || ready.streams != prepared.request.streams
            || ready.recipe_key != prepared.recipe_key
            || ready.publication_command_id != prepared.publication.key.command_id
            || output.item_id == prepared.original.item_id
        {
            return Err(Error::Evidence(
                "remux result conflicts with actual publication",
            ));
        }
        self.verify_published(&prepared.original, false).await?;
        // Once published, record exact success even if cancellation arrived after
        // the publication barrier. Cancellation cannot erase committed bytes.
        let artifact = FixedArtifact {
            key: key.clone(),
            original: prepared.original.clone(),
            output,
            remux: Some(ready),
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
        Ok(())
    }
}

async fn wait(
    run: crate::remote_remux::RemoteRemuxRun,
    cancel: &CancellationToken,
    shutdown: &CancellationToken,
) -> Result<RemoteRemuxResult> {
    tokio::select! { biased;
        _ = cancel.cancelled() => run.cancel_and_wait().await,
        _ = shutdown.cancelled() => run.cancel_and_wait().await,
        result = run.wait() => result,
    }
    .map_err(media)
}

fn recipe(request: &RemuxRequest) -> Result<DerivationRequest> {
    if request.expected_producer.artifact != weft_media_derive::ARTIFACT {
        return Err(Error::Conflict);
    }
    let fingerprint = |value: &trove_core::library::remux::ToolFingerprint| ToolFingerprint {
        version: value.version.clone(),
        executable_blake3: value.executable_blake3.clone(),
        version_output_blake3: value.version_output_blake3.clone(),
    };
    let recipe = DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: CasSource {
            hash: request.source.expected.hash.clone(),
            version: request.source.expected.hash.clone(),
            size: request.source.expected.size,
        },
        tools: ToolIdentity::Ffmpeg {
            ffmpeg: fingerprint(&request.expected_producer.tools.ffmpeg),
            ffprobe: fingerprint(&request.expected_producer.tools.ffprobe),
        },
        operation: Operation::Remux {
            container: Container::Mp4,
            streams: request.streams.clone(),
        },
    };
    recipe.validate().map_err(derive)?;
    Ok(recipe)
}

fn recovered(prepared: &PreparedRemux, output: &PublishedFile) -> ReadyRemux {
    ReadyRemux {
        output_item_id: output.item_id.clone(),
        published_file: output.file.clone(),
        recipe_key: prepared.recipe_key.clone(),
        recipe_version: RECIPE_VERSION,
        producer: prepared.request.expected_producer.clone(),
        publication_command_id: prepared.publication.key.command_id.clone(),
        streams: prepared.request.streams.clone(),
        reused: true,
    }
}

fn derive(error: weft_media_derive::Error) -> Error {
    // Derivation construction only: no worker or cleanup can originate here.
    match error {
        weft_media_derive::Error::Job(error) => error.as_ref().clone().into(),
        weft_media_derive::Error::Capacity => Error::Capacity,
        _ => Error::Invalid("invalid fixed single-input remux recipe"),
    }
}

fn media(error: PreviewFailure) -> Error {
    fn cause(code: PreviewFailureCode) -> Error {
        use weft_core::ErrorCode;
        let (wire, label) = match code {
            PreviewFailureCode::Cancelled => return Error::Ingest(weft_ingest::Error::Cancelled),
            PreviewFailureCode::Closed => return Error::Closed,
            PreviewFailureCode::VersionChanged => return Error::Conflict,
            PreviewFailureCode::Busy => return Error::Capacity,
            PreviewFailureCode::Unsupported => {
                (ErrorCode::Unimplemented, "placement media unsupported")
            }
            PreviewFailureCode::InvalidInput => {
                (ErrorCode::InvalidArgument, "placement media input rejected")
            }
            PreviewFailureCode::Timeout => {
                (ErrorCode::DeadlineExceeded, "placement media deadline")
            }
            PreviewFailureCode::NotReady => (
                ErrorCode::FailedPrecondition,
                "placement media is not Ready",
            ),
            PreviewFailureCode::Storage => (ErrorCode::Internal, "placement media storage failure"),
            PreviewFailureCode::Derivation => {
                (ErrorCode::Internal, "placement media derivation failure")
            }
            PreviewFailureCode::Worker => (ErrorCode::Internal, "placement media worker failure"),
            PreviewFailureCode::Io => (ErrorCode::Internal, "placement media I/O failure"),
            PreviewFailureCode::Cas => (ErrorCode::Internal, "placement media CAS failure"),
            PreviewFailureCode::Ingest => (ErrorCode::Internal, "placement media ingest failure"),
            PreviewFailureCode::Host => (ErrorCode::Internal, "placement media host failure"),
            PreviewFailureCode::Job => (ErrorCode::Internal, "placement media job failure"),
            PreviewFailureCode::Media => (ErrorCode::Internal, "placement media output failure"),
            PreviewFailureCode::Tool => (ErrorCode::Internal, "placement media tool failure"),
            PreviewFailureCode::Unavailable => {
                (ErrorCode::Unavailable, "placement media unavailable")
            }
        };
        rpc(weft_core::ConnectError::new(wire, label))
    }
    error
        .cleanup
        .into_iter()
        .fold(cause(error.primary), |primary, cleanup| Error::Cleanup {
            cause: Arc::new(primary),
            cleanup: Arc::new(cause(cleanup)),
        })
}
