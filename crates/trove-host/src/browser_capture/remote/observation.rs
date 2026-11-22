use super::*;
use weft_core::items::{GetItem, ItemChildrenAnchor, ItemContentKind, LocalFileStatus};

impl Remote {
    pub(super) async fn observe(&self, id: &str) -> Result<()> {
        let transfer = self.transfer(id)?;
        let key = api::JobKey {
            command_id: transfer.command_id.clone(),
            workspace_id: Some(self.destination.workspace_id.clone()),
            ..Default::default()
        };
        let lifetime = self.client.lifetime();
        let mut stream = self
            .call(PairedJobWatch::open(&self.rpc, key.clone()))
            .await?;
        let mut settled = None;
        loop {
            let update = tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(connectrpc::ConnectError::canceled("capture observation closed").into()),
                _ = lifetime.cancelled() => return Err(connectrpc::ConnectError::canceled("borrowed Library client closed").into()),
                update = stream.message() => update?,
            };
            let Some(update) = update else { break };
            if update.command_id != transfer.command_id
                || update.execution_node_id != self.node
                || settled.is_some()
            {
                return Err(Error::Invalid(
                    "NAS returned an unexpected capture progress frame",
                ));
            }
            match &update.result {
                Some(api::job_progress::Result::Job(job)) => settled = Some((**job).clone()),
                Some(api::job_progress::Result::Failure(code)) => {
                    let code = connectrpc::ErrorCode::from_grpc_code(code.to_i32() as u32)
                        .ok_or(Error::Invalid("NAS returned an invalid capture error code"))?;
                    let id = update
                        .error_id
                        .as_deref()
                        .ok_or(Error::Invalid("NAS omitted the capture error identity"))?;
                    return Err(connectrpc::ConnectError::new(
                        code,
                        format!("operation failed; error_id={id}"),
                    )
                    .into());
                }
                None if update.state == api::TaskState::Unobserved => {
                    // A query after host restart can only see the durable job record.
                    let job = self.call(self.rpc.get_job(key.clone())).await?.into_owned();
                    if !matches!(
                        job.state.as_str(),
                        "completed" | "cancelled" | "paused" | "failed"
                    ) {
                        return Err(connectrpc::ConnectError::unavailable(
                            "capture execution is not currently observed",
                        )
                        .into());
                    }
                    settled = Some(job);
                }
                None => {}
            }
            self.update(id, |t| {
                t.remote.as_mut().expect("remote transfer").progress = Some(update)
            });
        }
        let job = settled.ok_or(Error::Invalid("capture progress ended before settlement"))?;
        self.record_job(id, job.clone())?;
        let ready = if job.state == "completed" {
            Some(self.ready(id, &job).await?)
        } else {
            None
        };
        self.update(id, |t| {
            let remote = t.remote.as_mut().expect("remote transfer");
            remote.stage = RemoteStage::Settled;
            remote.ready = ready;
            t.outcome = Some(Outcome::Job(Box::new(job)));
        });
        Ok(())
    }

    pub(super) fn record_job(&self, id: &str, job: Job) -> Result<()> {
        let transfer = self.transfer(id)?;
        if transfer.command_id != job.command_id
            || transfer.source_id.as_deref() != Some(job.source_id.as_str())
        {
            return Err(Error::Invalid("NAS returned a different capture job"));
        }
        if !matches!(
            job.state.as_str(),
            "pending" | "running" | "completed" | "cancelled" | "paused" | "failed"
        ) || job.compacted_result.is_some()
            || job.attempt.is_some_and(|attempt| attempt > 1)
        {
            return Err(Error::Invalid(
                "NAS job cannot be observed as a capture file",
            ));
        }
        self.update(id, |t| {
            // A concurrent explicit cancel may already have a newer final result.
            if t.remote
                .as_ref()
                .is_some_and(|r| r.stage == RemoteStage::Settled)
                && !matches!(
                    job.state.as_str(),
                    "completed" | "cancelled" | "paused" | "failed"
                )
            {
                return;
            }
            t.job = Some(job);
        });
        Ok(())
    }

    pub(super) async fn cancel(&self, id: &str) -> Result<Job> {
        let transfer = self.transfer(id)?;
        if transfer.source_id.is_none() {
            return Err(Error::Invalid("capture has no submitted command"));
        }
        // An accepted explicit cancellation owns its bounded RPC even when the
        // local close signal follows it. The borrowed Client lifetime still wins.
        let job = bounded(
            &self.client,
            &CancellationToken::new(),
            self.rpc.cancel_job(api::JobKey {
                command_id: transfer.command_id,
                ..Default::default()
            }),
        )
        .await?
        .into_owned();
        self.record_job(id, job.clone())?;
        self.update(id, |t| {
            t.remote.as_mut().expect("remote transfer").stage = RemoteStage::Settled;
            // A cancel racing completion is a Job observation, not Ready proof.
            t.remote.as_mut().expect("remote transfer").ready = None;
            t.outcome = Some(Outcome::Job(Box::new(job.clone())));
        });
        Ok(job)
    }

    async fn ready(&self, id: &str, job: &Job) -> Result<ReadyFile> {
        if job.targets != 1 || job.published_files != 1 || job.compacted_result.is_some() {
            return Err(Error::Invalid(
                "capture completion is not one published file",
            ));
        }
        let transfer = self.transfer(id)?;
        let mappings = self
            .call(self.rpc.list_mappings(api::MappingPage {
                command_id: transfer.command_id.clone(),
                limit: 2,
                ..Default::default()
            }))
            .await?
            .into_owned();
        if !mappings.next.is_empty() || mappings.mappings.len() != 1 {
            return Err(Error::Invalid("capture mapping is not exactly one file"));
        }
        let mapping = mappings.mappings.into_iter().next().expect("one mapping");
        let observed = transfer.remote.as_ref().expect("remote transfer");
        if mapping.directory
            || mapping.provider != "trove.browser"
            || Some(&mapping.source_id) != transfer.source_id.as_ref()
            || Some(&mapping.remote_id) != observed.remote_id.as_ref()
            || mapping.parent_item_id != self.destination.parent_item_id
            || mapping.item_id.is_empty()
            || mapping.version.is_empty()
            || mapping.target_key.is_empty()
            || mapping.entry_id.is_some() != mapping.parent_item_id.is_some()
            || observed
                .mapping
                .as_ref()
                .is_some_and(|previous| previous != &mapping)
        {
            return Err(Error::Invalid("capture mapping identity changed"));
        }
        self.update(id, |t| {
            t.remote.as_mut().expect("remote transfer").mapping = Some(mapping.clone());
        });
        let key = GetItem {
            space: space(&self.destination),
            item_id: mapping.item_id.clone(),
        };
        let before = self
            .call(self.client.item_get_file_meta(key.clone()))
            .await?;
        // An exact live Entry anchor avoids listing an arbitrarily large folder.
        let anchor = match (&mapping.entry_id, &mapping.parent_item_id) {
            (Some(entry), Some(parent)) => ItemChildrenAnchor::Entry {
                parent_id: parent.clone(),
                entry_id: entry.clone(),
            },
            (None, None) => ItemChildrenAnchor::Root {
                item_id: mapping.item_id.clone(),
            },
            _ => {
                return Err(Error::Invalid(
                    "capture mapping has an incomplete placement",
                ));
            }
        };
        let entries = self
            .call(
                self.client
                    .item_children_window(weft_core::items::ChildrenWindow {
                        space: key.space.clone(),
                        anchor,
                        limit: 1,
                    }),
            )
            .await?;
        let entry = entries
            .entries
            .first()
            .ok_or(Error::Invalid("capture placement is no longer visible"))?;
        if entry.item.id != mapping.item_id
            || !entry.item.alive
            || entry.item.kind != ItemContentKind::File
            || entry.item.file.as_ref() != Some(&before)
            || entry.edge.as_ref().map(|e| &e.id) != mapping.entry_id.as_ref()
            || entry.edge.as_ref().is_some_and(|e| {
                !e.alive
                    || !e.visible
                    || e.child != mapping.item_id
                    || Some(&e.parent) != mapping.parent_item_id.as_ref()
            })
        {
            return Err(Error::Invalid(
                "capture placement no longer matches its mapping",
            ));
        }
        let state = self.call(self.client.item_file_state(key.clone())).await?;
        let after = self.call(self.client.item_get_file_meta(key)).await?;
        if before != after
            || state.item_id != mapping.item_id
            || state.status != LocalFileStatus::Ready
            || state.hash != after.hash
            || state.verified_bytes != after.size
            || after.size != job.published_bytes
        {
            return Err(Error::Invalid(
                "capture NAS file is not verified Ready for the observed metadata",
            ));
        }
        Ok(ReadyFile {
            mapping,
            hash: after.hash,
            size: after.size,
            verified_bytes: state.verified_bytes,
            media_type: after.media_type,
        })
    }
}
