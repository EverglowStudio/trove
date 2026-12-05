use super::*;
use weft_core::items::{GetItem, ItemChildrenAnchor, ItemContentKind, LocalFileStatus};

impl Remote {
    pub(super) async fn observe(&self, id: &str) -> Result<()> {
        let transfer = self.transfer(id)?;
        let targets: Vec<(usize, String, String)> = if !transfer.items.is_empty() {
            transfer
                .items
                .iter()
                .enumerate()
                .filter(|(_, item)| item.source_id.is_some())
                .map(|(index, item)| {
                    let plugin_id = if item.plugin_id.is_empty() {
                        "trove.browser".to_owned()
                    } else {
                        item.plugin_id.clone()
                    };
                    (index, item.command_id.clone(), plugin_id)
                })
                .collect()
        } else {
            vec![(0, transfer.command_id.clone(), "trove.browser".to_owned())]
        };
        if targets.is_empty() {
            return Err(Error::Invalid("capture has no submitted command"));
        }

        let mut jobs = Vec::with_capacity(targets.len());
        let mut indexed_ready: Vec<(usize, ReadyFile)> = Vec::new();
        for (index, command_id, plugin_id) in targets {
            let (job, ready) = self
                .observe_item(id, index, &command_id, &plugin_id)
                .await?;
            jobs.push(job);
            if let Some(file) = ready {
                indexed_ready.push((index, file));
            }
        }
        let summary = aggregate_jobs(jobs)?;
        // Bind primary Ready/Mapping strictly to item index 0, never completion order.
        let (primary_ready, primary_mapping, ready_files) = select_primary_ready(&indexed_ready);
        self.update(id, |t| {
            let remote = t.remote.as_mut().expect("remote transfer");
            remote.stage = RemoteStage::Settled;
            remote.mapping =
                primary_mapping.or_else(|| t.items.first().and_then(|item| item.mapping.clone()));
            remote.ready = primary_ready;
            remote.ready_files = ready_files;
            t.job = Some(summary.clone());
            t.outcome = Some(Outcome::Job(Box::new(summary)));
        });
        Ok(())
    }

    pub(super) async fn observe_item(
        &self,
        id: &str,
        index: usize,
        command_id: &str,
        plugin_id: &str,
    ) -> Result<(Job, Option<ReadyFile>)> {
        let key = api::JobKey {
            command_id: command_id.to_owned(),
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
            if update.command_id != command_id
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
                    let error_id = update
                        .error_id
                        .as_deref()
                        .ok_or(Error::Invalid("NAS omitted the capture error identity"))?;
                    return Err(connectrpc::ConnectError::new(
                        code,
                        format!("operation failed; error_id={error_id}"),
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
        self.record_item_job(id, index, job.clone())?;
        let ready = if job.state == "completed" {
            self.verify_completed_item(id, index, command_id, plugin_id, &job)
                .await?
        } else {
            None
        };
        self.update(id, |t| {
            if let Some(entry) = t.items.get_mut(index) {
                entry.ready = ready.clone();
                entry.outcome = Some(Outcome::Job(Box::new(job.clone())));
            }
        });
        Ok((job, ready))
    }

    pub(super) fn record_item_job(&self, id: &str, index: usize, job: Job) -> Result<()> {
        let transfer = self.transfer(id)?;
        let (expected_command, expected_source) = if let Some(item) = transfer.items.get(index) {
            (item.command_id.as_str(), item.source_id.as_deref())
        } else {
            (transfer.command_id.as_str(), transfer.source_id.as_deref())
        };
        if expected_command != job.command_id || expected_source != Some(job.source_id.as_str()) {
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
            let terminal = matches!(
                job.state.as_str(),
                "completed" | "cancelled" | "paused" | "failed"
            );
            if let Some(entry) = t.items.get_mut(index)
                && !(entry.outcome.is_some() && !terminal)
            {
                entry.job = Some(job.clone());
            }
            if index == 0 {
                // A concurrent explicit cancel may already have a newer final result.
                if t.remote
                    .as_ref()
                    .is_some_and(|r| r.stage == RemoteStage::Settled)
                    && !terminal
                {
                    return;
                }
                t.job = Some(job);
            }
        });
        Ok(())
    }

    pub(super) async fn cancel(&self, id: &str) -> Result<Job> {
        // Seal capture dispatch FIRST so no queued child can acquire a permit or
        // admit/start after cancel begins, then drain in-flight child submissions.
        self.seal_capture_cancel(id);
        let barrier = self.dispatch_barrier(id);
        let _barrier_guard = barrier.write().await;

        let transfer = self.transfer(id)?;
        let commands: Vec<(usize, String)> = if !transfer.items.is_empty() {
            transfer
                .items
                .iter()
                .enumerate()
                .filter(|(_, item)| item.source_id.is_some())
                .map(|(index, item)| (index, item.command_id.clone()))
                .collect()
        } else if transfer.source_id.is_some() {
            vec![(0, transfer.command_id.clone())]
        } else {
            Vec::new()
        };
        if commands.is_empty() {
            return Err(Error::Invalid("capture has no submitted command"));
        }
        // An accepted explicit cancellation owns its bounded RPC even when the
        // local close signal follows it. The borrowed Client lifetime still wins.
        let mut cancelled_jobs = Vec::with_capacity(commands.len());
        for (index, command_id) in commands {
            let job = bounded(
                &self.client,
                &CancellationToken::new(),
                self.rpc.cancel_job(api::JobKey {
                    command_id,
                    ..Default::default()
                }),
            )
            .await?
            .into_owned();
            self.record_item_job(id, index, job.clone())?;
            self.update(id, |t| {
                if let Some(entry) = t.items.get_mut(index) {
                    entry.ready = None;
                    entry.outcome = Some(Outcome::Job(Box::new(job.clone())));
                }
            });
            cancelled_jobs.push(job);
        }
        let summary = aggregate_jobs(cancelled_jobs)?;
        self.update(id, |t| {
            let remote = t.remote.as_mut().expect("remote transfer");
            remote.stage = RemoteStage::Settled;
            // A cancel racing completion is a Job observation, not Ready proof.
            remote.ready = None;
            remote.ready_files.clear();
            for item in &mut t.items {
                item.ready = None;
            }
            t.job = Some(summary.clone());
            t.outcome = Some(Outcome::Job(Box::new(summary.clone())));
        });
        Ok(summary)
    }

    pub(super) async fn verify_completed_item(
        &self,
        id: &str,
        index: usize,
        command_id: &str,
        plugin_id: &str,
        job: &Job,
    ) -> Result<Option<ReadyFile>> {
        if job.compacted_result.is_some() || job.published_files == 0 {
            return Err(Error::Invalid(
                "capture completion is not one published file or directory",
            ));
        }
        if job.targets == 1 && job.published_files == 1 {
            return self
                .ready_item(id, index, command_id, plugin_id, job)
                .await
                .map(Some);
        }
        if job.targets > 1 && job.targets > job.published_files {
            self.verify_directory_item(id, index, command_id, plugin_id, job)
                .await?;
            return Ok(None);
        }
        Err(Error::Invalid(
            "capture completion is not one published file or directory",
        ))
    }

    async fn verify_directory_item(
        &self,
        id: &str,
        index: usize,
        command_id: &str,
        plugin_id: &str,
        job: &Job,
    ) -> Result<()> {
        let transfer = self.transfer(id)?;
        let (expected_source, expected_remote_id, previous_mapping) =
            if let Some(item) = transfer.items.get(index) {
                (
                    item.source_id.clone(),
                    Some(item.media_id.clone()),
                    item.mapping.clone(),
                )
            } else {
                let observed = transfer.remote.as_ref().expect("remote transfer");
                (
                    transfer.source_id.clone(),
                    observed.remote_id.clone(),
                    observed.mapping.clone(),
                )
            };
        let mut all_mappings = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .call(self.rpc.list_mappings(api::MappingPage {
                    command_id: command_id.to_owned(),
                    after: after.clone(),
                    limit: 128,
                    ..Default::default()
                }))
                .await?
                .into_owned();
            all_mappings.extend(page.mappings);
            if all_mappings.len() as u64 > job.targets {
                return Err(Error::Invalid(
                    "capture directory mappings exceed reported job targets",
                ));
            }
            if page.next.is_empty() {
                break;
            }
            if page.next == after {
                return Err(Error::Invalid(
                    "capture directory mapping pagination did not advance",
                ));
            }
            after = page.next;
        }
        for mapping in &all_mappings {
            if mapping.provider != plugin_id
                || Some(&mapping.source_id) != expected_source.as_ref()
                || mapping.item_id.is_empty()
                || mapping.target_key.is_empty()
                || mapping.entry_id.is_some() != mapping.parent_item_id.is_some()
            {
                return Err(Error::Invalid("capture directory mapping identity changed"));
            }
        }
        let dir_item_ids: std::collections::HashSet<&str> = all_mappings
            .iter()
            .filter(|m| m.directory)
            .map(|m| m.item_id.as_str())
            .collect();
        let mut top_level = all_mappings
            .iter()
            .filter(|m| m.parent_item_id == self.destination.parent_item_id);
        let root = match (top_level.next(), top_level.next()) {
            (Some(root), None)
                if root.directory
                    && Some(&root.remote_id) == expected_remote_id.as_ref()
                    && root.parent_item_id.as_deref() != Some(root.item_id.as_str())
                    && previous_mapping
                        .as_ref()
                        .is_none_or(|previous| previous == root) =>
            {
                root.clone()
            }
            _ => {
                return Err(Error::Invalid(
                    "capture directory completion has no verified root mapping",
                ));
            }
        };
        let mut published_file_mappings = 0u64;
        for mapping in &all_mappings {
            if mapping.target_key == root.target_key {
                continue;
            }
            if mapping
                .parent_item_id
                .as_deref()
                .is_none_or(|parent| !dir_item_ids.contains(parent))
            {
                return Err(Error::Invalid(
                    "capture directory child mapping is outside the published root",
                ));
            }
            if !mapping.directory {
                published_file_mappings = published_file_mappings.saturating_add(1);
            }
        }
        if published_file_mappings != job.published_files {
            return Err(Error::Invalid(
                "capture directory published file count does not match mappings",
            ));
        }
        self.update(id, |t| {
            if let Some(entry) = t.items.get_mut(index) {
                entry.mapping = Some(root.clone());
            }
            if index == 0 {
                t.remote.as_mut().expect("remote transfer").mapping = Some(root.clone());
            }
        });
        let anchor = match (&root.entry_id, &root.parent_item_id) {
            (Some(entry), Some(parent)) => ItemChildrenAnchor::Entry {
                parent_id: parent.clone(),
                entry_id: entry.clone(),
            },
            (None, None) => ItemChildrenAnchor::Root {
                item_id: root.item_id.clone(),
            },
            _ => {
                return Err(Error::Invalid(
                    "capture directory mapping has an incomplete placement",
                ));
            }
        };
        let entries = self
            .call(
                self.client
                    .item_children_window(weft_core::items::ChildrenWindow {
                        space: space(&self.destination),
                        anchor,
                        limit: 1,
                    }),
            )
            .await?;
        let entry = entries.entries.first().ok_or(Error::Invalid(
            "capture directory placement is no longer visible",
        ))?;
        if entry.item.id != root.item_id
            || !entry.item.alive
            || entry.item.kind != ItemContentKind::Metadata
            || !entry
                .item
                .types
                .iter()
                .any(|t| t == weft_core::items::DIRECTORY_TYPE)
            || entry.item.file.is_some()
            || entry.edge.as_ref().map(|e| &e.id) != root.entry_id.as_ref()
            || entry.edge.as_ref().is_some_and(|e| {
                !e.alive
                    || !e.visible
                    || e.child != root.item_id
                    || Some(&e.parent) != root.parent_item_id.as_ref()
            })
        {
            return Err(Error::Invalid(
                "capture directory placement no longer matches its mapping",
            ));
        }
        Ok(())
    }

    async fn ready_item(
        &self,
        id: &str,
        index: usize,
        command_id: &str,
        plugin_id: &str,
        job: &Job,
    ) -> Result<ReadyFile> {
        if job.targets != 1 || job.published_files != 1 || job.compacted_result.is_some() {
            return Err(Error::Invalid(
                "capture completion is not one published file",
            ));
        }
        let transfer = self.transfer(id)?;
        let (expected_source, expected_remote_id, previous_mapping) =
            if let Some(item) = transfer.items.get(index) {
                (
                    item.source_id.clone(),
                    Some(item.media_id.clone()),
                    item.mapping.clone(),
                )
            } else {
                let observed = transfer.remote.as_ref().expect("remote transfer");
                (
                    transfer.source_id.clone(),
                    observed.remote_id.clone(),
                    observed.mapping.clone(),
                )
            };
        let mappings = self
            .call(self.rpc.list_mappings(api::MappingPage {
                command_id: command_id.to_owned(),
                limit: 2,
                ..Default::default()
            }))
            .await?
            .into_owned();
        if !mappings.next.is_empty() || mappings.mappings.len() != 1 {
            return Err(Error::Invalid("capture mapping is not exactly one file"));
        }
        let mapping = mappings.mappings.into_iter().next().expect("one mapping");
        if mapping.directory
            || mapping.provider != plugin_id
            || Some(&mapping.source_id) != expected_source.as_ref()
            || Some(&mapping.remote_id) != expected_remote_id.as_ref()
            || mapping.parent_item_id != self.destination.parent_item_id
            || mapping.item_id.is_empty()
            || mapping.version.is_empty()
            || mapping.target_key.is_empty()
            || mapping.entry_id.is_some() != mapping.parent_item_id.is_some()
            || previous_mapping
                .as_ref()
                .is_some_and(|previous| previous != &mapping)
        {
            return Err(Error::Invalid("capture mapping identity changed"));
        }
        self.update(id, |t| {
            if let Some(entry) = t.items.get_mut(index) {
                entry.mapping = Some(mapping.clone());
            }
            if index == 0 {
                t.remote.as_mut().expect("remote transfer").mapping = Some(mapping.clone());
            }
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
