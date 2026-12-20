use super::*;
use crate::browser_capture::dispatch::{DispatchItem, plan_capture};
use tokio::sync::Semaphore;
use trove_browser_contract::Capture;
use trove_management::api::*;

const MAX_REMOTE_ITEM_CONCURRENCY: usize = 4;

impl Remote {
    pub(super) async fn dispatch(self: &Arc<Self>, capture: Capture, id: &str) -> Result<()> {
        let expires_at_ms = capture.expires_at_ms;
        let now = unix_ms().map_err(contract)?;
        let planned = plan_capture(&capture, &self.plugins, now)?;
        let primary_command = self.transfer(id)?.command_id;
        let cancel_token = self.capture_cancel_token(id);
        let barrier = self.dispatch_barrier(id);

        let mut items = Vec::with_capacity(planned.len());
        let mut transfer_items = Vec::with_capacity(planned.len());
        for (index, item) in planned.into_iter().enumerate() {
            let command_id = if index == 0 {
                primary_command.clone()
            } else {
                uuid::Uuid::now_v7().to_string()
            };
            transfer_items.push(TransferItem {
                plugin_id: item.plugin_id.clone(),
                media_id: item.remote_id.clone(),
                command_id: command_id.clone(),
                source_id: None,
                job: None,
                outcome: None,
                mapping: None,
                ready: None,
            });
            items.push((index, command_id, item));
        }

        let first_remote_id = items[0].2.remote_id.clone();
        self.update(id, |t| {
            t.remote.as_mut().expect("remote transfer").remote_id = Some(first_remote_id);
            t.items = transfer_items;
        });

        if items.len() == 1 {
            let (index, command_id, item) = items.into_iter().next().expect("single item");
            {
                let _guard = barrier.read().await;
                if cancel_token.is_cancelled() {
                    return Ok(());
                }
                if unix_ms().map_err(contract)? > expires_at_ms {
                    return Err(contract(trove_browser_contract::Error::Expired));
                }
                self.submit_and_start_item(id, index, &command_id, &item, &cancel_token)
                    .await?;
            }
            if cancel_token.is_cancelled() {
                return Ok(());
            }
            self.stage(id, RemoteStage::Observing);
            return self.observe(id).await;
        }

        let semaphore = Arc::new(Semaphore::new(MAX_REMOTE_ITEM_CONCURRENCY));
        let mut tasks = FuturesUnordered::new();
        self.stage(id, RemoteStage::Submitting);
        for (index, command_id, item) in items {
            let remote = self.clone();
            let capture_id = id.to_owned();
            let permit_pool = semaphore.clone();
            let item_cancel = cancel_token.clone();
            let item_barrier = barrier.clone();
            tasks.push(async move {
                let _permit = tokio::select! { biased;
                    _ = item_cancel.cancelled() => return Ok(None),
                    _ = remote.stop.cancelled() => return Err(connectrpc::ConnectError::canceled("capture observation closed").into()),
                    permit = permit_pool.acquire_owned() => permit.map_err(|_| Error::Invalid("remote capture semaphore closed"))?,
                };
                {
                    let _guard = item_barrier.read().await;
                    if item_cancel.is_cancelled() {
                        return Ok(None);
                    }
                    // Recheck original capture expiry AFTER acquiring the semaphore permit
                    // and BEFORE performing any remote source/submit/start mutation.
                    if unix_ms().map_err(contract)? > expires_at_ms {
                        return Err(contract(trove_browser_contract::Error::Expired));
                    }
                    remote
                        .submit_and_start_item(&capture_id, index, &command_id, &item, &item_cancel)
                        .await?;
                }
                if item_cancel.is_cancelled() {
                    return Ok(None);
                }
                let (job, ready) = remote
                    .observe_item(&capture_id, index, &command_id, &item.plugin_id)
                    .await?;
                Ok(Some((index, job, ready)))
            });
        }

        let mut indexed_jobs: Vec<(usize, Job)> = Vec::new();
        let mut indexed_ready: Vec<(usize, ReadyFile)> = Vec::new();
        let mut first_error = None;
        while let Some(result) = tasks.next().await {
            match result {
                Ok(Some((index, job, ready))) => {
                    indexed_jobs.push((index, job));
                    if let Some(file) = ready {
                        indexed_ready.push((index, file));
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        if cancel_token.is_cancelled() {
            return Ok(());
        }
        if let Some(error) = first_error {
            return Err(error);
        }

        indexed_jobs.sort_by_key(|(index, _)| *index);
        let jobs: Vec<Job> = indexed_jobs.into_iter().map(|(_, job)| job).collect();
        let summary = aggregate_jobs(jobs)?;
        // Bind primary Ready/Mapping strictly to item index 0, never completion order.
        let (primary_ready, primary_mapping, ready_files) = select_primary_ready(&indexed_ready);
        self.update(id, |t| {
            let remote = t.remote.as_mut().expect("remote transfer");
            if remote.stage == RemoteStage::Settled {
                return;
            }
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

    async fn submit_and_start_item(
        &self,
        id: &str,
        index: usize,
        command_id: &str,
        item: &DispatchItem,
        cancel_token: &CancellationToken,
    ) -> Result<()> {
        if cancel_token.is_cancelled() {
            return Ok(());
        }
        let source = self
            .source(&item.plugin_id, &item.remote_id, &item.display_name)
            .await?;
        if cancel_token.is_cancelled() {
            return Ok(());
        }
        self.update(id, |t| {
            if index == 0 {
                t.source_id = Some(source.id.clone());
            }
            if let Some(entry) = t.items.get_mut(index) {
                entry.source_id = Some(source.id.clone());
            }
        });
        if index == 0 {
            self.stage(id, RemoteStage::Submitting);
        }
        let job = self
            .call(self.rpc.submit_job(Submit {
                start: Some(false),
                command_id: command_id.to_owned(),
                source_id: source.id,
                artifact: item.artifact.clone(),
                max_file_bytes: self.destination.max_file_bytes,
                browser_capture: true,
                ..Default::default()
            }))
            .await?
            .into_owned();
        self.record_item_job(id, index, job)?;
        if cancel_token.is_cancelled() {
            return Ok(());
        }
        if index == 0 {
            self.stage(id, RemoteStage::Starting);
        }
        let admitted = self
            .call(
                self.rpc.start_job(Start {
                    command_id: command_id.to_owned(),
                    anonymous: true,
                    return_on_admission: true,
                    route: Some(self.destination.route.clone()).into(),
                    captured_file: Some(CapturedFileInput {
                        capture_v1_json: item.capture_bytes.clone(),
                        media_id: item.remote_id.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                }),
            )
            .await?
            .into_owned();
        self.record_item_job(id, index, admitted)?;
        Ok(())
    }

    async fn source(&self, plugin_id: &str, remote_id: &str, title: &str) -> Result<Source> {
        let key = RemoteKey {
            kind: "source".into(),
            provider: plugin_id.into(),
            workspace_id: self.destination.workspace_id.clone(),
            remote_id: remote_id.into(),
            ..Default::default()
        };
        match self.call(self.rpc.lookup_remote(key)).await {
            Ok(record) => self.check_source(record.into_owned(), plugin_id, remote_id),
            Err(Error::Core(error)) if error.code == weft_core::ErrorCode::NotFound => {
                let source = Source {
                    id: uuid::Uuid::now_v7().to_string(),
                    workspace_id: self.destination.workspace_id.clone(),
                    provider: plugin_id.into(),
                    remote_id: remote_id.into(),
                    label: "Browser capture".into(),
                    entry_name: super::super::dispatch::entry_name(title),
                    parent_item_id: self.destination.parent_item_id.clone(),
                    enabled: true,
                    execution_node_id: self.node.clone(),
                    ..Default::default()
                };
                let mutation = self
                    .call(
                        self.rpc.mutate(Mutation {
                            command_id: uuid::Uuid::now_v7().to_string(),
                            record: Some(Record {
                                value: Some(record::Value::Source(Box::new(source.clone()))),
                                ..Default::default()
                            })
                            .into(),
                            ..Default::default()
                        }),
                    )
                    .await?
                    .into_owned();
                let actual = self.check_source(
                    mutation
                        .record
                        .into_option()
                        .ok_or(Error::Invalid("source mutation returned no record"))?,
                    plugin_id,
                    remote_id,
                )?;
                if actual != source {
                    return Err(trove_management::Error::Conflict.into());
                }
                Ok(actual)
            }
            Err(error) => Err(error),
        }
    }

    fn check_source(&self, record: Record, plugin_id: &str, remote_id: &str) -> Result<Source> {
        let Some(record::Value::Source(source)) = record.value else {
            return Err(trove_management::Error::Schema.into());
        };
        if source.id.is_empty()
            || !source.enabled
            || source.provider != plugin_id
            || source.remote_id != remote_id
            || source.workspace_id != self.destination.workspace_id
            || source.execution_node_id != self.node
            || source.parent_item_id != self.destination.parent_item_id
        {
            return Err(trove_management::Error::Conflict.into());
        }
        Ok(*source)
    }
}
