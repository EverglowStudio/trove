use super::*;
use trove_browser_contract::{Capture, media_id};
use trove_management::api::*;

impl Remote {
    pub(super) async fn dispatch(&self, capture: Capture, id: &str) -> Result<()> {
        let bytes = capture
            .encode(unix_ms().map_err(contract)?)
            .map_err(contract)?;
        if bytes.len() > 64 * 1024 {
            return Err(Error::Invalid("capture exceeds Management input budget"));
        }
        if capture.provider != "browser"
            || capture.media.len() != 1
            || capture.page.source_key.is_some()
            || capture.media[0].source_key.is_some()
        {
            return Err(Error::Invalid(
                "this destination requires one generic browser file",
            ));
        }
        let remote_id = media_id(&capture, &capture.media[0]).map_err(contract)?;
        self.update(id, |t| {
            t.remote.as_mut().expect("remote transfer").remote_id = Some(remote_id.clone());
        });
        let source = self
            .source(&remote_id, &capture.media[0].display_name)
            .await?;
        self.update(id, |t| t.source_id = Some(source.id.clone()));
        let command = self.transfer(id)?.command_id;
        self.stage(id, RemoteStage::Submitting);
        let job = self
            .call(self.rpc.submit_job(Submit {
                command_id: command.clone(),
                source_id: source.id,
                artifact: self.artifact.clone(),
                max_file_bytes: self.destination.max_file_bytes,
                ..Default::default()
            }))
            .await?
            .into_owned();
        self.record_job(id, job)?;
        self.stage(id, RemoteStage::Starting);
        // A single future, polled exactly once as an invocation, never recreated.
        // The server awaits Execution::wait; dropping this observer is not cancel.
        let start = self.call(
            self.rpc.start_job(Start {
                command_id: command,
                anonymous: true,
                route: Some(self.destination.route.clone()).into(),
                captured_file: Some(CapturedFileInput {
                    capture_v1_json: bytes,
                    media_id: remote_id,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            }),
        );
        let observe = self.observe(id);
        tokio::pin!(start, observe);
        tokio::select! { biased;
            result = &mut start => {
                self.record_job(id, result?.into_owned())?;
                // Even a successful Start response is not a file availability fact.
                observe.await
            },
            result = &mut observe => result,
        }
    }

    async fn source(&self, remote_id: &str, title: &str) -> Result<Source> {
        let key = RemoteKey {
            kind: "source".into(),
            provider: "trove.browser".into(),
            workspace_id: self.destination.workspace_id.clone(),
            remote_id: remote_id.into(),
            ..Default::default()
        };
        match self.call(self.rpc.lookup_remote(key)).await {
            Ok(record) => self.check_source(record.into_owned(), remote_id),
            Err(Error::Core(error)) if error.code == weft_core::ErrorCode::NotFound => {
                let source = Source {
                    id: uuid::Uuid::new_v4().to_string(),
                    workspace_id: self.destination.workspace_id.clone(),
                    provider: "trove.browser".into(),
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
                            command_id: uuid::Uuid::new_v4().to_string(),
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

    fn check_source(&self, record: Record, remote_id: &str) -> Result<Source> {
        let Some(record::Value::Source(source)) = record.value else {
            return Err(trove_management::Error::Schema.into());
        };
        if source.id.is_empty()
            || !source.enabled
            || source.provider != "trove.browser"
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
