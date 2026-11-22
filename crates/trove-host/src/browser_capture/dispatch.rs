use super::*;
use trove_browser_contract::{Capture, media_id};
use trove_management::api::*;

pub(super) async fn prepare(
    files: &weft_file_host::FileHost,
    management: &Management,
    config: &Config,
) -> Result<String> {
    let destination = &config.destination;
    let space = weft_core::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: destination.workspace_id.clone(),
    };
    validate_destination(destination)?;
    if let Some(parent) = &destination.parent_item_id {
        let parent = files
            .owner()
            .item_get(weft_core::items::GetItem {
                space,
                item_id: parent.clone(),
            })
            .await?;
        if parent.summary.kind != weft_core::items::ItemContentKind::Metadata
            || !parent
                .summary
                .types
                .iter()
                .any(|t| t == weft_core::items::DIRECTORY_TYPE)
            || !parent.summary.alive
        {
            return Err(Error::Invalid("capture destination must be a live folder"));
        }
    }
    let routes = management.routes().await?;
    validate_routes(destination, &routes)?;
    management
        .plugins()
        .await
        .plugins
        .into_iter()
        .find(|plugin| plugin.plugin_id == "trove.browser")
        .map(|plugin| plugin.artifact)
        .ok_or(Error::Invalid("browser provider is not registered"))
}

pub(super) struct Dispatch<'a> {
    pub management: &'a Management,
    pub destination: &'a Destination,
    pub node: &'a str,
    pub artifact: &'a str,
    pub stop: &'a CancellationToken,
    pub state: &'a watch::Sender<Snapshot>,
}

impl Dispatch<'_> {
    pub async fn start(
        &self,
        capture: Capture,
        command: &str,
    ) -> Result<Option<trove_management::Execution>> {
        let id = capture.capture_id.clone();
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
        if self.stop.is_cancelled() {
            self.cancelled(&id);
            return Ok(None);
        }
        let remote_id = media_id(&capture, &capture.media[0]).map_err(contract)?;
        let source = self
            .source(&remote_id, &capture.media[0].display_name)
            .await?;
        self.state.send_modify(|state| {
            if let Some(transfer) = state
                .transfers
                .iter_mut()
                .find(|transfer| transfer.receipt.capture_id == id)
            {
                transfer.source_id = Some(source.id.clone());
            }
        });
        let job = self
            .management
            .submit(Submit {
                start: Some(false),
                command_id: command.into(),
                source_id: source.id,
                artifact: self.artifact.into(),
                max_file_bytes: self.destination.max_file_bytes,
                ..Default::default()
            })
            .await?;
        self.state.send_modify(|state| {
            if let Some(transfer) = state
                .transfers
                .iter_mut()
                .find(|transfer| transfer.receipt.capture_id == id)
            {
                transfer.job = Some(job);
            }
        });
        if self.stop.is_cancelled() {
            settle(
                self.state,
                &id,
                self.management.cancel(command).await.map_err(Error::from),
            );
            return Ok(None);
        }
        Ok(Some(
            self.management
                .start(Start {
                    command_id: command.into(),
                    anonymous: true,
                    route: Some(self.destination.route.clone()).into(),
                    captured_file: Some(CapturedFileInput {
                        capture_v1_json: bytes,
                        media_id: remote_id,
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await?,
        ))
    }

    fn cancelled(&self, id: &str) {
        self.state.send_modify(|state| {
            if let Some(transfer) = state
                .transfers
                .iter_mut()
                .find(|transfer| transfer.receipt.capture_id == id)
            {
                transfer.outcome = Some(Outcome::CancelledBeforeDispatch);
            }
        });
    }

    async fn source(&self, remote_id: &str, title: &str) -> Result<Source> {
        let previous = self
            .management
            .store
            .lookup_remote(RemoteKey {
                kind: "source".into(),
                provider: "trove.browser".into(),
                workspace_id: self.destination.workspace_id.clone(),
                remote_id: remote_id.into(),
                ..Default::default()
            })
            .await;
        match previous {
            Ok(record) => {
                let Some(record::Value::Source(source)) = record.value else {
                    return Err(trove_management::Error::Schema.into());
                };
                if !source.enabled
                    || source.execution_node_id != self.node
                    || source.parent_item_id != self.destination.parent_item_id
                {
                    return Err(trove_management::Error::Conflict.into());
                }
                Ok(*source)
            }
            Err(trove_management::Error::NotFound) => {
                let source = Source {
                    id: uuid::Uuid::now_v7().to_string(),
                    workspace_id: self.destination.workspace_id.clone(),
                    provider: "trove.browser".into(),
                    remote_id: remote_id.into(),
                    label: "Browser capture".into(),
                    entry_name: entry_name(title),
                    parent_item_id: self.destination.parent_item_id.clone(),
                    enabled: true,
                    execution_node_id: self.node.into(),
                    ..Default::default()
                };
                self.management
                    .store
                    .mutate(Mutation {
                        command_id: uuid::Uuid::now_v7().to_string(),
                        record: Some(Record {
                            value: Some(record::Value::Source(Box::new(source.clone()))),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .await?;
                Ok(source)
            }
            Err(error) => Err(error.into()),
        }
    }
}

pub(super) fn entry_name(title: &str) -> String {
    let mut name = String::new();
    for character in title.trim().chars() {
        let character = if character.is_control() || matches!(character, '/' | '\\') {
            '_'
        } else {
            character
        };
        if name.len() + character.len_utf8() > 240 {
            break;
        }
        name.push(character);
    }
    if matches!(name.as_str(), "" | "." | "..") {
        "Captured file".into()
    } else {
        name
    }
}

pub(super) fn validate_destination(destination: &Destination) -> Result<()> {
    if destination.workspace_id.is_empty()
        || destination.workspace_id.len() > 256
        || destination.workspace_id.chars().any(char::is_control)
        || destination.max_file_bytes == 0
        || destination.max_file_bytes > i64::MAX as u64
    {
        return Err(Error::Invalid("invalid browser capture destination"));
    }
    Ok(())
}

pub(super) fn validate_routes(destination: &Destination, routes: &RouteList) -> Result<()> {
    if routes.closed || routes.failure.is_some() {
        return Err(Error::Invalid("capture routes are unavailable"));
    }
    let available = match destination.route.selection.as_ref() {
        Some(route_choice::Selection::Direct(true)) => routes.direct_enabled,
        Some(route_choice::Selection::Node(id)) => routes
            .nodes
            .iter()
            .any(|node| &node.id == id && node.enabled),
        Some(route_choice::Selection::Pool(id)) => routes
            .pools
            .iter()
            .find(|pool| &pool.id == id)
            .is_some_and(|pool| {
                routes
                    .nodes
                    .iter()
                    .any(|node| node.id == pool.selected_node && node.enabled)
            }),
        _ => false,
    };
    if !available {
        return Err(Error::Invalid("selected capture route is not enabled"));
    }
    Ok(())
}
