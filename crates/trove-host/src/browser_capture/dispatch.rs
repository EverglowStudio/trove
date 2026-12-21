use super::*;
use std::collections::{HashMap, HashSet};
use trove_browser_contract::{
    Capture, CapturedMedia, ObservedSnapshot, ScopedHeaders, http_url, media_id,
};
use trove_management::api::*;

/// Single management-dispatchable item extracted from a single- or multi-media capture.
#[derive(Clone)]
pub(super) struct DispatchItem {
    pub plugin_id: String,
    pub artifact: String,
    pub remote_id: String,
    pub display_name: String,
    pub capture_bytes: Vec<u8>,
}

pub(super) async fn prepare(
    files: &weft_file_host::FileHost,
    management: &Management,
    config: &Config,
) -> Result<HashMap<String, String>> {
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
    let plugins: HashMap<String, String> = management
        .plugins()
        .await
        .plugins
        .into_iter()
        .filter(|plugin| !plugin.artifact.is_empty())
        .map(|plugin| (plugin.plugin_id, plugin.artifact))
        .collect();
    if !plugins.contains_key("trove.browser") {
        return Err(Error::Invalid("browser provider is not registered"));
    }
    Ok(plugins)
}

/// Split a validated single-file, multi-image, multi-page, or partial-selection Capture
/// into per-item Management inputs while preserving full work-level `page_metadata`
/// and canonical `media_id`s.
pub(super) fn plan_capture(
    capture: &Capture,
    plugins: &HashMap<String, String>,
    now_ms: u64,
) -> Result<Vec<DispatchItem>> {
    capture.validate(now_ms).map_err(contract)?;
    let plugin_id = format!("trove.{}", capture.provider);
    let artifact = plugins
        .get(&plugin_id)
        .ok_or(Error::Invalid("capture provider is not registered"))?
        .clone();

    let candidates: Vec<(Option<usize>, CapturedMedia)> = if !capture.media.is_empty() {
        filter_media_selection(capture, &capture.media)?
    } else if let Some(snapshot) = &capture.observed_snapshot {
        materialize_observed_assets(snapshot, &capture.selected_asset_ids)?
    } else {
        return Err(Error::Invalid("capture contains no dispatchable media"));
    };

    if candidates.is_empty() {
        return Err(Error::Invalid("selected assets matched no media"));
    }

    let preserve_work_selection = capture.provider != "browser"
        && capture.media.len() == 1
        && !capture.selected_asset_ids.is_empty();
    let mut planned = Vec::with_capacity(candidates.len());
    for (browser_ordinal, item) in candidates {
        let remote_id = media_id(capture, &item).map_err(contract)?;
        let selected_ids = if let Some(ordinal) = browser_ordinal {
            vec![format!("{remote_id}#ordinal={ordinal}")]
        } else if preserve_work_selection {
            capture.selected_asset_ids.clone()
        } else if capture.selected_asset_ids.is_empty() {
            Vec::new()
        } else if let Some(key) = &item.source_key {
            vec![key.clone()]
        } else {
            vec![remote_id.clone()]
        };
        let sub_capture = build_item_capture(capture, item.clone(), selected_ids, now_ms)?;
        let bytes = sub_capture.encode(now_ms).map_err(contract)?;
        if bytes.len() > 64 * 1024 {
            return Err(Error::Invalid("capture exceeds Management input budget"));
        }
        planned.push(DispatchItem {
            plugin_id: plugin_id.clone(),
            artifact: artifact.clone(),
            remote_id,
            display_name: item.display_name,
            capture_bytes: bytes,
        });
    }
    Ok(planned)
}

fn parse_browser_ordinal_token(token: &str) -> Option<usize> {
    let digits = token.strip_prefix("#ordinal=")?;
    if digits.is_empty() || digits.starts_with('0') || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse::<usize>().ok().filter(|&n| n > 0)
}

fn filter_media_selection(
    capture: &Capture,
    media: &[CapturedMedia],
) -> Result<Vec<(Option<usize>, CapturedMedia)>> {
    if capture.selected_asset_ids.is_empty() {
        let preserve_browser_ordinal = capture.provider == "browser" && media.len() > 1;
        return Ok(media
            .iter()
            .cloned()
            .enumerate()
            .map(|(idx, item)| (preserve_browser_ordinal.then_some(idx + 1), item))
            .collect());
    }
    if capture.provider == "browser"
        && capture
            .selected_asset_ids
            .iter()
            .any(|id| id.starts_with("#ordinal="))
    {
        let mut ordinals = Vec::with_capacity(capture.selected_asset_ids.len());
        for token in &capture.selected_asset_ids {
            let ordinal = parse_browser_ordinal_token(token)
                .ok_or(Error::Invalid("invalid browser ordinal selection"))?;
            ordinals.push(ordinal);
        }
        if ordinals.len() != media.len() {
            return Err(Error::Invalid(
                "browser ordinal selection count does not match media",
            ));
        }
        return Ok(ordinals
            .into_iter()
            .map(Some)
            .zip(media.iter().cloned())
            .collect());
    }
    // A single-entry non-browser `media:<blake3>` capture can represent a work-level
    // directory whose child assets are narrowed by `selected_asset_ids` inside the plugin.
    if capture.provider != "browser" && media.len() == 1 {
        return Ok(vec![(None, media[0].clone())]);
    }
    let wanted: HashSet<&str> = capture
        .selected_asset_ids
        .iter()
        .map(String::as_str)
        .collect();
    let mut matched_ids = HashSet::new();
    let mut selected = Vec::new();
    for (original_index, item) in media.iter().enumerate() {
        let computed = media_id(capture, item).map_err(contract)?;
        let ordinal_id = (capture.provider == "browser")
            .then(|| format!("{computed}#ordinal={}", original_index + 1));
        let matched = item
            .source_key
            .as_deref()
            .filter(|key| wanted.contains(*key))
            .or_else(|| {
                wanted
                    .contains(computed.as_str())
                    .then_some(computed.as_str())
            })
            .or_else(|| ordinal_id.as_deref().filter(|id| wanted.contains(*id)));
        if let Some(id) = matched {
            matched_ids.insert(id.to_owned());
            let browser_ordinal = (capture.provider == "browser"
                && (media.len() > 1 || ordinal_id.as_deref() == Some(id)))
            .then_some(original_index + 1);
            selected.push((browser_ordinal, item.clone()));
        }
    }
    if matched_ids.len() != wanted.len() {
        return Err(Error::Invalid("selected asset id not found in capture"));
    }
    Ok(selected)
}

fn materialize_observed_assets(
    snapshot: &ObservedSnapshot,
    selected_asset_ids: &[String],
) -> Result<Vec<(Option<usize>, CapturedMedia)>> {
    let wanted: Option<HashSet<&str>> = (!selected_asset_ids.is_empty())
        .then(|| selected_asset_ids.iter().map(String::as_str).collect());
    let mut media = Vec::new();
    for asset in &snapshot.assets {
        if let Some(filter) = &wanted
            && !filter.contains(asset.asset_id.as_str())
        {
            continue;
        }
        let origin = http_url(&asset.url)
            .map_err(contract)?
            .origin()
            .ascii_serialization();
        media.push((
            None,
            CapturedMedia {
                url: asset.url.clone(),
                display_name: asset
                    .display_name
                    .clone()
                    .unwrap_or_else(|| asset.asset_id.clone()),
                source_key: Some(asset.asset_id.clone()),
                headers: ScopedHeaders {
                    origin,
                    values: Vec::new(),
                },
            },
        ));
    }
    Ok(media)
}

fn build_item_capture(
    capture: &Capture,
    item: CapturedMedia,
    selected_asset_ids: Vec<String>,
    now_ms: u64,
) -> Result<Capture> {
    let mut single = Capture {
        version: capture.version,
        capture_id: capture.capture_id.clone(),
        provider: capture.provider.clone(),
        captured_at_ms: capture.captured_at_ms,
        expires_at_ms: capture.expires_at_ms,
        page: capture.page.clone(),
        media: vec![item.clone()],
        page_metadata: capture.page_metadata.clone(),
        selected_asset_ids: selected_asset_ids.clone(),
        observed_snapshot: capture.observed_snapshot.clone(),
    };
    // If a large work snapshot pushes the per-item payload over Management's 64 KiB
    // CapturedFileInput budget, narrow the asset list strictly to the requested
    // selection (never overwriting `selected_asset_ids` with an unrelated item key),
    // while preserving all work-level metadata.
    if let Some(snapshot) = &capture.observed_snapshot
        && single
            .encode(now_ms)
            .is_ok_and(|bytes| bytes.len() > 64 * 1024)
    {
        if !selected_asset_ids.is_empty() {
            let wanted: HashSet<&str> = selected_asset_ids.iter().map(String::as_str).collect();
            let narrowed_assets: Vec<_> = snapshot
                .assets
                .iter()
                .filter(|asset| wanted.contains(asset.asset_id.as_str()))
                .cloned()
                .collect();
            if narrowed_assets.len() == wanted.len() {
                let mut narrowed = snapshot.clone();
                narrowed.assets = narrowed_assets;
                single.observed_snapshot = Some(narrowed);
            }
        } else if let Some(key) = &item.source_key
            && let Some(matched) = snapshot.assets.iter().find(|asset| &asset.asset_id == key)
        {
            let mut narrowed = snapshot.clone();
            narrowed.assets = vec![matched.clone()];
            single.observed_snapshot = Some(narrowed);
        }
    }
    Ok(single)
}

pub(super) struct Dispatch<'a> {
    pub management: &'a Management,
    pub destination: &'a Destination,
    pub node: &'a str,
    pub plugins: &'a HashMap<String, String>,
    pub admission: &'a Mutex<Admission>,
    pub stop: &'a CancellationToken,
    pub state: &'a watch::Sender<Snapshot>,
}

impl Dispatch<'_> {
    fn is_cancelled(&self, id: &str) -> bool {
        self.stop.is_cancelled()
            || self
                .admission
                .lock()
                .expect("capture admission")
                .cancelled_captures
                .contains(id)
    }

    async fn abort_partial(
        &self,
        dispatched_commands: &[String],
        executions: Vec<(String, trove_management::Execution)>,
    ) {
        for cmd in dispatched_commands {
            let _ = self.management.cancel(cmd).await;
        }
        for (_, execution) in executions {
            let _ = execution.wait().await;
        }
    }

    pub async fn start(
        &self,
        capture: Capture,
        primary_command: &str,
    ) -> Result<Option<Vec<(String, trove_management::Execution)>>> {
        let id = capture.capture_id.clone();
        let expires_at_ms = capture.expires_at_ms;
        let now = unix_ms().map_err(contract)?;
        let planned = plan_capture(&capture, self.plugins, now)?;
        if self.is_cancelled(&id) {
            self.cancelled(&id);
            return Ok(None);
        }
        let mut item_commands = Vec::with_capacity(planned.len());
        for (index, item) in planned.iter().enumerate() {
            let cmd = if index == 0 {
                primary_command.to_owned()
            } else {
                uuid::Uuid::now_v7().to_string()
            };
            item_commands.push((item.plugin_id.clone(), item.remote_id.clone(), cmd));
        }
        self.state.send_modify(|state| {
            if let Some(transfer) = state
                .transfers
                .iter_mut()
                .find(|transfer| transfer.receipt.capture_id == id)
            {
                transfer.items = item_commands
                    .iter()
                    .map(|(plugin_id, media_id, command_id)| TransferItem {
                        plugin_id: plugin_id.clone(),
                        media_id: media_id.clone(),
                        command_id: command_id.clone(),
                        source_id: None,
                        job: None,
                        outcome: None,
                        mapping: None,
                        ready: None,
                    })
                    .collect();
            }
        });

        let mut executions = Vec::with_capacity(planned.len());
        let mut dispatched_commands: Vec<String> = Vec::with_capacity(planned.len());
        for (index, (item, (_, _, command))) in planned.into_iter().zip(item_commands).enumerate() {
            if self.is_cancelled(&id) {
                if dispatched_commands.is_empty() {
                    self.cancelled(&id);
                    return Ok(None);
                }
                for cmd in &dispatched_commands {
                    let _ = self.management.cancel(cmd).await;
                }
                return Ok(Some(executions));
            }
            if unix_ms().map_err(contract)? > expires_at_ms {
                self.abort_partial(&dispatched_commands, executions).await;
                return Err(contract(trove_browser_contract::Error::Expired));
            }
            let source = match self
                .source(&item.plugin_id, &item.remote_id, &item.display_name)
                .await
            {
                Ok(source) => source,
                Err(error) => {
                    self.abort_partial(&dispatched_commands, executions).await;
                    return Err(error);
                }
            };
            self.state.send_modify(|state| {
                if let Some(transfer) = state
                    .transfers
                    .iter_mut()
                    .find(|transfer| transfer.receipt.capture_id == id)
                {
                    if index == 0 {
                        transfer.source_id = Some(source.id.clone());
                    }
                    if let Some(entry) = transfer.items.get_mut(index) {
                        entry.source_id = Some(source.id.clone());
                    }
                }
            });
            if self.is_cancelled(&id) {
                if dispatched_commands.is_empty() {
                    self.cancelled(&id);
                    return Ok(None);
                }
                for cmd in &dispatched_commands {
                    let _ = self.management.cancel(cmd).await;
                }
                return Ok(Some(executions));
            }
            let job = match self
                .management
                .submit(Submit {
                    start: Some(false),
                    command_id: command.clone(),
                    source_id: source.id,
                    artifact: item.artifact,
                    max_file_bytes: self.destination.max_file_bytes,
                    browser_capture: true,
                    ..Default::default()
                })
                .await
            {
                Ok(job) => job,
                Err(error) => {
                    self.abort_partial(&dispatched_commands, executions).await;
                    return Err(error.into());
                }
            };
            dispatched_commands.push(command.clone());
            self.state.send_modify(|state| {
                if let Some(transfer) = state
                    .transfers
                    .iter_mut()
                    .find(|transfer| transfer.receipt.capture_id == id)
                {
                    if index == 0 {
                        transfer.job = Some(job.clone());
                    }
                    if let Some(entry) = transfer.items.get_mut(index) {
                        entry.job = Some(job);
                    }
                }
            });
            if self.is_cancelled(&id) {
                let mut last_cancel = Err(Error::Invalid("capture cancelled"));
                for cmd in &dispatched_commands {
                    last_cancel = self.management.cancel(cmd).await.map_err(Error::from);
                }
                if executions.is_empty() {
                    settle(self.state, &id, last_cancel);
                    return Ok(None);
                }
                return Ok(Some(executions));
            }
            let execution = match self
                .management
                .start(Start {
                    command_id: command.clone(),
                    anonymous: true,
                    route: Some(self.destination.route.clone()).into(),
                    captured_file: Some(CapturedFileInput {
                        capture_v1_json: item.capture_bytes,
                        media_id: item.remote_id,
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await
            {
                Ok(execution) => execution,
                Err(error) => {
                    self.abort_partial(&dispatched_commands, executions).await;
                    return Err(error.into());
                }
            };
            executions.push((command, execution));
        }
        Ok(Some(executions))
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

    async fn source(&self, plugin_id: &str, remote_id: &str, title: &str) -> Result<Source> {
        let previous = self
            .management
            .store
            .lookup_remote(RemoteKey {
                kind: "source".into(),
                provider: plugin_id.into(),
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
                    provider: plugin_id.into(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use trove_browser_contract::{
        CapturedPage, CapturedPageMetadata, ObservedAsset, ObservedAssetKind, ObservedAuthor,
        VERSION,
    };

    fn plugins() -> HashMap<String, String> {
        HashMap::from([
            ("trove.browser".into(), "browser-v1".into()),
            ("trove.site-alpha".into(), "site-alpha-v1".into()),
        ])
    }

    fn media_item(idx: usize, key: Option<&str>) -> CapturedMedia {
        CapturedMedia {
            url: format!("https://cdn.invalid/item-{idx}.jpg"),
            display_name: format!("item-{idx}.jpg"),
            source_key: key.map(str::to_owned),
            headers: ScopedHeaders {
                origin: "https://cdn.invalid".into(),
                values: Vec::new(),
            },
        }
    }

    #[test]
    fn multi_media_generic_capture_splits_preserving_page_metadata_and_canonical_media_ids() {
        let capture = Capture {
            version: VERSION,
            capture_id: "cap-multi-1".into(),
            provider: "browser".into(),
            captured_at_ms: 1_000,
            expires_at_ms: 100_000,
            page: CapturedPage {
                url: "https://example.invalid/gallery".into(),
                title: "Gallery Page".into(),
                source_key: None,
                headers: None,
            },
            media: vec![
                media_item(1, None),
                media_item(2, None),
                media_item(3, None),
            ],
            page_metadata: Some(CapturedPageMetadata {
                title: Some("Gallery Title".into()),
                author: Some("Artist One".into()),
                summary: Some("Three images".into()),
                published_at: Some("2026-12-05T00:00:00Z".into()),
                tags: vec!["photo".into(), "set".into()],
                canonical_url: Some("https://example.invalid/gallery".into()),
            }),
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 3);
        for (idx, item) in planned.iter().enumerate() {
            assert_eq!(item.plugin_id, "trove.browser");
            assert_eq!(item.artifact, "browser-v1");
            assert_eq!(
                item.remote_id,
                media_id(&capture, &capture.media[idx]).unwrap()
            );
            let decoded = Capture::parse(&item.capture_bytes, 2_000).unwrap();
            assert_eq!(decoded.media.len(), 1);
            assert_eq!(decoded.page_metadata, capture.page_metadata);
            assert_eq!(
                decoded.selected_asset_ids,
                vec![format!("{}#ordinal={}", item.remote_id, idx + 1)]
            );
        }
    }

    #[test]
    fn multi_media_browser_partial_selection_preserves_original_ordinal() {
        let mut capture = Capture {
            version: VERSION,
            capture_id: "cap-multi-partial-1".into(),
            provider: "browser".into(),
            captured_at_ms: 1_000,
            expires_at_ms: 100_000,
            page: CapturedPage {
                url: "https://example.invalid/gallery".into(),
                title: "Gallery Page".into(),
                source_key: None,
                headers: None,
            },
            media: vec![
                media_item(1, None),
                media_item(2, None),
                media_item(3, None),
            ],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let id0 = media_id(&capture, &capture.media[0]).unwrap();
        let id1 = media_id(&capture, &capture.media[1]).unwrap();
        let id2 = media_id(&capture, &capture.media[2]).unwrap();

        // Selecting only the 2nd item (`[2]`) preserves `#ordinal=2`.
        capture.selected_asset_ids = vec![id1.clone()];
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].remote_id, id1);
        assert_eq!(planned[0].display_name, "item-2.jpg");
        let decoded = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        assert_eq!(decoded.media.len(), 1);
        assert_eq!(decoded.selected_asset_ids, vec![format!("{id1}#ordinal=2")]);

        // Unordered partial selection of items 3 and 1 keeps original ordinals 1 and 3.
        capture.selected_asset_ids = vec![id2.clone(), id0.clone()];
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 2);
        let decoded0 = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        let decoded1 = Capture::parse(&planned[1].capture_bytes, 2_000).unwrap();
        assert_eq!(
            decoded0.selected_asset_ids,
            vec![format!("{id0}#ordinal=1")]
        );
        assert_eq!(
            decoded1.selected_asset_ids,
            vec![format!("{id2}#ordinal=3")]
        );

        // Pre-tagged `#ordinal=2` selection also resolves cleanly to item 2.
        capture.selected_asset_ids = vec![format!("{id1}#ordinal=2")];
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 1);
        let decoded = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        assert_eq!(decoded.selected_asset_ids, vec![format!("{id1}#ordinal=2")]);

        // Wrong ordinal or unknown selection fails closed.
        capture.selected_asset_ids = vec![format!("{id1}#ordinal=3")];
        assert!(plan_capture(&capture, &plugins(), 2_000).is_err());
        capture.selected_asset_ids = vec!["media:missing".into()];
        assert!(plan_capture(&capture, &plugins(), 2_000).is_err());

        // Single-media browser capture does not invent an ordinal suffix when selection is empty.
        let single = Capture {
            media: vec![media_item(1, None)],
            selected_asset_ids: Vec::new(),
            ..capture
        };
        let planned = plan_capture(&single, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 1);
        let decoded = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        assert!(decoded.selected_asset_ids.is_empty());
    }

    #[test]
    fn single_entry_site_work_capture_preserves_child_selected_asset_ids() {
        let capture = Capture {
            version: VERSION,
            capture_id: "cap-work-dir-1".into(),
            provider: "site-alpha".into(),
            captured_at_ms: 1_000,
            expires_at_ms: 100_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/works/42".into(),
                title: "Gallery Work 42".into(),
                source_key: Some("work-42".into()),
                headers: None,
            },
            media: vec![CapturedMedia {
                url: "https://origin-a.invalid/works/42".into(),
                display_name: "Gallery Work 42".into(),
                source_key: Some("work-42".into()),
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: Some(CapturedPageMetadata {
                title: Some("Gallery Work 42".into()),
                ..Default::default()
            }),
            selected_asset_ids: vec!["p2".into(), "p3".into()],
            observed_snapshot: None,
        };
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].plugin_id, "trove.site-alpha");
        assert_eq!(
            planned[0].remote_id,
            media_id(&capture, &capture.media[0]).unwrap()
        );
        let decoded = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        assert_eq!(decoded.media.len(), 1);
        assert_eq!(decoded.selected_asset_ids, vec!["p2", "p3"]);
    }

    #[test]
    fn partial_selection_and_observed_snapshot_dispatch_only_selected_assets_with_work_meta() {
        let snapshot = ObservedSnapshot {
            references: None,
            schema: "work_snapshot_v1".into(),
            work_id: "work-100".into(),
            canonical_url: "https://site.invalid/works/100".into(),
            author: Some(ObservedAuthor {
                id: "creator-9".into(),
                display_name: Some("Creator Nine".into()),
                handle: Some("creator9".into()),
                profile_url: None,
            }),
            title: Some("Multi-page work".into()),
            body: Some("Work description".into()),
            published_at: Some("2026-12-05T00:00:00Z".into()),
            tags: vec!["set".into()],
            assets: vec![
                ObservedAsset {
                    asset_id: "p1".into(),
                    kind: ObservedAssetKind::Image,
                    url: "https://cdn.invalid/p1.png".into(),
                    display_name: Some("p1.png".into()),
                    mime_type: Some("image/png".into()),
                    width: Some(1200),
                    height: Some(1600),
                    duration_ms: None,
                    bitrate_bps: None,
                    size_bytes: None,
                    index: Some(0),
                },
                ObservedAsset {
                    asset_id: "p2".into(),
                    kind: ObservedAssetKind::Image,
                    url: "https://cdn.invalid/p2.png".into(),
                    display_name: Some("p2.png".into()),
                    mime_type: Some("image/png".into()),
                    width: Some(1200),
                    height: Some(1600),
                    duration_ms: None,
                    bitrate_bps: None,
                    size_bytes: None,
                    index: Some(1),
                },
                ObservedAsset {
                    asset_id: "p3".into(),
                    kind: ObservedAssetKind::Image,
                    url: "https://cdn.invalid/p3.png".into(),
                    display_name: Some("p3.png".into()),
                    mime_type: Some("image/png".into()),
                    width: Some(1200),
                    height: Some(1600),
                    duration_ms: None,
                    bitrate_bps: None,
                    size_bytes: None,
                    index: Some(2),
                },
            ],
        };
        let capture = Capture {
            version: VERSION,
            capture_id: "cap-partial-1".into(),
            provider: "site-alpha".into(),
            captured_at_ms: 1_000,
            expires_at_ms: 100_000,
            page: CapturedPage {
                url: "https://site.invalid/works/100".into(),
                title: "Multi-page work".into(),
                source_key: Some("work-100".into()),
                headers: None,
            },
            media: Vec::new(),
            page_metadata: Some(CapturedPageMetadata {
                title: Some("Multi-page work".into()),
                author: Some("Creator Nine".into()),
                ..Default::default()
            }),
            selected_asset_ids: vec!["p1".into(), "p3".into()],
            observed_snapshot: Some(snapshot.clone()),
        };
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 2);
        assert_eq!(planned[0].plugin_id, "trove.site-alpha");
        assert_eq!(planned[0].display_name, "p1.png");
        assert_eq!(planned[1].display_name, "p3.png");
        let decoded0 = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        assert_eq!(decoded0.selected_asset_ids, vec!["p1"]);
        assert_eq!(decoded0.observed_snapshot, Some(snapshot));

        // Unregistered provider fails closed cleanly.
        let mut unregistered = capture;
        unregistered.provider = "unregistered-site".into();
        assert!(plan_capture(&unregistered, &plugins(), 2_000).is_err());
    }

    #[test]
    fn browser_capture_preserves_explicit_popup_ordinals_on_prefiltered_subset() {
        let item_a = media_item(1, None);
        let item_c = media_item(3, None);
        let mut capture = Capture {
            version: VERSION,
            capture_id: "cap-popup-subset-1".into(),
            provider: "browser".into(),
            captured_at_ms: 1_000,
            expires_at_ms: 100_000,
            page: CapturedPage {
                url: "https://example.invalid/gallery".into(),
                title: "Gallery Page".into(),
                source_key: None,
                headers: None,
            },
            media: vec![item_a.clone(), item_c.clone()],
            page_metadata: None,
            selected_asset_ids: vec!["#ordinal=1".into(), "#ordinal=3".into()],
            observed_snapshot: None,
        };
        let id_a = media_id(&capture, &item_a).unwrap();
        let id_c = media_id(&capture, &item_c).unwrap();

        // Pre-filtered [A, C] with ["#ordinal=1", "#ordinal=3"] gives C `#ordinal=3` (not `#ordinal=2`).
        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 2);
        let decoded_a = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        let decoded_c = Capture::parse(&planned[1].capture_bytes, 2_000).unwrap();
        assert_eq!(
            decoded_a.selected_asset_ids,
            vec![format!("{id_a}#ordinal=1")]
        );
        assert_eq!(
            decoded_c.selected_asset_ids,
            vec![format!("{id_c}#ordinal=3")]
        );

        // Pre-filtered single item [C] with ["#ordinal=3"] still preserves `#ordinal=3`.
        let single_c = Capture {
            media: vec![item_c.clone()],
            selected_asset_ids: vec!["#ordinal=3".into()],
            ..capture.clone()
        };
        let planned_c = plan_capture(&single_c, &plugins(), 2_000).unwrap();
        assert_eq!(planned_c.len(), 1);
        let decoded_single = Capture::parse(&planned_c[0].capture_bytes, 2_000).unwrap();
        assert_eq!(
            decoded_single.selected_asset_ids,
            vec![format!("{id_c}#ordinal=3")]
        );

        // Malformed, zero, leading-zero, count-mismatched, or mixed ordinal tokens fail closed.
        for bad_ids in [
            vec!["#ordinal=0".into(), "#ordinal=3".into()],
            vec!["#ordinal=01".into(), "#ordinal=3".into()],
            vec!["#ordinal=abc".into(), "#ordinal=3".into()],
            vec!["#ordinal=".into(), "#ordinal=3".into()],
            vec!["#ordinal=1".into()],
            vec!["#ordinal=1".into(), id_c.clone()],
        ] {
            capture.selected_asset_ids = bad_ids;
            assert!(plan_capture(&capture, &plugins(), 2_000).is_err());
        }
    }

    #[test]
    fn oversized_work_snapshot_preserves_selected_child_ids_without_substituting_media_key() {
        let mut assets = Vec::new();
        for idx in 1..=120 {
            assets.push(ObservedAsset {
                asset_id: format!("p{idx}"),
                kind: ObservedAssetKind::Image,
                url: format!(
                    "https://cdn.invalid/works/big-work/page-{idx:03}-{}.png",
                    "x".repeat(520)
                ),
                display_name: Some(format!("page-{idx:03}.png")),
                mime_type: Some("image/png".into()),
                width: Some(1200),
                height: Some(1600),
                duration_ms: None,
                bitrate_bps: None,
                size_bytes: None,
                index: Some(idx - 1),
            });
        }
        let snapshot = ObservedSnapshot {
            references: None,
            schema: "work_snapshot_v1".into(),
            work_id: "work-oversized".into(),
            canonical_url: "https://origin-a.invalid/works/oversized".into(),
            author: None,
            title: Some("Oversized Multi-Page Work".into()),
            body: None,
            published_at: None,
            tags: vec!["gallery".into()],
            assets,
        };
        let capture = Capture {
            version: VERSION,
            capture_id: "cap-oversized-work-1".into(),
            provider: "site-alpha".into(),
            captured_at_ms: 1_000,
            expires_at_ms: 100_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/works/oversized".into(),
                title: "Oversized Multi-Page Work".into(),
                source_key: Some("work-oversized".into()),
                headers: None,
            },
            // Media item's source_key is `p1`, while user explicitly selected child IDs `p2` and `p3`.
            media: vec![CapturedMedia {
                url: "https://cdn.invalid/works/big-work/page-001.png".into(),
                display_name: "page-001.png".into(),
                source_key: Some("p1".into()),
                headers: ScopedHeaders {
                    origin: "https://cdn.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: vec!["p2".into(), "p3".into()],
            observed_snapshot: Some(snapshot.clone()),
        };
        assert!(
            capture.encode(2_000).unwrap().len() > 64 * 1024,
            "fixture must exceed 64 KiB before narrowing"
        );

        let planned = plan_capture(&capture, &plugins(), 2_000).unwrap();
        assert_eq!(planned.len(), 1);
        let decoded = Capture::parse(&planned[0].capture_bytes, 2_000).unwrap();
        assert_eq!(decoded.selected_asset_ids, vec!["p2", "p3"]);
        let narrowed_ids: Vec<&str> = decoded
            .observed_snapshot
            .as_ref()
            .unwrap()
            .assets
            .iter()
            .map(|a| a.asset_id.as_str())
            .collect();
        assert_eq!(narrowed_ids, vec!["p2", "p3"]);

        // If the narrowed snapshot for `["p2", "p3"]` STILL exceeds 64 KiB, fail closed without substituting `p1`.
        let mut still_oversized = capture;
        let snap = still_oversized.observed_snapshot.as_mut().unwrap();
        snap.assets[1].url = format!("https://cdn.invalid/{}.png", "y".repeat(15_000));
        snap.assets[2].url = format!("https://cdn.invalid/{}.png", "z".repeat(15_000));
        snap.body = Some("b".repeat(15_000));
        still_oversized.page.title = "t".repeat(1024);
        still_oversized.page_metadata = Some(CapturedPageMetadata {
            summary: Some("s".repeat(16_000)),
            ..Default::default()
        });
        still_oversized.media[0].url = format!("https://cdn.invalid/{}.png", "m".repeat(10_000));
        assert!(plan_capture(&still_oversized, &plugins(), 2_000).is_err());
    }
}
