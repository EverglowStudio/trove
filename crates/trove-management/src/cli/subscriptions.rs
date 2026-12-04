use super::*;

#[derive(Args)]
pub(super) struct ItemArgs {
    item: String,
    #[arg(long)]
    workspace: Option<String>,
}

impl ItemArgs {
    fn key(self, default: Option<String>) -> Result<SubscriptionKey, Failure> {
        Ok(SubscriptionKey {
            workspace_id: super::workspace(self.workspace, default)?,
            item_id: self.item,
            ..Default::default()
        })
    }
}

#[derive(Args)]
pub(super) struct ToggleArgs {
    #[command(flatten)]
    item: ItemArgs,
    #[arg(long)]
    command_id: Option<uuid::Uuid>,
}

#[derive(Args)]
pub(super) struct PageArgs {
    #[arg(long, default_value = "")]
    after: String,
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(0..=128))]
    limit: u32,
}

#[derive(Subcommand)]
pub(super) enum SubscriptionCommand {
    #[command(about = "从 stdin 读取 Catalog SubscriptionDraft JSON（至多 16 KiB）")]
    Ensure {
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long)]
        command_id: String,
    },
    #[command(about = "从 stdin 读取完整 SubscriptionConfig JSON（至多 16 KiB）")]
    Update {
        #[command(flatten)]
        item: ItemArgs,
        #[arg(long)]
        command_id: String,
        #[arg(long)]
        expected_revision: u64,
    },
    Pause(ToggleArgs),
    Resume(ToggleArgs),
    Summary {
        #[arg(long)]
        workspace: Option<String>,
    },
    Capabilities {
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long, default_value = "")]
        provider: String,
    },
    Get(ItemArgs),
    List {
        #[arg(long)]
        workspace: Option<String>,
        #[command(flatten)]
        page: PageArgs,
    },
    #[command(
        about = "从 stdin 读取回填窗口 JSON（windowId、after、through、dryRun、expectedRevision、archive）"
    )]
    Backfill {
        #[command(flatten)]
        item: ItemArgs,
        #[arg(long, requires_all = ["after_text", "through_text"])]
        window_id: Option<uuid::Uuid>,
        #[arg(long, requires = "window_id")]
        after_text: Option<String>,
        #[arg(long, requires = "window_id")]
        through_text: Option<String>,
        #[arg(long, requires = "window_id")]
        dry_run: bool,
        #[arg(long, requires_all = ["window_id", "expected_revision"], help = "保留指定窗口的范围和结果，并将它移出调度")]
        archive: bool,
        #[arg(long, requires = "window_id")]
        expected_revision: Option<u64>,
    },
    #[command(about = "从 stdin 读取已停用订阅的运行种子（checkpoint、retryKeys、skipKeys）")]
    Seed(ItemArgs),
    Runs {
        #[command(flatten)]
        item: ItemArgs,
        #[command(flatten)]
        page: PageArgs,
    },
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BackfillInput {
    #[serde(alias = "window_id")]
    window_id: String,
    #[serde(with = "buffa::json_helpers::bytes")]
    after: Vec<u8>,
    #[serde(with = "buffa::json_helpers::bytes")]
    through: Vec<u8>,
    #[serde(default, alias = "dry_run")]
    dry_run: bool,
    #[serde(default)]
    archive: bool,
    #[serde(
        default,
        alias = "expected_revision",
        with = "buffa::json_helpers::uint64"
    )]
    expected_revision: u64,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SeedInput {
    #[serde(default, with = "buffa::json_helpers::bytes")]
    checkpoint: Vec<u8>,
    #[serde(default, alias = "retry_keys")]
    retry_keys: Vec<String>,
    #[serde(default, alias = "skip_keys")]
    skip_keys: Vec<String>,
}

pub(super) async fn run<T>(
    client: &ManagementServiceClient<T>,
    command: SubscriptionCommand,
    default_workspace: Option<String>,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display>>,
{
    use weft_storage::items::MAX_ITEM_PROPERTIES_BYTES;
    match command {
        SubscriptionCommand::Ensure {
            workspace,
            command_id,
        } => output(
            &client
                .ensure_subscription(EnsureSubscriptionRequest {
                    command_id,
                    workspace_id: super::workspace(workspace, default_workspace)?,
                    draft_json: stdin_bytes(MAX_ITEM_PROPERTIES_BYTES)?,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Update {
            item,
            command_id,
            expected_revision,
        } => output(
            &client
                .update_subscription(UpdateSubscriptionRequest {
                    command_id,
                    key: Some(item.key(default_workspace)?).into(),
                    config_json: stdin_bytes(MAX_ITEM_PROPERTIES_BYTES)?,
                    expected_revision,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        toggle @ (SubscriptionCommand::Pause(_) | SubscriptionCommand::Resume(_)) => {
            let (args, enabled) = match toggle {
                SubscriptionCommand::Pause(args) => (args, false),
                SubscriptionCommand::Resume(args) => (args, true),
                _ => unreachable!(),
            };
            output(
                &client
                    .set_subscription_enabled(SetSubscriptionEnabledRequest {
                        command_id: args
                            .command_id
                            .unwrap_or_else(uuid::Uuid::now_v7)
                            .to_string(),
                        key: Some(args.item.key(default_workspace)?).into(),
                        enabled,
                        ..Default::default()
                    })
                    .await?
                    .into_owned(),
            )
        }
        SubscriptionCommand::Summary { workspace } => {
            summary(client, super::workspace(workspace, default_workspace)?).await
        }
        SubscriptionCommand::Capabilities {
            workspace,
            provider,
        } => output(
            &client
                .get_subscription_capabilities(SubscriptionCapabilitiesRequest {
                    workspace_id: workspace.or(default_workspace).unwrap_or_default(),
                    provider_id: provider,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Get(item) => output(
            &client
                .get_subscription(item.key(default_workspace)?)
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::List { workspace, page } => output(
            &client
                .list_subscriptions(ListSubscriptionsRequest {
                    workspace_id: super::workspace(workspace, default_workspace)?,
                    after: page.after,
                    limit: page.limit,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Backfill {
            item,
            window_id,
            after_text,
            through_text,
            dry_run,
            archive,
            expected_revision,
        } => {
            let input = match (window_id, after_text, through_text) {
                (Some(window_id), Some(after), Some(through)) => BackfillInput {
                    window_id: window_id.to_string(),
                    after: after.into_bytes(),
                    through: through.into_bytes(),
                    dry_run,
                    archive,
                    expected_revision: expected_revision.unwrap_or_default(),
                },
                (None, None, None) if !dry_run && !archive && expected_revision.is_none() => {
                    stdin_json::<BackfillInput>()?
                }
                _ => {
                    return Err(Failure::Local(
                        "缺少 --window-id、--after-text 或 --through-text",
                    ));
                }
            };
            output(
                &client
                    .put_subscription_backfill(PutSubscriptionBackfillRequest {
                        key: Some(item.key(default_workspace)?).into(),
                        window_id: input.window_id,
                        after: input.after,
                        through: input.through,
                        dry_run: input.dry_run,
                        archive: input.archive,
                        expected_revision: input.expected_revision,
                        ..Default::default()
                    })
                    .await?
                    .into_owned(),
            )
        }
        SubscriptionCommand::Seed(item) => {
            let input = stdin_json::<SeedInput>()?;
            output(
                &client
                    .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
                        key: Some(item.key(default_workspace)?).into(),
                        checkpoint: input.checkpoint,
                        retry_keys: input.retry_keys,
                        skip_keys: input.skip_keys,
                        ..Default::default()
                    })
                    .await?
                    .into_owned(),
            )
        }
        SubscriptionCommand::Runs { item, page } => output(
            &client
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(item.key(default_workspace)?).into(),
                    after: page.after,
                    limit: page.limit,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
    }
}

async fn summary<T>(client: &ManagementServiceClient<T>, workspace: String) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display>>,
{
    let mut entries = Vec::new();
    let mut after = String::new();
    loop {
        let page = client
            .list_subscriptions(ListSubscriptionsRequest {
                workspace_id: workspace.clone(),
                after,
                limit: 32,
                ..Default::default()
            })
            .await?
            .into_owned();
        for entry in page.entries {
            let key = entry
                .key
                .into_option()
                .ok_or(Failure::Local("订阅响应缺少 key"))?;
            if key.workspace_id != workspace {
                return Err(Failure::Local("订阅工作区不匹配"));
            }
            let draft: trove_core::library::catalog::SubscriptionDraft =
                serde_json::from_slice(&entry.draft_json)
                    .map_err(|_| Failure::Local("订阅响应配置无效"))?;
            let runtime = entry
                .runtime
                .into_option()
                .ok_or(Failure::Local("订阅响应缺少 runtime"))?;
            let item_id = key.item_id.clone();
            let last = client
                .list_subscription_runs(SubscriptionHistoryRequest {
                    key: Some(key).into(),
                    limit: 1,
                    newest_first: true,
                    ..Default::default()
                })
                .await?
                .into_owned()
                .runs
                .into_iter()
                .next();
            let completed = runtime.backfills.iter().filter(|w| w.completed).count();
            let archived = runtime.backfills.iter().filter(|w| w.archived).count();
            let pending = runtime
                .backfills
                .iter()
                .filter(|w| !w.completed && !w.archived)
                .count();
            entries.push(serde_json::json!({
                "item_id": item_id, "revision": entry.revision, "provider_id": draft.source_provider, "enabled": draft.config.enabled,
                "paused_reason": runtime.paused_reason, "next_check_at_ms": runtime.next_check_at_ms,
                "last_state": last.as_ref().map(|r| &r.state), "last_error": last.as_ref().and_then(|r| r.error),
                "last_diagnostic_label": last.as_ref().and_then(|r| r.diagnostic_label.as_deref()),
                "last_run_at_ms": last.as_ref().map(|r| r.started_at_ms),
                "backfill_pending": pending, "backfill_completed": completed, "backfill_archived": archived,
                "retry_count": runtime.retry_keys.len(), "skip_count": runtime.skip_keys.len(),
            }));
        }
        after = page.next;
        if after.is_empty() {
            break;
        }
    }
    output(&serde_json::json!({"workspace": workspace, "subscriptions": entries}))
}

#[cfg(test)]
mod tests {
    use super::SeedInput;

    #[test]
    fn seed_preserves_opaque_bytes_and_rejects_mistyped_keys() {
        let seed: SeedInput = serde_json::from_str(
            r#"{"checkpoint":"AP8=","retryKeys":["retry"],"skip_keys":["skip"]}"#,
        )
        .unwrap();
        assert_eq!(seed.checkpoint, [0, 255]);
        assert_eq!(seed.retry_keys, ["retry"]);
        assert_eq!(seed.skip_keys, ["skip"]);
        for invalid in [
            r#"{"skpiKeys":["skip"]}"#,
            r#"{"checkpoint":"!"}"#,
            r#"{"key":{"itemId":"other"}}"#,
        ] {
            assert!(serde_json::from_str::<SeedInput>(invalid).is_err());
        }
    }
}
