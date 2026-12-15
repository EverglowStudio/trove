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
pub(super) struct ResumeArgs {
    #[arg(required_unless_present = "account", conflicts_with = "account")]
    item: Option<String>,
    #[arg(long)]
    workspace: Option<String>,
    #[arg(long, conflicts_with = "account")]
    command_id: Option<uuid::Uuid>,
    #[arg(
        long,
        help = "清除 credentials 暂停状态并重新调度，即使本地凭据版本未变化"
    )]
    clear_credential_pause: bool,
    #[arg(
        long,
        value_name = "ACCOUNT_ID",
        requires = "clear_credential_pause",
        help = "恢复指定账号下所有已启用且处于 credentials 暂停状态的订阅"
    )]
    account: Option<String>,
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
    Resume(ResumeArgs),
    #[command(about = "立即调度已启用订阅的单次常规检查，重试时复用同一命令 ID")]
    RunNow {
        #[command(flatten)]
        item: ItemArgs,
        #[arg(long)]
        command_id: uuid::Uuid,
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        expected_revision: u64,
        #[arg(long, conflicts_with_all = ["query", "cancel"], help = "受临时阻塞时保留一次复测意图")]
        defer: bool,
        #[arg(
            long,
            conflicts_with = "cancel",
            help = "按原命令 ID 和修订查询复测回执"
        )]
        query: bool,
        #[arg(long, help = "仅撤销尚未派发的复测意图")]
        cancel: bool,
    },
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
        SubscriptionCommand::RunNow {
            item,
            command_id,
            expected_revision,
            defer,
            query,
            cancel,
        } => output(
            &client
                .run_subscription_now(RunSubscriptionNowRequest {
                    command_id: command_id.to_string(),
                    key: Some(item.key(default_workspace)?).into(),
                    expected_revision,
                    defer,
                    query,
                    cancel,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Pause(args) => output(
            &client
                .set_subscription_enabled(SetSubscriptionEnabledRequest {
                    command_id: args
                        .command_id
                        .unwrap_or_else(uuid::Uuid::now_v7)
                        .to_string(),
                    key: Some(args.item.key(default_workspace)?).into(),
                    enabled: false,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Resume(args) => {
            if let Some(account_id) = args.account {
                resume_account_credential_pauses(
                    client,
                    super::workspace(args.workspace, default_workspace)?,
                    account_id,
                )
                .await
            } else {
                let item = args.item.ok_or(Failure::Local("缺少订阅项 ID"))?;
                let key = SubscriptionKey {
                    workspace_id: super::workspace(args.workspace, default_workspace)?,
                    item_id: item,
                    ..Default::default()
                };
                output(
                    &client
                        .set_subscription_enabled(SetSubscriptionEnabledRequest {
                            command_id: args
                                .command_id
                                .unwrap_or_else(uuid::Uuid::now_v7)
                                .to_string(),
                            key: Some(key).into(),
                            enabled: true,
                            clear_credential_pause: args.clear_credential_pause,
                            ..Default::default()
                        })
                        .await?
                        .into_owned(),
                )
            }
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
                include_summary: true,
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
            let last = entry.last_run.into_option();
            let completed = runtime.backfills.iter().filter(|w| w.completed).count();
            let archived = runtime.backfills.iter().filter(|w| w.archived).count();
            let pending = runtime
                .backfills
                .iter()
                .filter(|w| !w.completed && !w.archived)
                .count();
            let history_window = runtime
                .backfills
                .iter()
                .filter(|w| !w.archived && w.history.is_set())
                .max_by_key(|w| w.history.started_at_ms);
            let history = history_window.map(|w| &w.history);
            let history_skip_counts = history
                .map(|h| h.normalized_skip_counts())
                .transpose()
                .map_err(|_| Failure::Local("订阅历史跳过分项与总数不一致"))?;
            entries.push(serde_json::json!({
                "item_id": key.item_id, "revision": entry.revision, "provider_id": draft.source_provider, "account_ref": draft.config.account_ref, "enabled": draft.config.enabled,
                "paused_reason": runtime.paused_reason, "next_check_at_ms": runtime.next_check_at_ms,
                "last_state": last.as_ref().map(|r| &r.state), "last_error": last.as_ref().and_then(|r| r.error),
                "last_diagnostic_label": last.as_ref().and_then(|r| r.diagnostic_label.as_deref()),
                "last_run_at_ms": last.as_ref().map(|r| r.started_at_ms),
                "last_preview_candidates": last.as_ref().and_then(|r| r.preview_candidates),
                "last_skipped": last.as_ref().map(|r| r.skipped),
                "last_skip_counts": last.as_ref().map(|r| &r.skip_counts),
                "last_published": last.as_ref().map(|r| r.published),
                "last_failed": last.as_ref().map(|r| r.failed),
                "last_projection_quarantined": last.as_ref().map(|r| r.projection_quarantined),
                "settled_quarantine_count": entry.settled_quarantine_count,
                "backfill_pending": pending, "backfill_completed": completed, "backfill_archived": archived,
                "history_window_id": history_window.map(|w| &w.window_id),
                "history_completed": history_window.map(|w| w.completed),
                "history_started_at_ms": history.map(|h| h.started_at_ms).filter(|&ms| ms != 0),
                "history_last_finished_at_ms": history.map(|h| h.last_finished_at_ms).filter(|&ms| ms != 0),
                "history_next_at_ms": history.map(|h| h.next_at_ms).filter(|&ms| ms != 0),
                "history_batches": history.map(|h| h.batches),
                "history_scanned": history.map(|h| h.scanned),
                "history_published": history.map(|h| h.published),
                "history_skipped": history.map(|h| h.skipped),
                "history_skip_counts": history_skip_counts,
                "history_failures": history.map(|h| h.failures),
                "history_gaps": history.map(|h| h.gaps),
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

async fn resume_account_credential_pauses<T>(
    client: &ManagementServiceClient<T>,
    workspace: String,
    account_id: String,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display>>,
{
    let mut keys = Vec::new();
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
            if draft.config.enabled
                && draft.config.account_ref.as_deref() == Some(account_id.as_str())
                && runtime.paused_reason.as_deref() == Some("credentials")
            {
                keys.push(key);
            }
        }
        after = page.next;
        if after.is_empty() {
            break;
        }
    }
    let mut resumed = Vec::with_capacity(keys.len());
    for key in keys {
        let updated = client
            .set_subscription_enabled(SetSubscriptionEnabledRequest {
                command_id: uuid::Uuid::now_v7().to_string(),
                key: Some(key).into(),
                enabled: true,
                clear_credential_pause: true,
                ..Default::default()
            })
            .await?
            .into_owned();
        resumed.push(updated);
    }
    output(&serde_json::json!({
        "workspace": workspace,
        "account_id": account_id,
        "resumed": resumed,
    }))
}

#[cfg(test)]
mod tests {
    use super::{SeedInput, SubscriptionCommand};
    use clap::Parser;

    #[derive(Parser)]
    struct TestCli {
        #[command(subcommand)]
        command: SubscriptionCommand,
    }

    #[test]
    fn run_now_requires_exact_revision_and_command() {
        let id = uuid::Uuid::now_v7().to_string();
        let args = [
            "test",
            "run-now",
            "item",
            "--workspace",
            "workspace",
            "--command-id",
            &id,
            "--expected-revision",
            "42",
        ];
        let parsed = TestCli::try_parse_from(args).unwrap();
        assert!(
            matches!(parsed.command, SubscriptionCommand::RunNow { item, command_id, expected_revision: 42, defer:false, query:false, cancel:false }
            if item.item == "item" && item.workspace.as_deref() == Some("workspace") && command_id.to_string() == id)
        );
        assert!(TestCli::try_parse_from(&args[..7]).is_err());
        assert!(
            TestCli::try_parse_from(["test", "run-now", "item", "--expected-revision", "42"])
                .is_err()
        );
        for flag in ["--defer", "--query", "--cancel"] {
            assert!(TestCli::try_parse_from(args.into_iter().chain([flag])).is_ok());
        }
        for flags in [
            ["--query", "--cancel"],
            ["--defer", "--query"],
            ["--defer", "--cancel"],
        ] {
            assert!(TestCli::try_parse_from(args.into_iter().chain(flags)).is_err());
        }
        let mut invalid = args;
        invalid[8] = "0";
        assert!(TestCli::try_parse_from(invalid).is_err());
    }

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

    #[test]
    fn resume_cli_flags_validate_single_and_account_credential_recovery() {
        let single = TestCli::try_parse_from(["test", "resume", "item-1"]).unwrap();
        assert!(matches!(
            single.command,
            SubscriptionCommand::Resume(args)
                if args.item.as_deref() == Some("item-1")
                    && !args.clear_credential_pause
                    && args.account.is_none()
        ));

        let single_clear =
            TestCli::try_parse_from(["test", "resume", "item-1", "--clear-credential-pause"])
                .unwrap();
        assert!(matches!(
            single_clear.command,
            SubscriptionCommand::Resume(args)
                if args.item.as_deref() == Some("item-1")
                    && args.clear_credential_pause
                    && args.account.is_none()
        ));

        let bulk = TestCli::try_parse_from([
            "test",
            "resume",
            "--account",
            "acct-1",
            "--clear-credential-pause",
        ])
        .unwrap();
        assert!(matches!(
            bulk.command,
            SubscriptionCommand::Resume(args)
                if args.item.is_none()
                    && args.clear_credential_pause
                    && args.account.as_deref() == Some("acct-1")
        ));

        // --account requires --clear-credential-pause and conflicts with positional item / --command-id.
        assert!(TestCli::try_parse_from(["test", "resume", "--account", "acct-1"]).is_err());
        assert!(
            TestCli::try_parse_from([
                "test",
                "resume",
                "item-1",
                "--account",
                "acct-1",
                "--clear-credential-pause",
            ])
            .is_err()
        );
        assert!(TestCli::try_parse_from(["test", "resume"]).is_err());
    }
}
