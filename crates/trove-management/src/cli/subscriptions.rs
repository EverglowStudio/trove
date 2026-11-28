use super::*;

#[derive(Args)]
pub(super) struct ItemArgs {
    item: String,
    #[arg(long)]
    workspace: String,
}

impl From<ItemArgs> for SubscriptionKey {
    fn from(args: ItemArgs) -> Self {
        Self {
            workspace_id: args.workspace,
            item_id: args.item,
            ..Default::default()
        }
    }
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
        workspace: String,
        #[arg(long)]
        command_id: String,
    },
    #[command(about = "从 stdin 读取完整 SubscriptionConfig JSON（至多 16 KiB）")]
    Update {
        #[command(flatten)]
        item: ItemArgs,
        #[arg(long)]
        command_id: String,
    },
    Get(ItemArgs),
    List {
        #[arg(long)]
        workspace: String,
        #[command(flatten)]
        page: PageArgs,
    },
    #[command(
        about = "从 stdin 读取回填窗口 JSON（windowId、after、through、dryRun、expectedRevision）"
    )]
    Backfill(ItemArgs),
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
                    workspace_id: workspace,
                    draft_json: stdin_bytes(MAX_ITEM_PROPERTIES_BYTES)?,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Update { item, command_id } => output(
            &client
                .update_subscription(UpdateSubscriptionRequest {
                    command_id,
                    key: Some(item.into()).into(),
                    config_json: stdin_bytes(MAX_ITEM_PROPERTIES_BYTES)?,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Get(item) => {
            output(&client.get_subscription(item.into()).await?.into_owned())
        }
        SubscriptionCommand::List { workspace, page } => output(
            &client
                .list_subscriptions(ListSubscriptionsRequest {
                    workspace_id: workspace,
                    after: page.after,
                    limit: page.limit,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        SubscriptionCommand::Backfill(item) => {
            let input = stdin_json::<BackfillInput>()?;
            output(
                &client
                    .put_subscription_backfill(PutSubscriptionBackfillRequest {
                        key: Some(item.into()).into(),
                        window_id: input.window_id,
                        after: input.after,
                        through: input.through,
                        dry_run: input.dry_run,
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
                        key: Some(item.into()).into(),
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
                    key: Some(item.into()).into(),
                    after: page.after,
                    limit: page.limit,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
    }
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
