use super::*;

#[derive(Args)]
pub(super) struct EntryArgs {
    trash_id: String,
    #[arg(long)]
    deletion_revision: u64,
    #[arg(long)]
    workspace: Option<String>,
}

impl EntryArgs {
    fn key(self, default: Option<String>) -> Result<RecentlyDeletedKey, Failure> {
        Ok(RecentlyDeletedKey {
            workspace_id: super::workspace(self.workspace, default)?,
            trash_id: self.trash_id,
            deletion_revision: self.deletion_revision,
            ..Default::default()
        })
    }
}

#[derive(Subcommand)]
pub(super) enum Command {
    #[command(about = "从 stdin 读取受管成员、确切文件版本和原位置")]
    Delete {
        #[arg(long)]
        workspace: Option<String>,
    },
    List {
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long, default_value = "")]
        after: String,
        #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u32).range(1..=128))]
        limit: u32,
    },
    Get(EntryArgs),
    #[command(about = "按删除修订放回原来的库成员")]
    Restore {
        #[command(flatten)]
        entry: EntryArgs,
        #[arg(long)]
        command_id: String,
    },
}

pub(super) async fn run<T>(
    client: &ManagementServiceClient<T>,
    command: Command,
    default: Option<String>,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    match command {
        Command::Delete { workspace } => {
            let mut request: TrashMemberRequest = stdin_json()?;
            let workspace = if request.workspace_id.is_empty() {
                super::workspace(workspace, default)?
            } else if workspace
                .as_ref()
                .is_some_and(|id| id != &request.workspace_id)
            {
                return Err(Failure::Local("输入与 --workspace 必须一致"));
            } else {
                request.workspace_id
            };
            request.workspace_id = workspace;
            output(&client.delete_member(request).await?.into_owned())
        }
        Command::List {
            workspace,
            after,
            limit,
        } => output(
            &client
                .list_recently_deleted(RecentlyDeletedPage {
                    workspace_id: super::workspace(workspace, default)?,
                    after,
                    limit,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
        Command::Get(entry) => output(
            &client
                .get_recently_deleted(entry.key(default)?)
                .await?
                .into_owned(),
        ),
        Command::Restore { entry, command_id } => output(
            &client
                .restore_member(RestoreMemberRequest {
                    key: Some(entry.key(default)?).into(),
                    command_id,
                    ..Default::default()
                })
                .await?
                .into_owned(),
        ),
    }
}
