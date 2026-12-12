use super::{Failure, output};
use clap::{Args, Subcommand};
use connectrpc::{client::ClientTransport, http_body::Body};
use std::path::PathBuf;
use trove_management::{
    api::{ManagementServiceClient, SimilarMediaInput},
    similar_media::{Command, Reply, parse_mounted_path},
};

#[derive(Args)]
pub(super) struct SimilarMediaArgs {
    #[arg(long, global = true, help = "库的 workspace ID（默认从 profile 读取）")]
    workspace: Option<String>,
    #[command(subcommand)]
    command: SimilarMediaCommand,
}

#[derive(Subcommand)]
pub(super) enum SimilarMediaCommand {
    #[command(about = "检查相似媒体簇成员、清晰度指标与可释放字节数")]
    Inspect {
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with_all = ["cluster_key", "cluster_id", "rank"],
            help = "已挂载的 similar-media 文件路径"
        )]
        path: Option<PathBuf>,
        #[arg(long, value_name = "Gxxxxx", conflicts_with = "path")]
        cluster_key: Option<String>,
        #[arg(long, value_name = "UUID", conflicts_with = "path")]
        cluster_id: Option<String>,
        #[arg(long, value_name = "RANK", conflicts_with = "path")]
        rank: Option<i64>,
    },
    #[command(about = "原子收敛重复媒体到保留版本并将落后副本移入最近删除")]
    Canonicalize {
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with_all = ["cluster_key", "cluster_id", "keep_rank", "keep_file_id", "merge_ranks", "merge_file_ids"],
            help = "要保留的已挂载 similar-media 文件路径"
        )]
        path: Option<PathBuf>,
        #[arg(
            long = "merge-path",
            value_name = "PATH",
            requires = "path",
            help = "仅收敛指定的一个或多个已挂载落后文件路径（省略则收敛簇内全部不同 CAS 副本）"
        )]
        merge_paths: Vec<PathBuf>,
        #[arg(long, value_name = "Gxxxxx", conflicts_with = "path")]
        cluster_key: Option<String>,
        #[arg(long, value_name = "UUID", conflicts_with = "path")]
        cluster_id: Option<String>,
        #[arg(long, value_name = "RANK", conflicts_with = "path")]
        keep_rank: Option<i64>,
        #[arg(long, value_name = "UUID", conflicts_with = "path")]
        keep_file_id: Option<String>,
        #[arg(long = "merge-rank", value_name = "RANK", conflicts_with = "path")]
        merge_ranks: Vec<i64>,
        #[arg(long = "merge-file-id", value_name = "UUID", conflicts_with = "path")]
        merge_file_ids: Vec<String>,
        #[arg(long, value_name = "UUID", help = "幂等命令 UUID（省略时自动生成）")]
        command_id: Option<String>,
    },
    #[command(about = "忽略指定相似簇并立即从 similar-media 视图解散")]
    Ignore {
        #[arg(
            long,
            value_name = "PATH",
            conflicts_with_all = ["cluster_key", "cluster_id"],
            help = "已挂载的 similar-media 成员文件路径"
        )]
        path: Option<PathBuf>,
        #[arg(long, value_name = "Gxxxxx", conflicts_with = "path")]
        cluster_key: Option<String>,
        #[arg(long, value_name = "UUID", conflicts_with = "path")]
        cluster_id: Option<String>,
        #[arg(long, value_name = "UUID", help = "幂等命令 UUID（省略时自动生成）")]
        command_id: Option<String>,
    },
    #[command(about = "撤销一次（或最近一次）相似媒体收敛操作")]
    Undo {
        #[arg(
            long,
            value_name = "UUID",
            help = "指定要撤销的 canonicalize_id（省略则撤销最近一次）"
        )]
        canonicalize_id: Option<String>,
        #[arg(long, value_name = "UUID", help = "幂等命令 UUID（省略时自动生成）")]
        command_id: Option<String>,
    },
    #[command(about = "立即过期并物理回收由相似媒体收敛产生的最近删除 CAS 对象")]
    PurgeTrash {
        #[arg(
            long,
            value_name = "UUID",
            help = "仅针对指定 canonicalize_id（省略则针对全部未撤销收敛）"
        )]
        canonicalize_id: Option<String>,
        #[arg(long, help = "仅预演统计，不修改或删除任何数据")]
        dry_run: bool,
    },
    #[command(about = "只读预演高置信度 01-exact 自动收敛候选，按可释放空间降序排列")]
    PreviewAuto {
        #[arg(
            long,
            value_parser = clap::value_parser!(u32).range(1..=10_000),
            help = "最多返回的候选簇数量（默认 100）"
        )]
        limit: Option<u32>,
    },
}

fn command_id_or_new(command_id: Option<String>) -> String {
    command_id.unwrap_or_else(|| uuid::Uuid::now_v7().to_string())
}

fn inspect_local_file_size(path: &std::path::Path) -> Result<Option<u64>, Failure> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if !meta.is_file() {
                return Err(Failure::Local("--path 必须指向普通文件"));
            }
            Ok(Some(meta.len()))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(Failure::Local("无法读取 --path 文件元信息")),
    }
}

pub(super) fn build_command(
    args: SimilarMediaArgs,
    default_workspace: Option<String>,
) -> Result<Command, Failure> {
    let workspace_id = super::workspace(args.workspace, default_workspace)?;
    match args.command {
        SimilarMediaCommand::Inspect {
            path,
            cluster_key,
            cluster_id,
            rank,
        } => {
            let (cluster_key, cluster_id, rank) = if let Some(path) = path {
                let (key, parsed_rank) = parse_mounted_path(&path).map_err(Failure::Local)?;
                (Some(key), None, Some(parsed_rank))
            } else {
                if cluster_key.is_none() && cluster_id.is_none() {
                    return Err(Failure::Local(
                        "必须指定 --path、--cluster-key 或 --cluster-id",
                    ));
                }
                (cluster_key, cluster_id, rank)
            };
            Ok(Command::Inspect {
                workspace_id,
                cluster_key,
                cluster_id,
                rank,
            })
        }
        SimilarMediaCommand::Canonicalize {
            path,
            merge_paths,
            cluster_key,
            cluster_id,
            keep_rank,
            keep_file_id,
            merge_ranks,
            merge_file_ids,
            command_id,
        } => {
            let command_id = command_id_or_new(command_id);
            if let Some(keep_path) = path {
                let (keep_key, parsed_keep_rank) =
                    parse_mounted_path(&keep_path).map_err(Failure::Local)?;
                let expected_keep_size = inspect_local_file_size(&keep_path)?;
                let mut parsed_merge_ranks = Vec::with_capacity(merge_paths.len());
                for lose_path in merge_paths {
                    let (lose_key, lose_rank) =
                        parse_mounted_path(&lose_path).map_err(Failure::Local)?;
                    if lose_key != keep_key {
                        return Err(Failure::Local(
                            "--merge-path 与 --path 必须属于同一个相似簇",
                        ));
                    }
                    parsed_merge_ranks.push(lose_rank);
                }
                Ok(Command::Canonicalize {
                    workspace_id,
                    command_id,
                    cluster_key: Some(keep_key),
                    cluster_id: None,
                    keep_rank: Some(parsed_keep_rank),
                    keep_file_id: None,
                    merge_ranks: parsed_merge_ranks,
                    merge_file_ids: Vec::new(),
                    expected_keep_size,
                })
            } else {
                if cluster_key.is_none() && cluster_id.is_none() {
                    return Err(Failure::Local(
                        "必须指定 --path、--cluster-key 或 --cluster-id",
                    ));
                }
                if keep_rank.is_none() && keep_file_id.is_none() {
                    return Err(Failure::Local("必须指定 --keep-rank 或 --keep-file-id"));
                }
                Ok(Command::Canonicalize {
                    workspace_id,
                    command_id,
                    cluster_key,
                    cluster_id,
                    keep_rank,
                    keep_file_id,
                    merge_ranks,
                    merge_file_ids,
                    expected_keep_size: None,
                })
            }
        }
        SimilarMediaCommand::Ignore {
            path,
            cluster_key,
            cluster_id,
            command_id,
        } => {
            let command_id = command_id_or_new(command_id);
            let (cluster_key, cluster_id) = if let Some(path) = path {
                let (key, _) = parse_mounted_path(&path).map_err(Failure::Local)?;
                (Some(key), None)
            } else {
                if cluster_key.is_none() && cluster_id.is_none() {
                    return Err(Failure::Local(
                        "必须指定 --path、--cluster-key 或 --cluster-id",
                    ));
                }
                (cluster_key, cluster_id)
            };
            Ok(Command::Ignore {
                workspace_id,
                command_id,
                cluster_key,
                cluster_id,
            })
        }
        SimilarMediaCommand::Undo {
            canonicalize_id,
            command_id,
        } => Ok(Command::Undo {
            workspace_id,
            command_id: command_id_or_new(command_id),
            canonicalize_id,
        }),
        SimilarMediaCommand::PurgeTrash {
            canonicalize_id,
            dry_run,
        } => Ok(Command::PurgeCanonicalized {
            workspace_id,
            canonicalize_id,
            dry_run,
        }),
        SimilarMediaCommand::PreviewAuto { limit } => Ok(Command::PreviewAuto {
            workspace_id,
            limit,
        }),
    }
}

pub(super) async fn run<T>(
    client: &ManagementServiceClient<T>,
    args: SimilarMediaArgs,
    default_workspace: Option<String>,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let command = build_command(args, default_workspace)?;
    let json = serde_json::to_vec(&command).map_err(|_| Failure::Local("无法编码相似媒体命令"))?;
    let reply = client
        .similar_media(SimilarMediaInput {
            json,
            ..Default::default()
        })
        .await?
        .into_owned();
    let decoded: Reply =
        serde_json::from_slice(&reply.json).map_err(|_| Failure::Local("相似媒体回执无效"))?;
    output(&decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Cli, Command as RootCommand};

    fn parse_similar(args: &[&str]) -> Command {
        let cli = Cli::try_parse_from(args).expect("CLI args should parse");
        let RootCommand::SimilarMedia(sm) = cli.command else {
            panic!("expected SimilarMedia command");
        };
        build_command(sm, Some("default-ws".into())).expect("build_command should succeed")
    }

    #[test]
    fn cli_supports_both_socket_and_profile_for_all_subcommands() {
        let inspect = parse_similar(&[
            "trove",
            "--profile",
            "nas",
            "similar-media",
            "inspect",
            "--cluster-key",
            "G00012",
            "--rank",
            "2",
        ]);
        assert_eq!(
            inspect,
            Command::Inspect {
                workspace_id: "default-ws".into(),
                cluster_key: Some("G00012".into()),
                cluster_id: None,
                rank: Some(2),
            }
        );

        let purge = parse_similar(&[
            "trove",
            "--socket",
            "/tmp/management.sock",
            "similar-media",
            "purge-trash",
            "--workspace",
            "my-ws",
            "--dry-run",
        ]);
        assert_eq!(
            purge,
            Command::PurgeCanonicalized {
                workspace_id: "my-ws".into(),
                canonicalize_id: None,
                dry_run: true,
            }
        );

        let preview = parse_similar(&[
            "trove",
            "--profile",
            "nas",
            "similar-media",
            "preview-auto",
            "--limit",
            "25",
        ]);
        assert_eq!(
            preview,
            Command::PreviewAuto {
                workspace_id: "default-ws".into(),
                limit: Some(25),
            }
        );
    }

    #[test]
    fn cli_canonicalize_path_extracts_cluster_rank_and_local_file_size() {
        let dir = tempfile::tempdir().unwrap();
        let keep_path = dir.path().join("G00042 #01 [S 1080p Q94] Sample Video.mp4");
        let lose_path = dir.path().join("G00042 #02 [B 720p Q68] Sample Video.mp4");
        let other_cluster_path = dir.path().join("G00099 #02 [B 720p Q68] Other Video.mp4");
        std::fs::write(&keep_path, vec![0u8; 4321]).unwrap();
        std::fs::write(&lose_path, vec![1u8; 1234]).unwrap();

        let cmd_id = uuid::Uuid::now_v7().to_string();
        let cmd = parse_similar(&[
            "trove",
            "--socket",
            "/tmp/management.sock",
            "similar-media",
            "canonicalize",
            "--workspace",
            "ws",
            "--path",
            keep_path.to_str().unwrap(),
            "--merge-path",
            lose_path.to_str().unwrap(),
            "--command-id",
            &cmd_id,
        ]);
        assert_eq!(
            cmd,
            Command::Canonicalize {
                workspace_id: "ws".into(),
                command_id: cmd_id.clone(),
                cluster_key: Some("G00042".into()),
                cluster_id: None,
                keep_rank: Some(1),
                keep_file_id: None,
                merge_ranks: vec![2],
                merge_file_ids: Vec::new(),
                expected_keep_size: Some(4321),
            }
        );

        // Cross-cluster --merge-path fails closed.
        let cli = Cli::try_parse_from([
            "trove",
            "--socket",
            "/tmp/management.sock",
            "similar-media",
            "canonicalize",
            "--workspace",
            "ws",
            "--path",
            keep_path.to_str().unwrap(),
            "--merge-path",
            other_cluster_path.to_str().unwrap(),
        ])
        .unwrap();
        let RootCommand::SimilarMedia(sm) = cli.command else {
            panic!("expected SimilarMedia");
        };
        assert!(build_command(sm, None).is_err());
    }
}
