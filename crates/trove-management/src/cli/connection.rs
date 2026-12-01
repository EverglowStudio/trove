use super::Failure;
use clap::Args;
use rustix::fs::{Mode, OFlags, open};
use std::{
    fs::File,
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use trove_management::{api::ManagementServiceClient, remote::RemoteAuthorization};
use weft_core::{client::Client, transport::Transport};

pub(super) const LOCAL_ONLY: Failure =
    Failure::Local("此命令需要本地 --socket（PermissionDenied）");

#[derive(Args)]
pub(super) struct Connection {
    #[arg(
        long,
        conflicts_with = "remote",
        help = "宿主私有 Unix socket；catalog 使用 platform.sock，管理命令使用 management.sock"
    )]
    pub socket: Option<PathBuf>,
    #[arg(long, value_name = "HTTPS_URL", requires_all = ["library_token_file", "management_token_file"],
        help = "NAS Management 的直接 HTTPS 地址")]
    remote: Option<String>,
    #[arg(
        long,
        requires = "remote",
        value_name = "FILE",
        help = "Library bearer 文件（0600）"
    )]
    library_token_file: Option<PathBuf>,
    #[arg(
        long,
        requires = "remote",
        value_name = "FILE",
        help = "Management token 文件（0600）"
    )]
    management_token_file: Option<PathBuf>,
    #[arg(
        long,
        requires = "remote",
        value_name = "PEM",
        help = "仅信任指定 PEM 证书；省略时使用公共 CA 根"
    )]
    trusted_cert_file: Option<PathBuf>,
}

impl Connection {
    pub fn specified(&self) -> bool {
        self.socket.is_some() || self.remote.is_some()
    }

    pub fn local_socket(&self) -> Result<&Path, Failure> {
        self.socket.as_deref().ok_or(LOCAL_ONLY)
    }

    pub fn remote_client(&self) -> Result<ManagementServiceClient<Transport>, Failure> {
        let url = self
            .remote
            .as_deref()
            .ok_or(Failure::Local("缺少 --remote"))?;
        let bearer = self
            .library_token_file
            .as_deref()
            .ok_or(Failure::Local("缺少 --library-token-file"))?;
        let management = self
            .management_token_file
            .as_deref()
            .ok_or(Failure::Local("缺少 --management-token-file"))?;
        let bearer = read_file(bearer, 514, true)?;
        let management =
            RemoteAuthorization::new(&read_file(management, 514, true)?).map_err(Failure::Local)?;
        let certificate = self
            .trusted_cert_file
            .as_deref()
            .map(|path| read_file(path, 64 * 1024, false))
            .transpose()?
            .unwrap_or_default();
        let library = Client::peer(url, &certificate, &bearer)
            .map_err(|_| Failure::Local("HTTPS 地址、信任证书或 Library bearer 无效"))?;
        management.connect(&library).map_err(Failure::Local)
    }
}

fn read_file(path: &Path, limit: u64, private: bool) -> Result<String, Failure> {
    let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK;
    if private {
        flags |= OFlags::NOFOLLOW;
    }
    let fd = open(path, flags, Mode::empty())
        .map_err(|_| Failure::Local("无法打开远程连接所需的文件"))?;
    let file = File::from(fd);
    let metadata = file
        .metadata()
        .map_err(|_| Failure::Local("无法检查远程连接文件"))?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(Failure::Local("远程连接文件必须是大小符合限制的普通文件"));
    }
    if private
        && (metadata.mode() & 0o7777 != 0o600
            || metadata.uid() != rustix::process::geteuid().as_raw())
    {
        return Err(Failure::Local("token 文件必须归当前用户所有且权限为 0600"));
    }
    let mut text = String::new();
    file.take(limit + 1)
        .read_to_string(&mut text)
        .map_err(|_| Failure::Local("无法读取远程连接文件"))?;
    if text.is_empty() || text.len() as u64 > limit {
        return Err(Failure::Local("远程连接文件为空或超出限制"));
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Cli, run};
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn remote_requires_both_files_and_excludes_the_local_socket() {
        let url = ["--remote", "https://127.0.0.1"];
        let library = ["--library-token-file", "library"];
        let management = ["--management-token-file", "management"];
        let socket = ["--socket", "socket"];
        let args = |options: Vec<&str>| {
            Cli::try_parse_from(["trove"].into_iter().chain(options).chain(["job", "list"]))
        };
        assert!(args([url, library, management].concat()).is_ok());
        assert!(args([url, library].concat()).is_err());
        assert!(args([url, management].concat()).is_err());
        assert!(args([url, library, management, socket].concat()).is_err());
        assert!(args([socket, library].concat()).is_err());
        assert!(args(Vec::new()).is_err());
    }

    #[test]
    fn token_reader_checks_the_opened_file_and_exact_mode() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("token");
        std::fs::write(&path, b"sample\r\n").unwrap();
        for mode in [0o400, 0o644, 0o700, 0o4600] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            assert!(read_file(&path, 514, true).is_err());
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(read_file(&path, 514, true).unwrap(), "sample\r\n");
        let link = root.path().join("link");
        symlink(&path, &link).unwrap();
        assert!(read_file(&link, 514, true).is_err());
        assert!(read_file(root.path(), 514, true).is_err());
        assert!(read_file(&path, 1, true).is_err());
    }

    #[tokio::test]
    async fn remote_grant_is_denied_before_reserving_a_file_or_reading_stdin() {
        let root = tempfile::tempdir().unwrap();
        let output = root.path().join("grant");
        let cli = Cli::try_parse_from([
            "trove",
            "--remote",
            "https://127.0.0.1",
            "--library-token-file",
            "absent",
            "--management-token-file",
            "absent",
            "credential",
            "private",
            "issue",
            "--output",
            output.to_str().unwrap(),
        ])
        .unwrap();
        assert!(
            matches!(run(cli).await, Err(Failure::Local(message)) if message.contains("PermissionDenied"))
        );
        assert!(!output.exists());
    }
}
