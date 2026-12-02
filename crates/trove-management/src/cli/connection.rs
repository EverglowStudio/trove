use super::{Failure, output};
use clap::{Args, Subcommand};
use rustix::fs::{Mode, OFlags, open};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use trove_management::{
    api::{ManagementServiceClient, StatusDigestRequest},
    remote::RemoteAuthorization,
};
use weft_core::{client::Client, transport::Transport};

pub(super) const LOCAL_ONLY_MESSAGE: &str =
    "LOCAL_ONLY 此命令需要本地 --socket（PermissionDenied）";
pub(super) const LOCAL_ONLY: Failure = Failure::Local(LOCAL_ONLY_MESSAGE);

#[derive(Args)]
pub(super) struct Connection {
    #[arg(long, conflicts_with_all = ["remote", "profile", "library_token_file", "management_token_file", "trusted_cert_file", "use_system_roots"],
        help = "宿主私有 Unix socket；catalog 使用 platform.sock，管理命令使用 management.sock")]
    pub socket: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        value_name = "NAME",
        help = "读取指定的远程连接配置"
    )]
    profile: Option<String>,
    #[arg(
        long,
        global = true,
        value_name = "PATH",
        help = "默认 ~/.config/trove/remotes.toml"
    )]
    profiles_file: Option<PathBuf>,
    #[arg(
        long,
        value_name = "HTTPS_URL",
        help = "NAS Management 的直接 HTTPS 地址"
    )]
    remote: Option<String>,
    #[arg(long, value_name = "FILE", help = "Library bearer 文件（0600）")]
    library_token_file: Option<PathBuf>,
    #[arg(long, value_name = "FILE", help = "Management token 文件（0600）")]
    management_token_file: Option<PathBuf>,
    #[arg(
        long,
        value_name = "PEM",
        help = "仅信任指定 PEM 证书；省略时使用公共 CA 根"
    )]
    trusted_cert_file: Option<PathBuf>,
    #[arg(
        long,
        conflicts_with = "trusted_cert_file",
        help = "显式使用系统公共 CA 根验证远程 HTTPS 证书"
    )]
    use_system_roots: bool,
}

#[derive(Subcommand)]
pub(super) enum ProfileCommand {
    List,
    Check { name: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profiles {
    profiles: BTreeMap<String, Profile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    remote: String,
    library_token_file: PathBuf,
    management_token_file: PathBuf,
    trusted_cert_file: Option<PathBuf>,
    default_workspace: Option<String>,
}

fn https_url(remote: &str) -> Result<reqwest::Url, Failure> {
    const INVALID: Failure = Failure::Local("配置的远程地址必须为无凭据、查询或片段的 HTTPS URL");
    let url = reqwest::Url::parse(remote).map_err(|_| INVALID)?;
    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(INVALID);
    }
    Ok(url)
}

impl Connection {
    pub(super) fn validate(&self, library_only: bool) -> Result<(), &'static str> {
        if self.profile.is_none() {
            let files = self.library_token_file.is_some()
                || self.management_token_file.is_some()
                || self.trusted_cert_file.is_some()
                || self.use_system_roots;
            if self.remote.is_some() {
                if library_only && self.library_token_file.is_none() {
                    return Err("--remote catalog search requires --library-token-file");
                }
                if !library_only
                    && (self.library_token_file.is_none() || self.management_token_file.is_none())
                {
                    return Err(
                        "--remote requires --library-token-file and --management-token-file",
                    );
                }
            }
            if files && self.remote.is_none() {
                return Err("remote connection files require --remote");
            }
        }
        Ok(())
    }

    pub fn specified(&self) -> bool {
        self.socket.is_some() || self.remote.is_some() || self.profile.is_some()
    }

    pub fn local_socket(&self) -> Result<&Path, Failure> {
        self.socket.as_deref().ok_or(LOCAL_ONLY)
    }

    fn profiles(&self) -> Result<Profiles, Failure> {
        let file = match &self.profiles_file {
            Some(path) => path.clone(),
            None => std::env::var_os("HOME")
                .map(PathBuf::from)
                .ok_or(Failure::Local("缺少 HOME 或 --profiles-file"))?
                .join(".config/trove/remotes.toml"),
        };
        let profiles: Profiles = toml::from_str(&read_file(&file, 64 * 1024, true)?)
            .map_err(|_| Failure::Local("远程配置 TOML 无效或包含未知字段"))?;
        for profile in profiles.profiles.values() {
            https_url(&profile.remote)?;
        }
        Ok(profiles)
    }

    pub(super) fn resolve(&mut self) -> Result<Option<String>, Failure> {
        let Some(name) = self.profile.as_deref() else {
            return Ok(None);
        };
        let profile = self
            .profiles()?
            .profiles
            .remove(name)
            .ok_or(Failure::Local("找不到指定的 profile"))?;
        let base = https_url(&profile.remote)?;
        let url = match self.remote.as_deref() {
            Some(remote) => https_url(remote)?,
            None => base.clone(),
        };
        if url.origin() == base.origin() {
            self.library_token_file
                .get_or_insert(profile.library_token_file);
            self.management_token_file
                .get_or_insert(profile.management_token_file);
            if self.trusted_cert_file.is_none() && !self.use_system_roots {
                self.trusted_cert_file = profile.trusted_cert_file;
            }
        } else if self.library_token_file.is_none()
            || self.management_token_file.is_none()
            || (self.trusted_cert_file.is_none() && !self.use_system_roots)
        {
            return Err(Failure::Local(
                "跨 origin 必须显式指定 --library-token-file、--management-token-file 以及 --trusted-cert-file 或 --use-system-roots",
            ));
        }
        // Use the same URL parser's serialization for comparison and for the transport.
        self.remote = Some(url.into());
        Ok(profile.default_workspace)
    }

    pub(super) async fn profile_command(mut self, cmd: ProfileCommand) -> Result<(), Failure> {
        match cmd {
            ProfileCommand::List => {
                let mut rows = Vec::new();
                for (name, profile) in self.profiles()?.profiles {
                    rows.push(serde_json::json!({
                        "name": name, "remote": profile.remote, "default_workspace": profile.default_workspace,
                        "library_token_file_exists": profile.library_token_file.exists(),
                        "management_token_file_exists": profile.management_token_file.exists(),
                        "trusted_cert_file_exists": profile.trusted_cert_file.is_some_and(|p| p.exists()),
                    }));
                }
                output(&rows)
            }
            ProfileCommand::Check { name } => {
                self.profile = Some(name.clone());
                let result = async {
                    self.resolve()?;
                    let (library, management) = self.remote_clients()?;
                    let status = management
                        .get_status_digest(StatusDigestRequest {
                            limit: 1,
                            ..Default::default()
                        })
                        .await;
                    library.close().await;
                    status.map(|_| ()).map_err(Failure::Remote)
                }
                .await;
                output(
                    &serde_json::json!({"name": name, "remote": self.remote, "ok": result.is_ok()}),
                )?;
                result
            }
        }
    }

    pub fn remote_clients(&self) -> Result<(Client, ManagementServiceClient<Transport>), Failure> {
        let management = self
            .management_token_file
            .as_deref()
            .ok_or(Failure::Local("缺少 --management-token-file"))?;
        let management =
            RemoteAuthorization::new(&read_file(management, 514, true)?).map_err(Failure::Local)?;
        let library = self.remote_library()?;
        let client = management.connect(&library).map_err(Failure::Local)?;
        Ok((library, client))
    }

    pub(super) fn remote_library(&self) -> Result<Client, Failure> {
        let url = self
            .remote
            .as_deref()
            .ok_or(Failure::Local("缺少 --remote"))?;
        let bearer = self
            .library_token_file
            .as_deref()
            .ok_or(Failure::Local("缺少 --library-token-file"))?;
        let bearer = read_file(bearer, 514, true)?;
        let certificate = self
            .trusted_cert_file
            .as_deref()
            .map(|path| {
                if self.profile.is_some() {
                    read_checked(path, 64 * 1024, FileKind::ProfileCertificate)
                } else {
                    read_file(path, 64 * 1024, false)
                }
            })
            .transpose()?
            .unwrap_or_default();
        Client::peer(url, &certificate, &bearer)
            .map_err(|_| Failure::Local("HTTPS 地址、信任证书或 Library bearer 无效"))
    }
}

pub(super) fn read_file(path: &Path, limit: u64, private: bool) -> Result<String, Failure> {
    read_checked(
        path,
        limit,
        if private {
            FileKind::Private
        } else {
            FileKind::Public
        },
    )
}

#[derive(Clone, Copy)]
enum FileKind {
    Private,
    ProfileCertificate,
    Public,
}

fn permitted(kind: FileKind, meta: &std::fs::Metadata, user: u32) -> bool {
    match kind {
        FileKind::Private => meta.uid() == user && meta.mode() & 0o7777 == 0o600,
        FileKind::ProfileCertificate => {
            (meta.uid() == user || meta.uid() == 0) && meta.mode() & 0o022 == 0
        }
        FileKind::Public => true,
    }
}

fn read_checked(path: &Path, limit: u64, kind: FileKind) -> Result<String, Failure> {
    let mut flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK;
    if !matches!(kind, FileKind::Public) {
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
    if !permitted(kind, &metadata, rustix::process::geteuid().as_raw()) {
        return Err(Failure::Local(match kind {
            FileKind::ProfileCertificate => {
                "profile 信任证书必须归当前用户或 root 所有且组和其他用户不可写"
            }
            _ => "token 或配置文件必须归当前用户所有且权限为 0600",
        }));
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

    #[test]
    fn profiles_bind_both_tokens_and_trust_to_the_canonical_https_origin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("remotes.toml");
        std::fs::write(
            &path,
            r#"[profiles.synthetic]
remote = "https://EXAMPLE.invalid:443/base"
library_token_file = "original.library"
management_token_file = "original.management"
trusted_cert_file = "original.pem"
default_workspace = "synthetic.work"
"#,
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let connection = |args: &[&str]| {
            Cli::try_parse_from(
                [
                    "trove",
                    "--profiles-file",
                    path.to_str().unwrap(),
                    "--profile",
                    "synthetic",
                ]
                .into_iter()
                .chain(args.iter().copied())
                .chain(["job", "list"]),
            )
            .unwrap()
            .connection
        };
        let mut same = connection(&[
            "--remote",
            "https://example.invalid/alternate",
            "--library-token-file",
            "new.library",
        ]);
        assert_eq!(same.resolve().unwrap().as_deref(), Some("synthetic.work"));
        assert_eq!(
            same.management_token_file.as_deref(),
            Some(Path::new("original.management"))
        );
        assert_eq!(
            same.trusted_cert_file.as_deref(),
            Some(Path::new("original.pem"))
        );
        assert_eq!(
            same.library_token_file.as_deref(),
            Some(Path::new("new.library"))
        );
        for other in ["https://else.invalid", "https://example.invalid:444"] {
            for arg in [
                &[][..],
                &["--library-token-file", "new.library"],
                &["--management-token-file", "new.management"],
            ] {
                let flags = [&["--remote", other][..], arg].concat();
                assert!(connection(&flags).resolve().is_err());
            }
            let mut flags = vec![
                "--remote",
                other,
                "--library-token-file",
                "new.library",
                "--management-token-file",
                "new.management",
            ];
            assert!(connection(&flags).resolve().is_err());
            let mut system_roots_flags = flags.clone();
            system_roots_flags.push("--use-system-roots");
            let mut system_roots = connection(&system_roots_flags);
            system_roots.resolve().unwrap();
            assert_eq!(system_roots.trusted_cert_file, None);
            flags.extend(["--trusted-cert-file", "new.pem"]);
            let mut different_ca = connection(&flags);
            different_ca.resolve().unwrap();
            assert_eq!(
                different_ca.trusted_cert_file.as_deref(),
                Some(Path::new("new.pem"))
            );
        }
        let metadata = path.metadata().unwrap();
        assert!(!permitted(
            FileKind::Private,
            &metadata,
            metadata.uid().wrapping_add(1)
        ));
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(connection(&[]).resolve().is_err());
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let valid = std::fs::read_to_string(&path).unwrap();
        for field in ["token", "management_token", "unrecognized"] {
            std::fs::write(&path, format!("{valid}{field} = \"synthetic-private\"\n")).unwrap();
            assert!(connection(&[]).resolve().is_err());
        }
        let real = dir.path().join("actual");
        std::fs::rename(&path, &real).unwrap();
        std::fs::write(&real, valid).unwrap();
        symlink(real, &path).unwrap();
        assert!(connection(&[]).resolve().is_err());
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
