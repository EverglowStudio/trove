#[path = "input.rs"]
mod input;
#[path = "seed.rs"]
mod seed;
#[path = "shutdown.rs"]
mod shutdown;

use input::{Control, Input, Media, Mode, Receipt, WORKSPACE};
use std::{fmt, io::Write, path::Path, process::ExitCode, sync::atomic::Ordering};
use trove_core::library::{ItemMutation, ItemRef, Library};
use weft_core::{
    CancellationToken,
    client::Client,
    files::FileStore,
    items::GetItem,
    lan::{AccessConfig, serve_ssh_loopback_service},
    rpc::{self, Handler},
    service::Owner,
};

type Result<T> = std::result::Result<T, Error>;

/// Only fixed diagnostics cross stdout/stderr; underlying errors may contain private paths or URLs.
pub struct Error {
    primary: &'static str,
    cleanup: Vec<&'static str>,
}

impl Error {
    fn new(primary: &'static str) -> Self {
        Self {
            primary,
            cleanup: Vec::new(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.primary)?;
        for error in &self.cleanup {
            write!(f, "; cleanup: {error}")?;
        }
        Ok(())
    }
}

fn finish<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (result, cleanup) {
        (Err(mut primary), Err(cleanup)) => {
            primary.cleanup.push(cleanup.primary);
            primary.cleanup.extend(cleanup.cleanup);
            Err(primary)
        }
        (Ok(_), Err(cleanup)) => Err(cleanup),
        (result, Ok(())) => result,
    }
}

pub fn main() -> ExitCode {
    let result = (|| {
        let mode = input::arguments()?;
        if matches!(mode, Mode::Help) {
            println!(
                "用法：web_library_fixture serve /绝对路径/input.json\n      web_library_fixture replace /绝对路径/root/control.json\n      web_library_fixture restore /绝对路径/root/control.json\n\nserve 创建不存在的私有 root，等待 stdin EOF 或 CtrlC 后完整关闭。\n输入字段：root、originalPath、replacementPath、tokenFile、publicUrl（显式 http://127.0.0.1:loopbackPort 或可信 HTTPS origin）、loopbackPort、mediaType、seekUs。\n原片必须大于8MiB；中央提供真实可播放媒体及 seek，fixture 不生成媒体、不配置 TLS。\n模式/路径以外不接受参数；凭据只从私有文件读取。标准输出只含无 token receipt。"
            );
            return Ok(());
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| Error::new("无法建立 fixture runtime"))?;
        runtime.block_on(async {
            match mode {
                Mode::Serve(path) => {
                    let config: Input = input::read_json(&path)?;
                    config.validate()?;
                    let token = input::read_token(&config.token_file)?;
                    let access =
                        AccessConfig::new(&token).map_err(|_| Error::new("Bearer 配置无效"))?;
                    let shutdown = shutdown::Shutdown::start()?;
                    let result = serve(config, token, access, shutdown.stop.clone()).await;
                    finish(result, shutdown.finish().await)
                }
                Mode::Replace(path) => change(&path, true).await,
                Mode::Restore(path) => change(&path, false).await,
                Mode::Help => Ok(()),
            }
        })
    })();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("web_library_fixture: {error}");
            ExitCode::FAILURE
        }
    }
}

fn check_stop(stop: &CancellationToken) -> Result<()> {
    if stop.is_cancelled() {
        Err(Error::new("fixture 初始化已停止，未发布可运行 receipt"))
    } else {
        Ok(())
    }
}

async fn serve(
    config: Input,
    token: String,
    access: AccessConfig,
    stop: CancellationToken,
) -> Result<()> {
    check_stop(&stop)?;
    config.create_root()?;
    let cas = config.root.join("cas");
    let store = tokio::task::spawn_blocking(move || FileStore::open(cas))
        .await
        .map_err(|_| Error::new("CAS 打开 worker 失败"))?
        .map_err(|_| Error::new("CAS 初始化失败"))?;
    let path = url::Url::from_file_path(config.root.join("library.sqlite"))
        .map_err(|_| Error::new("数据库路径无效"))?;
    let owner = Owner::open(&format!("sqlite://{}?mode=rwc", path.path()))
        .await
        .map_err(|_| Error::new("Owner 初始化失败"))?;
    let result = async {
        // These are clones of one FileStore; neither attachment opens a second writer.
        owner
            .attach_files(store.clone())
            .map_err(|_| Error::new("Owner CAS 接入失败"))?;
        let seeded = seed::initialize(&owner, &config, &stop).await?;
        check_stop(&stop)?;
        let listener =
            tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, config.loopback_port))
                .await
                .map_err(|_| Error::new("认证 loopback 监听失败"))?;
        let loopback_url = format!(
            "http://{}",
            listener
                .local_addr()
                .map_err(|_| Error::new("无法读取实际监听地址"))?
        );
        let mut server = tokio::spawn(serve_ssh_loopback_service(
            listener,
            rpc::service(Handler::for_workspace(
                owner.clone(),
                false,
                "trove",
                WORKSPACE,
            )),
            stop.clone(),
            access.with_workspace_files(store.clone(), owner.clone(), "trove", WORKSPACE),
        ));
        let mut joined = false;
        let result = async {
            let client = Client::authenticated_loopback(&loopback_url, &token)
                .map_err(|_| Error::new("认证 Client 配置失败"))?;
            let verified = seed::verify(&client, &owner, &seeded).await;
            finish(verified, close_client(&client).await)?;
            check_stop(&stop)?;
            let token_file = config.root.join("token");
            input::write_private(&token_file, token.as_bytes())?;
            let control_path = config.root.join("control.json");
            input::write_json(
                &control_path,
                &Control {
                    loopback_url,
                    workspace_id: WORKSPACE.into(),
                    item_id: seeded.item_id.clone(),
                    token_file,
                    original: seeded.original.clone(),
                    replacement: seeded.replacement.clone(),
                },
            )?;
            let executable = std::env::current_exe()
                .map_err(|_| Error::new("无法定位实际 fixture executable"))?;
            let executable = executable
                .to_str()
                .ok_or_else(|| Error::new("executable 路径必须可写为 JSON 字符串"))?;
            let control_path = control_path
                .to_str()
                .ok_or_else(|| Error::new("control 路径必须可写为 JSON 字符串"))?;
            let receipt = Receipt {
                url: config.public_url.clone(),
                workspace_id: WORKSPACE.into(),
                folder_item_id: seeded.folder.clone(),
                media: Media {
                    item_id: seeded.item_id,
                    parent_item_id: seeded.folder,
                    hash: seeded.original.hash,
                    size: seeded.original.size.to_string(),
                    seek_us: config.seek_us.clone(),
                },
                replacement_hash: seeded.replacement.hash,
                replace_command: vec![executable.into(), "replace".into(), control_path.into()],
                restore_command: vec![executable.into(), "restore".into(), control_path.into()],
            };
            let bytes = input::write_json(&config.root.join("receipt.json"), &receipt)?;
            std::io::stdout()
                .write_all(&bytes)
                .and_then(|_| std::io::stdout().flush())
                .map_err(|_| Error::new("receipt 输出失败"))?;
            tokio::select! {
                value = &mut server => { joined = true; server_result(value) },
                _ = stop.cancelled() => Ok(()),
                _ = owner.item_file_worker_failure() => Err(Error::new("Owner 文件 worker 失败")),
            }
        }
        .await;
        // Also join after receipt/verification/output failure; never drop the listener owner.
        stop.cancel();
        let cleanup = if joined {
            Ok(())
        } else {
            server_result(server.await)
        };
        finish(result, cleanup)
    }
    .await;
    stop.cancel();
    finish(
        result,
        owner
            .close()
            .await
            .map_err(|_| Error::new("Owner 关闭失败")),
    )
}

fn server_result(
    result: std::result::Result<std::io::Result<()>, tokio::task::JoinError>,
) -> Result<()> {
    result
        .map_err(|_| Error::new("监听 worker join 失败"))?
        .map_err(|_| Error::new("认证监听服务失败"))
}

async fn close_client(client: &Client) -> Result<()> {
    // HTTP has no remote cleanup acknowledgement; verify the actual local domain instead.
    client.close().await;
    if client.stats.calls.load(Ordering::Relaxed) != 0
        || client.stats.watches.load(Ordering::Relaxed) != 0
        || client.stats.buffered.load(Ordering::Relaxed) != 0
        || !client.stats.closed.load(Ordering::Relaxed)
    {
        return Err(Error::new("Client 本地资源未排空"));
    }
    Ok(())
}

async fn change(path: &Path, replace: bool) -> Result<()> {
    let control: Control = input::read_json(path)?;
    if control.workspace_id != WORKSPACE || control.original.hash == control.replacement.hash {
        return Err(Error::new("control 不属于本 fixture 或缺少不同版本"));
    }
    let token = input::read_token(&control.token_file)?;
    let client = Client::authenticated_loopback(&control.loopback_url, &token)
        .map_err(|_| Error::new("control 认证 loopback 配置无效"))?;
    let result = async {
        let library = Library::new(client.clone(), WORKSPACE);
        // Capture the version before inspecting the file, so any intervening mutation
        // rejects the apply rather than overwriting content inspected at an older version.
        let state = library
            .state()
            .await
            .map_err(|_| Error::new("无法读取 Item 版本"))?;
        let current = client
            .item_get_file_meta(GetItem {
                space: library.space(),
                item_id: control.item_id.clone(),
            })
            .await
            .map_err(|_| Error::new("无法读取待替换 Item"))?;
        if current != control.original && current != control.replacement {
            return Err(Error::new(
                "Item 已变为 fixture 两个版本之外的内容，拒绝覆盖",
            ));
        }
        let desired = if replace {
            &control.replacement
        } else {
            &control.original
        };
        let result = library
            .apply(
                format!("m12-web-{}", uuid::Uuid::now_v7()),
                Some(state.applied_version),
                vec![ItemMutation::SetFile {
                    item: ItemRef::Id(control.item_id),
                    file: desired.clone(),
                }],
            )
            .await
            .map_err(|_| Error::new("真实 Item 替换提交失败"))?;
        seed::committed(&result)?;
        seed::verify_ticket(&client, &control.original).await?;
        seed::verify_ticket(&client, &control.replacement).await?;
        // No credential, mutable receipt reconstruction or guessed endpoint is printed.
        Ok(())
    }
    .await;
    finish(result, close_client(&client).await)
}
