use super::{Failure, output};
use std::{
    future::Future,
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use trove_browser_contract::{CredentialRefreshOutcome, CredentialRefreshReceipt};
use trove_management::{
    browser_credentials::{Config, Error, NativeConfig, Session, refresh_native},
    rpc::UnixClient,
};

pub(super) async fn run(client: UnixClient, config: NativeConfig) -> Result<(), Failure> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| Failure::Local("无法监听中断"))?;
    let mut terminate =
        signal(SignalKind::terminate()).map_err(|_| Failure::Local("无法监听终止请求"))?;
    let stop = tokio_util::sync::CancellationToken::new();
    let operation = refresh_native(&client, config, &stop);
    tokio::pin!(operation);
    let result = tokio::select! { biased;
        result = &mut operation => result,
        _ = interrupt.recv() => { stop.cancel(); operation.await },
        _ = terminate.recv() => { stop.cancel(); operation.await },
    };
    let receipt = result.map_err(Failure::Browser)?;
    output(
        &serde_json::json!({"event":"browser_credential_receipt", "receipt":receipt,
        "authenticated":false}),
    )?;
    if !matches!(
        receipt.outcome,
        trove_browser_contract::CredentialRefreshOutcome::Updated { .. }
    ) {
        return Err(Failure::Local(
            "登录更新未确认成功；查看原回执，不自动重试。保存不代表认证通过",
        ));
    }
    Ok(())
}

pub(super) fn connection_path(value: &str) -> Result<PathBuf, &'static str> {
    let path = PathBuf::from(value);
    if !path.is_absolute() {
        return Err("连接码文件必须使用绝对路径");
    }
    Ok(path)
}

pub(super) async fn run_manual(
    client: UnixClient,
    account_id: String,
    extension_origin: String,
    connection_file: PathBuf,
) -> Result<(), Failure> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt =
        signal(SignalKind::interrupt()).map_err(|_| Failure::Local("无法监听中断"))?;
    let mut terminate =
        signal(SignalKind::terminate()).map_err(|_| Failure::Local("无法监听终止请求"))?;
    let session = Session::start(
        client,
        Config {
            account_id,
            extension_origin,
            listen: ([127, 0, 0, 1], 19281).into(),
        },
    );
    let shutdown = async {
        let signal = tokio::select! {
            signal = interrupt.recv() => signal,
            signal = terminate.recv() => signal,
        };
        signal.ok_or(Failure::Local("信号观察已结束"))
    };
    manual_session(&session, &connection_file, shutdown, &mut std::io::stdout()).await
}

async fn manual_session(
    session: &Session,
    connection_file: &Path,
    shutdown: impl Future<Output = Result<(), Failure>>,
    out: &mut impl Write,
) -> Result<(), Failure> {
    tokio::pin!(shutdown);
    let mut emitted = false;
    let primary = async {
        let connection = tokio::select! {
            biased;
            signal = &mut shutdown => { signal?; return Ok(()); },
            connection = session.connection() => connection.map_err(Failure::Browser)?,
        };
        write_connection(connection_file, &connection.capture_token)?;
        manual_output(
            out,
            &serde_json::json!({
                "event":"browser_credential_manual_ready",
                "endpoint":connection.endpoint,
                "account_id":connection.target.account_id,
                "expires_at_ms":connection.expires_at_ms
            }),
        )?;
        let mut states = session.states();
        loop {
            let snapshot = states.borrow_and_update().clone();
            terminal_receipt(out, snapshot.receipt.as_ref(), &mut emitted)?;
            if snapshot.closed {
                break;
            }
            // A terminal receipt stays queryable until an explicit signal or
            // the original Session deadline closes the listener.
            tokio::select! {
                biased;
                signal = &mut shutdown => { signal?; break; },
                changed = states.changed() => {
                    changed.map_err(|_| Failure::Local("登录接收状态流提前结束"))?;
                },
            }
        }
        Ok(())
    }
    .await;
    // All post-start paths join the original Session, including file/output
    // errors and interruption while Management owns a claimed write.
    let cleanup = session.close().await.map_err(Failure::Browser);
    let snapshot = session.snapshot();
    let primary =
        primary.and_then(|()| terminal_receipt(out, snapshot.receipt.as_ref(), &mut emitted));
    combine(primary, cleanup)?;
    if !snapshot
        .receipt
        .is_some_and(|receipt| matches!(receipt.outcome, CredentialRefreshOutcome::Updated { .. }))
    {
        return Err(Failure::Local(
            "登录更新未确认成功；查看原回执，不自动重试。保存不代表认证通过",
        ));
    }
    Ok(())
}

fn write_connection(path: &Path, token: &str) -> Result<(), Failure> {
    if !path.is_absolute() {
        return Err(Failure::Local("连接码文件必须使用绝对路径"));
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| Failure::Local("无法新建连接码文件；不会覆盖已有文件"))?;
    writeln!(file, "{token}")
        .and_then(|()| file.flush())
        .map_err(|_| Failure::Local("无法写入连接码文件"))
}

fn manual_output(out: &mut impl Write, value: &impl serde::Serialize) -> Result<(), Failure> {
    serde_json::to_writer(&mut *out, value).map_err(|_| Failure::Local("无法输出 JSON"))?;
    writeln!(out)
        .and_then(|()| out.flush())
        .map_err(|_| Failure::Local("无法输出结果"))
}

fn terminal_receipt(
    out: &mut impl Write,
    receipt: Option<&CredentialRefreshReceipt>,
    emitted: &mut bool,
) -> Result<(), Failure> {
    if !*emitted
        && let Some(receipt) = receipt
        && !matches!(
            receipt.outcome,
            CredentialRefreshOutcome::Accepted | CredentialRefreshOutcome::Writing
        )
    {
        manual_output(
            out,
            &serde_json::json!({
                "event":"browser_credential_receipt", "receipt":receipt, "authenticated":false
            }),
        )?;
        *emitted = true;
    }
    Ok(())
}

fn combine(primary: Result<(), Failure>, cleanup: Result<(), Failure>) -> Result<(), Failure> {
    match (primary, cleanup) {
        (Err(cause), Err(cleanup)) => Err(Failure::Cleanup {
            cause: Box::new(cause),
            cleanup: Box::new(cleanup),
        }),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

pub(super) fn report(error: &Error) {
    match error {
        Error::Cleanup { cause, cleanup } => {
            eprintln!("primary:");
            report(cause);
            eprintln!("cleanup:");
            report(cleanup);
        }
        _ => eprintln!("{}", failure_line(error)),
    }
}

fn failure_line(error: &Error) -> String {
    // Only closed categories reach stderr; nested transport text can contain secrets.
    let source = match error {
        Error::Native(code) => format!("native.{code}"),
        Error::Rpc(_) => "management_rpc".into(),
        Error::Invalid(_) => "validation".into(),
        Error::Receiver(_) => "receiver".into(),
        Error::Io(_) => "io".into(),
        Error::Task(_) | Error::TaskLost => "task".into(),
        Error::Cleanup { .. } => "cleanup".into(),
    };
    format!("登录更新失败；code={:?}; source={source}", error.code())
}

#[cfg(test)]
#[path = "../../tests/browser_rule_support/provider.rs"]
mod manual_provider;
#[cfg(test)]
#[path = "../../tests/browser_rule_support/rules.rs"]
mod manual_rules;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use trove_browser_helper::native::Error as NativeError;

    #[test]
    fn native_failure_keeps_its_closed_code() {
        assert_eq!(
            failure_line(&Error::Native(NativeError::CaptureFailed)),
            "登录更新失败；code=Unavailable; source=native.capture_failed"
        );
        assert_eq!(
            failure_line(&Error::Native(NativeError::PermissionRequired)),
            "登录更新失败；code=PermissionDenied; source=native.permission_required"
        );
    }

    #[test]
    fn transport_and_validation_messages_are_redacted() {
        let rpc = Error::Rpc(Arc::new(connectrpc::ConnectError::unavailable(
            "private transport body",
        )));
        assert_eq!(
            failure_line(&rpc),
            "登录更新失败；code=Unavailable; source=management_rpc"
        );
        assert_eq!(
            failure_line(&Error::Invalid("private input")),
            "登录更新失败；code=InvalidArgument; source=validation"
        );
        assert_eq!(
            failure_line(&Error::Io(Arc::new(std::io::Error::other("private path")))),
            "登录更新失败；code=Internal; source=io"
        );
    }

    #[test]
    fn manual_connection_file_is_private_and_never_overwrites() {
        use std::os::unix::fs::PermissionsExt;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("connection");
        let token = "a".repeat(32);
        write_connection(&path, &token).unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            format!("{token}\n").as_bytes()
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o077,
            0
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(write_connection(&path, &"b".repeat(32)).is_err());
        assert_eq!(
            std::fs::read(&path).unwrap(),
            format!("{token}\n").as_bytes()
        );
    }

    #[test]
    fn manual_cleanup_keeps_both_failures() {
        let result = combine(
            Err(Failure::Local("output failed")),
            Err(Failure::Browser(Error::Invalid("close failed"))),
        );
        let Err(Failure::Cleanup { cause, cleanup }) = result else {
            panic!("both failures must survive");
        };
        assert!(matches!(*cause, Failure::Local("output failed")));
        assert!(matches!(
            *cleanup,
            Failure::Browser(Error::Invalid("close failed"))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn manual_real_session_keeps_receipt_and_joins_file_and_output_failures() {
        use serde_json::{Value, json};
        use std::time::Duration;
        use tokio::{io::AsyncBufReadExt, net::UnixListener};
        use tokio_util::sync::CancellationToken;
        use trove_management::{Management, ManagementStore, api, rpc};
        use weft_core::{files::FileStore, managed_files::ManagedFiles};
        use weft_host_logging::Logging;
        use weft_ingest::{Config as IngestConfig, IngestRuntime};
        use weft_plugin_host::Host;
        use weft_storage::Store;

        const LIMIT: Duration = Duration::from_secs(5);
        const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let root = tempfile::Builder::new()
            .prefix("manual-")
            .tempdir_in("/tmp")
            .unwrap();
        let platform = Arc::new(Store::open("sqlite::memory:").await.unwrap());
        let store = ManagementStore::open(&platform).await.unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.path().join("staging"),
                IngestConfig {
                    provider_capacity: Default::default(),
                    lease_ms: 3000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 4 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let host = Arc::new(Host::new());
        let logging = Arc::new(Logging::open(root.path().join("logs"), "off").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        );
        let account = api::Account {
            id: uuid::Uuid::now_v7().to_string(),
            provider: "trove.alpha".into(),
            remote_id: "manual-fixture".into(),
            label: "Manual fixture".into(),
            enabled: true,
            ..Default::default()
        };
        management
            .store
            .mutate(api::Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                record: Some(api::Record {
                    value: Some(api::record::Value::Account(account.clone().into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        // Reuse the original in-process SDK fixture; no new launcher or Owner.
        let provider = manual_provider::Registered::start(
            &management,
            root.path(),
            "trove.alpha",
            "manual-v1",
            Some(manual_rules::declaration("trove.alpha")),
        )
        .await;
        let socket = root.path().join("management.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let transport_stop = CancellationToken::new();
        let server = tokio::spawn(rpc::serve_local(
            management.clone(),
            listener,
            transport_stop.clone(),
        ));
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(LIMIT)
            .build()
            .unwrap();

        for case in 0..5 {
            let session = Session::start(
                rpc::connect(&socket).await.unwrap(),
                Config {
                    account_id: account.id.clone(),
                    extension_origin: ORIGIN.into(),
                    listen: ([127, 0, 0, 1], 0).into(),
                },
            );
            let connection = tokio::time::timeout(LIMIT, session.connection())
                .await
                .unwrap()
                .unwrap();
            let path = root.path().join(format!("connection-{case}"));
            if case == 0 {
                std::fs::write(&path, b"existing").unwrap();
                let mut out = Vec::new();
                let result = tokio::time::timeout(
                    LIMIT,
                    manual_session(&session, &path, std::future::pending(), &mut out),
                )
                .await
                .unwrap();
                assert!(result.is_err());
                assert!(out.is_empty());
                assert_eq!(std::fs::read(&path).unwrap(), b"existing");
            } else if case == 1 {
                let output_path = root.path().join("read-only-output");
                std::fs::write(&output_path, b"").unwrap();
                let mut read_only = std::fs::File::open(output_path).unwrap();
                let result = tokio::time::timeout(
                    LIMIT,
                    manual_session(&session, &path, std::future::pending(), &mut read_only),
                )
                .await
                .unwrap();
                assert!(matches!(result, Err(Failure::Local("无法输出 JSON"))));
            } else if case == 4 {
                let mut out = Vec::new();
                let result = tokio::time::timeout(
                    LIMIT,
                    manual_session(&session, &path, std::future::ready(Ok(())), &mut out),
                )
                .await
                .unwrap();
                assert!(matches!(result, Err(Failure::Local(_))));
                assert!(out.is_empty());
                assert!(!path.exists());
                assert!(session.snapshot().receipt.is_none());
            } else {
                let fail_receipt = case == 3;
                let (writer, reader) = std::os::unix::net::UnixStream::pair().unwrap();
                reader.set_nonblocking(true).unwrap();
                let mut reader =
                    tokio::io::BufReader::new(tokio::net::UnixStream::from_std(reader).unwrap());
                let (stop, stopped) = tokio::sync::oneshot::channel();
                let running = session.clone();
                let input_path = path.clone();
                let mut task = tokio::spawn(async move {
                    let mut writer = writer;
                    manual_session(
                        &running,
                        &input_path,
                        async {
                            stopped
                                .await
                                .map_err(|_| Failure::Local("fixture signal lost"))
                        },
                        &mut writer,
                    )
                    .await
                });
                let mut ready_line = String::new();
                tokio::time::timeout(LIMIT, reader.read_line(&mut ready_line))
                    .await
                    .unwrap()
                    .unwrap();
                let ready: Value = serde_json::from_str(&ready_line).unwrap();
                assert_eq!(
                    ready,
                    json!({
                        "event":"browser_credential_manual_ready", "endpoint":connection.endpoint,
                        "account_id":account.id, "expires_at_ms":connection.expires_at_ms
                    })
                );
                assert!(!ready_line.contains(&connection.capture_token));
                let mut reader = Some(reader);
                if fail_receipt {
                    drop(reader.take());
                }
                let mut request = manual_rules::envelope(
                    "trove.alpha",
                    "manual-v1",
                    json!({
                        "cookie":format!("auth_token=synthetic-{case}"), "user_agent":"Synthetic UA"
                    }),
                );
                request["session_id"] = json!(connection.target.session_id);
                let response = http
                    .post(format!("{}/v1/browser/credentials", connection.endpoint))
                    .bearer_auth(&connection.capture_token)
                    .header("origin", ORIGIN)
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&request).unwrap())
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), reqwest::StatusCode::ACCEPTED);
                drop(response);
                if fail_receipt {
                    assert!(matches!(
                        tokio::time::timeout(LIMIT, task).await.unwrap().unwrap(),
                        Err(Failure::Local("无法输出 JSON"))
                    ));
                } else {
                    let mut receipt_line = String::new();
                    tokio::time::timeout(
                        LIMIT,
                        reader.as_mut().unwrap().read_line(&mut receipt_line),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    let receipt: Value = serde_json::from_str(&receipt_line).unwrap();
                    assert_eq!(receipt["event"], "browser_credential_receipt");
                    assert_eq!(receipt["authenticated"], false);
                    assert_eq!(receipt["receipt"]["outcome"]["state"], "updated");
                    for secret in [
                        connection.capture_token.as_str(),
                        "synthetic-2",
                        "Synthetic UA",
                    ] {
                        assert!(!receipt_line.contains(secret));
                    }
                    assert!(
                        tokio::time::timeout(Duration::from_millis(100), &mut task)
                            .await
                            .is_err()
                    );
                    let response = http
                        .get(format!(
                            "{}/v1/browser/credentials/{}",
                            connection.endpoint,
                            request["request_id"].as_str().unwrap()
                        ))
                        .bearer_auth(&connection.capture_token)
                        .header("origin", ORIGIN)
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(response.status(), reqwest::StatusCode::OK);
                    let actual: Value =
                        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
                    assert_eq!(actual, receipt["receipt"]);
                    stop.send(()).unwrap();
                    tokio::time::timeout(LIMIT, task)
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                }
            }
            assert!(session.snapshot().closed);
            assert!(!session.snapshot().accepting);
            if (1..=3).contains(&case) {
                assert_eq!(
                    std::fs::read(&path).unwrap(),
                    format!("{}\n", connection.capture_token).as_bytes()
                );
            }
            if (2..=3).contains(&case) {
                assert!(matches!(
                    session.snapshot().receipt.unwrap().outcome,
                    CredentialRefreshOutcome::Updated { .. }
                ));
                let status = management
                    .store
                    .credential_state(&account.id)
                    .await
                    .unwrap();
                assert_eq!(status.revision, (case - 1) as u64);
            }
            assert!(
                http.get(format!(
                    "{}/v1/browser/credential-target",
                    connection.endpoint
                ))
                .bearer_auth(&connection.capture_token)
                .header("origin", ORIGIN)
                .send()
                .await
                .is_err()
            );
        }
        transport_stop.cancel();
        tokio::time::timeout(LIMIT, server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        management.close().await.unwrap();
        host.close().await.unwrap();
        provider.close().await;
        files.close().await.unwrap();
        logging.close().await.unwrap();
        drop(management);
        drop(ingest);
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        root.close().unwrap();
    }
}
