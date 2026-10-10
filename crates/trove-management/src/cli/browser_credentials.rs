use super::{Failure, output};
use trove_management::{
    browser_credentials::{Config, Error, Session},
    rpc::UnixClient,
};

pub(super) async fn run(
    client: UnixClient,
    account_id: String,
    extension_origin: String,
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
    let observed = async {
        let connection = tokio::select! { biased;
            _ = interrupt.recv() => return Ok(()),
            _ = terminate.recv() => return Ok(()),
            value = session.connection() => value.map_err(Failure::Browser)?,
        };
        // This explicit startup response is the only output containing the short-lived token.
        output(&serde_json::json!({
            "event":"browser_credential_connection", "endpoint":connection.endpoint,
            "capture_token":connection.capture_token, "expires_at_ms":connection.expires_at_ms,
            "target":connection.target, "authenticated":false,
        }))?;
        eprintln!("在 X 页面打开 Trove Browser Helper，连接后点击“更新此站登录”。保存不代表认证通过；Ctrl-C 正常关闭。");
        let mut states = session.states();
        let mut last = None;
        loop {
            let state = states.borrow_and_update().clone();
            if state.receipt != last {
                if let Some(receipt) = &state.receipt {
                    output(&serde_json::json!({"event":"browser_credential_receipt", "receipt":receipt,
                        "authenticated":false}))?;
                }
                last = state.receipt;
            }
            if state.closed { return Ok(()); }
            tokio::select! { biased;
                _ = interrupt.recv() => return Ok(()),
                _ = terminate.recv() => return Ok(()),
                result = states.changed() => {
                    result.map_err(|_| Failure::Local("登录更新状态观察已结束"))?;
                }
            }
        }
    }.await;
    // Always join, including output failure or cancelled observation.
    let closed = session.close().await.map_err(Failure::Browser);
    let result = match (observed, closed) {
        (Ok(()), value) | (value, Ok(())) => value,
        (Err(cause), Err(cleanup)) => Err(Failure::Cleanup {
            cause: Box::new(cause),
            cleanup: Box::new(cleanup),
        }),
    };
    if result.is_ok() {
        output(&serde_json::json!({"event":"browser_credential_closed", "closed":true}))?;
    }
    result
}

pub(super) fn report(error: &Error) {
    match error {
        Error::Cleanup { cause, cleanup } => {
            eprintln!("primary:");
            report(cause);
            eprintln!("cleanup:");
            report(cleanup);
        }
        _ => eprintln!("登录更新失败；code={:?}", error.code()),
    }
}
