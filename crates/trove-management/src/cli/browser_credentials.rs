use super::{Failure, output};
use trove_management::{
    browser_credentials::{Error, NativeConfig, refresh_native},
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
