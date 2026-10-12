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
        Error::Task(_) => "task".into(),
        Error::Cleanup { .. } => "cleanup".into(),
    };
    format!("登录更新失败；code={:?}; source={source}", error.code())
}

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
}
