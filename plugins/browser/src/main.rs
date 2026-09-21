use std::{io, os::unix::fs::PermissionsExt};
use tokio::net::UnixListener;
use trove_plugin_browser::BrowserPlugin;
use weft_plugin_sdk::{CancellationToken, PROTOCOL_VERSION, Server};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        != Some(PROTOCOL_VERSION)
    {
        return Err(io::Error::other("WEFT_PLUGIN_PROTOCOL_VERSION must match the SDK").into());
    }
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET")
        .ok_or_else(|| io::Error::other("WEFT_PLUGIN_SOCKET is required"))?;
    let artifact = option_env!("TROVE_BROWSER_ARTIFACT").ok_or_else(|| {
        io::Error::other("build with an immutable TROVE_BROWSER_ARTIFACT identifier")
    })?;
    let server = Server::new(BrowserPlugin::new(artifact)?)?;
    // The host owns the socket directory. Existing paths are never unlinked here.
    let listener = UnixListener::bind(&socket)?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
    let stop = CancellationToken::new();
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signal_stop = stop.clone();
    let signal = tokio::spawn(async move {
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
        signal_stop.cancel();
    });
    let result = server.serve(listener, stop).await;
    signal.abort();
    let _ = signal.await;
    result?;
    Ok(())
}
