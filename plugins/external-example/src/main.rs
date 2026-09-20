use std::{io, os::unix::fs::PermissionsExt};

use tokio::net::UnixListener;
use weft_external_example::HttpDirectory;
use weft_plugin_sdk::{CancellationToken, PROTOCOL_VERSION, Server};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        != Some(PROTOCOL_VERSION)
    {
        return Err(io::Error::other("WEFT_PLUGIN_PROTOCOL_VERSION must match the SDK").into());
    }
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET")
        .ok_or_else(|| io::Error::other("WEFT_PLUGIN_SOCKET is required"))?;
    let server = Server::new(HttpDirectory)?;
    // The host owns the private directory. Never unlink an existing socket.
    let listener = UnixListener::bind(&socket)?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
    server.serve(listener, CancellationToken::new()).await?;
    Ok(())
}
