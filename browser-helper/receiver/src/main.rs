use std::{
    io::{self, Write},
    net::{Ipv4Addr, SocketAddr},
};
use tokio::net::TcpListener;
use trove_browser_helper::{CancellationToken, Config, Receiver, serve};

fn setting(name: &str) -> io::Result<String> {
    std::env::var(name).map_err(|_| io::Error::other(format!("{name} is required")))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let receiver = Receiver::new(Config {
        capture_token: setting("TROVE_BROWSER_CAPTURE_TOKEN")?,
        consumer_token: setting("TROVE_BROWSER_CONSUMER_TOKEN")?,
        extension_origin: setting("TROVE_BROWSER_EXTENSION_ORIGIN")?,
        authorized_until_ms: setting("TROVE_BROWSER_AUTHORIZED_UNTIL_MS")?.parse()?,
    })?;
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 19281))).await?;
    let stop = CancellationToken::new();
    let signal_stop = stop.clone();
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let signal = tokio::spawn(async move {
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
        signal_stop.cancel();
    });
    // The parent may submit a capture or request a graceful shutdown now.
    writeln!(io::stdout().lock(), "ready")?;
    let result = serve(listener, receiver, stop).await;
    signal.abort();
    let _ = signal.await;
    result?;
    Ok(())
}
