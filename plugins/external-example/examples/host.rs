//! Public host registration and transport consumption; no product persistence.

use std::{
    io::{self, Read},
    path::PathBuf,
    time::Duration,
};

use weft_external_example::{ARTIFACT, PLUGIN_ID};
use weft_plugin_host::{Attempt, Host, Registration};
use weft_plugin_sdk::{DiscoverRequest, ReadRequest, ResolveRequest};
use weft_route_client::RouteLease;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    if arguments.len() != 3 {
        return Err(
            io::Error::other("usage: host PLUGIN_EXECUTABLE CONTEXT_JSON TARGET_ID").into(),
        );
    }
    let executable = std::fs::canonicalize(PathBuf::from(&arguments[0]))?;
    let mut context = Vec::new();
    std::fs::File::open(&arguments[1])?
        .take(16 * 1024 + 1)
        .read_to_end(&mut context)?;
    if context.len() > 16 * 1024 {
        return Err(io::Error::other("context exceeds 16 KiB").into());
    }
    let target = arguments[2]
        .to_str()
        .ok_or_else(|| io::Error::other("target must be UTF-8"))?;
    let host = Host::new();
    let result = consume(&host, executable, context, target).await;
    // Always await shutdown, including after a request or admission failure.
    let closed = host.close().await;
    result?;
    closed?;
    Ok(())
}

async fn consume(
    host: &Host,
    executable: PathBuf,
    context: Vec<u8>,
    target: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let value: serde_json::Value = serde_json::from_slice(&context)?;
    let route: RouteLease = serde_json::from_value(value["route"].clone())?;
    route.validate()?;
    if route.plugin_id != PLUGIN_ID {
        return Err(io::Error::other("route lease belongs to another provider").into());
    }
    let attempt = Attempt::new(route.request_id, route.attempt)?;
    let plugin = host
        .register(Registration::executable(PLUGIN_ID, ARTIFACT, executable))
        .await?;
    let page = plugin
        .discover(
            &attempt,
            DiscoverRequest {
                target: "root".into(),
                page_size: 128,
                context: context.clone(),
                ..Default::default()
            },
            Duration::from_secs(30),
        )
        .await?;
    println!(
        "first page: {} entries; more: {}",
        page.targets.len(),
        !page.next_cursor.is_empty()
    );
    let resolved = plugin
        .resolve(
            &attempt,
            ResolveRequest {
                target: target.into(),
                context: context.clone(),
                ..Default::default()
            },
            Duration::from_secs(30),
        )
        .await?;
    let mut stream = plugin.read(
        &attempt,
        ReadRequest {
            target: resolved.target,
            context,
            ..Default::default()
        },
        Duration::from_secs(120),
    )?;
    let mut bytes = 0_u64;
    while let Some(frame) = stream.message().await? {
        bytes += frame.data.len() as u64;
        // Consume bytes here. Completion is not a durable ingest/CAS receipt.
    }
    println!("transport complete: {bytes} bytes");
    Ok(())
}
