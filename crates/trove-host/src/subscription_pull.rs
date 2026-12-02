//! An assigned Mac pulls NAS subscriptions. Control messages and CAS reads
//! use two explicitly configured, authenticated HTTPS peers.
mod client;
mod receiver;
mod worker;
pub use client::{Assignment, PullClient};
pub use receiver::Receiver;
pub use worker::Worker;

use connectrpc::ConnectError;
use serde::{Serialize, de::DeserializeOwned};
use std::time::Duration;
use weft_core::{client::Client, items::ItemSpaceKey, peer::PeerScope};
use weft_ingest::jobs::JobKey;

#[allow(clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/subscription_pull_modules.rs"));
}
use proto::trove::subscription::pull::v1 as wire;

const AUTH: &str = "x-trove-subscription-pull";
const CLAIM: &str = "x-trove-subscription-lease";
const CONTROL_LIMIT: usize = weft_core::items::MAX_ITEM_MESSAGE;
const RPC_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveryAck {
    command_id: String,
    target_key: String,
    receipt: Option<weft_ingest::jobs::PublicationReceipt>,
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ConnectError> {
    let bytes = serde_json::to_vec(value).map_err(|_| ConnectError::internal("pull encoding"))?;
    if bytes.len() > CONTROL_LIMIT {
        return Err(ConnectError::resource_exhausted(
            "pull message exceeds limit",
        ));
    }
    Ok(bytes)
}
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ConnectError> {
    if bytes.len() > CONTROL_LIMIT {
        return Err(ConnectError::resource_exhausted(
            "pull message exceeds limit",
        ));
    }
    serde_json::from_slice(bytes)
        .map_err(|_| ConnectError::invalid_argument("invalid pull message"))
}

fn secret(value: &str) -> Result<http::HeaderValue, ConnectError> {
    weft_core::lan::AccessConfig::new(value)?;
    let value = value
        .strip_suffix("\r\n")
        .or_else(|| value.strip_suffix('\n'))
        .unwrap_or(value);
    let mut header = http::HeaderValue::from_str(value)
        .map_err(|_| ConnectError::invalid_argument("invalid pull capability"))?;
    header.set_sensitive(true);
    Ok(header)
}
fn https(
    client: &Client,
) -> Result<
    (
        weft_core::transport::Transport,
        connectrpc::client::ClientConfig,
    ),
    ConnectError,
> {
    client
        .connection()
        .filter(|(_, c)| {
            c.base_uri().scheme_str() == Some("https")
                && c.default_headers()
                    .contains_key(http::header::AUTHORIZATION)
                && !c.default_headers().contains_key("x-weft-pair")
                && !c.default_headers().contains_key("x-weft-remote")
        })
        .ok_or_else(|| ConnectError::invalid_argument("authenticated direct HTTPS peer required"))
}
async fn identify(peer: &Client, workspace: &str, node: &str) -> Result<(), ConnectError> {
    let id = tokio::time::timeout(
        RPC_TIMEOUT,
        peer.peer_identity(PeerScope {
            app_id: "trove".into(),
            workspace_id: workspace.into(),
        }),
    )
    .await
    .map_err(|_| ConnectError::deadline_exceeded("subscription peer identity deadline"))??;
    if id.workspace_id != workspace || id.app_id != "trove" || id.node_id != node {
        return Err(ConnectError::permission_denied(
            "subscription peer identity mismatch",
        ));
    }
    Ok(())
}
fn delivery_id(job: &JobKey, key: &str) -> String {
    let mut hash = blake3::Hasher::new_derive_key("trove.subscription.pull.file.v1");
    hash.update(job.command_id.as_bytes());
    hash.update(key.as_bytes());
    let bytes = hash.finalize();
    uuid::Builder::from_custom_bytes(bytes.as_bytes()[..16].try_into().expect("16 bytes"))
        .into_uuid()
        .to_string()
}
