//! Paired processing uses verified NAS Range reads and an ephemeral Mac workspace.
//! Only the requesting NAS publishes the returned bytes into its durable job.
mod client;
mod server;
pub(crate) use client::{Candidate, ProcessingPeer};
pub use server::ProcessingWorker;

#[allow(clippy::all)]
mod wire {
    include!(concat!(env!("OUT_DIR"), "/processing_modules.rs"));
}
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use trove_core::library::remux::VideoSourceRequest;
use weft_core::{
    ConnectError,
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey},
};
use weft_media_derive::{CasSource, Container, DerivationReport, Operation, ToolPaths};
use wire::trove::processing::v1 as api;

// Keep each encoded response frame within the ordinary paired client's 70,000-byte message budget.
const CHUNK: usize = 64 * 1024;
const PEER_DEADLINE: Duration = Duration::from_secs(10);
fn rpc_io(_: std::io::Error) -> ConnectError {
    ConnectError::internal("processing scratch I/O")
}
fn check_report(
    report: &DerivationReport,
    source: &VideoSourceRequest,
    streams: &[u32],
) -> Result<(), ConnectError> {
    let request = &report.request;
    request
        .validate()
        .map_err(|_| ConnectError::data_loss("invalid rendered recipe"))?;
    let expected = Operation::Remux {
        container: Container::Mp4,
        streams: streams.to_vec(),
    };
    if request.source.hash != source.expected.hash
        || request.source.version != source.expected.hash
        || request.source.size != source.expected.size
        || request.operation != expected
        || request
            .key()
            .map_err(|_| ConnectError::data_loss("rendered recipe key"))?
            != report.key
        || report.output_size == 0
        || report.output_size > request.operation.output_limit()
        || blake3::Hash::from_hex(&report.output_hash).is_err()
    {
        return Err(ConnectError::data_loss(
            "rendered output does not match its source and streams",
        ));
    }
    Ok(())
}
