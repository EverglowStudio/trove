//! Durable, provider-independent observation and checkpoint publication.
//!
//! Prepare only freezes verified materials. Commit owns weft-ingest publication, saves
//! the original target proofs, then atomically advances the selected heads.
mod archive;
mod context;
#[cfg(test)]
#[path = "../tests/scan_store/mod.rs"]
mod contracts;
pub(crate) mod entities;
mod evidence;
mod offline;
mod persistence;
mod publication;
pub(crate) mod schema;
mod steps;
mod types;
pub(crate) mod wire;

pub(crate) use context::{InvocationContext, ScanControl};
pub(crate) use offline::{check_offline, check_recoverable, recover_in_transaction};
pub(crate) use persistence::{guard_binding, guard_heads, load_run, run_heads, snapshot};
pub(crate) use publication::{publication_scope, publish};
pub use types::*;

use crate::{Error, ManagementStore, Result, store};
use protocol::*;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::{Expr, ExprTrait},
};
use serde::{Serialize, de::DeserializeOwned};
use trove_integration_protocol as protocol;

// The existing product scan budgets. Wire/page budgets come from the protocol.
pub const MAX_FULL_SCANS: u64 = 4096;
pub const MAX_SCAN_PAGES: u64 = 10_000;
pub const MAX_SCAN_RECORDS: u64 = 1_000_000;

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    protocol::encode_bounded(value, MAX_PAYLOAD_BYTES).map_err(Error::from)
}
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_PAYLOAD_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}
fn digest(value: &impl Serialize) -> Result<String> {
    Ok(hex(&protocol::digest(value)?))
}
fn hex(value: &Digest) -> String {
    value.to_hex()
}
fn unhex(value: &str) -> Result<Digest> {
    Digest::from_hex(value).map_err(|_| Error::Schema)
}
fn number(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Capacity)
}
fn page_limit(limit: u16) -> Result<u64> {
    if limit == 0 || usize::from(limit) > MAX_PAGE_ROWS {
        return Err(Error::Invalid("scan page limit"));
    }
    Ok(u64::from(limit))
}
fn page_key(key: &PageKey) -> Result<String> {
    digest(key)
}
fn format_key(format: &Format) -> Result<String> {
    String::from_utf8(encode(format)?).map_err(|_| Error::Schema)
}
fn state_part(part: &StatePart) -> Result<()> {
    part.validate(part.scope).map_err(Error::from)
}

fn bounded_rows<T: Serialize>(mut rows: Vec<T>) -> Result<Vec<T>> {
    loop {
        match encode(&rows) {
            Ok(_) => return Ok(rows),
            Err(error) if rows.len() <= 1 => return Err(error),
            Err(_) => {
                rows.pop();
            }
        }
    }
}
