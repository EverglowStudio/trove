use crate::{Capture, Error, VERSION};
use serde::Serialize;
use weft_route_client::RouteLease;

/// Encode the concrete browser provider contract. The caller retains the real
/// permit through its entire ingest execution and enforces its context budget.
/// This function neither acquires a route nor invents an invocation identity.
pub fn encode_ingest_context(
    capture: &Capture,
    route: &RouteLease,
    now_ms: u64,
) -> Result<Vec<u8>, Error> {
    // Revalidate both the original envelope budget and its short lifetime.
    capture.encode(now_ms)?;
    route.validate().map_err(|_| Error::Invalid)?;
    if route.plugin_id != format!("trove.{}", capture.provider) {
        return Err(Error::Invalid);
    }
    #[derive(Serialize)]
    struct Context<'a> {
        version: u32,
        capture: &'a Capture,
        route: &'a RouteLease,
    }
    serde_json::to_vec(&Context {
        version: VERSION,
        capture,
        route,
    })
    .map_err(|_| Error::Invalid)
}
