//! Route-lease helpers for anonymous and account-bound integration actions.
//!
//! Trust boundary in Weft's local plugin transport:
//! - On the host side (`feature = "client"`), `Client::lookup_metadata` requires
//!   a live, unrevoked host-issued `&weft_route::RoutePermit` from `RouteRuntime`
//!   and binds both `AnonymousBinding::route_digest` and the wire context to
//!   `permit.lease()`.
//! - On the plugin side (`dispatch`), `weft_plugin_sdk::Call` carries the opened
//!   host-authenticated invocation (`request_id`, `attempt`, `lease_id`,
//!   `instance_id`, `account_ref`, `cancelled`). Plugins have no handle to host
//!   `RouteRuntime`, so `dispatch` verifies `RouteLease::validate()`, canonical
//!   UUID `lease_id` (matching `RouteRuntime::grant`), invocation liveness, and
//!   exact binding to `(provider_id, request_id, attempt)` + `route_digest`.
use serde::{Deserialize, Serialize};
use trove_integration_protocol::{self as protocol, Digest};
use uuid::Uuid;
use weft_plugin_sdk::{Invocation, route::RouteLease};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AnonymousRouteContext {
    route: RouteLease,
}

fn validate_host_route_lease(route: &RouteLease) -> Result<(), protocol::Error> {
    route
        .validate()
        .map_err(|_| protocol::Error::Invalid("route lease"))?;
    let canonical_uuid = Uuid::parse_str(&route.lease_id)
        .is_ok_and(|id| !id.is_nil() && id.to_string() == route.lease_id);
    if !canonical_uuid {
        return Err(protocol::Error::Invalid("route lease id"));
    }
    Ok(())
}

/// Compute the canonical digest for a validated host-issued `RouteLease`,
/// matching `AnonymousBinding::route_digest`.
pub fn route_lease_digest(route: &RouteLease) -> Result<Digest, protocol::Error> {
    validate_host_route_lease(route)?;
    protocol::route_lease_digest(route)
}

/// Encode a strict route-only JSON context for an anonymous invocation and
/// return `(context_bytes, route_digest)`.
pub fn encode_anonymous_route_context(
    route: &RouteLease,
) -> Result<(Vec<u8>, Digest), protocol::Error> {
    let digest = route_lease_digest(route)?;
    let bytes = protocol::encode_bounded(
        &AnonymousRouteContext {
            route: route.clone(),
        },
        protocol::MAX_STATE_BYTES,
    )?;
    Ok((bytes, digest))
}

/// Decode and validate a strict route-only JSON context, rejecting any extra
/// keys (such as account credentials).
pub fn decode_anonymous_route_context(context: &[u8]) -> Result<RouteLease, protocol::Error> {
    let parsed: AnonymousRouteContext = serde_json::from_slice(context)
        .map_err(|_| protocol::Error::Invalid("anonymous route context"))?;
    validate_host_route_lease(&parsed.route)?;
    Ok(parsed.route)
}

/// Extract and validate the host-owned `"route"` lease from an account-bound
/// JSON context object.
pub fn extract_route_lease(context: &[u8]) -> Result<RouteLease, protocol::Error> {
    let map: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(context)
        .map_err(|_| protocol::Error::Invalid("route context object"))?;
    let route_value = map
        .get("route")
        .ok_or(protocol::Error::Invalid("missing route lease"))?;
    let route: RouteLease = serde_json::from_value(route_value.clone())
        .map_err(|_| protocol::Error::Invalid("route lease"))?;
    validate_host_route_lease(&route)?;
    Ok(route)
}

pub(crate) fn verify_route_for_invocation(
    route: &RouteLease,
    provider_id: &str,
    invocation: &Invocation,
) -> Result<(), protocol::Error> {
    validate_host_route_lease(route)?;
    if route.plugin_id != provider_id
        || route.request_id != invocation.request_id
        || route.attempt != invocation.attempt
    {
        return Err(protocol::Error::Mismatch("route lease invocation"));
    }
    Ok(())
}

#[cfg(feature = "client")]
pub(crate) fn verify_live_route_permit(
    permit: &weft_route::RoutePermit,
    provider_id: &str,
    invocation: &Invocation,
) -> Result<(), protocol::Error> {
    if permit.cancellation().is_cancelled() {
        return Err(protocol::Error::Mismatch("route permit cancelled"));
    }
    verify_route_for_invocation(permit.lease(), provider_id, invocation)
}
