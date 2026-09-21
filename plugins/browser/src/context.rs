use serde::{Deserialize, Serialize};
use trove_browser_contract::{Capture, VERSION, unix_ms};
use weft_plugin_sdk::{Call, ConnectError};
use weft_route_client::RouteLease;

pub const MAX_CONTEXT_BYTES: usize = 640 * 1024;

/// Only the Rust host supplies a route. Never send this to an extension or persist it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrowserContext {
    pub version: u32,
    pub capture: Capture,
    pub route: RouteLease,
}

impl BrowserContext {
    pub fn parse(bytes: &[u8], call: &Call, provider: &str) -> Result<Self, ConnectError> {
        if bytes.len() > MAX_CONTEXT_BYTES {
            return Err(ConnectError::resource_exhausted(
                "browser context exceeds 640 KiB",
            ));
        }
        let value: Self = serde_json::from_slice(bytes)
            .map_err(|_| ConnectError::invalid_argument("invalid browser context"))?;
        value.validate(call, provider)?;
        Ok(value)
    }

    pub fn validate(&self, call: &Call, provider: &str) -> Result<(), ConnectError> {
        if self.version != VERSION {
            return Err(ConnectError::failed_precondition(
                "unsupported browser context version",
            ));
        }
        self.capture
            .encode(unix_ms().map_err(contract_error)?)
            .map_err(contract_error)?;
        self.route
            .validate()
            .map_err(|_| ConnectError::invalid_argument("invalid browser route lease"))?;
        if self.capture.provider != provider
            || self.route.plugin_id != format!("trove.{provider}")
            || self.route.request_id != call.invocation.request_id
            || self.route.attempt != call.invocation.attempt
        {
            return Err(ConnectError::permission_denied(
                "browser route or capture belongs to another invocation",
            ));
        }
        if call.cancelled.is_cancelled() {
            return Err(ConnectError::canceled("browser call cancelled"));
        }
        Ok(())
    }
}

pub(crate) fn contract_error(error: trove_browser_contract::Error) -> ConnectError {
    use trove_browser_contract::Error;
    match error {
        Error::Version => ConnectError::failed_precondition(error.to_string()),
        Error::Expired => ConnectError::unauthenticated(error.to_string()),
        Error::Capacity => ConnectError::resource_exhausted(error.to_string()),
        Error::HeaderScope => ConnectError::permission_denied(error.to_string()),
        Error::Invalid | Error::Duplicate => ConnectError::invalid_argument(error.to_string()),
    }
}
