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
        self.validate_version()?;
        self.capture
            .encode(unix_ms().map_err(contract_error)?)
            .map_err(contract_error)?;
        self.validate_invocation(call, provider)
    }

    /// Validate an already admitted account observation, not its capture lease.
    /// Only a Rust site adapter chooses this path; the wire format has no override.
    pub fn validate_stored(&self, call: &Call, provider: &str) -> Result<(), ConnectError> {
        self.validate_version()?;
        validate_stored_capture(&self.capture, unix_ms().map_err(contract_error)?)?;
        self.validate_invocation(call, provider)
    }

    fn validate_version(&self) -> Result<(), ConnectError> {
        if self.version != VERSION {
            return Err(ConnectError::failed_precondition(
                "unsupported browser context version",
            ));
        }
        Ok(())
    }

    fn validate_invocation(&self, call: &Call, provider: &str) -> Result<(), ConnectError> {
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

/// Retain the original bounded capture interval, structure and header scope.
/// Its admission window is not the lifetime of credentials saved in an account.
/// The real clock still rejects observations beyond the allowed future skew.
pub fn validate_stored_capture(capture: &Capture, now_ms: u64) -> Result<(), ConnectError> {
    capture.validate_structure().map_err(contract_error)?;
    if capture.captured_at_ms > now_ms.saturating_add(30_000) {
        return Err(contract_error(trove_browser_contract::Error::Expired));
    }
    let bytes = serde_json::to_vec(capture)
        .map_err(|_| contract_error(trove_browser_contract::Error::Invalid))?;
    if bytes.len() > trove_browser_contract::MAX_CAPTURE_BYTES {
        return Err(contract_error(trove_browser_contract::Error::Capacity));
    }
    Ok(())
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
