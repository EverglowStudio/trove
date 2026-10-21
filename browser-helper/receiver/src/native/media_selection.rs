use serde::{Deserialize, Serialize};
use trove_browser_contract::{Capture, http_url};

use super::{Error, MAX_CONTROL_BYTES, wire};

/// Same limit as CapturedFileInput ingress. Management separately checks the
/// encoded context after acquiring its actual route lease.
pub const MAX_SELECTED_CAPTURE_BYTES: usize = 64 * 1024;

/// One previously observed candidate, matched exactly within this request's
/// scan. Secret-bearing URLs are transport material and deliberately omit Debug.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSelection {
    pub provider: String,
    pub url: String,
}

impl MediaSelection {
    pub fn parse(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() > MAX_CONTROL_BYTES {
            return Err(Error::ResourceExhausted);
        }
        let selection: Self = serde_json::from_slice(bytes).map_err(|_| Error::InvalidRequest)?;
        selection.validate()?;
        Ok(selection)
    }

    pub fn validate(&self) -> Result<(), Error> {
        if self.provider.is_empty()
            || self.provider.len() > 64
            || !self
                .provider
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        {
            return Err(Error::InvalidRequest);
        }
        wire::page(&self.url)?;
        if http_url(&self.url)
            .map_err(|_| Error::InvalidRequest)?
            .as_str()
            != self.url
        {
            return Err(Error::InvalidRequest);
        }
        Ok(())
    }

    pub(super) fn validate_capture(&self, capture: &Capture, time: u64) -> Result<(), Error> {
        self.validate().map_err(|_| Error::Protocol)?;
        if capture.provider != self.provider
            || capture.media.len() != 1
            || capture.media[0].url != self.url
        {
            return Err(Error::Protocol);
        }
        // Preserve the original Capture and all its timestamps/headers. Nothing
        // is trimmed, relabelled or regenerated to make the ingress bound fit.
        if capture.encode(time).map_err(|_| Error::Protocol)?.len() > MAX_SELECTED_CAPTURE_BYTES {
            return Err(Error::Protocol);
        }
        Ok(())
    }
}
