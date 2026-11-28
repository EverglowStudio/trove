//! Management authorization for a direct, authenticated HTTPS Library connection.
use crate::{api::ManagementServiceClient, rpc::MAX_CONTROL_BYTES};
use hyper::header::{AUTHORIZATION, HeaderValue};
use weft_core::{client::Client, lan::AccessConfig, transport::Transport};

const MANAGEMENT_HEADER: &str = "x-trove-management";

/// Ephemeral node capability, kept out of Library settings and diagnostics.
pub struct RemoteAuthorization(HeaderValue);

impl RemoteAuthorization {
    pub fn new(token: &str) -> Result<Self, &'static str> {
        const INVALID: &str = "invalid NAS management authorization";
        AccessConfig::new(token).map_err(|_| INVALID)?;
        let token = token
            .strip_suffix("\r\n")
            .or_else(|| token.strip_suffix('\n'))
            .unwrap_or(token);
        let mut header = HeaderValue::from_str(token).map_err(|_| INVALID)?;
        header.set_sensitive(true);
        Ok(Self(header))
    }

    pub fn connect(
        &self,
        library: &Client,
    ) -> Result<ManagementServiceClient<Transport>, &'static str> {
        const DIRECT_TLS: &str =
            "Management requires a direct authenticated HTTPS Library connection";
        let (transport, config) = library.connection().ok_or(DIRECT_TLS)?;
        let headers = config.default_headers();
        let bearer = headers
            .get(AUTHORIZATION)
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
            .ok_or(DIRECT_TLS)?;
        if !matches!(transport, Transport::Http(_))
            || config.base_uri().scheme_str() != Some("https")
            || headers.contains_key(MANAGEMENT_HEADER)
            || headers.contains_key("x-weft-pair")
            || headers.contains_key("x-weft-remote")
        {
            return Err(DIRECT_TLS);
        }
        if bearer == self.0.as_bytes() {
            return Err("Library and Management tokens must be distinct");
        }
        let config = config
            .with_default_header(MANAGEMENT_HEADER, self.0.clone())
            .with_default_max_message_size(MAX_CONTROL_BYTES * 2)
            .with_default_element_memory_limit(MAX_CONTROL_BYTES * 4);
        Ok(ManagementServiceClient::new(transport, config))
    }
}
