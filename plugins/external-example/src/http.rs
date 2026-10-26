use std::{net::IpAddr, time::Duration};
use weft_route_client::RouteLease;

use reqwest::{
    Client, RequestBuilder, Response, StatusCode, Url,
    header::{ACCEPT_ENCODING, AUTHORIZATION, CONTENT_ENCODING, HeaderMap, HeaderValue},
};
use serde::{Deserialize, de::DeserializeOwned};
use weft_plugin_sdk::{Call, CancellationToken, ConnectError};

pub(crate) const MAX_JSON_BYTES: usize = 256 * 1024;

// Context and route can contain secrets; do not derive Debug or log them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Context {
    version: u32,
    base_url: String,
    route: RouteLease,
    bearer_token: Option<String>,
}

pub(crate) struct Session {
    pub base: Url,
    pub client: Client,
    pub cancelled: CancellationToken,
}

impl Session {
    pub fn new(bytes: &[u8], call: &Call) -> Result<Self, ConnectError> {
        let cancelled = call.cancelled.clone();
        check_cancel(&cancelled)?;
        if bytes.len() > 16 * 1024 {
            return Err(ConnectError::resource_exhausted("context exceeds 16 KiB"));
        }
        let context: Context = serde_json::from_slice(bytes).map_err(|_| {
            ConnectError::invalid_argument("context requires a base URL and explicit route")
        })?;
        context
            .route
            .validate()
            .map_err(|_| ConnectError::invalid_argument("invalid route lease"))?;
        if context.route.plugin_id != crate::PLUGIN_ID
            || context.route.request_id != call.invocation.request_id
            || context.route.attempt != call.invocation.attempt
        {
            return Err(ConnectError::permission_denied(
                "route lease belongs to another invocation",
            ));
        }
        if call.cancelled.is_cancelled() {
            return Err(ConnectError::canceled("provider call cancelled"));
        }
        if context.version != 1 {
            return Err(ConnectError::failed_precondition(
                "unsupported context version",
            ));
        }
        let base = endpoint(&context.base_url)?;
        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        if let Some(token) = context.bearer_token {
            if token.is_empty()
                || token.len() > 4096
                || !token.bytes().all(|byte| byte.is_ascii_graphic())
            {
                return Err(ConnectError::invalid_argument("invalid bearer token"));
            }
            let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| ConnectError::invalid_argument("invalid bearer token"))?;
            value.set_sensitive(true);
            headers.insert(AUTHORIZATION, value);
        }
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(0);
        if let weft_route_client::RouteEndpoint::Mixed { address } = context.route.endpoint {
            builder = builder.proxy(
                reqwest::Proxy::all(format!("http://{address}"))
                    .map_err(|_| ConnectError::invalid_argument("invalid route endpoint"))?
                    .no_proxy(None),
            );
        }
        let client = builder
            .build()
            .map_err(|_| ConnectError::internal("HTTP client initialization failed"))?;
        Ok(Self {
            base,
            client,
            cancelled,
        })
    }

    pub fn url(&self, segments: &[&str]) -> Result<Url, ConnectError> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| ConnectError::internal("invalid HTTP base"))?
            .clear()
            .extend(segments.iter().copied());
        Ok(url)
    }

    pub async fn send(&self, request: RequestBuilder) -> Result<Response, ConnectError> {
        tokio::select! {
            biased;
            _ = self.cancelled.cancelled() => Err(cancelled()),
            response = request.send() => response.map_err(transport_error),
        }
    }

    pub async fn json<T: DeserializeOwned>(&self, url: Url) -> Result<T, ConnectError> {
        let response = self.send(self.client.get(url)).await?;
        if response.status() != StatusCode::OK {
            return Err(status_error(response.status()));
        }
        let bytes = self.body(response, MAX_JSON_BYTES).await?;
        serde_json::from_slice(&bytes)
            .map_err(|_| ConnectError::data_loss("invalid directory JSON"))
    }

    pub async fn body(
        &self,
        mut response: Response,
        limit: usize,
    ) -> Result<Vec<u8>, ConnectError> {
        if response
            .headers()
            .get(CONTENT_ENCODING)
            .is_some_and(|value| value.as_bytes() != b"identity")
        {
            return Err(ConnectError::failed_precondition(
                "encoded HTTP responses are unsupported",
            ));
        }
        if response
            .content_length()
            .is_some_and(|length| length > limit as u64)
        {
            return Err(ConnectError::resource_exhausted(
                "HTTP response exceeds its byte budget",
            ));
        }
        let mut bytes = Vec::new();
        loop {
            let chunk = tokio::select! {
                biased;
                _ = self.cancelled.cancelled() => return Err(cancelled()),
                chunk = response.chunk() => chunk.map_err(|error| {
                    if error.is_timeout() { transport_error(error) }
                    else { ConnectError::data_loss("HTTP body interrupted") }
                })?,
            };
            let Some(chunk) = chunk else {
                break;
            };
            if chunk.len() > limit - bytes.len() {
                return Err(ConnectError::resource_exhausted(
                    "HTTP response exceeds its byte budget",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

fn endpoint(value: &str) -> Result<Url, ConnectError> {
    let url =
        Url::parse(value).map_err(|_| ConnectError::invalid_argument("invalid endpoint URL"))?;
    let loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    let scheme_ok = url.scheme() == "https" || (url.scheme() == "http" && loopback);
    if value.len() > 2048
        || !scheme_ok
        || url.host_str().is_none()
        || !matches!(url.path(), "" | "/")
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(ConnectError::invalid_argument(
            "endpoint must be an origin; directory HTTP is limited to loopback",
        ));
    }
    Ok(url)
}

pub(crate) fn check_cancel(token: &CancellationToken) -> Result<(), ConnectError> {
    if token.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}

fn cancelled() -> ConnectError {
    ConnectError::canceled("directory operation cancelled")
}

fn transport_error(error: reqwest::Error) -> ConnectError {
    // Reqwest Display can contain URLs and credentials; expose only fixed text.
    if error.is_timeout() {
        ConnectError::deadline_exceeded("HTTP I/O timed out")
    } else if error.is_builder() {
        ConnectError::invalid_argument("invalid HTTP request")
    } else {
        ConnectError::unavailable("HTTP I/O failed on the selected route")
    }
}

pub(crate) fn status_error(status: StatusCode) -> ConnectError {
    match status.as_u16() {
        401 => ConnectError::unauthenticated("directory authentication rejected"),
        403 => ConnectError::permission_denied("directory request forbidden"),
        404 | 410 => ConnectError::not_found("directory resource not found"),
        412 => ConnectError::aborted("resource version changed; resolve again"),
        416 => ConnectError::out_of_range("HTTP range rejected"),
        429 | 500..=599 => ConnectError::unavailable("directory service unavailable"),
        _ => ConnectError::failed_precondition("unexpected HTTP status; redirects are unsupported"),
    }
}

#[cfg(test)]
#[test]
fn typed_route_lease_admission() {
    crate::route_fixture::assert_admission(
        crate::PLUGIN_ID,
        serde_json::json!({"version":1,"base_url":"http://127.0.0.1:1/"}),
        |bytes, call| Session::new(bytes, call).map(|_| ()),
    );
}
