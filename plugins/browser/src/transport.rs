use std::{pin::Pin, time::Duration};

use futures_util::StreamExt;
use trove_browser_contract::{CapturedMedia, http_url, unix_ms};
use url::Url;
use weft_plugin_sdk::{Call, CancellationToken, ConnectError, MAX_CONTROL_BYTES};
use weft_route_client::{RouteEndpoint, RouteLease};
use wreq::{Method, Response, StatusCode, header::HeaderMap};

use crate::context::{BrowserContext, contract_error};

pub const MAX_REDIRECTS: usize = 5;

#[derive(Clone, Copy)]
enum Expiry {
    Capture(u64),
    Media(u64),
}

impl Expiry {
    fn remaining(self) -> Result<Duration, ConnectError> {
        let (Self::Capture(expires_at_ms) | Self::Media(expires_at_ms)) = self;
        let now = unix_ms().map_err(contract_error)?;
        if now >= expires_at_ms {
            return Err(self.error());
        }
        Ok(Duration::from_millis(expires_at_ms - now))
    }

    fn error(self) -> ConnectError {
        match self {
            Self::Capture(_) => {
                ConnectError::unauthenticated("browser capture expired; recapture explicitly")
            }
            Self::Media(_) => ConnectError::failed_precondition("file link expired; resolve again"),
        }
    }
}

/// A single immutable route and Chrome136 TLS/HTTP2 profile for the entire call.
/// P06 Acquire revocation/EOF must cancel Call.cancelled in the controlling host.
pub struct BrowserHttp {
    client: wreq::Client,
    route: RouteLease,
    cancelled: CancellationToken,
    expiry: Expiry,
}

impl BrowserHttp {
    pub fn new(
        context: &BrowserContext,
        call: &Call,
        provider: &str,
    ) -> Result<Self, ConnectError> {
        context.validate(call, provider)?;
        Self::build(
            context,
            call,
            Expiry::Capture(context.capture.expires_at_ms),
        )
    }

    pub(crate) fn for_stored_media(
        context: &BrowserContext,
        call: &Call,
        provider: &str,
        expires_at_ms: u64,
    ) -> Result<Self, ConnectError> {
        context.validate_stored(call, provider)?;
        let expiry = Expiry::Media(expires_at_ms);
        expiry.remaining()?;
        Self::build(context, call, expiry)
    }

    fn build(context: &BrowserContext, call: &Call, expiry: Expiry) -> Result<Self, ConnectError> {
        let mut builder = wreq::Client::builder()
            .emulation(
                wreq_util::Emulation::builder()
                    .profile(wreq_util::Profile::Chrome136)
                    .headers(false)
                    .build(),
            )
            // Set policy after the profile. Neither env nor a profile selects a route.
            .no_proxy()
            .redirect(wreq::redirect::Policy::none())
            .retry(wreq::retry::Policy::never())
            .referer(false)
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(0);
        if let RouteEndpoint::Mixed { address } = context.route.endpoint {
            let proxy = wreq::Proxy::all(format!("http://{address}"))
                .map_err(|_| ConnectError::invalid_argument("invalid browser route endpoint"))?
                .no_proxy(None);
            builder = builder.proxy(proxy);
        }
        let client = builder.build().map_err(transport_error)?;
        Ok(Self {
            client,
            route: context.route.clone(),
            cancelled: call.cancelled.clone(),
            expiry,
        })
    }

    pub fn lease(&self) -> &RouteLease {
        &self.route
    }

    pub fn check(&self) -> Result<(), ConnectError> {
        if self.cancelled.is_cancelled() {
            return Err(ConnectError::canceled("browser call cancelled"));
        }
        self.remaining()?;
        Ok(())
    }

    fn remaining(&self) -> Result<Duration, ConnectError> {
        self.expiry.remaining()
    }

    /// Captured headers are all treated as origin-sensitive, including custom
    /// site authentication headers. Once stripped, they never return on a chain.
    pub async fn send(
        &self,
        media: &CapturedMedia,
        method: Method,
        range: Option<(u64, u64, &str)>,
    ) -> Result<BrowserResponse, ConnectError> {
        if method != Method::GET && method != Method::HEAD {
            return Err(ConnectError::invalid_argument(
                "browser file transport supports only GET and HEAD",
            ));
        }
        if range.is_some_and(|(start, end, _)| start >= end || end > i64::MAX as u64) {
            return Err(ConnectError::out_of_range(
                "invalid browser HTTP byte range",
            ));
        }
        let mut url = http_url(&media.url).map_err(contract_error)?;
        media.headers.validate(&url).map_err(contract_error)?;
        let mut captured_headers = true;
        for hop in 0..=MAX_REDIRECTS {
            self.check()?;
            let mut request = self
                .client
                .request(method.clone(), url.as_str())
                .header("accept", "*/*")
                .header("accept-encoding", "identity");
            if captured_headers {
                for header in &media.headers.values {
                    request = request.header(header.name.as_str(), header.value.as_str());
                }
            }
            if let Some((start, end, etag)) = range {
                request = request
                    .header("range", format!("bytes={start}-{}", end - 1))
                    .header("if-match", etag);
            }
            let response = tokio::select! { biased;
                _ = self.cancelled.cancelled() => return Err(ConnectError::canceled("browser call cancelled")),
                _ = tokio::time::sleep(self.remaining()?) => return Err(self.expiry.error()),
                response = request.send() => response.map_err(transport_error)?,
            };
            if !response.status().is_redirection() {
                return BrowserResponse::new(response, self, captured_headers);
            }
            if hop == MAX_REDIRECTS {
                return Err(ConnectError::failed_precondition(
                    "browser redirect limit exceeded",
                ));
            }
            if !matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                return Err(ConnectError::failed_precondition(
                    "unsupported browser redirect",
                ));
            }
            let location = response
                .headers()
                .get("location")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| ConnectError::data_loss("browser redirect has no valid Location"))?;
            if location.len() > trove_browser_contract::MAX_URL_BYTES {
                return Err(ConnectError::resource_exhausted(
                    "browser redirect URL exceeds budget",
                ));
            }
            let next = url
                .join(location)
                .map_err(|_| ConnectError::data_loss("invalid browser redirect URL"))?;
            let next = http_url(next.as_str()).map_err(contract_error)?;
            check_redirect(&url, &next)?;
            if next.origin() != url.origin() {
                captured_headers = false;
            }
            url = next;
            // Drop the previous response before dialing the next hop on this lease.
        }
        Err(ConnectError::internal("browser redirect state exhausted"))
    }
}

/// No raw response body escapes the route/expiry/cancellation boundary.
pub struct BrowserResponse {
    status: StatusCode,
    headers: HeaderMap,
    resource_scope: String,
    final_url: Url,
    captured_headers_retained: bool,
    body: Pin<Box<dyn futures_util::Stream<Item = Result<bytes::Bytes, wreq::Error>> + Send>>,
    pending: bytes::Bytes,
    failed: bool,
    cancelled: CancellationToken,
    expiry: Expiry,
}

impl BrowserResponse {
    fn new(
        response: Response,
        http: &BrowserHttp,
        captured_headers_retained: bool,
    ) -> Result<Self, ConnectError> {
        // A strong ETag is scoped to the final resource, not the captured redirect
        // entry point. Preserve query identity without exposing a signed locator.
        let final_uri = http_url(&response.uri().to_string()).map_err(contract_error)?;
        let resource_scope = blake3::hash(final_uri.as_str().as_bytes())
            .to_hex()
            .to_string();
        Ok(Self {
            status: response.status(),
            headers: response.headers().clone(),
            resource_scope,
            final_url: final_uri,
            captured_headers_retained,
            body: Box::pin(response.bytes_stream()),
            pending: bytes::Bytes::new(),
            failed: false,
            cancelled: http.cancelled.clone(),
            expiry: http.expiry,
        })
    }

    /// Ephemeral final URL for resolving relative site resources; never persist it.
    pub fn final_url(&self) -> &Url {
        &self.final_url
    }

    /// False once any redirect crossed origins, even if a later hop returned.
    pub fn captured_headers_retained(&self) -> bool {
        self.captured_headers_retained
    }

    pub fn resource_scope(&self) -> &str {
        &self.resource_scope
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub async fn chunk(&mut self) -> Result<Option<bytes::Bytes>, ConnectError> {
        if self.failed {
            return Err(ConnectError::failed_precondition(
                "browser response body already failed",
            ));
        }
        let result = self.next_chunk().await;
        if result.is_err() {
            self.failed = true;
            self.pending = bytes::Bytes::new();
            self.body = Box::pin(futures_util::stream::empty());
        }
        result
    }

    async fn next_chunk(&mut self) -> Result<Option<bytes::Bytes>, ConnectError> {
        if self.cancelled.is_cancelled() {
            return Err(ConnectError::canceled("browser call cancelled"));
        }
        let remaining = self.expiry.remaining()?;
        if !self.pending.is_empty() {
            return Ok(Some(self.pending.split_to(
                self.pending.len().min(weft_plugin_sdk::MAX_CHUNK_BYTES),
            )));
        }
        let chunk = tokio::select! { biased;
            _ = self.cancelled.cancelled() => return Err(ConnectError::canceled("browser call cancelled")),
            _ = tokio::time::sleep(remaining) => return Err(self.expiry.error()),
            chunk = self.body.next() => chunk.transpose().map_err(transport_error)?,
        };
        if chunk
            .as_ref()
            .is_some_and(|chunk| chunk.len() > MAX_CONTROL_BYTES)
        {
            return Err(ConnectError::resource_exhausted(
                "browser transport chunk exceeds 1 MiB",
            ));
        }
        match chunk {
            Some(chunk) => {
                self.pending = chunk;
                Ok(Some(self.pending.split_to(
                    self.pending.len().min(weft_plugin_sdk::MAX_CHUNK_BYTES),
                )))
            }
            None => Ok(None),
        }
    }
}

fn check_redirect(previous: &Url, next: &Url) -> Result<(), ConnectError> {
    if previous.scheme() == "https" && next.scheme() != "https" {
        return Err(ConnectError::permission_denied(
            "browser redirect downgrades TLS",
        ));
    }
    Ok(())
}

pub(crate) fn transport_error(error: wreq::Error) -> ConnectError {
    // wreq's Display can contain signed locators. Do not forward it to SDK logs.
    if error.is_timeout() {
        ConnectError::deadline_exceeded("browser HTTP timed out on the selected route")
    } else if error.is_builder() {
        ConnectError::invalid_argument("invalid browser HTTP request")
    } else {
        ConnectError::unavailable("browser HTTP failed on the selected route")
    }
}

pub(crate) fn status_error(status: u16) -> ConnectError {
    match status {
        401 => ConnectError::unauthenticated("browser authentication rejected"),
        403 => {
            ConnectError::permission_denied("browser resource forbidden; renew capture if needed")
        }
        404 | 410 => ConnectError::not_found("browser resource unavailable"),
        412 => ConnectError::aborted("browser media version changed"),
        416 => ConnectError::out_of_range("browser byte range rejected"),
        429 => ConnectError::resource_exhausted("browser upstream rate limit"),
        500..=599 => ConnectError::unavailable(format!("browser upstream HTTP {status}")),
        _ => ConnectError::failed_precondition(format!("unsupported browser HTTP {status}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redirect_policy_rejects_https_downgrade() {
        let https = Url::parse("https://fixture.invalid/media").unwrap();
        let http = Url::parse("http://fixture.invalid/media").unwrap();
        assert_eq!(
            check_redirect(&https, &http).unwrap_err().code,
            weft_plugin_sdk::ErrorCode::PermissionDenied
        );
        check_redirect(&https, &Url::parse("https://cdn.invalid/media").unwrap()).unwrap();
    }
}
