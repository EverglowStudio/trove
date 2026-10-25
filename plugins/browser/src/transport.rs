use std::{pin::Pin, time::Duration};

use futures_util::StreamExt;
use serde::Deserialize;
use trove_browser_contract::{CapturedMedia, ScopedHeaders, http_url, unix_ms};
use url::Url;
use weft_plugin_sdk::{Call, CancellationToken, ConnectError, MAX_CONTROL_BYTES};
use weft_route_client::{RouteEndpoint, RouteLease};
use wreq::{Method, Response, StatusCode, header::HeaderMap};

use crate::context::{BrowserContext, contract_error};

#[cfg(test)]
mod pool_contract;
mod tasks;

pub const MAX_REDIRECTS: usize = 5;
pub const QUERY_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryContext {
    route: RouteLease,
}

#[derive(Clone, Copy)]
enum Expiry {
    Capture(u64),
    Media(u64),
    Query(tokio::time::Instant),
}

impl Expiry {
    fn remaining(self) -> Result<Duration, ConnectError> {
        let expires_at_ms = match self {
            Self::Query(deadline) => {
                return deadline
                    .checked_duration_since(tokio::time::Instant::now())
                    .filter(|remaining| !remaining.is_zero())
                    .ok_or_else(|| self.error());
            }
            Self::Capture(expires_at_ms) | Self::Media(expires_at_ms) => expires_at_ms,
        };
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
            Self::Query(_) => {
                ConnectError::deadline_exceeded("page metadata query exceeded 30 seconds")
            }
        }
    }
}

/// A single immutable route and Chrome136 TLS/HTTP2 profile for the entire call.
/// The route engine Acquire revocation/EOF must cancel Call.cancelled in the controlling host.
pub struct BrowserHttp {
    client: wreq::Client,
    route: RouteLease,
    cancelled: CancellationToken,
    expiry: Expiry,
    tasks: Option<tasks::Tasks>,
}

impl BrowserHttp {
    pub fn new(
        context: &BrowserContext,
        call: &Call,
        provider: &str,
    ) -> Result<Self, ConnectError> {
        context.validate(call, provider)?;
        Self::build(
            &context.route,
            call,
            Expiry::Capture(context.capture.expires_at_ms),
            false,
        )
    }

    /// Reuse a bounded connection pool inside this one capture and route call.
    /// The site adapter must separately bound active requests and drain its work,
    /// then await `close` before releasing the route. No client crosses calls.
    pub fn new_pooled(
        context: &BrowserContext,
        call: &Call,
        provider: &str,
    ) -> Result<Self, ConnectError> {
        context.validate(call, provider)?;
        Self::build(
            &context.route,
            call,
            Expiry::Capture(context.capture.expires_at_ms),
            true,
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
        Self::build(&context.route, call, expiry, false)
    }

    /// Public metadata has no capture or credentials. Only the host's actual
    /// route lease is accepted, and its invocation owns the whole query deadline.
    pub fn for_query(
        context_bytes: &[u8],
        call: &Call,
        provider: &str,
    ) -> Result<Self, ConnectError> {
        let deadline = tokio::time::Instant::now() + QUERY_TIMEOUT;
        if context_bytes.len() > MAX_CONTROL_BYTES {
            return Err(ConnectError::resource_exhausted(
                "page query context exceeds 1 MiB",
            ));
        }
        let context: QueryContext = serde_json::from_slice(context_bytes)
            .map_err(|_| ConnectError::invalid_argument("invalid page query context"))?;
        context
            .route
            .validate()
            .map_err(|_| ConnectError::invalid_argument("invalid page query route lease"))?;
        if context.route.plugin_id != format!("trove.{provider}")
            || context.route.request_id != call.invocation.request_id
            || context.route.attempt != call.invocation.attempt
        {
            return Err(ConnectError::permission_denied(
                "page query route belongs to another invocation",
            ));
        }
        if call.cancelled.is_cancelled() {
            return Err(ConnectError::canceled("browser call cancelled"));
        }
        let http = Self::build(&context.route, call, Expiry::Query(deadline), false)?;
        http.check()?;
        Ok(http)
    }

    fn build(
        route: &RouteLease,
        call: &Call,
        expiry: Expiry,
        pooled: bool,
    ) -> Result<Self, ConnectError> {
        Self::build_with(route, call, expiry, pooled, |builder| builder)
    }

    fn build_with(
        route: &RouteLease,
        call: &Call,
        expiry: Expiry,
        pooled: bool,
        configure: impl FnOnce(wreq::ClientBuilder) -> wreq::ClientBuilder,
    ) -> Result<Self, ConnectError> {
        let tasks = pooled.then(|| tasks::Tasks::new(&call.cancelled, expiry));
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
            .pool_max_idle_per_host(if pooled { 2 } else { 0 })
            // In pinned wreq this bounds LRU pool keys, not active requests.
            .pool_max_size(8)
            .pool_idle_timeout(Duration::from_secs(15));
        if let RouteEndpoint::Mixed { address } = route.endpoint {
            let proxy = wreq::Proxy::all(format!("http://{address}"))
                .map_err(|_| ConnectError::invalid_argument("invalid browser route endpoint"))?
                .no_proxy(None);
            builder = builder.proxy(proxy);
        }
        if let Some(tasks) = &tasks {
            builder = builder.executor(tasks.clone());
        }
        let client = configure(builder).build().map_err(transport_error)?;
        Ok(Self {
            client,
            route: route.clone(),
            cancelled: call.cancelled.clone(),
            expiry,
            tasks,
        })
    }

    /// Stop pool work and await every accepted driver, dial and idle task's drop.
    /// First drain this client's request/body users. Repeated close returns the
    /// same task failure. This does not alter the host's Call cancellation token.
    pub async fn close(&self) -> Result<(), ConnectError> {
        if let Some(tasks) = &self.tasks {
            tasks.close().await?;
        }
        Ok(())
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
        let url = http_url(&media.url).map_err(contract_error)?;
        media.headers.validate(&url).map_err(contract_error)?;
        self.send_request(url, method, Some(&media.headers), range, &|_| Ok(()))
            .await
    }

    /// Fetch one public page using the same redirect and body ownership as media.
    /// A site adapter can constrain every hop, including the final page URL.
    pub async fn get_page(
        &self,
        url: &Url,
        validate_url: &(dyn Fn(&Url) -> Result<(), ConnectError> + Send + Sync),
    ) -> Result<BrowserResponse, ConnectError> {
        let url = http_url(url.as_str()).map_err(contract_error)?;
        self.send_request(url, Method::GET, None, None, validate_url)
            .await
    }

    async fn send_request(
        &self,
        mut url: Url,
        method: Method,
        headers: Option<&ScopedHeaders>,
        range: Option<(u64, u64, &str)>,
        validate_url: &(dyn Fn(&Url) -> Result<(), ConnectError> + Send + Sync),
    ) -> Result<BrowserResponse, ConnectError> {
        let mut captured_headers = headers.is_some();
        for hop in 0..=MAX_REDIRECTS {
            self.check()?;
            if let Some(tasks) = &self.tasks {
                tasks.check_open()?;
            }
            validate_url(&url)?;
            let mut request = self
                .client
                .request(method.clone(), url.as_str())
                .header(
                    "accept",
                    if headers.is_some() {
                        "*/*"
                    } else {
                        "text/html, application/xhtml+xml"
                    },
                )
                .header("accept-encoding", "identity");
            if let Some(headers) = headers.filter(|_| captured_headers) {
                for header in &headers.values {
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
                response = request.send() => response.map_err(|error| {
                    self.check().err().unwrap_or_else(|| transport_error(error))
                })?,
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

impl Drop for BrowserHttp {
    fn drop(&mut self) {
        if let Some(tasks) = &self.tasks {
            tasks.stop();
        }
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
            chunk = self.body.next() => chunk.transpose().map_err(|error| {
                if self.cancelled.is_cancelled() {
                    ConnectError::canceled("browser call cancelled")
                } else {
                    self.expiry.remaining().err().unwrap_or_else(|| transport_error(error))
                }
            })?,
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

    #[tokio::test]
    async fn query_expiry_remains_a_deadline_in_the_response_body() {
        let expiry = Expiry::Query(tokio::time::Instant::now());
        assert_eq!(
            expiry.remaining().unwrap_err().code,
            weft_plugin_sdk::ErrorCode::DeadlineExceeded
        );
        let mut response = BrowserResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            resource_scope: "page".into(),
            final_url: Url::parse("https://example.test/page").unwrap(),
            captured_headers_retained: false,
            body: Box::pin(futures_util::stream::pending()),
            pending: bytes::Bytes::from_static(b"already buffered"),
            failed: false,
            cancelled: CancellationToken::new(),
            expiry,
        };
        assert_eq!(
            response.chunk().await.unwrap_err().code,
            weft_plugin_sdk::ErrorCode::DeadlineExceeded
        );
        assert!(response.pending.is_empty());
    }
}
