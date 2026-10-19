//! Stateless browser provider. The host owns route leases, tasks and ingestion.

pub mod context;
pub mod metadata;
mod read;
pub mod transport;

use serde::{Deserialize, Serialize};
use trove_browser_contract::{Capture, CapturedMedia, media_id, page_id, text};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, ConnectError, DiscoverRequest, DiscoverResponse,
    MAX_PAGE_RECORDS, Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest,
    ResolveRequest, ResolveResponse, Target, check_control, check_page,
};

pub use context::BrowserContext;
use context::contract_error;
use transport::BrowserHttp;

pub struct BrowserPlugin {
    provider: String,
    artifact: String,
}

impl BrowserPlugin {
    pub fn new(artifact: impl Into<String>) -> Result<Self, ConnectError> {
        Self::for_provider("browser", artifact)
    }

    /// Site adapters validate canonical keys before delegating a captured file.
    /// This constructor does not implement site parsing, HLS, DRM or remote jobs.
    pub fn for_provider(
        provider: impl Into<String>,
        artifact: impl Into<String>,
    ) -> Result<Self, ConnectError> {
        let value = Self {
            provider: provider.into(),
            artifact: artifact.into(),
        };
        text(&value.artifact, 256).map_err(contract_error)?;
        text(&value.provider, 64).map_err(contract_error)?;
        if !value
            .provider
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(ConnectError::invalid_argument(
                "invalid browser provider namespace",
            ));
        }
        Ok(value)
    }

    /// A site adapter has resolved a stored account's current signed file link.
    /// Keep its real expiry separate from the original capture admission window.
    pub async fn resolve_with_media_expiry(
        &self,
        call: Call,
        request: ResolveRequest,
        context: BrowserContext,
        expires_at_ms: u64,
    ) -> Result<ResolveResponse, ConnectError> {
        check_control(&request)?;
        let http = BrowserHttp::for_stored_media(&context, &call, &self.provider, expires_at_ms)?;
        resolve_with_http(call, &request.target, context, http).await
    }

    /// The same link expiry governs HEAD, GET, redirects and the original body.
    /// The caller validates its site identity and strips account API credentials.
    pub fn read_with_media_expiry(
        &self,
        call: Call,
        request: ReadRequest,
        context: BrowserContext,
        expires_at_ms: u64,
    ) -> Result<PluginStream, ConnectError> {
        check_control(&request)?;
        let http = BrowserHttp::for_stored_media(&context, &call, &self.provider, expires_at_ms)?;
        read::read_with_http(call, request, context, http)
    }
}

impl Plugin for BrowserPlugin {
    fn manifest(&self) -> Manifest {
        let mut capabilities = vec!["discover".into(), "resolve".into(), "read".into()];
        if self.provider == "browser" {
            capabilities.push("action".into());
        }
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: format!("trove.{}", self.provider),
            artifact: self.artifact.clone(),
            capabilities,
            ..Default::default()
        }
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        metadata::query(call, request, &self.provider, &|_| Ok(())).await
    }

    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        check_control(&request)?;
        let context = BrowserContext::parse(&request.context, &call, &self.provider)?;
        let page = page_id(&context.capture).map_err(contract_error)?;
        if request.target != page
            || request.page_size == 0
            || request.page_size as usize > MAX_PAGE_RECORDS
        {
            return Err(ConnectError::invalid_argument(
                "browser discovery requires the captured page ID and 1..=128 records",
            ));
        }
        let snapshot = blake3::hash(
            &serde_json::to_vec(&context.capture)
                .map_err(|_| ConnectError::internal("browser capture encoding failed"))?,
        )
        .to_hex()
        .to_string();
        let start = if request.cursor.is_empty() {
            0
        } else {
            if request.cursor.len() > 1024 {
                return Err(ConnectError::invalid_argument(
                    "browser cursor exceeds budget",
                ));
            }
            let cursor: Cursor = serde_json::from_slice(&request.cursor)
                .map_err(|_| ConnectError::invalid_argument("invalid browser cursor"))?;
            if cursor.version != 1
                || cursor.snapshot != snapshot
                || cursor.page_size != request.page_size
                || cursor.offset == 0
                || cursor.offset >= context.capture.media.len()
            {
                return Err(ConnectError::aborted(
                    "browser cursor belongs to another capture or query",
                ));
            }
            cursor.offset
        };
        let end = (start + request.page_size as usize).min(context.capture.media.len());
        let http = BrowserHttp::new(&context, &call, &self.provider)?;
        let mut targets = Vec::with_capacity(end - start);
        for media in &context.capture.media[start..end] {
            targets.push(read::probe(&http, &context.capture, media).await?.target);
        }
        let next_cursor = if end < context.capture.media.len() {
            serde_json::to_vec(&Cursor {
                version: 1,
                snapshot,
                page_size: request.page_size,
                offset: end,
            })
            .map_err(|_| ConnectError::internal("browser cursor encoding failed"))?
        } else {
            Vec::new()
        };
        let response = DiscoverResponse {
            invocation: call.invocation.into(),
            targets,
            next_cursor,
            ..Default::default()
        };
        check_page(&response, request.page_size)?;
        Ok(response)
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        check_control(&request)?;
        let context = BrowserContext::parse(&request.context, &call, &self.provider)?;
        let http = BrowserHttp::new(&context, &call, &self.provider)?;
        resolve_with_http(call, &request.target, context, http).await
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        read::read(call, request, &self.provider)
    }
}

async fn resolve_with_http(
    call: Call,
    target: &str,
    context: BrowserContext,
    http: BrowserHttp,
) -> Result<ResolveResponse, ConnectError> {
    let media = find_media(&context.capture, target)?;
    let target = read::probe(&http, &context.capture, media).await?.target;
    let response = ResolveResponse {
        invocation: call.invocation.into(),
        target: target.into(),
        ..Default::default()
    };
    check_control(&response)?;
    Ok(response)
}

fn find_media<'a>(capture: &'a Capture, id: &str) -> Result<&'a CapturedMedia, ConnectError> {
    for media in &capture.media {
        if media_id(capture, media).map_err(contract_error)? == id {
            return Ok(media);
        }
    }
    Err(ConnectError::not_found(
        "browser target is not in this capture",
    ))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u32,
    snapshot: String,
    page_size: u32,
    offset: usize,
}

fn verify_pin(expected: &Target, actual: &Target) -> Result<(), ConnectError> {
    if expected.id != actual.id
        || expected.version != actual.version
        || expected.size != actual.size
        || expected.directory
    {
        return Err(ConnectError::aborted(
            "browser media changed; resolve before reading",
        ));
    }
    Ok(())
}
