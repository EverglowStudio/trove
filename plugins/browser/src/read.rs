use trove_browser_contract::{Capture, CapturedMedia, media_id, page_id};
use trove_plugin_metadata::normalize_title;
use weft_plugin_sdk::{
    Call, ConnectError, MAX_CHUNK_BYTES, PluginStream, ReadFrame, ReadRequest, Target,
    check_control,
};
use wreq::Method;

use crate::{
    BrowserContext,
    context::contract_error,
    find_media,
    transport::{BrowserHttp, BrowserResponse, status_error},
    verify_pin,
};

pub(crate) struct Probe {
    pub target: Target,
    etag: String,
    resource_scope: String,
}

pub(crate) async fn probe(
    http: &BrowserHttp,
    capture: &Capture,
    media: &CapturedMedia,
) -> Result<Probe, ConnectError> {
    let response = http.send(media, Method::HEAD, None).await?;
    if response.status().as_u16() != 200 {
        return Err(status_error(response.status().as_u16()));
    }
    byte_encoding(&response)?;
    let content_type = header(&response, "content-type")
        .unwrap_or_default()
        .to_ascii_lowercase();
    if content_type.contains("mpegurl") || content_type.contains("dash+xml") {
        return Err(ConnectError::unimplemented(
            "browser generic provider requires a complete media file, not a playlist",
        ));
    }
    let size = header(&response, "content-length")
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|size| *size <= i64::MAX as u64)
        .ok_or_else(|| {
            ConnectError::failed_precondition("browser media requires a known Content-Length")
        })?;
    let etag = strong_etag(&response)?;
    let resource_scope = response.resource_scope().to_owned();
    let version = format!(
        "http:{resource_scope}:{}:{size}",
        blake3::hash(etag.as_bytes()).to_hex()
    );
    let metadata = serde_json::to_vec(
        &serde_json::json!({"version": 1, "page_id": page_id(capture).map_err(contract_error)?,
            "page_title": normalize_title(&capture.page.title)}),
    )
    .map_err(|_| ConnectError::internal("browser metadata encoding failed"))?;
    Ok(Probe {
        target: Target {
            id: media_id(capture, media).map_err(contract_error)?,
            display_name: media.display_name.clone(),
            version,
            size: Some(size),
            directory: false,
            metadata,
            ..Default::default()
        },
        etag,
        resource_scope,
    })
}

pub(crate) fn read(
    call: Call,
    request: ReadRequest,
    provider: &str,
) -> Result<PluginStream, ConnectError> {
    check_control(&request)?;
    let context = BrowserContext::parse(&request.context, &call, provider)?;
    let http = BrowserHttp::new(&context, &call, provider)?;
    read_with_http(call, request, context, http)
}

pub(crate) fn read_with_http(
    call: Call,
    request: ReadRequest,
    context: BrowserContext,
    http: BrowserHttp,
) -> Result<PluginStream, ConnectError> {
    let target = request
        .target
        .as_option()
        .cloned()
        .ok_or_else(|| ConnectError::invalid_argument("browser read target required"))?;
    if target.directory || target.version.is_empty() {
        return Err(ConnectError::invalid_argument(
            "browser read requires a pinned file",
        ));
    }
    let media = find_media(&context.capture, &target.id)?.clone();
    let size = target
        .size
        .ok_or_else(|| ConnectError::invalid_argument("browser read requires a known size"))?;
    let start = request.offset;
    let end = match request.length {
        Some(length) => start
            .checked_add(length)
            .ok_or_else(|| ConnectError::out_of_range("browser range overflow"))?,
        None => size,
    };
    if start > end || end > size {
        return Err(ConnectError::out_of_range(
            "browser range exceeds pinned size",
        ));
    }
    // No detached producer: SDK credits govern polling and dropping closes the body.
    Ok(Box::pin(async_stream::try_stream! {
        let actual = probe(&http, &context.capture, &media).await?;
        verify_pin(&target, &actual.target)?;
        let mut offset = start;
        let mut sequence = 0;
        if start != end {
            let mut response = http.send(&media, Method::GET, Some((start, end, &actual.etag))).await?;
            validate_range(&response, start, end, size, &actual.etag, &actual.resource_scope)?;
            while let Some(chunk) = response.chunk().await? {
                if chunk.len() as u64 > end - offset { Err(ConnectError::data_loss("browser upstream exceeded the requested range"))?; }
                for bytes in chunk.chunks(MAX_CHUNK_BYTES) {
                    http.check()?;
                    sequence += 1;
                    let frame = ReadFrame { invocation: call.invocation.clone().into(), sequence, offset,
                        data: bytes.to_vec(), ..Default::default() };
                    offset += bytes.len() as u64;
                    yield frame;
                }
            }
            if offset != end { Err(ConnectError::data_loss("browser upstream ended before the requested range"))?; }
        }
        http.check()?;
        yield ReadFrame { invocation: call.invocation.clone().into(), sequence: sequence + 1, offset,
            complete: true, ..Default::default() };
    }))
}

fn validate_range(
    response: &BrowserResponse,
    start: u64,
    end: u64,
    size: u64,
    etag: &str,
    resource_scope: &str,
) -> Result<(), ConnectError> {
    if response.status().as_u16() != 206 {
        return Err(status_error(response.status().as_u16()));
    }
    if response.resource_scope() != resource_scope {
        return Err(ConnectError::aborted("browser final resource changed"));
    }
    byte_encoding(response)?;
    if strong_etag(response)? != etag {
        return Err(ConnectError::aborted("browser range ETag changed"));
    }
    let expected = format!("bytes {start}-{}/{size}", end - 1);
    if header(response, "content-range") != Some(expected.as_str()) {
        return Err(ConnectError::data_loss(
            "browser Content-Range does not match the pinned range",
        ));
    }
    if let Some(length) = header(response, "content-length")
        && length.parse::<u64>().ok() != Some(end - start)
    {
        return Err(ConnectError::data_loss(
            "browser Content-Length does not match the requested range",
        ));
    }
    Ok(())
}

fn strong_etag(response: &BrowserResponse) -> Result<String, ConnectError> {
    header(response, "etag")
        .filter(|etag| {
            etag.len() >= 2
                && etag.len() <= 1024
                && etag.starts_with('"')
                && etag.ends_with('"')
                && etag.as_bytes()[1..etag.len() - 1]
                    .iter()
                    .all(|b| *b >= 0x21 && *b != b'"' && *b != 0x7f)
        })
        .map(str::to_owned)
        .ok_or_else(|| ConnectError::failed_precondition("browser media requires a strong ETag"))
}

fn byte_encoding(response: &BrowserResponse) -> Result<(), ConnectError> {
    if header(response, "content-encoding")
        .is_some_and(|value| !value.eq_ignore_ascii_case("identity"))
    {
        return Err(ConnectError::data_loss(
            "browser upstream encoded a byte range",
        ));
    }
    Ok(())
}

fn header<'a>(response: &'a BrowserResponse, name: &str) -> Option<&'a str> {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
}
