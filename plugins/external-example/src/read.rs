use reqwest::{
    Response, StatusCode,
    header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_MATCH, RANGE},
};
use weft_plugin_sdk::{
    Call, ConnectError, MAX_CHUNK_BYTES, PluginStream, ReadFrame, ReadRequest, Target,
    check_control,
};

use crate::{
    http::{Session, check_cancel, status_error},
    model::{Entry, strong_etag, validate_id},
};

pub(crate) fn read(call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
    check_control(&request)?;
    let target = request
        .target
        .as_option()
        .cloned()
        .ok_or_else(|| ConnectError::invalid_argument("read target required"))?;
    validate_id(&target.id)?;
    if target.directory || !strong_etag(&target.version) {
        return Err(ConnectError::invalid_argument(
            "read requires a file pinned to a strong ETag",
        ));
    }
    let size = target
        .size
        .ok_or_else(|| ConnectError::invalid_argument("pinned size required"))?;
    let start = request.offset;
    let end = match request.length {
        Some(length) => start
            .checked_add(length)
            .ok_or_else(|| ConnectError::out_of_range("read range overflow"))?,
        None => size,
    };
    if start > end || end > size {
        return Err(ConnectError::out_of_range("read exceeds pinned size"));
    }
    let session = Session::new(&request.context, call.cancelled.clone())?;
    // No producer task: each SDK poll performs at most one bounded Range GET.
    Ok(Box::pin(async_stream::try_stream! {
        let mut offset = start;
        let mut sequence = 0;
        if start == end {
            let entry: Entry = session.json(session.url(&["entries", &target.id])?).await?;
            verify_pin(&target, &entry.target()?)?;
        }
        while offset < end {
            let length = (end - offset).min(MAX_CHUNK_BYTES as u64);
            let block_end = offset + length;
            let response = session.send(session.client
                .get(session.url(&["entries", &target.id, "content"])?)
                .header(IF_MATCH, &target.version)
                .header(RANGE, format!("bytes={offset}-{}", block_end - 1))
            ).await?;
            validate_range(&response, &target, offset, block_end)?;
            let data = session.body(response, length as usize).await?;
            if data.len() as u64 != length {
                Err(ConnectError::data_loss("HTTP range ended before all requested bytes arrived"))?;
            }
            check_cancel(&call.cancelled)?;
            sequence += 1;
            let frame = ReadFrame {
                invocation: call.invocation.clone().into(), sequence, offset, data,
                ..Default::default()
            };
            offset = block_end;
            yield frame;
        }
        check_cancel(&call.cancelled)?;
        yield ReadFrame {
            invocation: call.invocation.clone().into(), sequence: sequence + 1,
            offset, complete: true, ..Default::default()
        };
    }))
}

fn verify_pin(expected: &Target, actual: &Target) -> Result<(), ConnectError> {
    if actual.directory
        || expected.id != actual.id
        || expected.version != actual.version
        || expected.size != actual.size
    {
        return Err(ConnectError::aborted(
            "resource version changed; resolve again",
        ));
    }
    Ok(())
}

fn validate_range(
    response: &Response,
    target: &Target,
    start: u64,
    end: u64,
) -> Result<(), ConnectError> {
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return Err(status_error(response.status()));
    }
    let etag = response
        .headers()
        .get(ETAG)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ConnectError::failed_precondition("Range response requires a strong ETag")
        })?;
    if etag != target.version {
        return Err(ConnectError::aborted(
            "resource version changed; resolve again",
        ));
    }
    let range = response
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("bytes "))
        .and_then(|value| value.split_once('/'))
        .and_then(|(bounds, total)| {
            let (first, last) = bounds.split_once('-')?;
            Some((
                first.parse::<u64>().ok()?,
                last.parse::<u64>().ok()?,
                total.parse::<u64>().ok()?,
            ))
        });
    if range != Some((start, end - 1, target.size.unwrap_or(0))) {
        return Err(ConnectError::data_loss("mismatched HTTP Content-Range"));
    }
    if let Some(length) = response.headers().get(CONTENT_LENGTH)
        && length
            .to_str()
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            != Some(end - start)
    {
        return Err(ConnectError::data_loss("mismatched HTTP Content-Length"));
    }
    Ok(())
}
