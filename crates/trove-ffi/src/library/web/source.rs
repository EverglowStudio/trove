use super::{LibraryRangeIo, LibraryRangeIoError, LibraryRangeRequest, LibraryRangeResponse};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Mutex as AsyncMutex;
use uniffi::async_runtime::BoxFuture;
use weft_core::{CancellationToken, client::Client, file_reads::ReadTicket};
use weft_media::{
    MediaError, MediaResult, MediaSource, READ_BLOCK_BYTES, ReadChannel, Representation,
    SourceDescriptor, SourceIdentity, SourceRead,
};

pub(super) struct WebSource {
    descriptor: SourceDescriptor,
    hash: String,
    client: Client,
    origin: String,
    io: Arc<dyn LibraryRangeIo>,
    ticket: AsyncMutex<Option<ReadTicket>>,
    closed: AtomicBool,
    cleanup: Mutex<Option<MediaError>>,
    library_cleanup: Arc<Mutex<Option<LibraryRangeIoError>>>,
}

impl WebSource {
    pub(super) fn new(
        client: Client,
        origin: String,
        io: Arc<dyn LibraryRangeIo>,
        library_cleanup: Arc<Mutex<Option<LibraryRangeIoError>>>,
        ticket: ReadTicket,
        representation: Representation,
    ) -> Self {
        Self {
            descriptor: SourceDescriptor {
                identity: SourceIdentity::Cas {
                    hash: ticket.hash.clone(),
                },
                size: ticket.size,
                representation,
                channel: ReadChannel::Pinned,
            },
            hash: ticket.hash.clone(),
            client,
            origin,
            io,
            ticket: AsyncMutex::new(Some(ticket)),
            closed: AtomicBool::new(false),
            cleanup: Mutex::new(None),
            library_cleanup,
        }
    }

    fn check(&self, cancel: &CancellationToken) -> MediaResult<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(MediaError::Closed)
        } else if cancel.is_cancelled() {
            Err(MediaError::Cancelled)
        } else {
            Ok(())
        }
    }

    fn remember_cleanup(&self, error: LibraryRangeIoError) {
        self.cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get_or_insert(io_error(error));
        self.library_cleanup
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get_or_insert(error);
    }

    async fn renew_ticket(
        &self,
        expired_path: &str,
        cancel: &CancellationToken,
    ) -> MediaResult<ReadTicket> {
        let mut current = self.ticket.lock().await;
        self.check(cancel)?;
        let ticket = current.as_ref().ok_or(MediaError::Closed)?;
        if ticket.path != expired_path {
            return Ok(ticket.clone());
        }
        // The mutex coalesces concurrent expiry. Never query the mutable Item
        // again and never drop this control future on read/Library cancellation.
        let ticket =
            self.client
                .file_open_read(&self.hash, 60)
                .await
                .map_err(|error| match error.code {
                    weft_core::ErrorCode::DataLoss => MediaError::Integrity,
                    _ => MediaError::Io,
                })?;
        validate_ticket(&ticket, &self.hash, self.descriptor.size)?;
        *current = Some(ticket.clone());
        self.check(cancel)?;
        Ok(ticket)
    }

    async fn read(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> MediaResult<SourceRead> {
        self.check(&cancel)?;
        let end = offset
            .checked_add(length as u64)
            .ok_or(MediaError::InvalidInput)?;
        if length > READ_BLOCK_BYTES || end > self.descriptor.size {
            return Err(MediaError::InvalidInput);
        }
        if length == 0 {
            return Ok(SourceRead {
                source: self.descriptor.clone(),
                bytes: Default::default(),
            });
        }
        let mut ticket = self.ticket.lock().await.clone().ok_or(MediaError::Closed)?;
        for attempt in 0..2 {
            self.check(&cancel)?;
            let response = self
                .io
                .read_range(
                    LibraryRangeRequest {
                        url: format!("{}{}", self.origin, ticket.path),
                        range: format!("bytes={offset}-{}", end - 1),
                        if_match: ticket.etag.clone(),
                        max_bytes: length as u32,
                    },
                    Arc::new(crate::MediaReadCancellation {
                        inner: cancel.clone(),
                    }),
                )
                .await
                .map_err(io_error)?;
            // Await the same callback to completion before interpreting status,
            // retrying, returning cancellation or releasing a session lease.
            if let Some(error) = response.cleanup_error {
                self.remember_cleanup(error);
            }
            if matches!(response.status, 401 | 403)
                && attempt == 0
                && response.body_error.is_none()
                && response.cleanup_error.is_none()
                && !cancel.is_cancelled()
            {
                self.check(&cancel)?;
                ticket = self.renew_ticket(&ticket.path, &cancel).await?;
                continue;
            }
            validate_response(
                &response,
                &ticket.etag,
                offset,
                length,
                self.descriptor.size,
            )?;
            self.check(&cancel)?;
            return Ok(SourceRead {
                source: self.descriptor.clone(),
                bytes: response.bytes.into(),
            });
        }
        Err(MediaError::Io)
    }
}

impl MediaSource for WebSource {
    fn descriptor(&self) -> SourceDescriptor {
        self.descriptor.clone()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(self.read(offset, length, cancel))
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            // MediaSession has already drained the actual reads. Sibling sources
            // and the directory keep using the shared I/O and product Client.
            self.closed.store(true, Ordering::Release);
            self.ticket.lock().await.take();
            self.cleanup
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .map_or(Ok(()), Err)
        })
    }
}

pub(super) fn validate_ticket(ticket: &ReadTicket, hash: &str, size: u64) -> MediaResult<()> {
    // Core validates path, hash syntax, strong ETag and expiry; compare against
    // the actual selected Item as well, including its exact immutable size.
    if ticket.hash != hash || ticket.size != size || ticket.etag != format!("\"{hash}\"") {
        return Err(MediaError::Integrity);
    }
    Ok(())
}

pub(super) fn io_error(error: LibraryRangeIoError) -> MediaError {
    match error {
        LibraryRangeIoError::Aborted => MediaError::Cancelled,
        LibraryRangeIoError::Io => MediaError::Io,
        LibraryRangeIoError::ByteLimit => MediaError::Integrity,
    }
}

fn validate_response(
    response: &LibraryRangeResponse,
    etag: &str,
    offset: u64,
    length: usize,
    size: u64,
) -> MediaResult<()> {
    // Already established protocol errors take precedence over later body
    // cancellation. A real aborted body takes precedence over its short length.
    match response.status {
        206 => {}
        412 => return Err(MediaError::SourceChanged),
        200 | 416 => return Err(MediaError::Integrity),
        _ => return Err(MediaError::Io),
    }
    let range = format!("bytes {offset}-{}/{size}", offset + length as u64 - 1);
    let content_length = response.content_length.as_deref().and_then(|value| {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            None
        } else {
            value.parse::<u64>().ok()
        }
    });
    if response.etag.as_deref() != Some(etag)
        || response.content_range.as_deref() != Some(range.as_str())
        || content_length != Some(length as u64)
        || response
            .content_encoding
            .as_deref()
            .is_some_and(|value| !value.eq_ignore_ascii_case("identity"))
    {
        return Err(MediaError::Integrity);
    }
    if let Some(error) = response.body_error {
        return Err(io_error(error));
    }
    if response.bytes.len() != length {
        return Err(MediaError::Integrity);
    }
    if let Some(error) = response.cleanup_error {
        return Err(io_error(error));
    }
    Ok(())
}
