use super::{Gate, WAIT};
use bytes::Bytes;
use http::{Request, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::{net::TcpStream, sync::Notify};
use trove_ffi::{
    LibraryRangeIo, LibraryRangeIoError as Error, LibraryRangeRequest, LibraryRangeResponse,
    MediaReadCancellation,
};
use uniffi::async_runtime::BoxFuture;
use weft_core::CancellationToken;

#[derive(Clone, Copy)]
pub enum BodyFault {
    Short,
    Oversize,
    Io,
    ByteLimit,
}

/// A finite native contract adapter, not the browser implementation. Each call
/// owns and joins a real TCP connection driver even when its observer cancels.
pub struct RangeIo {
    pub pending: AtomicUsize,
    pub calls: AtomicUsize,
    pub close_calls: AtomicUsize,
    pub close_pending: AtomicUsize,
    pub joined: AtomicUsize,
    pub closed: AtomicBool,
    pub gate: Mutex<Option<Arc<Gate>>>,
    pub fault: Mutex<Option<BodyFault>>,
    pub cleanup_fault: Mutex<Option<Error>>,
    stop: CancellationToken,
    cleanup: Mutex<Option<Error>>,
    changed: Notify,
}

impl RangeIo {
    pub fn new() -> Self {
        Self {
            pending: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
            close_calls: AtomicUsize::new(0),
            close_pending: AtomicUsize::new(0),
            joined: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            gate: Mutex::new(None),
            fault: Mutex::new(None),
            cleanup_fault: Mutex::new(None),
            stop: CancellationToken::new(),
            cleanup: Mutex::new(None),
            changed: Notify::new(),
        }
    }
    pub fn pause(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    async fn cancelled(&self, cancellation: &MediaReadCancellation) {
        tokio::select! { _ = self.stop.cancelled() => {}, _ = cancellation.cancelled() => {} }
    }

    async fn read(
        &self,
        request: LibraryRangeRequest,
        cancellation: Arc<MediaReadCancellation>,
    ) -> Result<LibraryRangeResponse, Error> {
        assert!((1..=weft_media::READ_BLOCK_BYTES as u32).contains(&request.max_bytes));
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Aborted);
        }
        self.pending.fetch_add(1, Ordering::AcqRel);
        let _active = Active(self);
        self.calls.fetch_add(1, Ordering::AcqRel);
        let uri: http::Uri = request.url.parse().map_err(|_| Error::Io)?;
        let socket = TcpStream::connect(uri.authority().ok_or(Error::Io)?.as_str())
            .await
            .map_err(|_| Error::Io)?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
            .await
            .map_err(|_| Error::Io)?;
        let driver = tokio::spawn(connection);
        let query = Request::builder()
            .method("GET")
            .uri(uri.path_and_query().unwrap().as_str())
            .header(header::HOST, uri.authority().unwrap().as_str())
            .header(header::CONNECTION, "close")
            .header(header::RANGE, request.range)
            .header(header::IF_MATCH, request.if_match)
            .body(Full::new(Bytes::new()))
            .unwrap();
        let received = tokio::select! { biased;
            _ = self.cancelled(&cancellation) => Err(Error::Aborted),
            value = sender.send_request(query) => value.map_err(|_| Error::Io),
        };
        drop(sender);
        let received = match received {
            Ok(value) => value,
            Err(error) => {
                driver.abort();
                let _ = driver.await;
                self.joined.fetch_add(1, Ordering::AcqRel);
                return Err(error);
            }
        };
        let value = |name| {
            received
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let mut response = LibraryRangeResponse {
            status: received.status().as_u16(),
            etag: value(header::ETAG),
            content_range: value(header::CONTENT_RANGE),
            content_length: value(header::CONTENT_LENGTH),
            content_encoding: value(header::CONTENT_ENCODING),
            bytes: Vec::new(),
            body_error: None,
            cleanup_error: None,
        };
        let mut body = received.into_body();
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = &gate {
            gate.entered.cancel();
            tokio::select! { biased;
                _ = self.cancelled(&cancellation) => response.body_error = Some(Error::Aborted),
                _ = gate.release.cancelled() => {},
            }
        }
        if response.status == 206 && response.body_error.is_none() {
            response.bytes.reserve(request.max_bytes as usize);
            loop {
                let frame = tokio::select! { biased;
                    _ = self.cancelled(&cancellation) => { response.body_error = Some(Error::Aborted); break; },
                    value = body.frame() => value,
                };
                match frame {
                    None => break,
                    Some(Err(_)) => {
                        response.body_error = Some(Error::Io);
                        break;
                    }
                    Some(Ok(frame)) => {
                        if let Ok(data) = frame.into_data() {
                            if data.len() > request.max_bytes as usize - response.bytes.len() {
                                response.body_error = Some(Error::ByteLimit);
                                break;
                            }
                            response.bytes.extend_from_slice(&data);
                        }
                    }
                }
            }
        }
        drop(body);
        // On any non-success/cancel path terminate and join the actual driver.
        // A dropped callback future cannot stand in for this acknowledgement.
        if response.status != 206 || response.body_error.is_some() {
            driver.abort();
        }
        let _ = tokio::time::timeout(WAIT, driver).await.unwrap();
        self.joined.fetch_add(1, Ordering::AcqRel);
        if let Some(gate) = gate {
            if response.body_error == Some(Error::Aborted) {
                gate.cancelled.cancel();
                gate.release.cancelled().await;
            }
            gate.settled.cancel();
        }
        // These faults model a faulty byte adapter after authentic HTTP facts
        // have arrived, separately from the server's real wire faults.
        match *self.fault.lock().unwrap() {
            Some(BodyFault::Short) => {
                response.bytes.pop();
            }
            Some(BodyFault::Oversize) => response.bytes.push(0),
            Some(BodyFault::Io) => response.body_error = Some(Error::Io),
            Some(BodyFault::ByteLimit) => response.body_error = Some(Error::ByteLimit),
            None => {}
        }
        response.cleanup_error = *self.cleanup_fault.lock().unwrap();
        if let Some(error) = response.cleanup_error {
            self.cleanup.lock().unwrap().get_or_insert(error);
        }
        Ok(response)
    }
}

impl LibraryRangeIo for RangeIo {
    fn read_range(
        &self,
        request: LibraryRangeRequest,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<LibraryRangeResponse, Error>> {
        Box::pin(self.read(request, cancellation))
    }
    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.close_calls.fetch_add(1, Ordering::AcqRel);
            self.close_pending
                .fetch_max(self.pending.load(Ordering::Acquire), Ordering::AcqRel);
            self.closed.store(true, Ordering::Release);
            self.stop.cancel();
            loop {
                let changed = self.changed.notified();
                if self.pending.load(Ordering::Acquire) == 0 {
                    break;
                }
                changed.await;
            }
            if let Some(error) = *self.cleanup_fault.lock().unwrap() {
                self.cleanup.lock().unwrap().get_or_insert(error);
            }
            self.cleanup.lock().unwrap().map_or(Ok(()), Err)
        })
    }
}

struct Active<'a>(&'a RangeIo);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.pending.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_one();
    }
}
