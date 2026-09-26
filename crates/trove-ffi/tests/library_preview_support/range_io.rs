//! Independent byte-only adapter for native execution of the portable Library.
use bytes::Bytes;
use http::{Request, header};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::net::TcpStream;
use trove_ffi::{
    LibraryRangeIo, LibraryRangeIoError as Error, LibraryRangeRequest, LibraryRangeResponse,
    MediaReadCancellation,
};
use uniffi::async_runtime::BoxFuture;

#[derive(Default)]
pub struct RangeIo {
    pub calls: AtomicUsize,
    pub close_calls: AtomicUsize,
    pub active: AtomicUsize,
}

impl LibraryRangeIo for RangeIo {
    fn read_range(
        &self,
        request: LibraryRangeRequest,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<LibraryRangeResponse, Error>> {
        Box::pin(async move {
            assert!(request.max_bytes <= weft_media::READ_BLOCK_BYTES as u32);
            self.calls.fetch_add(1, Ordering::AcqRel);
            self.active.fetch_add(1, Ordering::AcqRel);
            let _active = Active(&self.active);
            let uri: http::Uri = request.url.parse().map_err(|_| Error::Io)?;
            let address = uri.authority().ok_or(Error::Io)?.as_str();
            let socket = TcpStream::connect(address).await.map_err(|_| Error::Io)?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(socket))
                    .await
                    .map_err(|_| Error::Io)?;
            let driver = tokio::spawn(connection);
            let read = async {
                let query = Request::builder()
                    .method("GET")
                    .uri(uri.path_and_query().unwrap().as_str())
                    .header(header::HOST, address)
                    .header(header::CONNECTION, "close")
                    .header(header::RANGE, request.range)
                    .header(header::IF_MATCH, request.if_match)
                    .body(Full::new(Bytes::new()))
                    .unwrap();
                let response = sender.send_request(query).await.map_err(|_| Error::Io)?;
                let field = |name| {
                    response
                        .headers()
                        .get(name)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned)
                };
                let mut result = LibraryRangeResponse {
                    status: response.status().as_u16(),
                    etag: field(header::ETAG),
                    content_range: field(header::CONTENT_RANGE),
                    content_length: field(header::CONTENT_LENGTH),
                    content_encoding: field(header::CONTENT_ENCODING),
                    bytes: Vec::new(),
                    body_error: None,
                    cleanup_error: None,
                };
                let mut body = response.into_body();
                while let Some(frame) = body.frame().await {
                    let frame = frame.map_err(|_| Error::Io)?;
                    if let Ok(bytes) = frame.into_data() {
                        if bytes.len() > request.max_bytes as usize - result.bytes.len() {
                            return Err(Error::ByteLimit);
                        }
                        result.bytes.extend_from_slice(&bytes);
                    }
                }
                Ok(result)
            };
            let result = tokio::select! { biased;
                _ = cancellation.cancelled() => Err(Error::Aborted),
                result = read => result,
            };
            drop(sender);
            if result.is_err() {
                driver.abort();
            }
            let joined = driver.await;
            if result.is_ok() && !matches!(joined, Ok(Ok(()))) {
                return Err(Error::Io);
            }
            result
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.close_calls.fetch_add(1, Ordering::AcqRel);
            assert_eq!(
                self.active.load(Ordering::Acquire),
                0,
                "Library must join actual reads before its unique I/O close"
            );
            Ok(())
        })
    }
}

struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
