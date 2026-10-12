//! Test-only gates around real FileStore reads, served by the real TLS/Bearer router.
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use weft_core::{CancellationToken, files::FileStore, proto::weft::files::v1 as wire};

pub struct GateFiles {
    store: FileStore,
    pub entered: CancellationToken,
    pub release: CancellationToken,
    pub active: AtomicUsize,
    pub chunks: AtomicUsize,
}
impl GateFiles {
    pub fn new(store: FileStore) -> Self {
        Self {
            store,
            entered: CancellationToken::new(),
            release: CancellationToken::new(),
            active: AtomicUsize::new(0),
            chunks: AtomicUsize::new(0),
        }
    }
}
struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[allow(refining_impl_trait)]
impl wire::FileService for GateFiles {
    async fn manifest(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, wire::ManifestRequest>,
    ) -> ServiceResult<wire::FileManifest> {
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let value = tokio::task::spawn_blocking(move || store.manifest(&hash))
            .await
            .unwrap()
            .map_err(|_| ConnectError::data_loss("real fixture manifest rejected"))?;
        Ok(Response::new(wire::FileManifest {
            hash: value.hash,
            size: value.size,
            ..Default::default()
        }))
    }
    async fn manifest_page(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, wire::ManifestPageRequest>,
    ) -> ServiceResult<wire::FileManifestPage> {
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let start = request.start;
        let page = tokio::task::spawn_blocking(move || store.manifest_page(&hash, start))
            .await
            .unwrap()
            .map_err(|_| ConnectError::data_loss("real fixture page rejected"))?;
        Ok(Response::new(wire::FileManifestPage {
            hash: page.hash,
            start: page.start,
            chunk_hashes: page.chunk_hashes.into_iter().map(|h| h.to_vec()).collect(),
            ..Default::default()
        }))
    }
    async fn download_chunk(
        &self,
        _: RequestContext,
        request: ServiceRequest<'_, wire::DownloadChunkRequest>,
    ) -> ServiceResult<wire::DownloadChunkResponse> {
        self.active.fetch_add(1, Ordering::SeqCst);
        let _active = Active(&self.active);
        self.chunks.fetch_add(1, Ordering::SeqCst);
        self.entered.cancel();
        self.release.cancelled().await;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let index = request.index;
        let data = tokio::task::spawn_blocking(move || store.chunk(&hash, index))
            .await
            .unwrap()
            .map_err(|_| ConnectError::data_loss("real fixture chunk rejected"))?;
        Ok(Response::new(wire::DownloadChunkResponse {
            data,
            ..Default::default()
        }))
    }
    async fn open_read(
        &self,
        _: RequestContext,
        _: ServiceRequest<'_, wire::OpenReadRequest>,
    ) -> ServiceResult<wire::ReadTicket> {
        Err(ConnectError::unimplemented(
            "this fixture exercises the fixed transfer protocol",
        ))
    }
}
