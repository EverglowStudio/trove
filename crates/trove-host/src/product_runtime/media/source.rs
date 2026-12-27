//! Depth-one scans return metadata only. A separate import ticket authorizes
//! opening one freshly matched original through the very same DAV source.
use std::sync::Arc;
use trove_management::{
    Error, Result,
    media_schedule::{DirectoryContent, DirectoryFile, DirectoryLocator, LocalDirectory},
};
use trove_media_library::{Approval, Opened, Package, Source, dav::DavEntry};
use weft_core::CancellationToken;

fn approve(scope: &LocalDirectory) -> Result<Arc<Source>> {
    let manifest = serde_json::json!({
        "type":"webdav", "id":"directory", "version":"1", "base":scope.base
    })
    .to_string();
    let package =
        Package::parse(&manifest, None).map_err(|_| Error::Invalid("invalid directory source"))?;
    let grant = Approval {
        digest: package.preview().digest.clone(),
        instance: "directory".into(),
        base: scope.base.clone(),
        allow_local: scope.allow_local,
        allow_post: false,
        scraper_id: None,
    };
    package.approve(grant).map_err(|_| Error::Disabled)
}

async fn files(source: &Arc<Source>, stop: &CancellationToken) -> Result<Vec<DavEntry>> {
    tokio::select! {
        biased;
        _ = stop.cancelled() => Err(Error::Closed),
        entries = source.dav_list("") => entries
            .map(|entries| entries.into_iter().filter(|entry| !entry.is_dir).collect())
            .map_err(|_| Error::Evidence("directory listing failed")),
    }
}

pub(super) async fn list_collection(
    scope: LocalDirectory,
    stop: CancellationToken,
) -> Result<Vec<DirectoryFile>> {
    let source = approve(&scope)?;
    let result = files(&source, &stop).await;
    source.disable().await;
    Ok(result?.iter().map(metadata).collect())
}

fn metadata(entry: &DavEntry) -> DirectoryFile {
    DirectoryFile {
        leaf: entry.path.clone(),
        length: entry.size,
        validator: entry.listing_etag().map(str::to_owned),
    }
}

async fn select_file(
    source: &Arc<Source>,
    locator: &DirectoryLocator,
    stop: &CancellationToken,
) -> Result<DavEntry> {
    let mut entries = files(source, stop).await?;
    let selected = locator.select(entries.iter().map(metadata).collect())?;
    Ok(entries.swap_remove(selected))
}

struct Content {
    source: Arc<Source>,
    opened: Opened,
    generation: u64,
}

pub(super) async fn open(
    locator: DirectoryLocator,
    stop: CancellationToken,
) -> Result<impl DirectoryContent> {
    let source = approve(locator.scope())?;
    let entry = match select_file(&source, &locator, &stop).await {
        Ok(entry) => entry,
        Err(error) => {
            source.disable().await;
            return Err(error);
        }
    };
    // DavEntry checks both listing validators against the first 206. Disable
    // cancels transport but needs the open lease back before it can finish.
    let opening = entry.open();
    tokio::pin!(opening);
    let result = tokio::select! {
        biased;
        _ = stop.cancelled() => {
            // Retain a racing success until disable has drained registered sessions.
            let ((), opened) = tokio::join!(source.disable(), &mut opening);
            if let Ok(opened) = opened {
                close_session(&opened).await?;
            }
            return Err(Error::Closed);
        }
        result = &mut opening => result,
    };
    let opened = match result {
        Ok(opened) => opened,
        Err(_) => {
            source.disable().await;
            return Err(if stop.is_cancelled() {
                Error::Closed
            } else {
                Error::Evidence("directory revision check failed")
            });
        }
    };
    let content = Content {
        source,
        generation: opened.session.snapshot().generation,
        opened,
    };
    if stop.is_cancelled() {
        content.close().await?;
        return Err(Error::Closed);
    }
    Ok(content)
}

impl DirectoryContent for Content {
    async fn read(
        &mut self,
        offset: u64,
        length: usize,
        stop: CancellationToken,
    ) -> Result<Vec<u8>> {
        if stop.is_cancelled() {
            return Err(Error::Closed);
        }
        if length == 0 || length > 4 * 1024 * 1024 {
            return Err(Error::Invalid("invalid directory read length"));
        }
        let result = self
            .opened
            .session
            .read_for_download(self.generation, offset, length)
            .map_err(|_| Error::Evidence("directory read rejected"))?
            .wait_drained(&stop)
            .await;
        if stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let buffer = result.map_err(|_| Error::Evidence("directory read failed"))?;
        let bytes = buffer
            .bytes()
            .map_err(|_| Error::Evidence("directory read expired"))?;
        if bytes.len() != length {
            return Err(Error::Evidence("incomplete directory read"));
        }
        Ok(bytes.to_vec())
    }

    async fn close(self) -> Result<()> {
        let result = close_session(&self.opened).await;
        self.source.disable().await;
        result
    }
}

async fn close_session(opened: &Opened) -> Result<()> {
    let result = opened.session.close().await;
    if result.is_ok_and(|report| report == Default::default()) {
        Ok(())
    } else {
        Err(Error::Evidence("directory session close failed"))
    }
}
