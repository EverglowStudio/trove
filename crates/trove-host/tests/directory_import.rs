#![cfg(all(unix, feature = "nas"))]
#![forbid(unsafe_code)]

use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use trove_core::library::Library;
use trove_host::{Config, TroveHost, product_runtime::NasMedia};
use trove_management::{
    Error,
    media_schedule::{LocalRss, MediaSchedule, RssScope},
};

use trove_management::media_schedule::{ImportCandidate, ImportState, LocalDirectory};

#[allow(dead_code)]
#[path = "media_runtime/fixture.rs"]
mod fixture;
use fixture::*;
#[allow(dead_code)]
#[path = "media_runtime/webdav.rs"]
mod webdav;

const TAGS: [&str; 2] = ["\"one\"", "\"two\""];

struct Episodes([Vec<u8>; 2]);

impl Episodes {
    fn load() -> Self {
        let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
        let data = ["e1.mp4", "e2.mp4"].map(|name| std::fs::read(root.join(name)).unwrap());
        assert!(data.iter().all(|bytes| bytes.len() > 4096));
        assert_ne!(blake3::hash(&data[0]), blake3::hash(&data[1]));
        Self(data)
    }

    async fn list(&self, f: &Fixture, tags: [&str; 2]) {
        let mut socket = webdav::propfind(&f.server, WAIT).await;
        let mut xml = String::from(r#"<D:multistatus xmlns:D="DAV:">"#);
        for (i, tag) in tags.iter().enumerate() {
            let number = i + 1;
            let size = self.0[i].len();
            xml.push_str(&format!(
                r#"<D:response><D:href>/shows/Blue%20Skies%20S02E0{number}%201080p.mp4</D:href>
                <D:propstat><D:prop><D:resourcetype/><D:getetag>{tag}</D:getetag>
                <D:getcontentlength>{size}</D:getcontentlength></D:prop>
                <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#
            ));
        }
        xml.push_str("</D:multistatus>");
        let response = format!(
            "HTTP/1.1 207 Multi-Status\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
            xml.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    }

    async fn unpublished(&self, f: &Fixture) {
        let library = Library::local(f.host.files().owner(), WORKSPACE);
        let (clips, next) = library.media().filed_clips(String::new()).await.unwrap();
        assert!(clips.is_empty() && next.is_none());
        let files = f.host.files().owner().files().unwrap();
        for bytes in &self.0 {
            let hash = blake3::hash(bytes).to_hex().to_string();
            assert!(files.ready_path(&hash).await.is_err());
        }
        f.quiet().await;
    }

    async fn ready(&self, f: &Fixture) -> (String, String) {
        let library = Library::local(f.host.files().owner(), WORKSPACE);
        let (clips, next) = library.media().filed_clips(String::new()).await.unwrap();
        assert!(next.is_none());
        assert_eq!(clips.len(), 1);
        let rows = library.media().clip_files(&clips[0].clip_id).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].local_ready);
        let hash = &rows[0].file.hash;
        assert_eq!(hash, &blake3::hash(&self.0[1]).to_hex().to_string());
        let files = f.host.files().owner().files().unwrap();
        let path = files.ready_path(hash).await.unwrap();
        assert_eq!(std::fs::read(path).unwrap(), self.0[1]);
        (clips[0].clip_id.clone(), rows[0].item_id.clone())
    }
}

fn start(f: &Fixture) -> NasMedia {
    let probe = [
        "/opt/homebrew/bin/ffprobe",
        "/usr/local/bin/ffprobe",
        "/usr/bin/ffprobe",
    ]
    .into_iter()
    .map(PathBuf::from)
    .find(|path| path.is_file())
    .unwrap();
    f.start(probe)
}

async fn candidates(f: &Fixture) -> Vec<ImportCandidate> {
    let mut rows = MediaSchedule::import_candidates(&f.host.management().store, WORKSPACE)
        .await
        .unwrap();
    rows.sort_by_key(|row| row.number);
    rows
}

async fn open(f: &Fixture, id: &str) -> MediaSchedule {
    MediaSchedule::open(&f.host.management().store, WORKSPACE, id)
        .await
        .unwrap()
}

async fn indexed(f: &Fixture, episodes: &Episodes, tags: [&str; 2]) -> (MediaSchedule, NasMedia) {
    Library::local(f.host.files().owner(), WORKSPACE)
        .media()
        .initialize()
        .await
        .unwrap();
    let store = &f.host.management().store;
    let approve = |allow_local| {
        LocalDirectory::approve(
            store,
            WORKSPACE,
            "Blue Skies".into(),
            f.url("shows/"),
            Some(2),
            allow_local,
        )
    };
    assert!(approve(false).await.is_err());
    assert!(candidates(f).await.is_empty());
    let id = approve(true).await.unwrap();
    let s = open(f, &id).await;
    let service = start(f);
    episodes.list(f, tags).await;
    timeout(WAIT, async {
        loop {
            assert!(
                service.first_failure().is_none(),
                "{:?}",
                service.first_failure()
            );
            if let Some(index) = s.directory_index().await.unwrap() {
                assert_eq!(index.hits.len(), 2);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(candidates(f).await.is_empty());
    assert!(s.pending().await.unwrap().is_empty());
    f.quiet().await;
    s.set_directory_imports(true).await.unwrap();
    f.quiet().await;
    (s, service)
}

async fn select_second(f: &Fixture, s: &MediaSchedule) -> ImportCandidate {
    let mut rows = candidates(f).await;
    assert_eq!(rows.len(), 2);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!((row.season, row.number), (2, i as u32 + 1));
        assert_eq!(row.state, ImportState::Available);
    }
    let selected = rows.pop().unwrap();
    let request = s.request_episode(&selected.ticket).await.unwrap();
    assert_eq!(request.state, ImportState::Pending);
    assert_eq!(request.number, 2);
    selected
}

// The one-byte version probe precedes the conditional checkpoint reads.
async fn range(
    f: &Fixture,
    service: &NasMedia,
    len: usize,
    start: usize,
    end: usize,
    tag: &str,
) -> TcpStream {
    let (mut socket, head) = f.request(service).await;
    assert!(head.starts_with("get /shows/blue%20skies%20s02e02%201080p.mp4 "));
    assert!(head.contains(&format!("\r\nrange: bytes={start}-{end}\r\n")));
    if start != 0 || end != 0 {
        assert!(head.contains("\r\nif-match: \"two\"\r\n"));
    }
    let header = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{len}\r\nETag: {tag}\r\nConnection: close\r\n\r\n",
        end - start + 1
    );
    socket.write_all(header.as_bytes()).await.unwrap();
    socket
}

async fn probe(f: &Fixture, service: &NasMedia, episodes: &Episodes) {
    // A ticket must cause a fresh listing before the first byte is read.
    episodes.list(f, TAGS).await;
    let data = &episodes.0[1];
    let mut socket = range(f, service, data.len(), 0, 0, TAGS[1]).await;
    socket.write_all(&data[..1]).await.unwrap();
}

const CHUNK: usize = weft_core::files::CHECKPOINT_BYTES as usize;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES, ffprobe and 40 GiB free"]
async fn directory_manual_import_publishes_only_the_selected_episode_once() {
    let episodes = Episodes::load();
    let mut f = Fixture::new().await;
    let (s, service) = indexed(&f, &episodes, TAGS).await;
    let selected = select_second(&f, &s).await;
    probe(&f, &service, &episodes).await;
    let data = &episodes.0[1];
    for offset in (0..data.len()).step_by(CHUNK) {
        let end = (offset + CHUNK).min(data.len()) - 1;
        let mut socket = range(&f, &service, data.len(), offset, end, TAGS[1]).await;
        socket.write_all(&data[offset..=end]).await.unwrap();
    }
    timeout(3 * WAIT, async {
        loop {
            assert!(
                service.first_failure().is_none(),
                "{:?}",
                service.first_failure()
            );
            let rows = candidates(&f).await;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].state, ImportState::Available);
            if rows[1].state == ImportState::Published {
                break;
            }
            assert_eq!(rows[1].state, ImportState::Pending);
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
    timeout(WAIT, service.close()).await.unwrap().unwrap();
    assert!(s.pending().await.unwrap().is_empty());
    let identity = episodes.ready(&f).await;
    drop((s, service));
    f.host.close().await.unwrap();
    f.host = TroveHost::open(f.config.clone()).await.unwrap();
    let s = open(&f, &selected.subscription).await;
    let service = start(&f);
    assert_eq!(
        s.request_episode(&selected.ticket).await.unwrap().state,
        ImportState::Published
    );
    f.quiet().await;
    timeout(WAIT, service.close()).await.unwrap().unwrap();
    assert!(service.first_failure().is_none());
    assert_eq!(episodes.ready(&f).await, identity);
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES, ffprobe and 40 GiB free"]
async fn weak_or_missing_directory_revisions_never_offer_imports() {
    let episodes = Episodes::load();
    let f = Fixture::new().await;
    let (s, service) = indexed(&f, &episodes, ["W/\"one\"", ""]).await;
    assert!(candidates(&f).await.is_empty());
    assert!(s.pending().await.unwrap().is_empty());
    timeout(WAIT, service.close()).await.unwrap().unwrap();
    assert!(service.first_failure().is_none());
    episodes.unpublished(&f).await;
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES, ffprobe and 40 GiB free"]
async fn changed_directory_revision_cannot_publish() {
    let episodes = Episodes::load();
    enum Change {
        Listing,
        Probe,
        Transfer,
    }
    for change in [Change::Listing, Change::Probe, Change::Transfer] {
        let f = Fixture::new().await;
        let (s, service) = indexed(&f, &episodes, TAGS).await;
        select_second(&f, &s).await;
        if matches!(change, Change::Listing) {
            episodes.list(&f, [TAGS[0], "\"replacement\""]).await;
        } else {
            let data = &episodes.0[1];
            let size = if matches!(change, Change::Probe) {
                episodes.list(&f, TAGS).await;
                1
            } else {
                probe(&f, &service, &episodes).await;
                CHUNK.min(data.len())
            };
            let mut socket = range(&f, &service, data.len(), 0, size - 1, "\"replacement\"").await;
            // The client may reject the headers before consuming the body.
            let _ = socket.write_all(&data[..size]).await;
        }
        // Wait for the decision before closing; shutdown must not cause the rejection.
        timeout(WAIT, async {
            loop {
                let rows = candidates(&f).await;
                assert!(rows.iter().all(|row| row.state != ImportState::Published));
                if service.first_failure().is_some()
                    || !rows.iter().any(|row| row.state == ImportState::Pending)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        timeout(WAIT, service.close()).await.unwrap().unwrap();
        episodes.unpublished(&f).await;
        f.host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES, ffprobe and 40 GiB free"]
async fn revoking_directory_access_drains_an_inflight_range() {
    let episodes = Episodes::load();
    for revoke_listing in [false, true] {
        let f = Fixture::new().await;
        let (s, service) = indexed(&f, &episodes, TAGS).await;
        let selected = select_second(&f, &s).await;
        probe(&f, &service, &episodes).await;
        let data = &episodes.0[1];
        let end = CHUNK.min(data.len()) - 1;
        let mut socket = range(&f, &service, data.len(), 0, end, TAGS[1]).await;
        socket.write_all(&data[..end]).await.unwrap();
        assert!(
            timeout(Duration::from_millis(100), socket.read_u8())
                .await
                .is_err()
        );
        timeout(WAIT, async {
            if revoke_listing {
                s.set_directory_automatic(false).await.unwrap();
            } else {
                s.set_directory_imports(false).await.unwrap();
            }
            assert!(socket.read_u8().await.is_err());
        })
        .await
        .unwrap();
        let _ = socket.write_all(&data[end..=end]).await;
        assert!(s.request_episode(&selected.ticket).await.is_err());
        assert!(candidates(&f).await.is_empty());
        if revoke_listing {
            assert!(matches!(s.directory_index().await, Err(Error::Disabled)));
        } else {
            assert!(s.directory_index().await.unwrap().is_some());
        }
        timeout(WAIT, service.close()).await.unwrap().unwrap();
        assert!(
            service.first_failure().is_none(),
            "{:?}",
            service.first_failure()
        );
        episodes.unpublished(&f).await;
        f.host.close().await.unwrap();
    }
}
