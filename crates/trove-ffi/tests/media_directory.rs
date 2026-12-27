#![cfg(all(unix, not(target_os = "tvos")))]
//! Compare a DAV directory and a fresh, independently approved directory
//! resolver. Both origins are gone before the saved items are opened again.
use bytes::Bytes;
use futures::StreamExt;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{net::TcpListener, time::timeout};
use trove_ffi::*;
use weft_core::CancellationToken;

#[path = "media_directory/interrupt.rs"]
mod interrupt;

const DIRECTORY: &str = r#"
export async function catalog({cursor}, ctx) {
  const page = await ctx.http.postJson("/list", {body:{marker:cursor || ""}});
  return {items:page.items.map(i=>({key:"file:d:"+i.file_id,title:i.name,folder:false})),
          cursor:page.next_marker || null};
}
export async function detail({key,cursor}, ctx) {
  return {key,...await catalog({cursor},ctx)};
}
export function resolveStream({key}, ctx) {
  const body = {drive_id:"d",file_id:key.split(":")[2],expire_sec:60};
  return {request:{url:ctx.config.baseUrl+"download",method:"POST",body},urlPointer:"/url"};
}
"#;

struct Origin {
    direct: bool,
    base: String,
    data: [Bytes; 2],
    issued: [AtomicUsize; 2],
    visible: AtomicUsize,
    listed: std::sync::Mutex<Option<std::time::Instant>>,
}

impl Origin {
    fn package(&self) -> std::sync::Arc<TroveMediaPreview> {
        if self.direct {
            let spec = json!({"id":"drive","version":"1","apiVersion":1,"entry":"main.js",
                "permissions":{"network":["127.0.0.1"]},"capabilities":["catalog","resolveStream","detail"],
                "directory":{"info":"/info","list":"/list","download":"/download"}});
            TroveMediaPreview::local(spec.to_string(), Some(DIRECTORY.into())).unwrap()
        } else {
            let spec = json!({"id":"dav","version":"1","type":"webdav","base":self.base});
            TroveMediaPreview::local(spec.to_string(), None).unwrap()
        }
    }

    async fn reply(&self, request: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
        let (head, body) = request.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        let path = head.uri.path();
        assert_eq!(head.headers["authorization"], "Bearer fixture");
        let response = Response::builder();
        let reply = match (head.method.as_str(), path) {
            ("PROPFIND", "/") if !self.direct => {
                assert_eq!(head.headers["depth"], "1");
                let mut xml = String::from(r#"<D:multistatus xmlns:D="DAV:">"#);
                for (i, bytes) in self
                    .data
                    .iter()
                    .take(self.visible.load(Ordering::Acquire))
                    .enumerate()
                {
                    let n = i + 1;
                    let size = bytes.len();
                    xml.push_str(&format!(
                        r#"<D:response><D:href>/e{n}.mp4</D:href>
                      <D:propstat><D:prop><D:resourcetype/><D:getetag>"e{n}"</D:getetag>
                      <D:getcontentlength>{size}</D:getcontentlength></D:prop>
                      <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#
                    ));
                }
                xml.push_str("</D:multistatus>");
                response.status(207).body(Full::new(xml.into()))
            }
            ("POST", "/list") if self.direct => {
                let marker = serde_json::from_slice::<Value>(&body).unwrap()["marker"].clone();
                let (id, next) = match marker.as_str().unwrap() {
                    "" if self.visible.load(Ordering::Acquire) == 1 => ("e1", ""),
                    "" => ("e1", "more"),
                    "more" if self.visible.load(Ordering::Acquire) == 3 => ("e1", ""),
                    "more" => ("e2", ""),
                    _ => panic!("invalid cursor"),
                };
                let json = json!({"items":[{"drive_id":"d","parent_file_id":"root","type":"file",
                    "file_id":id,"name":format!("{id}.mp4")}],"next_marker":next});
                response.body(Full::new(json.to_string().into()))
            }
            ("POST", "/download") if self.direct => {
                let args: Value = serde_json::from_slice(&body).unwrap();
                let id = args["file_id"].as_str().unwrap();
                assert_eq!(args, json!({"drive_id":"d","file_id":id,"expire_sec":60}));
                let i = ["e1", "e2"].iter().position(|x| *x == id).unwrap();
                let version = self.issued[i].fetch_add(1, Ordering::SeqCst);
                let url = format!("{}{id}.mp4?v={version}", self.base);
                response.body(Full::new(json!({"url":url}).to_string().into()))
            }
            ("GET", "/e1.mp4" | "/e2.mp4") => {
                let i = usize::from(path == "/e2.mp4");
                let bytes = &self.data[i];
                let range = head.headers["range"]
                    .to_str()
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap();
                let (a, b) = range.split_once('-').unwrap();
                let (a, b) = (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap());
                let version = format!(r#""e{}""#, i + 1);
                if range != "0-0" {
                    assert_eq!(head.headers["if-match"], version);
                    if self.direct && i == 1 && head.uri.query() == Some("v=0") {
                        return Ok(response.status(403).body(Full::new(Bytes::new())).unwrap());
                    }
                }
                response
                    .status(206)
                    .header("etag", version)
                    .header("content-range", format!("bytes {a}-{b}/{}", bytes.len()))
                    .header("content-type", "video/mp4")
                    .body(Full::new(bytes.slice(a..=b)))
            }
            _ => panic!("unexpected request"),
        };
        if matches!(path, "/" | "/list") {
            *self.listed.lock().unwrap() = Some(std::time::Instant::now());
        }
        Ok(reply.unwrap())
    }

    async fn serve(&self, socket: &TcpListener, stop: CancellationToken) {
        loop {
            let connection = tokio::select! {
                _ = stop.cancelled() => return,
                accepted = socket.accept() => accepted.unwrap().0,
            };
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(connection), service_fn(|r| self.reply(r)))
                .await
                .unwrap();
        }
    }
}

async fn round_trip(data: &[Bytes; 2], direct: bool) -> Vec<String> {
    let root = tempfile::tempdir().unwrap();
    let host = root.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(host.clone(), "personal".into())
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = Origin {
        direct,
        base: format!("http://{}/", socket.local_addr().unwrap()),
        data: data.clone(),
        issued: Default::default(),
        visible: AtomicUsize::new(2),
        listed: Default::default(),
    };
    let stop = CancellationToken::new();
    let save = async {
        let package = origin.package();
        let grant = MediaPluginGrant {
            digest: package.info().digest,
            instance: "private".into(),
            base: origin.base.clone(),
            allow_local: true,
            allow_post: direct,
            scraper_id: None,
            access: Some(MediaPluginAccess::Bearer {
                token: "fixture".into(),
            }),
        };
        let key = browser
            .install(
                package.clone(),
                grant,
                if package.info().capabilities.iter().any(|c| c == "webdav") {
                    trove_ffi::MediaTrial::WebDav
                } else {
                    trove_ffi::MediaTrial::Catalog {
                        title: String::new(),
                    }
                },
            )
            .await
            .unwrap();
        browser.browse(key.clone(), String::new()).await.unwrap();
        let mut hashes = Vec::new();
        for (i, bytes) in data.iter().enumerate() {
            if direct && i == 1 {
                let page = browser.snapshot();
                assert!(page.has_next);
                browser.next_page(page.revision).await.unwrap();
            }
            let page = browser.snapshot();
            assert_eq!(page.has_next, direct && i == 0);
            let title = format!("e{}.mp4", i + 1);
            let pos = page
                .entries
                .iter()
                .position(|x| !x.folder && x.title == title)
                .unwrap();
            let player = browser
                .play(page.revision, pos as u32, "phone".into())
                .await
                .unwrap();
            assert!(!player.is_local());
            assert!(player.save(1, 1000 + i as u64, false).await.unwrap());
            let target = player
                .download_offline(title)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(target.expected_size, bytes.len() as u64);
            hashes.push(target.expected_hash);
            assert!(player.media().close().await.unwrap().first_error.is_none());
        }
        // Playing consumed a command ticket, but the directory is still current.
        let mut changes = browser.directory_updates(browser.snapshot().revision);
        assert_eq!(
            changes.next().await.unwrap().unwrap(),
            browser.snapshot().revision
        );
        assert_eq!(browser.snapshot().entries.len(), 2);
        drop(changes);
        browser.disable(key).await.unwrap();
        stop.cancel();
        hashes
    };
    let (hashes, ()) = timeout(Duration::from_secs(30), async {
        tokio::join!(save, origin.serve(&socket, stop.clone()))
    })
    .await
    .unwrap();
    if direct {
        assert_eq!(origin.issued.map(|v| v.into_inner()), [1, 2]);
    }
    browser.close().await;
    assert!(library.close().await.first_error.is_none());
    drop((library, browser));
    let library = TroveLibrary::open_existing(host, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    browser.downloads().await.unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 2);
    for (index, row) in page.entries.iter().enumerate() {
        let saved = browser
            .play(page.revision, index as u32, "tablet".into())
            .await
            .unwrap();
        assert!(saved.is_local());
        let i = ["e1.mp4", "e2.mp4"]
            .iter()
            .position(|title| row.title == *title)
            .unwrap();
        assert_eq!(saved.position_ms(), 1000 + i as u64);
        let media = saved.media();
        let generation = media.snapshot().generation;
        for (n, chunk) in data[i].chunks(256 << 10).enumerate() {
            let buffer = media
                .read_at(
                    generation,
                    (n * (256 << 10)) as u64,
                    chunk.len() as u32,
                    WorkPriority::Visible,
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            let mut actual = vec![0; chunk.len()];
            buffer.copy_into(&mut actual).unwrap();
            assert!(actual == chunk);
        }
        assert!(media.close().await.unwrap().first_error.is_none());
    }
    browser.close().await;
    assert!(library.close().await.first_error.is_none());
    hashes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated episode pair and 40 GiB free"]
async fn cold_directory_replacement_preserves_both_episodes() {
    let root = std::path::PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let data =
        ["e1.mp4", "e2.mp4"].map(|name| Bytes::from(std::fs::read(root.join(name)).unwrap()));
    let old = round_trip(&data, false).await;
    assert_ne!(old[0], old[1]);
    assert_eq!(round_trip(&data, true).await, old);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn folder_refresh_is_atomic_and_stops_on_disable() {
    tokio::join!(check_folder(false, false), check_folder(true, false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "waits for both real directory deadlines, about three hours"]
async fn folder_refresh_with_an_idle_queue() {
    tokio::join!(check_folder(false, true), check_folder(true, true));
}

async fn check_folder(direct: bool, timed: bool) {
    let root = tempfile::tempdir().unwrap();
    let app = TroveLibrary::initialize_local(
        root.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(app.clone());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = Origin {
        direct,
        base: format!("http://{}/", socket.local_addr().unwrap()),
        data: [Bytes::from_static(b"first"), Bytes::from_static(b"second")],
        issued: Default::default(),
        visible: AtomicUsize::new(1),
        listed: Default::default(),
    };
    let stop = CancellationToken::new();
    let run = async {
        let package = origin.package();
        let grant = MediaPluginGrant {
            digest: package.info().digest,
            instance: "private".into(),
            base: origin.base.clone(),
            allow_local: true,
            allow_post: direct,
            scraper_id: None,
            access: Some(MediaPluginAccess::Bearer {
                token: "fixture".into(),
            }),
        };
        let key = browser
            .install(
                package.clone(),
                grant,
                if package.info().capabilities.iter().any(|c| c == "webdav") {
                    trove_ffi::MediaTrial::WebDav
                } else {
                    trove_ffi::MediaTrial::Catalog {
                        title: String::new(),
                    }
                },
            )
            .await
            .unwrap();
        browser.browse(key.clone(), String::new()).await.unwrap();
        let initial = browser.snapshot();
        assert!(initial.can_watch_directory);
        let mut changes = browser.directory_updates(initial.revision);
        let first = changes.next().await.unwrap().unwrap();
        assert_eq!(first, browser.snapshot().revision);
        assert_eq!(browser.snapshot().entries.len(), 1);
        assert!(
            browser
                .directory_updates(initial.revision)
                .next()
                .await
                .is_none()
        );
        let now = std::time::Instant::now();
        origin.visible.store(2, Ordering::Release);
        println!("directory direct={direct} visible=2 timed={timed}");
        if !timed {
            drop(changes);
            changes = browser.directory_updates(first);
        }
        let mut states = browser.states();
        assert_eq!(states.next().await.unwrap().unwrap().revision, first);
        let second = changes.next().await.unwrap().unwrap();
        let page = states.next().await.unwrap().unwrap();
        let published = std::time::Instant::now();
        let update = origin.listed.lock().unwrap().unwrap();
        let scan = update.checked_duration_since(now).unwrap();
        let matched = published.checked_duration_since(update).unwrap();
        println!(
            "directory direct={direct} recheck_us={} match_us={}",
            scan.as_micros(),
            matched.as_micros()
        );
        if timed {
            assert!(scan >= Duration::from_secs(177 * 60));
        }
        assert!(scan <= Duration::from_secs(3 * 3600));
        assert!(matched <= Duration::from_secs(300));
        assert_eq!(page.revision, second);
        assert!(second > first && !page.has_next);
        let mut names: Vec<_> = page.entries.iter().map(|e| e.title.as_str()).collect();
        names.sort();
        assert_eq!(names, ["e1.mp4", "e2.mp4"]);
        if direct {
            origin.visible.store(3, Ordering::Release);
            let mut corrupt = browser.directory_updates(second);
            assert_eq!(corrupt.next().await.unwrap(), Err(LibraryError::Integrity));
            assert!(corrupt.next().await.is_none());
            assert_eq!(browser.snapshot().revision, second);
            assert_eq!(browser.snapshot().entries.len(), 2);
        }
        assert!(origin.issued.iter().all(|n| n.load(Ordering::Relaxed) == 0));
        let next = changes.next();
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        browser.disable(key).await.unwrap();
        assert!(
            timeout(Duration::from_secs(2), next)
                .await
                .unwrap()
                .is_none()
        );
        assert!(!browser.snapshot().can_watch_directory);
        stop.cancel();
    };
    timeout(Duration::from_secs(if timed { 10860 } else { 30 }), async {
        tokio::join!(run, origin.serve(&socket, stop.clone()));
    })
    .await
    .unwrap();
    browser.close().await;
    drop(browser);
    assert!(app.close().await.first_error.is_none());
}
