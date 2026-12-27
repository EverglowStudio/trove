//! Opt-in replay of an externally supplied, unmodified comment script.
//! Only the response data is synthetic. All requests stay on one loopback listener.
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::{
    convert::Infallible,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{net::TcpListener, time::timeout};
use trove_ffi::{
    MediaPluginGrant, MediaTrial, TroveLibrary, TroveMediaBrowser, TroveMediaPreview,
    TroveOnlinePlayback, WorkPriority,
};

const XML: &str = r#"<i><d p="1,1,25,16777215">companion</d></i>"#;
const CATALOG: &str = r#"
export function catalog() {
    return {items:[
        {key:"e1",title:"Series · E1",stream:"/e1.mp4",danmaku:"/e1.xml"},
        {key:"e2",title:"Series · E2",stream:"/e2.mp4"}
    ]};
}
"#;

struct Replay {
    base: String,
    data: [Bytes; 2],
    script: String,
    revised: AtomicBool,
    empty: AtomicBool,
    searches: AtomicUsize,
    lookups: AtomicUsize,
    sidecars: AtomicUsize,
}

impl Replay {
    fn etag(&self, n: usize) -> String {
        let changed = n == 1 && self.revised.load(SeqCst);
        format!(r#""e{n}-{}""#, u8::from(changed))
    }

    fn listing(&self) -> String {
        let mut xml = String::from(r#"<D:multistatus xmlns:D="DAV:">"#);
        for (name, tag, size) in [
            ("e1.mp4", self.etag(1), self.data[0].len()),
            ("e2.mp4", self.etag(2), self.data[1].len()),
            ("e1.xml", "\"xml\"".into(), XML.len()),
        ] {
            xml.push_str(&format!(
                r#"<D:response><D:href>/{name}</D:href><D:propstat>
                <D:prop><D:resourcetype/><D:getetag>{tag}</D:getetag>
                <D:getcontentlength>{size}</D:getcontentlength></D:prop>
                <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#
            ));
        }
        xml + "</D:multistatus>"
    }

    async fn reply(&self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, Infallible> {
        let (head, body) = req.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        assert!(!head.headers.contains_key("authorization"));
        if head.method == "GET" {
            assert!(body.is_empty());
        }
        let response = Response::builder();
        let path = head.uri.path();
        let result = match (head.method.as_str(), path) {
            ("PROPFIND", "/") => {
                assert_eq!(head.headers["depth"], "1");
                response.status(207).body(Full::new(self.listing().into()))
            }
            ("GET", "/e1.mp4" | "/e2.mp4") => {
                let i = usize::from(path == "/e2.mp4");
                let bytes = &self.data[i];
                let tag = self.etag(i + 1);
                let range = head.headers["range"]
                    .to_str()
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap();
                let (a, b) = range.split_once('-').unwrap();
                let (a, b) = (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap());
                if range != "0-0" {
                    assert_eq!(head.headers["if-match"], tag);
                }
                response
                    .status(206)
                    .header("etag", tag)
                    .header("content-range", format!("bytes {a}-{b}/{}", bytes.len()))
                    .header("content-type", "video/mp4")
                    .body(Full::new(bytes.slice(a..=b)))
            }
            ("GET", "/e1.xml") => {
                self.sidecars.fetch_add(1, SeqCst);
                response.body(Full::new(XML.into()))
            }
            ("GET", "/api/v2/search/episodes" | "/guest/api/v2/search/episodes") => {
                self.searches.fetch_add(1, SeqCst);
                // A complete, single-result page rules out a false pass from skipping partial pages.
                let count = match head.uri.query().unwrap() {
                    "anime=Solo" => 1,
                    "anime=Series" => 101,
                    _ => panic!("unexpected search"),
                };
                let episodes = (1..=count)
                    .map(|id| {
                        let title = match id {
                            1 => "E1".to_string(),
                            101 => "E1 original".to_string(),
                            _ => format!("Other {id}"),
                        };
                        json!({"episodeId":id,"episodeTitle":title})
                    })
                    .collect::<Vec<_>>();
                let data = json!({"success":true,"hasMore":false,
                    "animes":[{"animeTitle":"Series","episodes":episodes}]});
                response.body(Full::new(data.to_string().into()))
            }
            ("GET", "/api/v2/comment/101") => {
                let mut query = head.uri.query().unwrap().split('&').collect::<Vec<_>>();
                query.sort_unstable();
                assert_eq!(query, ["from=0", "withRelated=true"]);
                self.lookups.fetch_add(1, SeqCst);
                let comments = if self.empty.load(SeqCst) {
                    json!([])
                } else {
                    json!([{"p":"2.5,1,16777215","m":"chosen & original"}])
                };
                response.body(Full::new(
                    json!({"success":true,"comments":comments})
                        .to_string()
                        .into(),
                ))
            }
            _ => panic!("unexpected replay request"),
        };
        Ok(result.unwrap())
    }

    async fn serve(&self, listener: TcpListener) {
        loop {
            let stream = listener.accept().await.unwrap().0;
            http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(stream), service_fn(|req| self.reply(req)))
                .await
                .unwrap();
        }
    }

    async fn install(&self, browser: &TroveMediaBrowser, instance: &str) -> String {
        self.install_catalog(browser, instance, CATALOG).await
    }

    async fn install_catalog(
        &self,
        browser: &TroveMediaBrowser,
        instance: &str,
        catalog: &str,
    ) -> String {
        let (preview, trial) = if instance == "dav" {
            let spec = json!({"id":"dav","version":"1","type":"webdav","base":self.base});
            (
                TroveMediaPreview::local(spec.to_string(), None).unwrap(),
                MediaTrial::WebDav,
            )
        } else {
            let (id, script, caps, title) = if instance == "video" {
                ("video", catalog, json!(["catalog"]), "")
            } else {
                (
                    "comments",
                    self.script.as_str(),
                    json!(["catalog", "lookupDanmaku"]),
                    "Series",
                )
            };
            let spec = json!({"id":id,"apiVersion":1,"version":"1","entry":"main.js",
                "permissions":{"network":[]},"capabilities":caps});
            (
                TroveMediaPreview::local(spec.to_string(), Some(script.into())).unwrap(),
                MediaTrial::Catalog {
                    title: title.into(),
                },
            )
        };
        let grant = MediaPluginGrant {
            digest: preview.info().digest,
            instance: instance.into(),
            // A lookup under the unselected alias must never reach the server.
            base: if instance == "guest" {
                format!("{}guest/", self.base)
            } else {
                self.base.clone()
            },
            allow_local: true,
            allow_post: false,
            scraper_id: None,
            access: None,
        };
        browser.install(preview, grant, trial).await.unwrap()
    }

    async fn open(
        &self,
        browser: &TroveMediaBrowser,
        source: &str,
        n: usize,
    ) -> Arc<TroveOnlinePlayback> {
        let previous = self.sidecars.load(SeqCst);
        browser.browse(source.into(), String::new()).await.unwrap();
        let page = browser.snapshot();
        let index = page
            .entries
            .iter()
            .position(|row| {
                row.title == format!("e{n}.mp4") || row.title == format!("Series · E{n}")
            })
            .unwrap();
        let player = browser
            .play(page.revision, index as u32, "phone".into())
            .await
            .unwrap();
        let sidecar = usize::from(n == 1);
        assert_eq!(self.sidecars.load(SeqCst), previous + sidecar);
        assert_eq!(player.comment_count().await.unwrap(), sidecar as u32);
        player
    }

    fn requests(&self) -> (usize, usize) {
        (self.searches.load(SeqCst), self.lookups.load(SeqCst))
    }
}

async fn close(player: Arc<TroveOnlinePlayback>) {
    assert!(player.media().close().await.unwrap().first_error.is_none());
}

async fn verify(replay: &Replay, source: &str) {
    let root = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        root.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let video = replay.install(&browser, source).await;
    let comments = replay.install(&browser, "home").await;
    assert_eq!(replay.requests(), (1, 0));
    let first = replay.open(&browser, &video, 1).await;
    assert_eq!(browser.restore_comments(first.clone()).await.unwrap(), 0);
    assert_eq!(replay.requests(), (1, 0));
    for title in ["Solo", "Series"] {
        assert_eq!(
            browser
                .match_comments(vec![comments.clone()], title.into(), first.clone())
                .await
                .unwrap(),
            0
        );
    }
    assert_eq!(first.comment_count().await.unwrap(), 1);
    // A source without a timeline key may skip automatic searches entirely.
    let searches = replay.searches.load(SeqCst) + 2;
    let page = browser
        .comment_matches(comments.clone(), "Series".into(), first.clone())
        .await
        .unwrap();
    assert!(page.has_more());
    assert_eq!(page.items().len(), 100);
    assert_eq!(page.items()[0].title(), "Series · E1");
    let last = page.next_page().await.unwrap();
    assert!(!last.has_more());
    assert_eq!(last.items().len(), 1);
    let chosen = last.items()[0].clone();
    assert_eq!(chosen.title(), "Series · E1 original");
    assert_eq!(replay.requests(), (searches, 0));
    first.merge_comments(chosen.clone(), 0).await.unwrap();
    assert_eq!(replay.requests(), (searches, 1));
    assert_eq!(first.comment_count().await.unwrap(), 2);
    first
        .filter_comments(vec!["chosen".into()], false)
        .await
        .unwrap();
    assert_eq!(first.comment_count().await.unwrap(), 1);
    #[cfg(not(test))]
    crate::metal::render(&first, crate::metal::Track::Xml).await;
    close(first).await;

    let reopened = replay.open(&browser, &video, 1).await;
    assert!(reopened.merge_comments(chosen, 0).await.is_err());
    assert_eq!(
        browser
            .match_comments(vec![comments.clone()], "Series".into(), reopened.clone())
            .await
            .unwrap(),
        1
    );
    assert_eq!(replay.requests(), (searches, 2));
    assert_eq!(reopened.comment_count().await.unwrap(), 2);
    #[cfg(not(test))]
    crate::metal::render(&reopened, crate::metal::Track::Online).await;
    close(reopened).await;
    drop((page, last));
    browser.close().await;
    drop(browser);

    let browser = TroveMediaBrowser::new(library.clone());
    browser.restore().await.unwrap();
    let other = replay.install(&browser, "guest").await;
    assert_ne!(other, comments);
    let restored = replay.open(&browser, &video, 1).await;
    assert_eq!(
        browser
            .match_comments(vec![other], "Solo".into(), restored.clone())
            .await
            .unwrap(),
        0
    );
    let searches = replay.searches.load(SeqCst);
    assert_eq!(replay.lookups.load(SeqCst), 2);
    assert_eq!(browser.restore_comments(restored.clone()).await.unwrap(), 1);
    assert_eq!(replay.requests(), (searches, 3));
    assert_eq!(restored.comment_count().await.unwrap(), 2);
    #[cfg(not(test))]
    crate::metal::render(&restored, crate::metal::Track::Both).await;
    close(restored).await;

    let second = replay.open(&browser, &video, 2).await;
    assert_eq!(browser.restore_comments(second.clone()).await.unwrap(), 0);
    assert_eq!(second.comment_count().await.unwrap(), 0);
    assert_eq!(replay.requests(), (searches, 3));
    #[cfg(not(test))]
    crate::metal::render(&second, crate::metal::Track::Empty).await;
    close(second).await;

    replay.empty.store(true, SeqCst);
    let missing = replay.open(&browser, &video, 1).await;
    assert_eq!(browser.restore_comments(missing.clone()).await.unwrap(), 0);
    assert_eq!(replay.requests(), (searches, 4));
    assert_eq!(missing.comment_count().await.unwrap(), 1);
    let session = missing.media();
    let mut prefix = [0; 32];
    session
        .read_at(session.snapshot().generation, 0, 32, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .copy_into(&mut prefix)
        .unwrap();
    assert_eq!(&prefix[..], &replay.data[0][..32]);
    drop(session);
    close(missing).await;
    replay.empty.store(false, SeqCst);

    // Keep the same episode key, filename and size. Only its strong validator changes.
    replay.revised.store(true, SeqCst);
    let revised = replay.open(&browser, &video, 1).await;
    assert_eq!(browser.restore_comments(revised.clone()).await.unwrap(), 0);
    assert_eq!(revised.comment_count().await.unwrap(), 1);
    assert_eq!(replay.requests(), (searches, 4));
    close(revised).await;

    replay.revised.store(false, SeqCst);
    let original = replay.open(&browser, &video, 1).await;
    assert_eq!(browser.restore_comments(original.clone()).await.unwrap(), 1);
    assert_eq!(replay.requests(), (searches, 5));
    close(original).await;

    if source == "video" {
        let recut = CATALOG.replace(
            "key:\"e1\"",
            "key:\"e1\",timelineKey:\"series:1:alternate\"",
        );
        assert_ne!(recut, CATALOG);
        assert_eq!(
            replay.install_catalog(&browser, source, &recut).await,
            video
        );
        let edited = replay.open(&browser, &video, 1).await;
        assert_eq!(browser.restore_comments(edited.clone()).await.unwrap(), 0);
        assert_eq!(edited.comment_count().await.unwrap(), 1);
        assert_eq!(replay.requests(), (searches, 5));
        close(edited).await;
        assert_eq!(replay.install(&browser, source).await, video);
    }
    let current = replay.open(&browser, &video, 1).await;
    assert_eq!(browser.restore_comments(current.clone()).await.unwrap(), 1);
    assert_eq!(current.comment_count().await.unwrap(), 2);
    let stale = browser
        .comment_matches(comments.clone(), "Series".into(), current.clone())
        .await
        .unwrap();
    let selected = stale.next_page().await.unwrap().items()[0].clone();
    // Drop only the outside observer after submitting the revocation.
    {
        let mut disabling = Box::pin(browser.disable(comments.clone()));
        if let std::task::Poll::Ready(done) = futures::poll!(&mut disabling) {
            done.unwrap();
        }
    }
    timeout(Duration::from_secs(3), async {
        while browser.snapshot().plugins.iter().any(|p| p.key == comments) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("revocation must outlive its observer");
    assert_eq!(current.comment_count().await.unwrap(), 1);
    assert_eq!(browser.restore_comments(current.clone()).await.unwrap(), 0);
    assert_eq!(replay.requests(), (searches + 2, 6));
    let new_key = replay.install(&browser, "home").await;
    assert_eq!(new_key, comments);
    assert!(current.merge_comments(selected, 0).await.is_err());
    assert!(stale.next_page().await.is_err());
    assert_eq!(current.comment_count().await.unwrap(), 1);
    close(current).await;
    drop(stale);
    let fresh = replay.open(&browser, &video, 1).await;
    assert_eq!(browser.restore_comments(fresh.clone()).await.unwrap(), 0);
    assert_eq!(fresh.comment_count().await.unwrap(), 1);
    assert_eq!(replay.requests(), (searches + 3, 6));
    close(fresh).await;
    browser.close().await;
    drop(browser);
    let report = library.close().await;
    assert!(report.media_drained && report.first_error.is_none());
}

pub(crate) async fn replay(source: &str) {
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let script =
        std::fs::read_to_string(std::env::var_os("TROVE_COMMENT_REPLAY").unwrap()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = Replay {
        base: format!("http://{}/", listener.local_addr().unwrap()),
        data: ["e1.mp4", "e2.mp4"].map(|name| Bytes::from(std::fs::read(root.join(name)).unwrap())),
        script,
        revised: false.into(),
        empty: false.into(),
        searches: 0.into(),
        lookups: 0.into(),
        sidecars: 0.into(),
    };
    tokio::select! {
        _ = origin.serve(listener) => panic!("loopback stopped"),
        result = timeout(Duration::from_secs(60),verify(&origin,source)) => result.unwrap(),
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES and TROVE_COMMENT_REPLAY"]
async fn catalog_comment_binding_replay() {
    replay("video").await;
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES and TROVE_COMMENT_REPLAY"]
async fn webdav_comment_binding_replay() {
    replay("dav").await;
}
