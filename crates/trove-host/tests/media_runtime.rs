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

#[path = "media_runtime/directories.rs"]
mod directories;

const WORKSPACE: &str = "personal";
const WAIT: Duration = Duration::from_secs(10);

struct Fixture {
    dir: tempfile::TempDir,
    host: Arc<TroveHost>,
    config: Config,
    server: TcpListener,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let config = Config {
            files: weft_file_host::Config {
                data_root: dir.path().join("host"),
                log_filter: "info".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 16 * 1024 * 1024,
                },
            },
            routes: None,
        };
        let host = TroveHost::initialize(config.clone()).await.unwrap();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            dir,
            host,
            config,
            server,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}/{path}", self.server.local_addr().unwrap())
    }

    async fn approve(&self, path: &str, automatic: bool) -> String {
        let store = &self.host.management().store;
        let id = LocalRss::approve(
            store,
            WORKSPACE,
            "Series".into(),
            self.url(path),
            RssScope::All,
        )
        .await
        .unwrap();
        if automatic {
            MediaSchedule::open(store, WORKSPACE, &id)
                .await
                .unwrap()
                .set_rss_automatic(true)
                .await
                .unwrap();
        }
        id
    }

    fn start(&self, probe: PathBuf) -> NasMedia {
        NasMedia::start(
            self.host.management(),
            Arc::new(|| Ok(())),
            WORKSPACE.into(),
            self.dir.path().to_owned(),
            probe,
            self.host.files().logging().dispatch(),
        )
        .unwrap()
    }

    async fn request(&self, service: &NasMedia) -> (TcpStream, String) {
        timeout(WAIT, async {
            let (mut stream, _) = self.server.accept().await.unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
                assert!(request.len() < 16384);
            }
            (
                stream,
                String::from_utf8(request).unwrap().to_ascii_lowercase(),
            )
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "no loopback request, first failure: {:?}",
                service.first_failure()
            )
        })
    }

    async fn quiet(&self) {
        assert!(
            timeout(Duration::from_millis(200), self.server.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_local_automatic_runs_once_and_drains_a_blocked_request() {
    let f = Fixture::new().await;
    let start = || f.start(f.dir.path().join("unused"));
    let empty = start();
    f.quiet().await;
    empty.close().await.unwrap();

    let library = Library::local(f.host.files().owner(), WORKSPACE);
    let store = &f.host.management().store;
    let command = || uuid::Uuid::now_v7().to_string();
    f.approve("manual", false).await;
    let paused = f.approve("paused", true).await;
    MediaSchedule::open(store, WORKSPACE, &paused)
        .await
        .unwrap()
        .set_rss_scope(RssScope::Paused)
        .await
        .unwrap();
    let disabled = f.approve("disabled", true).await;
    let item = library
        .catalog()
        .set_subscription_enabled(command(), disabled, false)
        .await
        .unwrap();
    let mut draft = item.subscription;
    draft.config.enabled = true;
    draft.title = "Synced".into();
    draft.external_id.value = "unapproved".into();
    library
        .catalog()
        .ensure_subscription(command(), draft.clone())
        .await
        .unwrap();
    draft.external_id.value = "remote".into();
    draft.config.execution_node_id = command();
    library
        .catalog()
        .ensure_subscription(command(), draft)
        .await
        .unwrap();
    let idle = start();
    f.quiet().await;
    idle.close().await.unwrap();

    f.approve("eligible", true).await;
    let a = start();
    let b = start();
    let (mut stream, request) = f.request(&a).await;
    assert!(request.starts_with("get /eligible "));
    f.quiet().await;
    timeout(WAIT, async {
        let (left, right) = tokio::join!(a.close(), b.close());
        left.unwrap();
        right.unwrap();
        assert!(stream.read_u8().await.is_err());
    })
    .await
    .unwrap();
    assert!(a.first_failure().is_none() && b.first_failure().is_none());
    let reopened = start();
    f.quiet().await;
    reopened.close().await.unwrap();
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_feed_is_observable_and_does_not_block_another() {
    let f = Fixture::new().await;
    f.approve("one", true).await;
    f.approve("two", true).await;
    let service = f.start(f.dir.path().join("unused"));
    let (mut stream, first) = f.request(&service).await;
    stream
        .write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let (_stream, second) = f.request(&service).await;
    assert_ne!(first, second);
    assert!(matches!(service.first_failure(), Some(Error::Evidence(_))));
    timeout(WAIT, service.close()).await.unwrap().unwrap();
    service.close().await.unwrap();
    assert!(matches!(service.first_failure(), Some(Error::Evidence(_))));
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn refused_volume_admission_never_consumes_the_deadline() {
    let f = Fixture::new().await;
    f.approve("due", true).await;
    let manager = f.host.management();
    let before = LocalRss::list(&manager.store, WORKSPACE).await.unwrap()[0].next_poll_ms;
    let service = NasMedia::start(
        manager.clone(),
        Arc::new(|| Err(weft_core::ConnectError::resource_exhausted("reserve"))),
        WORKSPACE.into(),
        f.dir.path().to_owned(),
        f.dir.path().join("unused"),
        f.host.files().logging().dispatch(),
    )
    .unwrap();
    timeout(WAIT, async {
        while service.first_failure().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(service.first_failure(), Some(Error::Catalog(_))));
    service.close().await.unwrap();
    f.quiet().await;
    assert_eq!(
        LocalRss::list(&manager.store, WORKSPACE).await.unwrap()[0].next_poll_ms,
        before
    );
    f.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES, ffprobe and 40 GiB free"]
async fn automatic_feed_publishes_a_verified_episode() {
    let data = std::fs::read(
        PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap()).join("e1.mp4"),
    )
    .unwrap();
    let probe = [
        "/opt/homebrew/bin/ffprobe",
        "/usr/local/bin/ffprobe",
        "/usr/bin/ffprobe",
    ]
    .into_iter()
    .map(PathBuf::from)
    .find(|path| path.is_file())
    .unwrap();
    let mut f = Fixture::new().await;
    let id = f.approve("feed", true).await;
    let service = f.start(probe.clone());
    let (mut stream, request) = f.request(&service).await;
    assert!(request.starts_with("get /feed "));
    let len = data.len();
    let file = f.url("episode");
    let body = format!(
        r#"<rss><channel><item><guid>a</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="{len}" url="{file}"/></item></channel></rss>"#
    );
    stream
        .write_all(
            format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    for size in [4096, len] {
        let (mut stream, request) = f.request(&service).await;
        assert!(request.starts_with("get /episode "));
        let end = size - 1;
        assert!(request.contains(&format!("range: bytes=0-{end}\r\n")));
        stream.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {size}\r\nContent-Range: bytes 0-{end}/{len}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        stream.write_all(&data[..size]).await.unwrap();
    }
    timeout(WAIT, async {
        loop {
            assert!(service.first_failure().is_none());
            let rows = LocalRss::list(&f.host.management().store, WORKSPACE)
                .await
                .unwrap();
            if rows[0].calendar[0].published {
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
    service.close().await.unwrap();
    assert!(service.first_failure().is_none());
    drop(service);
    f.host.close().await.unwrap();
    f.host = TroveHost::open(f.config.clone()).await.unwrap();

    // Force a second poll of the same release against the reopened ledger.
    // It must skip before the enclosure probe, not just reuse a CAS object.
    let schedule = MediaSchedule::open(&f.host.management().store, WORKSPACE, &id)
        .await
        .unwrap();
    let stop = weft_core::CancellationToken::new();
    let replay = schedule.refresh_rss(f.dir.path().to_owned(), probe, &stop);
    let respond = async {
        let (mut stream, _) = f.server.accept().await.unwrap();
        let mut request = vec![];
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
            assert!(request.len() < 16384);
        }
        assert!(request.starts_with(b"GET /feed "));
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    };
    let (report, ()) = timeout(WAIT, async { tokio::join!(replay, respond) })
        .await
        .unwrap();
    let report = report.unwrap();
    assert_eq!(report.skipped, 1);
    assert!(report.published.is_empty() && report.failed.is_empty());
    assert!(schedule.pending().await.unwrap().is_empty());
    f.quiet().await;
    f.host.close().await.unwrap();
}
