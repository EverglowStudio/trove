use super::*;
pub(super) const WORKSPACE: &str = "personal";
pub(super) const WAIT: Duration = Duration::from_secs(10);

pub(super) struct Fixture {
    pub(super) dir: tempfile::TempDir,
    pub(super) host: Arc<TroveHost>,
    pub(super) config: Config,
    pub(super) server: TcpListener,
}

impl Fixture {
    pub(super) async fn new() -> Self {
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

    pub(super) fn url(&self, path: &str) -> String {
        format!("http://{}/{path}", self.server.local_addr().unwrap())
    }

    pub(super) async fn approve(&self, path: &str, automatic: bool) -> String {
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

    pub(super) fn start(&self, probe: PathBuf) -> NasMedia {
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

    pub(super) async fn request(&self, service: &NasMedia) -> (TcpStream, String) {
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

    pub(super) async fn quiet(&self) {
        assert!(
            timeout(Duration::from_millis(200), self.server.accept())
                .await
                .is_err()
        );
    }
}
