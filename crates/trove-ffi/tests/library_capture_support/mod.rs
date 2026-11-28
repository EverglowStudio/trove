use std::{path::Path, sync::Arc, time::Duration};
use trove_ffi::{
    CaptureConfig, CaptureError, CaptureErrorKind, CaptureRoute, LibraryLocation, TroveLibrary,
};
use trove_host::TroveHost;

pub const WAIT: Duration = Duration::from_secs(90);
pub const WORKSPACE: &str = "library-capture";

pub fn config() -> CaptureConfig {
    CaptureConfig {
        parent_item_id: None,
        route: CaptureRoute::Direct,
        max_file_bytes: 1024 * 1024,
        extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        listen_port: 0,
    }
}

pub fn kind(error: &CaptureError) -> CaptureErrorKind {
    let CaptureError::Failed { first_error, .. } = error;
    first_error.kind
}

pub async fn open(root: &Path) -> (Arc<TroveHost>, Arc<TroveLibrary>) {
    let host = TroveHost::initialize(trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    })
    .await
    .unwrap();
    let library = TroveLibrary::from_host(host.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    (host, library)
}

pub async fn register_browser(host: &TroveHost) {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let binary =
        std::env::var_os("TROVE_BROWSER_BIN").expect("fixed production browser binary required");
    let mut file = std::fs::File::open(&binary).unwrap();
    let mut digest = Sha256::new();
    let mut block = [0; 65536];
    loop {
        let count = file.read(&mut block).unwrap();
        if count == 0 {
            break;
        }
        digest.update(&block[..count]);
    }
    assert_eq!(
        format!("{:x}", digest.finalize()),
        std::env::var("TROVE_BROWSER_SHA256").unwrap()
    );
    host.management()
        .register(
            weft_plugin_host::Registration::executable(
                "trove.browser",
                std::env::var("TROVE_BROWSER_ARTIFACT").unwrap(),
                binary,
            ),
            None,
        )
        .await
        .unwrap();
    host.management()
        .enable_route(trove_management::api::RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
}
