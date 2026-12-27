#![cfg(unix)]

use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use trove_ffi::*;

const BASE: &str = "https://example.invalid/";
const SCRIPT: &str = r#"export function catalog(){return {items:[]}}"#;

fn package() -> Arc<TroveMediaPreview> {
    TroveMediaPreview::local(
        r#"{"id":"sample","version":"1","apiVersion":1,"entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#.into(),
        Some(SCRIPT.into()),
    ).unwrap()
}

fn grant(p: &TroveMediaPreview, base: &str, access: Option<MediaPluginAccess>) -> MediaPluginGrant {
    MediaPluginGrant {
        digest: p.info().digest,
        instance: "personal".into(),
        base: base.into(),
        allow_local: base != BASE,
        allow_post: false,
        scraper_id: None,
        access,
    }
}

fn basic(name: &str, password: &str) -> MediaPluginAccess {
    MediaPluginAccess::Basic {
        username: name.into(),
        password: password.into(),
    }
}

async fn install(b: &TroveMediaBrowser, access: Option<MediaPluginAccess>) -> String {
    let p = package();
    b.install(
        p.clone(),
        grant(&p, BASE, access),
        trove_ffi::MediaTrial::Catalog {
            title: String::new(),
        },
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switching_accounts_isolates_permissions_and_resume_keys() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "default".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let a = install(&browser, Some(basic("one", "first"))).await;
    let b = install(&browser, Some(basic("two", "second"))).await;
    assert_ne!(a, b);
    assert_eq!(a, install(&browser, Some(basic("one", "changed"))).await);
    let api = |name: &str| MediaPluginAccess::ApiKey { key: name.into() };
    let x = install(&browser, Some(api("synthetic-first"))).await;
    let y = install(&browser, Some(api("synthetic-second"))).await;
    assert_ne!(x, y);
    browser.close().await;
    let browser = TroveMediaBrowser::new(library.clone());
    browser.restore().await.unwrap();
    assert_eq!(browser.snapshot().inactive.len(), 4);
    assert!(matches!(
        browser.unlock(a.clone(), basic("two", "second")).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(matches!(
        browser.unlock(x, api("synthetic-second")).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(browser.snapshot().plugins.is_empty());
    browser.unlock(a, basic("one", "changed")).await.unwrap();
    assert_eq!(browser.snapshot().plugins.len(), 1);
    browser.close().await;
    assert!(library.close().await.first_error.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hanging_trial_cannot_block_disable_or_commit_after_close() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "default".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let installed = install(&browser, None).await;
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", server.local_addr().unwrap());
    let p = TroveMediaPreview::local(
        serde_json::json!({"id":"slow","version":"1","type":"webdav","base":base}).to_string(),
        None,
    )
    .unwrap();
    let request = grant(&p, &base, None);
    let other = browser.clone();
    let pending = tokio::spawn(async move {
        other
            .install(p, request, trove_ffi::MediaTrial::WebDav)
            .await
    });
    let timeout = Duration::from_secs(3);
    let (mut socket, _) = tokio::time::timeout(timeout, server.accept())
        .await
        .unwrap()
        .unwrap();
    use tokio::io::AsyncReadExt;
    let mut request = vec![];
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.unwrap());
        assert!(request.len() < 16384);
    }
    tokio::time::timeout(timeout, browser.disable(installed))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(timeout, browser.close())
        .await
        .unwrap();
    assert!(matches!(
        pending.await.unwrap(),
        Err(LibraryError::Cancelled | LibraryError::Closed)
    ));
    let _ = tokio::time::timeout(timeout, socket.read_to_end(&mut request))
        .await
        .expect("trial connection still open");
    let next = TroveMediaBrowser::new(library.clone());
    next.restore().await.unwrap();
    assert!(next.snapshot().plugins.is_empty());
    assert!(next.snapshot().inactive.is_empty());
    next.close().await;
    assert!(library.close().await.first_error.is_none());
}
