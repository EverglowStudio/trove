#![cfg(all(unix, not(target_os = "ios")))]
//! Run only in the central queue with the existing real image and media derivation artifacts.
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, Library,
    preview::{PreviewFailureCode as Code, ThumbnailRequest},
};
use trove_host::{Config, TroveHost, image_preview::TrustedImageTools};
use weft_core::{CancellationToken, client::Client, items::GetItem};

// Each case owns the process-wide single media-worker permit until close.
static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central contract requires {name}"))
}

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(240),
                max_staging_bytes: 256 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M12_IMAGE, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn cancelled_thumbnail_attempt_reopens_and_resumes_same_publication() {
    let _media_guard = TEST_LOCK.lock().await;
    use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("host");
    let counter = temporary.path().join("header-count");
    let marker = temporary.path().join("generation-entered");
    let gate = temporary.path().join("generation-gate");
    let wrapper = temporary.path().join("vipsheader-wrapper");
    fn quote(path: &Path) -> String {
        format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
    }
    fs::write(&counter, "0").unwrap();
    fs::write(&gate, "hold real generation").unwrap();
    fs::write(
        &wrapper,
        format!(
            r#"#!/bin/sh
exec {python} -c '
import os,pathlib,sys,time
counter,marker,gate=map(pathlib.Path,sys.argv[1:4])
real=sys.argv[4];args=sys.argv[5:]
if args==["-a","input"]:
    count=int(counter.read_text())+1
    counter.write_text(str(count))
    if count==2:
        marker.write_text(str(os.getpid()))
        while gate.exists(): time.sleep(0.02)
os.execv(real,[real]+args)
' {counter} {marker} {gate} {real} "$@"
"#,
            python = quote(&path("WEFT_M10_PYTHON")),
            counter = quote(&counter),
            marker = quote(&marker),
            gate = quote(&gate),
            real = quote(&path("WEFT_M10_VIPSHEADER"))
        ),
    )
    .unwrap();
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    let tools = || TrustedImageTools {
        worker_executable: path("WEFT_M12_DERIVE_EXECUTABLE"),
        vips: path("WEFT_M10_VIPS"),
        vipsheader: wrapper.clone(),
    };
    let host = TroveHost::initialize(config(&root)).await.unwrap();
    host.enable_image_preview(tools()).await.unwrap();
    let client = Client::direct(host.files().owner());
    let library = Library::new(client.clone(), "m14-thumbnail-resume");
    let manifest = host
        .files()
        .files()
        .import_file(path("WEFT_M12_IMAGE"))
        .await
        .unwrap();
    let expected = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "image/tiff".into(),
    };
    let created = library
        .apply(
            "original".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "original".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "Original image".into(),
                properties: Default::default(),
                file: Some(expected.clone()),
            }],
        )
        .await
        .unwrap();
    let item = created.created_items["original"].clone();
    host.files()
        .owner()
        .item_mark_local_ready(library.space(), item.clone())
        .await
        .unwrap();
    let request = ThumbnailRequest {
        workspace_id: "m14-thumbnail-resume".into(),
        source_item_id: item,
        expected,
    };
    let stop = CancellationToken::new();
    let run = tokio::spawn({
        let host = Arc::clone(&host);
        let request = request.clone();
        let stop = stop.clone();
        async move { host.image_thumbnail(request, stop).await }
    });
    tokio::time::timeout(Duration::from_secs(240), async {
        while !marker.exists() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let ingest = host.files().ingest();
    let mut before = ingest
        .jobs()
        .list(weft_media_derive::PLUGIN_ID, "", 128)
        .await
        .unwrap();
    assert_eq!(before.len(), 1);
    let before = before.pop().unwrap().into_full().unwrap();
    assert_eq!(before.state, weft_ingest::JobState::Running);
    stop.cancel();
    let failure = tokio::time::timeout(Duration::from_secs(240), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(failure.primary, Code::Cancelled);
    assert!(failure.cleanup.is_empty());
    let paused = ingest
        .jobs()
        .query(&before.request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(paused.state, weft_ingest::JobState::Paused);
    assert_eq!(paused.request, before.request);
    assert_eq!(paused.attempt, 1);
    fs::remove_file(&gate).unwrap();
    assert!(client.close().await);
    host.close().await.unwrap();
    drop(ingest);
    drop(library);
    drop(client);
    drop(host);
    let host = TroveHost::open(config(&root)).await.unwrap();
    host.enable_image_preview(tools()).await.unwrap();
    let ready = tokio::time::timeout(
        Duration::from_secs(240),
        host.image_thumbnail(request.clone(), CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(ready.job.request, before.request);
    assert_eq!(
        (
            ready.job.state,
            ready.job.attempt,
            ready.job.published_files
        ),
        (weft_ingest::JobState::Completed, 2, 1)
    );
    assert!(ready.image_facts.is_some());
    let output = host
        .read_file(request.workspace_id.clone(), ready.item_id.clone(), 0, 24)
        .await
        .unwrap();
    assert_eq!(&output.bytes[..8], b"\x89PNG\r\n\x1a\n");
    let reused = host
        .image_thumbnail(request, CancellationToken::new())
        .await
        .unwrap();
    assert!(reused.reused);
    assert_eq!(reused.job, ready.job);
    assert_eq!(reused.file, ready.file);
    host.close().await.unwrap();
    host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M12_IMAGE, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn exact_original_external_cas_real_png_and_durable_reuse_share_host_resources() {
    let _media_guard = TEST_LOCK.lock().await;
    let temporary = tempfile::tempdir_in("/tmp").unwrap();
    let root = temporary.path().join("host");
    let cas = temporary.path().join("external-cas");
    // Only create an empty root, then release this setup writer before the host opens.
    drop(weft_core::files::FileStore::open(&cas).unwrap());
    let host = TroveHost::initialize_with_cas(config(&root), cas.clone())
        .await
        .unwrap();
    assert_eq!(host.files().cas_root(), cas);
    assert!(!root.join("cas").exists());
    let owner = host.files().owner();
    let ingest = host.files().ingest();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "m13-preview-host");
    let manifest = host
        .files()
        .files()
        .import_file(path("WEFT_M12_IMAGE"))
        .await
        .unwrap();
    let expected = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "image/tiff".into(),
    };
    let created = library
        .apply(
            "preview-original".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "original".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "Original image".into(),
                properties: Default::default(),
                file: Some(expected.clone()),
            }],
        )
        .await
        .unwrap();
    let original = created.created_items["original"].clone();
    owner
        .item_mark_local_ready(library.space(), original.clone())
        .await
        .unwrap();
    let request = ThumbnailRequest {
        workspace_id: "m13-preview-host".into(),
        source_item_id: original.clone(),
        expected: expected.clone(),
    };
    assert_eq!(
        host.image_thumbnail(request.clone(), CancellationToken::new())
            .await
            .unwrap_err()
            .primary,
        Code::Unsupported
    );
    host.enable_image_preview(TrustedImageTools {
        worker_executable: path("WEFT_M12_DERIVE_EXECUTABLE"),
        vips: path("WEFT_M10_VIPS"),
        vipsheader: path("WEFT_M10_VIPSHEADER"),
    })
    .await
    .unwrap();
    assert!(std::sync::Arc::ptr_eq(&owner, &host.files().owner()));
    assert!(std::sync::Arc::ptr_eq(&ingest, &host.files().ingest()));
    let mut wrong_mime = request.clone();
    wrong_mime.expected.media_type = "application/octet-stream".into();
    assert_eq!(
        host.image_thumbnail(wrong_mime, CancellationToken::new())
            .await
            .unwrap_err()
            .primary,
        Code::VersionChanged
    );
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert_eq!(
        host.image_thumbnail(request.clone(), cancelled)
            .await
            .unwrap_err()
            .primary,
        Code::Cancelled
    );
    let first = host
        .image_thumbnail(request.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert!(!first.reused);
    assert_eq!(
        first.request.operation,
        weft_media_derive::Operation::Thumbnail { max_edge: 1024 }
    );
    assert_eq!(first.request.recipe_version, 1);
    assert_eq!(first.file.media_type, "application/octet-stream");
    assert_ne!(first.item_id, original);
    assert_eq!(first.job.state, weft_ingest::JobState::Completed);
    assert_eq!(first.job.published_files, 1);
    let output = host
        .read_file("m13-preview-host".into(), first.item_id.clone(), 0, 24)
        .await
        .unwrap();
    assert_eq!(&output.bytes[..8], b"\x89PNG\r\n\x1a\n");
    let width = u32::from_be_bytes(output.bytes[16..20].try_into().unwrap());
    let height = u32::from_be_bytes(output.bytes[20..24].try_into().unwrap());
    assert!(width > 0 && height > 0 && width.max(height) <= 1024);
    let reused = host
        .image_thumbnail(request, CancellationToken::new())
        .await
        .unwrap();
    assert!(reused.reused);
    assert_eq!(reused.item_id, first.item_id);
    assert_eq!(reused.file, first.file);
    assert_eq!(reused.job.request, first.job.request);
    assert_eq!(
        owner
            .item_get_file_meta(GetItem {
                space: library.space(),
                item_id: original
            })
            .await
            .unwrap(),
        expected
    );
    assert!(client.close().await);
    // The accepted wrong-MIME operation retains its typed primary failure even
    // though no media derivation worker started for it. Cleanup still completes before return.
    assert!(matches!(
        host.close().await.unwrap_err(),
        trove_host::Error::Invalid("image preview: version changed")
    ));
    assert!(matches!(
        host.close().await.unwrap_err(),
        trove_host::Error::Invalid("image preview: version changed")
    ));
    let reopened = TroveHost::open_with_cas(config(&root), cas).await.unwrap();
    let output = reopened
        .read_file("m13-preview-host".into(), first.item_id, 0, 8)
        .await
        .unwrap();
    assert_eq!(&output.bytes, b"\x89PNG\r\n\x1a\n");
    reopened.close().await.unwrap();
}
