use super::{LIBRARY, MANAGEMENT, WORKSPACE, serve_peer, support};
use trove_core::library::{
    ItemContentKind, ItemMutation, Library,
    catalog::FILE_TYPE,
    media::{MediaFileRole, MediaSource},
};
use trove_ffi::{
    LibraryError, LibraryLocation, MediaError, TroveLibrary, TroveMediaBrowser, WorkPriority,
};
use weft_core::proto::weft::items::v1::{ItemSpaceKey, PairRequest};

#[path = "paired_load.rs"]
mod paired_load;

async fn seed_clip(
    h: &support::Harness,
    library: &Library,
    fixtures: &std::path::Path,
) -> (String, String) {
    seed_episode(h, library, fixtures, "e1", true).await
}

async fn seed_episode(
    h: &support::Harness,
    library: &Library,
    fixtures: &std::path::Path,
    episode: &str,
    subtitle: bool,
) -> (String, String) {
    let media = library.media();
    media.initialize().await.unwrap();
    let source = MediaSource {
        instance: "paired.library".into(),
        work: "work".into(),
        season: "s1".into(),
        episode: episode.into(),
        cut: "full".into(),
        source: "main".into(),
        revision: "v1".into(),
    };
    let binding = media.register(&source, "Episode").await.unwrap();
    let clip = binding.clip_id;
    for (extension, mime, role) in [
        ("mp4", "video/mp4", MediaFileRole::Primary),
        ("srt", "application/x-subrip", MediaFileRole::Subtitle),
    ] {
        if role == MediaFileRole::Subtitle && !subtitle {
            continue;
        }
        let name = format!("{episode}.{extension}");
        let file = h.import_path(&fixtures.join(&name), mime).await;
        let created = library
            .apply(
                h.command(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: name,
                    properties: Default::default(),
                    file: Some(file),
                }],
            )
            .await
            .unwrap();
        let id = &created.created_items["file"];
        h.host
            .files()
            .owner()
            .item_mark_local_ready(library.space(), id.clone())
            .await
            .unwrap();
        media.bind_clip_file(&clip, id, role).await.unwrap();
    }
    (binding.work_id, clip)
}

pub(super) async fn converged(a: &Library, b: &Library) {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let left = a.state().await.unwrap();
            let right = b.state().await.unwrap();
            if left.pending == 0
                && right.pending == 0
                && left.applied_version == right.applied_version
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("local and paired Item states did not converge");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn library_close_drains_unconfirmed_pairing() {
    use std::time::Duration;
    use tokio::{io::AsyncReadExt, time::timeout};

    let h = support::Harness::open().await;
    let local = TroveLibrary::from_host(h.host.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(local.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let public = serde_json::json!({
        "workspace_id": WORKSPACE, "pairing_id": "new",
        "base_url": format!("https://{}", listener.local_addr().unwrap()),
        "trusted_cert_pem": rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap().cert.pem()
    });
    let approval = browser.preview_pairing(public.to_string()).unwrap();
    let work = tokio::spawn(async move { approval.confirm(LIBRARY.into()).await });
    let (mut socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    // Read a real ClientHello but withhold the server flight. Keep the media shelf alive.
    assert_eq!(
        timeout(Duration::from_secs(2), socket.read_u8())
            .await
            .unwrap()
            .unwrap(),
        22
    );
    let report = timeout(Duration::from_secs(2), local.close())
        .await
        .unwrap();
    support::drained(&report, false);
    let result = timeout(Duration::from_secs(1), work)
        .await
        .expect("Library closed with a live TLS probe")
        .unwrap();
    assert_eq!(result, Err(LibraryError::Cancelled));
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(1), socket.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        h.host
            .files()
            .owner()
            .paired_record("trove", WORKSPACE, "new")
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::NotFound
    );
    browser.close().await;
    drop((browser, local));
    h.close().await;
}

async fn first_pair(
    browser: &TroveMediaBrowser,
    pair: &super::Pair,
    local: &std::sync::Arc<TroveLibrary>,
) {
    use sha2::{Digest, Sha256};
    let owner = pair.mac.files().owner();
    let invite = serde_json::json!({
        "workspace_id": WORKSPACE, "pairing_id": "authority",
        "base_url": pair.origin, "trusted_cert_pem": pair.cert
    });
    let preview = || browser.preview_pairing(invite.to_string()).unwrap();
    for (key, bad_value) in [
        ("workspace_id", "other-workspace".to_string()),
        ("base_url", "http://localhost".to_string()),
        ("base_url", "https://localhost/path".to_string()),
        ("trusted_cert_pem", String::new()),
        ("trusted_cert_pem", pair.cert.repeat(2)),
        ("bearer_token", "not-in-public-invitations".to_string()),
    ] {
        let mut invalid = invite.clone();
        invalid[key] = bad_value.into();
        assert!(
            browser.preview_pairing(invalid.to_string()).is_err(),
            "{key}"
        );
    }
    let approval = preview();
    assert_eq!(approval.workspace(), WORKSPACE);
    assert_eq!(approval.pairing_id(), "authority");
    assert_eq!(approval.origin(), pair.origin);
    assert_eq!(
        approval.fingerprint(),
        format!(
            "{:X}",
            Sha256::digest(weft_core::lan::single_certificate_der(pair.cert.as_bytes()).unwrap())
        )
    );
    assert!(approval.confirm(MANAGEMENT.into()).await.is_err());
    assert_eq!(
        approval.confirm(LIBRARY.into()).await,
        Err(LibraryError::Cancelled)
    );
    let mut untrusted = invite.clone();
    untrusted["trusted_cert_pem"] = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])
        .unwrap()
        .cert
        .pem()
        .into();
    assert!(
        browser
            .preview_pairing(untrusted.to_string())
            .unwrap()
            .confirm(LIBRARY.into())
            .await
            .is_err()
    );
    // Suspend TLS before the peer can answer and revoke the local browser.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut slow = invite.clone();
    slow["base_url"] = format!("https://{}", listener.local_addr().unwrap()).into();
    let closing = TroveMediaBrowser::new(local.clone());
    let waiting = closing.preview_pairing(slow.to_string()).unwrap();
    let work = tokio::spawn(async move { waiting.confirm(LIBRARY.into()).await });
    let (_socket, _) = tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), closing.close())
        .await
        .unwrap();
    assert_eq!(work.await.unwrap(), Err(LibraryError::Cancelled));
    let other = TroveMediaBrowser::new(local.clone());
    let stale = other.preview_pairing(invite.to_string()).unwrap();
    other.close().await;
    assert_eq!(
        stale.confirm(LIBRARY.into()).await,
        Err(LibraryError::Closed)
    );
    assert_eq!(
        owner
            .paired_record("trove", WORKSPACE, "authority")
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::NotFound
    );
    let (a, b) = (preview(), preview());
    let (one, two) = tokio::join!(a.confirm(LIBRARY.into()), b.confirm(LIBRARY.into()));
    assert!(
        matches!(
            (one, two),
            (Ok(()), Err(LibraryError::VersionChanged))
                | (Err(LibraryError::VersionChanged), Ok(()))
        ),
        "{one:?} {two:?}"
    );
    assert_eq!(
        preview().confirm(MANAGEMENT.into()).await,
        Err(LibraryError::VersionChanged)
    );
    let remote = pair.library(WORKSPACE).await;
    let remote_browser = TroveMediaBrowser::new(remote.clone());
    assert!(matches!(
        remote_browser.preview_pairing(invite.to_string()),
        Err(LibraryError::PermissionDenied)
    ));
    remote_browser.close().await;
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated media fixtures"]
async fn paired_clip_resume_and_revocation() {
    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let original = std::fs::read(fixtures.join("e1.mp4")).unwrap();
    let h = support::Harness::open().await;
    let authority = Library::local(h.host.files().owner(), WORKSPACE);
    let (work, clip) = seed_clip(&h, &authority, &fixtures).await;
    let pair = serve_peer(&h.host, h.temporary.path(), false, false).await;
    let local = TroveLibrary::from_host(pair.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(local.clone());
    Box::pin(first_pair(&browser, &pair, &local)).await;
    browser
        .paired_files("authority".into(), true)
        .await
        .unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].title, "e1.mp4");
    assert!(!page.entries[0].folder);
    let first = browser
        .play(page.revision, 0, "phone".into())
        .await
        .unwrap();
    assert_eq!(first.clip_id(), clip);
    assert!(first.is_filed() && !first.is_local());
    assert!(first.has_subtitle());
    assert!(first.save(1, 4200, false).await.unwrap());
    let heads = authority.media().resume(&clip).await.unwrap();
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].device, "phone");
    assert_eq!(heads[0].position_ms, 4200);
    // A direct read of the peer cannot establish local Item convergence.
    let replica = Library::local(pair.mac.files().owner(), WORKSPACE);
    Box::pin(converged(&authority, &replica)).await;
    assert_eq!(replica.media().resume(&clip).await.unwrap(), heads);
    Box::pin(replica.media().set_favorite(&work, true))
        .await
        .unwrap();
    Box::pin(converged(&authority, &replica)).await;
    assert!(authority.media().is_favorite(&work).await.unwrap());
    drop(replica);
    assert!(first.media().close().await.unwrap().first_error.is_none());
    browser.close().await;
    drop((first, browser));

    let browser = TroveMediaBrowser::new(local.clone());
    browser
        .paired_files("authority".into(), false)
        .await
        .unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 1);
    let resumed = browser.play(page.revision, 0, "tv".into()).await.unwrap();
    assert_eq!(resumed.clip_id(), clip);
    assert_eq!(resumed.position_ms(), 4200);
    let session = resumed.media();
    let generation = session.snapshot().generation;
    let read = || {
        session
            .read_at(generation, 65536, 4096, WorkPriority::Visible)
            .unwrap()
    };
    let mut actual = [0; 4096];
    read().wait().await.unwrap().copy_into(&mut actual).unwrap();
    assert_eq!(actual.as_slice(), &original[65536..65536 + actual.len()]);

    // Disable the Library pairing while both the session and its cached bytes are live.
    let owner = pair.mac.files().owner();
    let record = owner
        .paired_record("trove", WORKSPACE, "authority")
        .await
        .unwrap();
    owner
        .item_pair(PairRequest {
            pairing_id: record.id,
            scope: Some(ItemSpaceKey {
                app_id: record.app_id,
                workspace_id: record.workspace_id,
                ..Default::default()
            })
            .into(),
            base_url: record.base_url,
            trusted_cert_pem: record.trusted_cert_pem,
            bearer_token: record.bearer_token,
            enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(read().wait().await, Err(MediaError::Io)));
    assert!(matches!(
        resumed.save(1, 8000, false).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(matches!(
        browser.play(page.revision, 0, "tv".into()).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(matches!(
        browser.paired_files("authority".into(), true).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert_eq!(
        authority.media().resume(&clip).await.unwrap()[0].position_ms,
        4200
    );

    session.close().await.unwrap();
    browser.close().await;
    drop((resumed, session, browser));
    support::drained(&local.close().await, false);
    drop((local, owner, authority));
    pair.close().await;
    h.close().await;
}

/// Time the FFI save, the TLS round trip and propagation to an independent
/// observer's local Item projection. A successful remote read is insufficient.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated media fixtures and two isolated library peers"]
async fn paired_checkpoint_visibility() {
    use std::time::{Duration, Instant};

    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let h = support::Harness::open().await;
    let authority = Library::local(h.host.files().owner(), WORKSPACE);
    let (_, clip) = seed_clip(&h, &authority, &fixtures).await;
    let sender_root = tempfile::tempdir_in(h.temporary.path()).unwrap();
    let observer_root = tempfile::tempdir_in(h.temporary.path()).unwrap();
    let sender = super::open_pair(&h.host, sender_root.path()).await;
    let observer = super::open_pair(&h.host, observer_root.path()).await;
    let replica = Library::local(observer.mac.files().owner(), WORKSPACE);
    let local =
        TroveLibrary::from_host(sender.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
            .await
            .unwrap();
    let browser = TroveMediaBrowser::new(local.clone());
    browser
        .paired_files("authority".into(), true)
        .await
        .unwrap();
    let page = browser.snapshot();
    let playback = browser
        .play(page.revision, 0, "sender".into())
        .await
        .unwrap();
    assert_eq!(playback.clip_id(), clip);
    assert!(!playback.is_local());
    Box::pin(converged(&authority, &replica)).await;
    assert_ne!(
        authority.state().await.unwrap().peer_id,
        replica.state().await.unwrap().peer_id
    );

    let mut samples = Vec::with_capacity(100);
    for sequence in 1..=105 {
        // Alternate forward and backward seeks within the twelve-second fixture.
        let position = 500 + (sequence * 4211) % 11000;
        let start = Instant::now();
        assert!(playback.save(sequence, position, false).await.unwrap());
        let committed = start.elapsed();
        Box::pin(converged(&authority, &replica)).await;
        let visible = replica.media().resume(&clip).await.unwrap();
        let elapsed = start.elapsed();
        assert_eq!(visible.len(), 1);
        let head = &visible[0];
        assert_eq!(head.device, "sender");
        assert_eq!(head.sequence, sequence);
        assert_eq!(head.position_ms, position);
        assert!(!head.completed);
        println!(
            "loopback sequence={sequence} saved_us={} visible_us={} position_ms={position}",
            committed.as_micros(),
            elapsed.as_micros()
        );
        if sequence > 5 {
            samples.push(elapsed);
        }
    }
    assert!(
        playback
            .media()
            .close()
            .await
            .unwrap()
            .first_error
            .is_none()
    );
    browser.close().await;
    drop((playback, browser));
    support::drained(&local.close().await, false);
    drop((local, replica, authority));
    sender.close().await;
    observer.close().await;
    sender_root.close().unwrap();
    observer_root.close().unwrap();
    h.close().await;

    samples.sort_unstable();
    assert_eq!(samples.len(), 100);
    println!(
        "checkpoint_visibility loopback samples=100 p50_us={} p95_us={} max_us={}",
        samples[49].as_micros(),
        samples[94].as_micros(),
        samples[99].as_micros()
    );
    assert!(samples[94] <= Duration::from_secs(3));
}
