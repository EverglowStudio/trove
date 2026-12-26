use super::*;
use crate::media_schedule::tests::{Fixture, synthetic_mp4};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::CancellationToken;

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn rss_disable_fences_last_range_and_cas() {
    tokio::time::timeout(std::time::Duration::from_secs(30), revoke_last_range())
        .await
        .expect("revocation must not wait for the range response");
}

async fn revoke_last_range() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (video, bytes, probe) = synthetic_mp4(root);
    let chunk = 4 * 1024 * 1024;
    let len = bytes.len();
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let mut f = Fixture::open(&format!("sqlite:{}", root.join("rss.db").display())).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let key =
        LocalRss::approve_imports(&f.store, "media", "Series".into(), format!("{origin}/feed"))
            .await
            .unwrap();
    let open = || MediaSchedule::open(&f.store, "media", &key);
    let control = open().await.unwrap();
    let driver = open().await.unwrap();
    let stop = CancellationToken::new();
    let serve = async {
        let body = format!(
            r#"<rss><channel><item><guid>release</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="{len}" url="{origin}/file.mp4"/></item></channel></rss>"#
        );
        for (start, end) in [(0, 0), (0, 0), (0, 4095), (0, chunk - 1), (chunk, len - 1)] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
                assert!(request.len() < 16_384);
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            if end == 0 {
                assert!(request.starts_with("get /feed "));
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                continue;
            }
            assert!(request.starts_with("get /file.mp4 "));
            assert!(request.contains(&format!("range: bytes={start}-{end}\r\n")));
            if start == chunk {
                control.set_rss_imports(false).await.unwrap();
            }
            let header = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{len}\r\nETag: \"r1\"\r\nConnection: close\r\n\r\n",
                end - start + 1
            );
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(&bytes[start..=end]).await.unwrap();
        }
    };
    let run = async {
        control.refresh_rss_calendar(&stop).await.unwrap();
        let ticket = LocalRss::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .pop()
            .unwrap()
            .ticket;
        control.request_episode(&ticket).await.unwrap();
        let result = driver
            .refresh_requested_rss(ticket.clone(), root.into(), probe.clone(), &stop)
            .await;
        assert!(matches!(result, Err(Error::Disabled)));
        ticket
    };
    let (ticket, ()) = tokio::join!(Box::pin(run), serve);
    let files = f.owner.files().unwrap();
    assert!(
        files.ready_path(&hash).await.is_err(),
        "revoked final range reached CAS"
    );
    let claim = control.pending().await.unwrap().pop().unwrap();
    let part = root.join(format!("{}.part", claim.command));
    assert_eq!(std::fs::metadata(part).unwrap().len(), chunk as u64);

    // Replay the second race at the publication boundary with all bytes
    // already available and the original ticket invalidated during verification.
    let mut stale = open().await.unwrap();
    stale.import_ticket = Some(ticket);
    assert!(matches!(
        Box::pin(stale.publish(&claim, &video, &probe.into(), &stop)).await,
        Err(Error::Disabled)
    ));
    assert!(
        files.ready_path(&hash).await.is_err(),
        "revoked complete file reached CAS"
    );
    drop(files);
    drop((stale, control));
    f.close().await;
}
