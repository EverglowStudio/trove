use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use weft_core::CancellationToken;

pub(super) async fn refresh(
    schedule: &MediaSchedule,
    listener: &TcpListener,
    editions: &[(&str, &str)],
) {
    let origin = listener.local_addr().unwrap();
    let mut body = String::from("<rss><channel>");
    for (edition, key) in editions {
        body.push_str(&format!(r#"<item><guid>{key}</guid><title>Series S01E02{edition} [1080p]</title><enclosure type="video/mp4" length="5000" url="http://{origin}/{key}.mp4"/></item>"#));
    }
    body.push_str("</channel></rss>");
    let stop = CancellationToken::new();
    let respond = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = vec![];
        while !bytes.ends_with(b"\r\n\r\n") {
            assert!(bytes.len() < 16384);
            bytes.push(socket.read_u8().await.unwrap());
        }
        assert!(bytes.starts_with(b"GET /feed "));
        socket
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
    let (status, ()) = tokio::join!(schedule.refresh_rss_calendar(&stop), respond);
    status.unwrap();
}

#[tokio::test]
async fn manual_release_tickets_are_scoped_to_one_edition() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("editions.db").display()
    ))
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = LocalRss::approve_imports(
        &f.store,
        "media",
        "Series".into(),
        format!("http://{}/feed", listener.local_addr().unwrap()),
    )
    .await
    .unwrap();
    let schedule = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
    let list = || MediaSchedule::import_candidates(&f.store, "media");
    refresh(&schedule, &listener, &[("", "first"), ("v2", "second")]).await;
    let both = list().await.unwrap();
    assert_eq!(both.len(), 2);
    assert_ne!(both[0].ticket, both[1].ticket);
    assert!(schedule.pending().await.unwrap().is_empty());
    let original = both.iter().find(|c| c.edition == "original").unwrap();
    let revised = both.iter().find(|c| c.edition == "v2").unwrap();
    // Poll ordering is irrelevant and duplicates collide only in one edition.
    refresh(&schedule, &listener, &[("v2", "second"), ("", "first")]).await;
    assert_eq!(list().await.unwrap(), both);
    schedule.request_episode(&revised.ticket).await.unwrap();
    refresh(
        &schedule,
        &listener,
        &[("v2", "second"), ("", "first"), ("v2", "duplicate")],
    )
    .await;
    assert_eq!(list().await.unwrap(), vec![original.clone()]);
    assert!(matches!(
        schedule.request_episode(&revised.ticket).await,
        Err(Error::Disabled)
    ));
    refresh(&schedule, &listener, &[("", "first"), ("v2", "second")]).await;
    let restored = list().await.unwrap();
    let again = restored.iter().find(|c| c.edition == "v2").unwrap();
    assert_ne!(again.ticket, revised.ticket);
    assert_eq!(again.state, ImportState::Available);
    assert!(restored.contains(original));
    schedule.set_rss_imports(false).await.unwrap();
    assert!(list().await.unwrap().is_empty());
    assert!(schedule.request_episode(&again.ticket).await.is_err());
    assert!(schedule.request_episode(&original.ticket).await.is_err());
    drop(schedule);
    f.close().await;
}
