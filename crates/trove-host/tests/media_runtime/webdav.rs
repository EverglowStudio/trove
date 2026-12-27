//! A depth-one collection shared by in-process and rolling NAS tests.
use super::*;

// Only the real second deadline may take longer than Fixture::request allows.
pub(super) async fn propfind(server: &TcpListener, wait: Duration) -> TcpStream {
    let (mut socket, _) = timeout(wait, server.accept()).await.unwrap().unwrap();
    timeout(WAIT, async {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.unwrap());
            assert!(head.len() < 16384);
        }
        let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
        assert!(head.starts_with("propfind /shows/ http/1.1\r\n"));
        assert!(head.contains("\r\ndepth: 1\r\n"));
        let len = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse::<usize>()
            .unwrap();
        assert!(len < 16384);
        // Consume the entire request before using EOF as evidence of cancellation.
        socket.read_exact(&mut vec![0; len]).await.unwrap();
    })
    .await
    .unwrap();
    socket
}

pub(super) fn listing(episodes: usize) -> String {
    let mut xml = String::from(r#"<D:multistatus xmlns:D="DAV:">"#);
    for name in [
        "Blue%20Skies%202026%20S02E03%201080p.mp4",
        "Blue%20Skies%20S02E01%201080p.mp4",
        "Blue%20Skies%20S02E02v2%201080p.mp4",
    ]
    .iter()
    .take(episodes + 1)
    {
        xml.push_str(&format!(
            r#"<D:response><D:href>/shows/{name}</D:href>
            <D:propstat><D:prop><D:resourcetype/><D:getetag>"{name}"</D:getetag>
            <D:getcontentlength>8192</D:getcontentlength></D:prop>
            <D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>"#
        ));
    }
    xml.push_str("</D:multistatus>");
    format!(
        "HTTP/1.1 207 Multi-Status\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    )
}
