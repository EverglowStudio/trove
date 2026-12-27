//! A single manual order survives demotion during a conditional DAV read.
use super::*;

#[path = "../media_runtime/webdav.rs"]
mod webdav;

const SELECTED: &str = "/shows/Blue%20Skies%20S02E02v2%201080p.mp4";
const CHUNK: usize = weft_core::files::CHECKPOINT_BYTES as usize;

// Keep the shared listing's ambiguous extra row, original and v2. Supply the
// real lengths and a numeric validator (get() folds header values to lowercase).
fn listing(first: usize, second: usize) -> String {
    let response = webdav::listing(2);
    let (_, body) = response.split_once("\r\n\r\n").unwrap();
    let (before, tail) = body.rsplit_once(">8192<").unwrap();
    let (head, middle) = before.rsplit_once(">8192<").unwrap();
    let tag = format!("\"{}\"", SELECTED.strip_prefix("/shows/").unwrap());
    assert!(middle.contains(&tag));
    let middle = middle.replace(&tag, "\"202\"");
    let xml = format!("{head}>{first}<{middle}>{second}<{tail}");
    format!(
        "HTTP/1.1 207 Multi-Status\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    )
}

async fn list(server: &TcpListener, response: &str) {
    let mut socket = webdav::propfind(server, WAIT).await;
    socket.write_all(response.as_bytes()).await.unwrap();
}

async fn range(server: &TcpListener, len: usize, start: usize, size: usize) -> TcpStream {
    let (mut socket, headers) = get(server, SELECTED).await;
    let end = start + size - 1;
    let expected = format!("range: bytes={start}-{end}");
    assert!(headers.lines().any(|line| line == expected));
    let mut conditions = headers.lines().filter(|line| line.starts_with("if-match:"));
    // The initial one-byte probe pins the listing version for every checkpoint.
    if start != 0 || size != 1 {
        assert_eq!(conditions.next(), Some("if-match: \"202\""));
    }
    assert_eq!(conditions.next(), None);
    let head = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Length: {size}\r\nContent-Range: bytes {start}-{end}/{len}\r\nETag: \"202\"\r\nConnection: close\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket
}

async fn open(server: &TcpListener, listing: &str, bytes: &[u8]) {
    list(server, listing).await;
    let mut probe = range(server, bytes.len(), 0, 1).await;
    probe.write_all(&bytes[..1]).await.unwrap();
}

async fn candidates(client: &rpc::UnixClient) -> Vec<api::MediaImport> {
    let mut rows = client
        .list_media_imports(api::ListMediaImportsRequest {
            workspace_id: WORKSPACE_ID.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .candidates;
    rows.sort_by_key(|row| row.number);
    rows
}

async fn select(
    env: &IsolatedEnv,
    server: &TcpListener,
    listing: &str,
    old: &rpc::UnixClient,
) -> Vec<api::MediaImport> {
    let local = rpc::connect(env.data_root.join("management.sock"))
        .await
        .unwrap();
    let command = |value: Value| api::MediaFeedAdminInput {
        private_json: serde_json::to_vec(&value).unwrap(),
        ..Default::default()
    };
    let grant = local
        .media_feed_admin(command(json!({
            "action":"approve_directory", "workspace_id":WORKSPACE_ID,
            "title":"Blue Skies", "season":2, "allow_local":true,
            "url":format!("http://{}/shows/", server.local_addr().unwrap())
        })))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(grant.scope, "directory_index_only");
    list(server, listing).await;
    let action = |name: &str| {
        command(json!({
            "action":name, "workspace_id":WORKSPACE_ID, "subscription":grant.subscription
        }))
    };
    timeout(WAIT, async {
        loop {
            let reply = local
                .media_feed_admin(action("inspect_directory"))
                .await
                .unwrap()
                .into_owned();
            if let Some(index) = reply.directory_index.as_option() {
                assert_eq!(index.hits.len(), 2);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("directory index was not committed");
    assert!(candidates(old).await.is_empty());
    let enabled = local
        .media_feed_admin(action("enable_directory_imports"))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(enabled.scope, "directory_episode_on_request");
    let mut rows = candidates(old).await;
    assert_eq!(rows.len(), 2);
    for (row, expected) in rows.iter().zip([(1, "original"), (2, "v2")]) {
        assert_eq!(row.subscription, grant.subscription);
        assert_eq!(row.season, 2);
        assert_eq!((row.number, row.edition.as_str()), expected);
        assert_eq!(row.state, "available");
        assert!(!row.ticket.is_empty());
    }
    assert_ne!(rows[0].ticket, rows[1].ticket);
    no_other_request(server).await;
    let pending = old
        .request_media_import(api::RequestMediaImportRequest {
            workspace_id: WORKSPACE_ID.into(),
            subscription: grant.subscription,
            ticket: rows[1].ticket.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    rows[1].state = "pending".into();
    assert_eq!(pending, rows[1]);
    rows
}

pub(crate) async fn run() {
    let root = PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let [first, data] = ["e1.mp4", "e2.mp4"].map(|name| fs::read(root.join(name)).unwrap());
    assert!(first.len() > 4096 && data.len() > 4096);
    let hash = blake3::hash(&data).to_hex().to_string();
    let other = blake3::hash(&first).to_hex().to_string();
    assert_ne!(hash, other);
    let response = listing(first.len(), data.len());
    let env = environment().await;
    let object = |digest: &str| {
        env.data_root
            .join("cas/objects")
            .join(&digest[..2])
            .join(&digest[2..4])
            .join(digest)
    };
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blue = spawn(&env, "blue", false).await;
    let initial = env.host_status("blue").await;
    assert_eq!(initial.pid, blue.pid());
    assert_eq!(initial.role, "active");
    assert!(initial.holds_root_lock);
    assert_eq!(initial.db_writer_holder_id, initial.instance_id);
    let old = client(&env, "blue");
    let green = spawn(&env, "green", true).await;
    let standby = env.host_status("green").await;
    assert_eq!(standby.pid, green.pid());
    assert_ne!(blue.pid(), green.pid());
    assert_eq!(standby.role, "standby");
    assert!(standby.standby_ready && !standby.holds_root_lock);
    assert_eq!(standby.db_writer_holder_id, initial.instance_id);
    assert_eq!(standby.db_writer_epoch, initial.writer_epoch);
    let mut expected = select(&env, &server, &response, &old).await;
    assert_eq!(candidates(&old).await, expected);
    drop(old);
    open(&server, &response, &data).await;
    let size = CHUNK.min(data.len());
    let mut held = range(&server, data.len(), 0, size).await;
    // A silent body retries after two seconds. Keep the first checkpoint
    // progressing until the old reader closes, even on a slow PG handoff.
    held.write_all(&data[..1]).await.unwrap();
    tokio::select! {
        biased;
        result = held.read_u8() => panic!("conditional GET ended before handoff: {result:?}"),
        () = no_other_request(&server) => {}
    }
    let prepare = async {
        env.host_rpc("blue", Rollout::HostHandoffPrepare { timeout_ms: 30_000 })
            .await
            .unwrap();
    };
    let drain = async {
        let mut byte = [0];
        let mut offset = 1;
        loop {
            tokio::select! {
                biased;
                eof = held.read(&mut byte) => {
                    assert_eq!(eof.unwrap(), 0);
                    break;
                }
                _ = tokio::time::sleep(Duration::from_millis(250)) => {
                    assert!(offset + 1 < size);
                    held.write_all(&data[offset..offset+1]).await.unwrap();
                    offset += 1;
                }
            }
        }
    };
    timeout(WAIT, async { tokio::join!(prepare, drain) })
        .await
        .expect("old conditional GET did not drain");
    let demoted = env.host_status("blue").await;
    assert_eq!(demoted.role, "demoted");
    assert!(!demoted.holds_root_lock);
    drop(held);
    no_other_request(&server).await;
    assert!(!object(&hash).try_exists().unwrap());
    env.host_rpc(
        "green",
        Rollout::HostPromote {
            expected_prev_epoch: initial.writer_epoch,
            previous_holder_id: initial.instance_id,
        },
    )
    .await
    .unwrap();
    let active = env.host_status("green").await;
    assert_eq!(active.role, "active");
    assert!(active.holds_root_lock);
    assert_eq!(active.instance_id, standby.instance_id);
    assert_eq!(active.writer_epoch, initial.writer_epoch + 1);
    assert_eq!(active.db_writer_epoch, active.writer_epoch);
    assert_eq!(active.db_writer_holder_id, active.instance_id);

    // No client command wakes green. The unfinished checkpoint must start at zero.
    open(&server, &response, &data).await;
    let next = client(&env, "green");
    assert_eq!(candidates(&next).await, expected);
    for offset in (0..data.len()).step_by(CHUNK) {
        let end = (offset + CHUNK).min(data.len());
        let mut socket = range(&server, data.len(), offset, end - offset).await;
        timeout(WAIT, socket.write_all(&data[offset..end]))
            .await
            .unwrap()
            .unwrap();
    }
    timeout(3 * WAIT, async {
        loop {
            let rows = candidates(&next).await;
            assert_eq!(rows.len(), 2);
            if rows[1].state == "published" {
                expected[1].state = "published".into();
                assert_eq!(rows, expected);
                break;
            }
            assert_eq!(rows, expected);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("green did not publish the selected directory episode");

    let observer = Client::unix(env.slot_platform_socket("green").to_str().unwrap()).unwrap();
    let library = Library::new(observer.clone(), WORKSPACE_ID);
    let id = published_file(&library, &hash, data.len()).await;
    assert!(
        fs::read(object(&hash)).unwrap() == data,
        "wrong CAS bytes for S02E02v2"
    );
    // Observe one entire ten-second import scan without submitting another order.
    assert!(
        timeout(Duration::from_secs(12), server.accept())
            .await
            .is_err()
    );
    assert_eq!(candidates(&next).await, expected);
    assert_eq!(published_file(&library, &hash, data.len()).await, id);
    assert!(!object(&other).try_exists().unwrap());
    observer.close().await;
    drop(next);
    blue.send_sigterm();
    assert!(blue.wait_exit(WAIT).await.success());
    green.send_sigterm();
    assert!(green.wait_exit(WAIT).await.success());
    no_other_request(&server).await;
}
