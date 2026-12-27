//! An uncommitted listing must be retried by the next writer even if nobody
//! opens the collection or resubmits a command after promotion.
use super::*;

#[path = "../media_runtime/webdav.rs"]
mod webdav;

fn command(value: Value) -> api::MediaFeedAdminInput {
    api::MediaFeedAdminInput {
        private_json: serde_json::to_vec(&value).unwrap(),
        ..Default::default()
    }
}

pub(crate) async fn run() {
    let env = environment().await;
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blue = spawn(&env, "blue", false).await;
    let initial = env.host_status("blue").await;
    assert!(initial.holds_root_lock);
    let approve = command(json!({
        "action":"approve_directory", "workspace_id":WORKSPACE_ID,
        "title":"Blue Skies", "season":2, "allow_local":true,
        "url":format!("http://{}/shows/",server.local_addr().unwrap())
    }));
    // Even authenticated management access over the LAN cannot create a grant.
    let remote = client(&env, "blue");
    assert_eq!(
        remote
            .media_feed_admin(approve.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    no_other_request(&server).await;
    let local = rpc::connect(env.data_root.join("management.sock"))
        .await
        .unwrap();
    let granted = local.media_feed_admin(approve).await.unwrap().into_owned();
    assert_eq!(granted.scope, "directory_index_only");
    let inspect = command(json!({
        "action":"inspect_directory", "workspace_id":WORKSPACE_ID,
        "subscription":granted.subscription
    }));
    let mut first = webdav::propfind(&server, WAIT).await;
    let xml = webdav::listing(1);
    let (prefix, last) = xml.as_bytes().split_at(xml.len() - 1);
    first.write_all(prefix).await.unwrap();
    let green = spawn(&env, "green", true).await;
    let standby = env.host_status("green").await;
    assert!(standby.standby_ready && !standby.holds_root_lock);
    assert_ne!(blue.pid(), green.pid());
    no_other_request(&server).await;
    assert!(
        local
            .media_feed_admin(inspect.clone())
            .await
            .unwrap()
            .into_owned()
            .directory_index
            .as_option()
            .is_none()
    );
    drop((local, remote));

    env.host_rpc("blue", Rollout::HostHandoffPrepare { timeout_ms: 30_000 })
        .await
        .unwrap();
    let demoted = env.host_status("blue").await;
    assert!(!demoted.holds_root_lock);
    assert_eq!(demoted.role, "demoted");
    assert_eq!(
        timeout(WAIT, first.read(&mut [0])).await.unwrap().unwrap(),
        0
    );
    let _ = first.write_all(last).await;
    no_other_request(&server).await;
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
    assert!(active.holds_root_lock);
    assert_eq!(active.writer_epoch, initial.writer_epoch + 1);
    assert_eq!(active.instance_id, standby.instance_id);

    // The failed claim has a durable one-minute retry, not the full poll period.
    let mut second = webdav::propfind(&server, Duration::from_secs(80)).await;
    let reader = rpc::connect(env.data_root.join("management.sock"))
        .await
        .unwrap();
    assert!(
        reader
            .media_feed_admin(inspect.clone())
            .await
            .unwrap()
            .into_owned()
            .directory_index
            .as_option()
            .is_none()
    );
    no_other_request(&server).await;
    second
        .write_all(webdav::listing(2).as_bytes())
        .await
        .unwrap();
    drop(second);
    let index = timeout(WAIT, async {
        loop {
            let reply = reader
                .media_feed_admin(inspect.clone())
                .await
                .unwrap()
                .into_owned();
            if let Some(index) = reply.directory_index.as_option() {
                break index.clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(index.scanned, 3);
    assert_eq!(index.hits.len(), 2);
    assert_ne!(index.hits[0].source_id, index.hits[1].source_id);
    let mut hits: Vec<_> = index
        .hits
        .iter()
        .map(|h| (h.season, h.number, h.edition.as_str()))
        .collect();
    hits.sort();
    assert_eq!(hits, [(2, 1, "original"), (2, 2, "v2")]);
    let page = client(&env, "green")
        .list_media_imports(api::ListMediaImportsRequest {
            workspace_id: WORKSPACE_ID.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(page.candidates.is_empty());
    no_other_request(&server).await;
    drop(reader);
    blue.send_sigterm();
    assert!(blue.wait_exit(WAIT).await.success());
    green.send_sigterm();
    assert!(green.wait_exit(WAIT).await.success());
    no_other_request(&server).await;
}
