use super::{converge, scenario, serve, source};
use trove_core::library::{
    Library,
    media::{MediaSource, PlaybackStart, PluginReference},
};
use weft_core::service::Owner;

#[tokio::test]
async fn offline_first_registration_recovers_the_same_plugin_checkpoint() {
    scenario(merge).await;
}

async fn merge() {
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        let url = format!("sqlite:{}", dir.path().join(name).display());
        async move { Owner::open(&url).await.unwrap() }
    };
    let phone = open("phone.db").await;
    let tv = open("tv.db").await;
    let a = Library::local(phone.clone(), "personal");
    let b = Library::local(tv.clone(), "personal");
    let left = a.media();
    let right = b.media();
    // Share only the schema journal, then disconnect before either registration.
    left.initialize().await.unwrap();
    let (mut pair, stop, server) = serve(&phone, &a).await;
    tv.item_pair(pair.clone()).await.unwrap();
    converge(&a, &b).await;
    pair.enabled = false;
    tv.item_pair(pair.clone()).await.unwrap();
    let before = b.state().await.unwrap();
    right.initialize().await.unwrap();
    assert_eq!(b.state().await.unwrap(), before);

    let plugin = PluginReference {
        id: source().instance,
        version: "1.0.0".into(),
        digest: "c".repeat(64),
        repository: "https://media.example/plugins.json".into(),
    };
    right.put_plugin(&plugin).await.unwrap();
    left.put_plugin(&plugin).await.unwrap();
    let local = right.register(&source(), "TV").await.unwrap();
    let origin = left.register(&source(), "Phone").await.unwrap();
    assert_ne!(local.clip_id, origin.clip_id);
    let session = left
        .start(&origin.clip_id, "phone", PlaybackStart::Resume)
        .await
        .unwrap();
    left.save(&session, 1, 42700, false).await.unwrap();
    assert!(right.resume(&local.clip_id).await.unwrap().is_empty());

    pair.enabled = true;
    tv.item_pair(pair.clone()).await.unwrap();
    converge(&a, &b).await;
    pair.enabled = false;
    tv.item_pair(pair.clone()).await.unwrap();
    assert_eq!(right.plugins().await.unwrap(), [plugin]);
    assert_eq!(
        right.resume(&local.clip_id).await.unwrap()[0].position_ms,
        42700
    );
    let merged = b.state().await.unwrap();
    right.initialize().await.unwrap();
    let binding = right.register(&source(), "TV").await.unwrap();
    assert_eq!(left.register(&source(), "Phone").await.unwrap(), binding);
    assert_eq!(b.state().await.unwrap(), merged);
    assert!(binding == local || binding == origin);
    let revision = right
        .register(
            &MediaSource {
                revision: "v2".into(),
                ..source()
            },
            "Revised",
        )
        .await
        .unwrap();
    assert_eq!(revision.work_id, binding.work_id);
    assert_eq!(revision.clip_id, binding.clip_id);
    assert_ne!(revision.source_id, binding.source_id);
    let cut = right
        .register(
            &MediaSource {
                cut: "short".into(),
                ..source()
            },
            "TV",
        )
        .await
        .unwrap();
    assert_ne!(cut.clip_id, binding.clip_id);
    assert!(right.resume(&cut.clip_id).await.unwrap().is_empty());
    let resumed = right
        .start(&binding.clip_id, "tv", PlaybackStart::Resume)
        .await
        .unwrap();
    assert_eq!(resumed.round_id, session.round_id);
    assert_eq!(resumed.position_ms, 42700);
    right.save(&resumed, 1, 52000, false).await.unwrap();
    pair.enabled = true;
    tv.item_pair(pair).await.unwrap();
    converge(&a, &b).await;
    assert_eq!(
        left.resume(&origin.clip_id).await.unwrap()[0].position_ms,
        52000
    );
    stop.cancel();
    server.await.unwrap().unwrap();
    drop((a, b));
    tv.close().await.unwrap();
    phone.close().await.unwrap();
}

#[tokio::test]
async fn independently_initialized_media_libraries_converge() {
    scenario(merge_independent_libraries).await;
}

async fn merge_independent_libraries() {
    use futures::StreamExt;
    use weft_core::proto::weft::items::v1::PeerRequest;

    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        let url = format!("sqlite:{}", dir.path().join(name).display());
        async move { Owner::open(&url).await.unwrap() }
    };
    let phone = open("phone.db").await;
    let tv = open("tv.db").await;
    let a = Library::local(phone.clone(), "personal");
    let b = Library::local(tv.clone(), "personal");
    let first = source();
    let second = MediaSource {
        work: "w2".into(),
        ..source()
    };
    // No pairing or shared schema journal before either offline write.
    a.media().initialize().await.unwrap();
    b.media().initialize().await.unwrap();
    let left = a.media().register(&first, "Phone").await.unwrap();
    let right = b.media().register(&second, "TV").await.unwrap();
    assert_ne!(left.work_id, right.work_id);

    let (mut pair, stop, server) = serve(&phone, &a).await;
    tv.item_pair(pair.clone()).await.unwrap();
    let mut statuses = tv.item_watch_peer(PeerRequest {
        pairing_id: pair.pairing_id.clone(),
        scope: pair.scope.clone(),
        ..Default::default()
    });
    tokio::select! {
        () = converge(&a, &b) => {}
        () = async {
            while let Some(status) = statuses.next().await {
                let status = status.unwrap();
                if !status.error.is_empty() {
                    eprintln!("Media sync {}: {}", status.phase, status.error);
                }
            }
        } => panic!("Media sync closed before convergence"),
    }
    drop(statuses);
    pair.enabled = false;
    tv.item_pair(pair).await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();

    for library in [&a, &b] {
        let merged = library.state().await.unwrap();
        assert!(
            library
                .schema_issues(String::new(), 1)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        let media = library.media();
        media.initialize().await.unwrap();
        assert_eq!(media.register(&first, "Phone").await.unwrap(), left);
        assert_eq!(media.register(&second, "TV").await.unwrap(), right);
        assert_eq!(library.state().await.unwrap(), merged);
    }
    drop((a, b));
    tv.close().await.unwrap();
    phone.close().await.unwrap();
}
