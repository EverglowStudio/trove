use super::*;
use trove_ffi::MediaFeedEdit::{Add, Prefer, Remove};

fn source_keys(
    state: MediaSubscriptionState,
    id: &str,
    origin: &str,
    automatic: bool,
) -> Vec<String> {
    assert!(!state.scheduler_running);
    assert!(state.refreshing.is_none());
    assert_eq!(state.subscriptions.len(), 1);
    let row = &state.subscriptions[0];
    assert_eq!(row.id, id);
    assert_policy(row, All, &[], true);
    assert_eq!(row.automatic, automatic);
    assert_eq!(row.next_poll_ms.is_some(), automatic);
    row.feeds
        .iter()
        .map(|feed| {
            assert_eq!(feed.origin, origin);
            assert!(!feed.key.is_empty());
            assert!(!feed.key.contains("private-"));
            feed.key.clone()
        })
        .collect()
}

async fn edit(
    ui: &TroveSubscriptions,
    id: &str,
    origin: &str,
    expected: &[String],
    change: MediaFeedEdit,
) -> Vec<String> {
    // Consent is local. No scheduler should run just because a source changed.
    ui.set_automatic(id.to_owned(), true).await.unwrap();
    let mut states = ui.states();
    let before = states.next().await.unwrap().unwrap();
    assert_eq!(source_keys(before, id, origin, true), expected);
    ui.edit_rss_source(id.to_owned(), expected.to_vec(), change)
        .await
        .unwrap();
    let after = tokio::time::timeout(Duration::from_secs(5), states.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    source_keys(after, id, origin, false)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_origin_source_edits_preserve_priority_and_revoke_automatic_checks_offline() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", server.local_addr().unwrap());
    let first = format!("{origin}/private-original");
    let second = format!("{origin}/private-alternate");
    let library = TroveLibrary::initialize_local(root.clone(), "personal".into())
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    let id = ui
        .approve_rss("Series".into(), first, MediaDownloadScope::All)
        .await
        .unwrap();
    let initial = source_keys(ui.snapshot(), &id, &origin, false);
    assert_eq!(initial.len(), 1);

    let appended = edit(
        &ui,
        &id,
        &origin,
        &initial,
        Add {
            url: second.clone(),
        },
    )
    .await;
    assert_eq!(appended.len(), 2);
    assert_eq!(appended[0], initial[0]);
    assert_ne!(appended[0], appended[1]);
    let preferred = edit(
        &ui,
        &id,
        &origin,
        &appended,
        Prefer {
            key: appended[1].clone(),
        },
    )
    .await;
    assert_eq!(preferred, [appended[1].clone(), appended[0].clone()]);

    drop(ui);
    assert!(library.close().await.first_error.is_none());
    drop(library);
    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    ui.restore().await.unwrap();
    assert_eq!(source_keys(ui.snapshot(), &id, &origin, false), preferred);

    // The old order contains exactly the same keys. A set comparison would accept it.
    for (expected, change) in [
        (
            appended,
            Remove {
                key: preferred[0].clone(),
            },
        ),
        (preferred.clone(), Add { url: second }),
        (
            preferred.clone(),
            Add {
                url: format!("{origin}/private-third?token=x"),
            },
        ),
    ] {
        assert!(
            ui.edit_rss_source(id.clone(), expected, change)
                .await
                .is_err()
        );
        ui.restore().await.unwrap();
        assert_eq!(source_keys(ui.snapshot(), &id, &origin, false), preferred);
    }

    let remaining = edit(
        &ui,
        &id,
        &origin,
        &preferred,
        Remove {
            key: initial[0].clone(),
        },
    )
    .await;
    assert_eq!(remaining, [preferred[0].clone()]);
    assert!(
        ui.edit_rss_source(
            id.clone(),
            remaining.clone(),
            Remove {
                key: remaining[0].clone()
            }
        )
        .await
        .is_err()
    );
    ui.restore().await.unwrap();
    assert_eq!(source_keys(ui.snapshot(), &id, &origin, false), remaining);
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
}
