use super::*;
use trove_ffi::{NasImportEpisode, NasImportPage};
use trove_management::{
    Error,
    media_schedule::{DirectoryContent, DirectoryFile, DirectoryLocator, LocalDirectory},
};

// The paired listener admits requests but has no transfer driver. Exercise the
// revoked order explicitly, with no way to fetch or probe real content.
struct UnreachableContent;

impl DirectoryContent for UnreachableContent {
    async fn read(
        &mut self,
        _: u64,
        _: usize,
        _: CancellationToken,
    ) -> trove_management::Result<Vec<u8>> {
        panic!("revoked order read the original")
    }

    async fn close(self) -> trove_management::Result<()> {
        panic!("revoked order acquired a session")
    }
}

async fn no_open(
    _: DirectoryLocator,
    _: CancellationToken,
) -> trove_management::Result<UnreachableContent> {
    panic!("revoked order opened the directory")
}

fn indices(page: &NasImportPage, second: NasImportPhase) -> [u32; 2] {
    assert_eq!(page.episodes.len(), 2);
    // Check the entire public projection, including the absence of fields for
    // the source path, validator, subscription ID and private ticket.
    [1, 2].map(|number| {
        let expected = NasImportEpisode {
            title: "Blue".into(),
            season: 2,
            number,
            edition: "original".into(),
            phase: if number == 2 {
                second
            } else {
                NasImportPhase::Available
            },
        };
        page.episodes
            .iter()
            .position(|row| row == &expected)
            .unwrap() as u32
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires loopback TLS pairing with an isolated NAS management listener"]
async fn paired_directory_import_requires_local_grant_and_fences_revoked_tickets() {
    let h = support::Harness::open().await;
    let store = &h.host.management().store;
    let stop = CancellationToken::new();
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/private-series/", source.local_addr().unwrap());
    let id = LocalDirectory::approve(store, WORKSPACE, "Blue".into(), base.clone(), Some(2), true)
        .await
        .unwrap();
    let schedule = MediaSchedule::open(store, WORKSPACE, &id).await.unwrap();
    let index = schedule
        .refresh_due_directory(&stop, |scope, _| async move {
            assert_eq!(scope.base, base);
            Ok((1..=2)
                .map(|n| DirectoryFile {
                    leaf: format!("Blue S02E0{n} 1080p.mp4"),
                    length: Some(8192),
                    validator: Some(format!("\"private-revision-{n}\"")),
                })
                .collect())
        })
        .await
        .unwrap();
    assert_eq!(index.hits.len(), 2);

    trove_core::library::Library::local(h.host.files().owner(), WORKSPACE)
        .media()
        .initialize()
        .await
        .unwrap();
    let pair = pair_with_consumer(&h.host, h.temporary.path(), true).await;
    let local = TroveLibrary::from_host(pair.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(local.clone(), "local".into(), None).unwrap();
    let browser = app.online_media().await.unwrap().unwrap();
    browser
        .paired_files("authority".into(), true)
        .await
        .unwrap();
    let connect = || browser.paired_imports("authority".into(), MANAGEMENT.into());
    assert!(matches!(
        connect().await,
        Err(LibraryError::PermissionDenied)
    ));

    app.set_management_authorization(true, true, None)
        .await
        .unwrap();
    let panel = connect().await.unwrap();
    let mut updates = panel.states();
    let empty = updates.next().await.unwrap().unwrap();
    assert!(empty.episodes.is_empty());
    assert_eq!(
        panel.clone().request(empty.revision, 0).await,
        Err(LibraryError::InvalidInput)
    );
    let candidates = || MediaSchedule::import_candidates(store, WORKSPACE);
    assert!(candidates().await.unwrap().is_empty());

    schedule.set_directory_imports(true).await.unwrap();
    panel.clone().reload().await.unwrap();
    let page = updates.next().await.unwrap().unwrap();
    let [_, second] = indices(&page, NasImportPhase::Available);
    panel.clone().request(page.revision, second).await.unwrap();
    let submitted = updates.next().await.unwrap().unwrap();
    indices(&submitted, NasImportPhase::Pending);
    assert_eq!(
        panel.states().next().await.unwrap().unwrap().episodes,
        submitted.episodes
    );
    panel.close().await;
    drop((updates, panel, schedule));

    let schedule = MediaSchedule::open(store, WORKSPACE, &id).await.unwrap();
    let panel = connect().await.unwrap();
    let mut updates = panel.states();
    let reopened = updates.next().await.unwrap().unwrap();
    let [first, _] = indices(&reopened, NasImportPhase::Pending);
    let rows = candidates().await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.subscription == id));
    assert!(
        rows.iter()
            .any(|row| row.number == 1 && row.state == ImportState::Available)
    );
    let selected = rows
        .iter()
        .find(|row| row.number == 2 && row.state == ImportState::Pending)
        .unwrap();

    // Keep the pairing and management proof live. The cached first row is
    // still available locally, so this request must reach the NAS.
    schedule.set_directory_imports(false).await.unwrap();
    assert_eq!(
        schedule.directory_index().await.unwrap().as_ref(),
        Some(&index)
    );
    // Disabled maps to FailedPrecondition on the wire and Storage in the FFI.
    assert_eq!(
        panel.clone().request(reopened.revision, first).await,
        Err(LibraryError::Storage)
    );
    panel.clone().reload().await.unwrap();
    assert!(updates.next().await.unwrap().unwrap().episodes.is_empty());
    assert!(
        panel
            .states()
            .next()
            .await
            .unwrap()
            .unwrap()
            .episodes
            .is_empty()
    );
    assert!(candidates().await.unwrap().is_empty());
    assert!(matches!(
        schedule.request_episode(&selected.ticket).await,
        Err(Error::Disabled)
    ));
    let root = h.temporary.path();
    let result = schedule
        .refresh_requested_directory(
            selected.ticket.clone(),
            root.into(),
            root.join("unused-probe"),
            &stop,
            no_open,
        )
        .await;
    assert!(matches!(result, Err(Error::Disabled)));
    assert!(
        timeout(Duration::from_millis(100), source.accept())
            .await
            .is_err()
    );

    panel.close().await;
    browser.close().await;
    assert!(app.close().await.clean);
    drop((updates, panel, browser, app));
    support::drained(&local.close().await, false);
    drop(local);
    stop.cancel();
    pair.close().await;
    h.close().await;
}
