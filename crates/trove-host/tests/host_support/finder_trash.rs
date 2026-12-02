//! Exercise the keyboard, the mounted namespace and the NAS authority in one session.
use super::{NasHost, date_history, listing, restore_from_cli};
use std::{io::ErrorKind, os::unix::fs::MetadataExt, path::Path, time::Duration};
use tokio::process::Command;
use trove_core::library::{
    Library,
    catalog::projection::{PublicationMetadata, PublishedFile},
    views::{EntryIdentity, ViewEntry},
};
use trove_host::{Error, Result, mount::RECENTLY_DELETED_NAME};

const FIRST_DAY: &str = "2026-06-02";
const NEXT_DAY: &str = "2026-06-03";

pub(super) struct Pages {
    workspace: String,
    view: String,
    selected: ViewEntry,
    same_day: String,
    next_day: String,
}

impl Pages {
    pub(super) async fn verify_restored(&self, library: &Library) {
        let entries = date_history::dated_files(library, &self.view, FIRST_DAY).await;
        assert!(entries.iter().any(|entry| entry == &self.selected));
    }

    pub(super) fn inodes(&self, mount: &Path) -> Result<[u64; 3]> {
        let dates = mount.join("date-type");
        let day = dates.join(FIRST_DAY).join("other");
        let paths = [
            day.join(&self.selected.name),
            day.join(&self.same_day),
            dates.join(NEXT_DAY).join("other").join(&self.next_day),
        ];
        let mut inodes = [0; 3];
        for (slot, path) in inodes.iter_mut().zip(paths) {
            let attrs = std::fs::metadata(&path)
                .inspect_err(|e| eprintln!("stat {}: {e}", path.display()))?;
            assert_eq!(attrs.nlink(), 1);
            *slot = attrs.ino();
        }
        assert_ne!(inodes[0], inodes[1]);
        assert_ne!(inodes[1], inodes[2]);
        assert_ne!(inodes[0], inodes[2]);
        Ok(inodes)
    }
}

pub(super) async fn seed(library: &Library, view: &str, file: &str) -> Pages {
    let version = library
        .get(file.to_owned())
        .await
        .unwrap()
        .summary
        .file
        .unwrap();
    for (work, name, day) in [
        ("two pages", "page-one.bin", 0),
        ("two pages", "page-two.bin", 1),
        ("another work", "shared.bin", 0),
    ] {
        let public = serde_json::json!({
            "author":{"external_id":{"namespace":"fixture","value":"test-author"}},
            "work":{"external_id":{"namespace":"fixture","value":work},"title":work},
            "media":{"external_id":{"namespace":"fixture","value":name},"name":name,"kind":"document"}
        });
        let facts = PublicationMetadata::parse(&serde_json::to_vec(&public).unwrap()).unwrap();
        library
            .catalog()
            .project_metadata(
                "fixture",
                PublishedFile {
                    item_id: file,
                    file: Some(&version),
                    first_published_at_ms: Some(1_780_358_400_000 + day * 86_400_000),
                    ..Default::default()
                },
                &facts,
            )
            .await
            .unwrap();
    }
    let entries = date_history::dated_files(library, view, FIRST_DAY).await;
    let selected = entries
        .iter()
        .find(|e| e.name.ends_with("page-one.bin"))
        .unwrap()
        .clone();
    let same_day = entries
        .iter()
        .find(|e| e.name.ends_with("shared.bin"))
        .unwrap();
    let next_day = date_history::file_at_date(library, view, NEXT_DAY, file).await;
    let ids = |e: &ViewEntry| match &e.identity {
        EntryIdentity::Representation { work, file, .. } => (work.clone(), file.clone()),
        _ => panic!("expected managed date entry"),
    };
    assert_eq!(ids(&selected), ids(&next_day));
    assert_ne!(ids(&selected).0, ids(same_day).0);
    assert_eq!(ids(same_day).1, file);
    Pages {
        workspace: library.space().workspace_id,
        view: view.to_owned(),
        selected,
        same_day: same_day.name.clone(),
        next_day: next_day.name,
    }
}

async fn window(action: &str, folder: &Path, id: u64, name: &str, sibling: &str) -> Result<u64> {
    if !nix::sys::statfs::statfs(folder).is_ok_and(|s| s.filesystem_type_name() == "weftfs") {
        return Err(Error::Invalid(
            "Finder requires the disposable signed volume",
        ));
    }
    let result = Command::new("/usr/bin/osascript")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/host_support/finder_trash.applescript"
        ))
        .arg(action)
        .arg(folder)
        .arg(id.to_string())
        .arg(name)
        .arg(sibling)
        .output()
        .await?;
    if !result.status.success() {
        eprintln!(
            "Finder {action}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        return Err(Error::Invalid("Finder action failed"));
    }
    eprintln!(
        "Finder {action} completed for fixture directory {}",
        folder.display()
    );
    String::from_utf8_lossy(&result.stdout)
        .trim()
        .parse()
        .map_err(|_| Error::Invalid("Finder returned an invalid window ID"))
}

async fn appears(path: &Path, exists: bool) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), async {
        let mut poll = tokio::time::interval(Duration::from_millis(100));
        loop {
            poll.tick().await;
            let present = match tokio::fs::metadata(path).await {
                Ok(meta) => meta.is_file(),
                Err(e) if e.kind() == ErrorKind::NotFound => false,
                // FSKit may invalidate the directory cookie during a generation switch.
                Err(e)
                    if e.kind() == ErrorKind::StaleNetworkFileHandle
                        || e.raw_os_error() == Some(4506) =>
                {
                    continue;
                }
                Err(e) => {
                    eprintln!(
                        "stat {} while waiting for exists={exists}: {e}",
                        path.display()
                    );
                    return Err(Error::from(e));
                }
            };
            if present == exists {
                return Ok(());
            }
        }
    })
    .await
    .map_err(|_| Error::Invalid("mounted directory did not converge"))?
}

pub(super) async fn exercise(
    root: &Path,
    mount: &Path,
    nas: &NasHost,
    pages: &Pages,
    bytes: &[u8],
) -> Result<()> {
    let dates = mount.join("date-type");
    let source = dates.join(FIRST_DAY).join("other");
    let recent = mount.join(RECENTLY_DELETED_NAME);
    let name = &pages.selected.name;
    let original = source.join(name);
    let src_window = window("open", &source, 0, "", "").await?;
    let result = date_history::finder::guarded(async {
        let trash_window = window("open", &recent, 0, "", "").await?;
        let observation = date_history::finder::guarded(async {
            window("cancel", &source, src_window, name, &pages.same_day).await?;
            assert!(listing(&nas.management(), &pages.workspace).await.entries.is_empty());
            assert_eq!(tokio::fs::read(&original).await?, bytes);
            window("confirm", &source, src_window, name, &pages.same_day).await?;
            appears(&original, false).await?;
            let deleted = listing(&nas.management(), &pages.workspace).await;
            let [record] = deleted.entries.as_slice() else { return Err(Error::Invalid("expected one library deletion")); };
            let member = record.member.as_option().unwrap();
            assert_eq!(pages.selected.identity, EntryIdentity::Representation {
                work:member.work_id.clone(), artifact:member.artifact_id.clone(),
                binding:member.binding_id.clone(), file:member.file_id.clone(),
                alias: None,
            });
            assert_eq!(&record.origin.as_option().unwrap().name, name);
            let display = record.display_name.as_deref().unwrap();
            let recovery = recent.join(display);
            appears(&recovery, true).await?;
            window("select", &recent, trash_window, display, "").await?;
            assert_eq!(tokio::fs::read(&recovery).await?, bytes);
            assert!(tokio::fs::OpenOptions::new().write(true).open(&recovery).await.is_err());
            for sibling in [source.join(&pages.same_day), dates.join(NEXT_DAY).join("other").join(&pages.next_day)] {
                assert_eq!(tokio::fs::read(sibling).await?, bytes);
            }
            let deletion = record.deletion.as_option().unwrap();
            assert_eq!(deletion.expires_at_ms - deletion.trashed_at_ms, 15 * 86_400_000);
            restore_from_cli(root, nas, deletion).await;
            appears(&original, true).await?;
            appears(&recovery, false).await?;
            window("select", &source, src_window, name, "").await?;
            assert_eq!(tokio::fs::read(&original).await?, bytes);
            eprintln!("Finder cancelled then confirmed deletion; both original windows stayed open, both siblings and the restored selection read {} bytes", bytes.len());
            Ok(())
        }).await;
        Error::combine(observation, window("close", &recent, trash_window, "", "").await.map(|_| ()))
    }).await;
    Error::combine(
        result,
        window("close", &source, src_window, "", "")
            .await
            .map(|_| ()),
    )
}
