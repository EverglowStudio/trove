use super::*;
use std::{io::Write, os::unix::process::ExitStatusExt};

const FIXTURE: &str = "TROVE_TEST_MAINTENANCE_PROCESS_ROOT";
const CHECKPOINT: &str = "observed-run.json";

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn maintenance_process_kill_reopens_the_original_reclamation_cursor() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let executable = std::env::current_exe().unwrap();
    let child = tokio::process::Command::new(executable)
        .args([
            "--ignored",
            "--exact",
            "recently_deleted::reclamation::tests::process::maintenance_fixture_child",
            "--nocapture",
        ])
        .env(FIXTURE, root.path())
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(WAIT, child).await.unwrap().unwrap();
    assert_eq!(
        output.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw()),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let before: Run =
        serde_json::from_slice(&fs::read(root.path().join(CHECKPOINT)).unwrap()).unwrap();
    assert_eq!(before.state, RunState::Running);
    assert_eq!(before.steps[0].processed, 1);
    assert_eq!(before.steps[0].reclaimed, 1);
    assert!(!before.steps[0].cursor.is_empty());

    let node = Node::open(root.path(), &url(root.path()), false).await;
    let completed = node
        .wait_for(before.id, |run| run.state == RunState::Succeeded)
        .await;
    assert_eq!(completed.id, before.id);
    assert_eq!(completed.steps[0].processed, 2);
    assert_eq!(completed.steps[0].reclaimed, 2);
    assert_eq!(completed.steps[0].bytes, before.steps[0].bytes * 2);
    assert!(completed.steps[0].cursor > before.steps[0].cursor);
    let Reply::Report(report) = node
        .command(Command::Report {
            run_id: before.id,
            after: None,
            limit: 16,
        })
        .await
    else {
        panic!("persisted maintenance findings");
    };
    assert_eq!(report.entries.len(), 2);
    assert!(
        report
            .entries
            .iter()
            .all(|entry| entry.finding == Finding::Reclaimed)
    );
    assert_ne!(report.entries[0].hash, report.entries[1].hash);
    assert!(report.entries[0].key.ends_with(&before.steps[0].cursor));
    println!(
        "MAINTENANCE_PROCESS signal=SIGKILL before_cursor_count=1 final_cursor_count=2 duplicate_findings=0"
    );
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "worker subprocess with throwaway local files only"]
async fn maintenance_fixture_child() {
    use rustix::process::{Signal, getpid, kill_process};

    let Some(root) = std::env::var_os(FIXTURE).map(PathBuf::from) else {
        return;
    };
    let node = Node::open(&root, &url(&root), true).await;
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    for value in [23, 25] {
        let path = root.join(format!("content-{value}"));
        fs::write(&path, vec![value; 128 * 1024]).unwrap();
        let manifest = node
            .owner
            .files()
            .unwrap()
            .import_file(&path)
            .await
            .unwrap();
        let member = new_member(&node.platform, &scope, &manifest, None).await;
        node.management
            .store
            .delete_member(&node.platform, &scope, member, || {
                Ok(now_ms()? - RETENTION_MS)
            })
            .await
            .unwrap();
    }
    let run_id = node.trigger().await;
    let observed = node
        .wait_for(run_id, |run| run.steps[0].processed == 1)
        .await;
    assert_eq!(observed.state, RunState::Running);
    let mut marker = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(CHECKPOINT))
        .unwrap();
    marker
        .write_all(&serde_json::to_vec(&observed).unwrap())
        .unwrap();
    marker.sync_all().unwrap();
    kill_process(getpid(), Signal::KILL).unwrap();
    unreachable!("SIGKILL must terminate the isolated worker");
}

fn url(root: &Path) -> String {
    format!("sqlite:{}", root.join("library.sqlite").display())
}
