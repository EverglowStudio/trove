//! Allocate an order at the synchronous writer, before polling the I/O
//! futures. A slow file sync can never replace a newer snapshot or its error.
use super::{Arc, BTreeMap, Mutex, Weak, WorkspaceSnapshot};

#[derive(Default)]
pub(super) struct WorkspaceFiles(Mutex<BTreeMap<String, Weak<WorkspaceStore>>>);

impl WorkspaceFiles {
    pub fn open(&self, path: Option<&str>) -> Arc<WorkspaceStore> {
        let Some(path) = path else {
            return Arc::default();
        };
        let mut slots = self.0.lock().unwrap();
        slots.retain(|_, writer| writer.strong_count() != 0);
        if let Some(current) = slots.get(path).and_then(Weak::upgrade) {
            return current;
        }
        let owner = Arc::new(WorkspaceStore::default());
        slots.insert(path.to_string(), Arc::downgrade(&owner));
        owner
    }
}

#[derive(Default)]
struct Head {
    issued: u64,
    error: Option<String>,
}

#[derive(Default)]
pub(super) struct WorkspaceStore(Mutex<Head>);

impl WorkspaceStore {
    pub fn issue(&self) -> u64 {
        let mut head = self.0.lock().unwrap();
        head.issued = head
            .issued
            .checked_add(1)
            .expect("workspace revision exhausted");
        head.issued
    }

    pub fn last_error(&self) -> Option<String> {
        self.0.lock().unwrap().error.clone()
    }

    fn finish(&self, revision: u64, result: Result<(), String>) -> Option<String> {
        let mut head = self.0.lock().unwrap();
        if head.issued != revision {
            return None;
        }
        head.error = result.err();
        head.error.clone()
    }

    pub async fn persist(
        self: &Arc<Self>,
        revision: u64,
        path: &str,
        snapshot: &WorkspaceSnapshot,
    ) -> Option<String> {
        #[cfg(not(target_arch = "wasm32"))]
        let result = match serde_json::to_vec_pretty(snapshot) {
            Ok(bytes) => {
                let writer = self.clone();
                let path = std::path::PathBuf::from(path);
                tokio::task::spawn_blocking(move || writer.write(revision, &path, &bytes))
                    .await
                    .unwrap_or_else(|_| Err("workspace persistence worker interrupted".into()))
            }
            Err(_) => Err("invalid workspace snapshot".into()),
        };
        #[cfg(target_arch = "wasm32")]
        let result = {
            let _ = (path, snapshot);
            Err("workspace file writes require a native host".into())
        };
        self.finish(revision, result)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn write(&self, revision: u64, target: &std::path::Path, bytes: &[u8]) -> Result<(), String> {
        use std::io::Write;
        let parent = target
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| std::path::Path::new("."));
        let classify = |err: std::io::Error| format!("workspace write failed ({:?})", err.kind());
        std::fs::create_dir_all(parent).map_err(classify)?;
        let tmp = parent.join(format!(".workspace-{}.tmp", uuid::Uuid::now_v7()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .map_err(classify)?;
        let flushed = file.write_all(bytes).and_then(|_| file.sync_all());
        drop(file);
        let result = flushed.and_then(|()| {
            let head = self.0.lock().unwrap();
            if head.issued == revision {
                std::fs::rename(&tmp, target)?;
                Ok(true)
            } else {
                Ok(false)
            }
        });
        if !matches!(result, Ok(true)) {
            std::fs::remove_file(&tmp).map_err(classify)?;
        }
        result.map(|_| ()).map_err(classify)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[test]
    fn late_writer_neither_replaces_the_final_layout_nor_clears_a_newer_failure() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("workspace.json");
        let files = WorkspaceFiles::default();
        let writer = files.open(path.to_str());
        let second = files.open(path.to_str());
        let stale = writer.issue();
        let final_revision = second.issue();
        let final_result = second.write(final_revision, &path, b"closed");
        assert!(second.finish(final_revision, final_result).is_none());
        let early_result = writer.write(stale, &path, b"playing");
        assert!(writer.finish(stale, early_result).is_none());
        assert_eq!(std::fs::read(&path).unwrap(), b"closed");
        let failure = second.issue();
        assert_eq!(
            second.finish(failure, Err("disk full".into())).as_deref(),
            Some("disk full")
        );
        assert!(writer.finish(final_revision, Ok(())).is_none());
        assert_eq!(writer.last_error().as_deref(), Some("disk full"));
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
    }
}
