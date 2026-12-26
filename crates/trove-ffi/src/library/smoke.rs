//! Opt-in test preparation and read-only projection of the host's live snapshots.
use super::{LibraryError, TroveLibrary};

fn allowed(workspace: &str) -> bool {
    super::valid_scope(workspace)
        && workspace
            .strip_prefix("ui-smoke-")
            .is_some_and(|suffix| !suffix.is_empty())
}

#[uniffi::export]
impl TroveLibrary {
    pub fn ui_smoke_observe_json(
        &self,
        view_json: String,
        inspector_json: String,
        actions_json: String,
    ) -> Result<String, LibraryError> {
        if !allowed(self.workspace_id()) || self.is_remote_media() {
            return Err(LibraryError::PermissionDenied);
        }
        trove_ui::smoke::observe(&view_json, &inspector_json, &actions_json)
            .map_err(|_| LibraryError::InvalidInput)
    }
}

async fn prepare(library: std::sync::Arc<TroveLibrary>) -> Result<String, LibraryError> {
    let result = {
        let (core, _) = library.core_library();
        trove_ui::smoke_fixture::seed(&core).await
    };
    let report = library.close().await;
    if report.first_error.is_some()
        || !report.cleanup_errors.is_empty()
        || !report.media_drained
        || !report.client_local_drained
        || !report.client_cleanup_acknowledged
        || report.host_closed != cfg!(unix).then_some(true)
        || report.cache_closed != cfg!(unix)
    {
        return Err(LibraryError::Worker);
    }
    result.map_err(|_| LibraryError::Storage)
}

#[cfg(unix)]
pub async fn seed_native(root: String, workspace_id: String) -> Result<String, LibraryError> {
    let path = std::path::Path::new(&root);
    if !allowed(&workspace_id) || !path.is_absolute() || path.try_exists().unwrap_or(true) {
        return Err(LibraryError::InvalidInput);
    }
    prepare(TroveLibrary::initialize_local(root, workspace_id).await?).await
}

#[uniffi::export]
pub async fn seed_ui_smoke_opfs(
    storage_key: String,
    workspace_id: String,
) -> Result<String, LibraryError> {
    if !allowed(&workspace_id) || storage_key != workspace_id {
        return Err(LibraryError::InvalidInput);
    }
    #[cfg(target_arch = "wasm32")]
    {
        let library = super::web::open_opfs_store(storage_key, workspace_id, true, true).await?;
        prepare(library).await
    }
    #[cfg(not(target_arch = "wasm32"))]
    Err(LibraryError::Unsupported)
}
