//! Bounded, launch-scoped recording for the isolated UI smoke fixtures.

use super::{TroveUiCoordinatorHandle, UiFfiError};
use rust_state::recording::{DispatchMeta, OpaqueCorrelation, TapeMeta, bundle::ConsistencyMode};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use trove_ui::{ActionIntent, InspectorIntent, ViewIntent, WorkRatingInput, WorkspaceIntent};

/// Bounded quiescence budget before final bundle cut so in-flight Bridge deliveries settle
/// cleanly into `ConsistencyMode::M2CausalClosed` under load.
const SMOKE_EXPORT_QUIESCENCE_BUDGET: Duration = Duration::from_millis(1_500);
const SMOKE_EXPORT_RETRY_INTERVAL: Duration = Duration::from_millis(15);

fn user(action: &'static str) -> DispatchMeta {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
    DispatchMeta::user().with_action(action).with_correlation(
        OpaqueCorrelation::new(format!("ui-smoke-{sequence}")).expect("bounded ASCII counter"),
    )
}

pub(super) fn workspace_action(intent: &WorkspaceIntent) -> DispatchMeta {
    match intent {
        WorkspaceIntent::SingleClickRow { .. } => user("select_row"),
        WorkspaceIntent::OpenResolvedMedia { .. }
        | WorkspaceIntent::OpenCoordinatorMedia { .. }
        | WorkspaceIntent::DoubleClickMedia { .. } => user("open_media"),
        WorkspaceIntent::SplitPaneAtEdge { .. } => user("split_pane"),
        WorkspaceIntent::CloseTab { .. } => user("close_tab"),
        WorkspaceIntent::ActivateAudioPane { .. } => user("activate_audio"),
        WorkspaceIntent::FocusPane { .. } => user("focus_pane"),
        _ => DispatchMeta::default(),
    }
}

pub(super) fn view_action(intent: &ViewIntent) -> DispatchMeta {
    match intent {
        ViewIntent::EnterSearch => user("enter_search"),
        ViewIntent::UpdateSearchText { .. } | ViewIntent::UpdateSearchTextDebounced { .. } => {
            user("search")
        }
        ViewIntent::SubmitSearch => user("submit_search"),
        ViewIntent::ExitSearch => user("exit_search"),
        ViewIntent::Select { row_id: Some(_) } => user("select"),
        ViewIntent::OpenMedia { .. } => user("open_media"),
        ViewIntent::RequestPage { .. } => user("request_page"),
        ViewIntent::SortByField { .. } => user("sort"),
        _ => DispatchMeta::default(),
    }
}

pub(super) fn inspector_action(intent: &InspectorIntent) -> DispatchMeta {
    match intent {
        InspectorIntent::PrepareWriteAction { action_key, .. } if action_key == "work.rate" => {
            user("work.rate")
        }
        InspectorIntent::PrepareWriteAction { action_key, .. }
            if matches!(
                action_key.as_str(),
                "work.clearRating" | "work.clear_rating"
            ) =>
        {
            user("work.clearRating")
        }
        _ => DispatchMeta::default(),
    }
}

pub(super) fn rating_action(intent: &ActionIntent) -> DispatchMeta {
    match intent {
        ActionIntent::RateWork {
            input: WorkRatingInput::Clear | WorkRatingInput::Stars { stars: 0 },
            ..
        } => user("work.clearRating"),
        ActionIntent::RateWork { .. } => user("work.rate"),
        ActionIntent::DispatchUndo { .. } => user("work.undo_rating"),
        ActionIntent::Dispatch { action_key, .. } if action_key == "work.rate" => user("work.rate"),
        _ => DispatchMeta::default(),
    }
}

fn failure(message: &'static str) -> UiFfiError {
    UiFfiError::FailedPrecondition {
        message: message.into(),
    }
}

impl TroveUiCoordinatorHandle {
    // A caller-supplied workspace name alone cannot establish fixture provenance.
    async fn check_smoke_fixture(&self) -> Result<(), UiFfiError> {
        self.check_smoke_scope()?;
        super::smoke_fixture::verify_any_smoke_fixture(&self.smoke_context().1.core_library)
            .await?;
        self.check_smoke_scope()
    }

    fn check_smoke_scope(&self) -> Result<(), UiFfiError> {
        let (inner, app, closing) = self.smoke_context();
        if closing || app.library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let workspace = inner.workspace().snapshot().ok_or(UiFfiError::Closed)?.view;
        let connection = inner
            .connection()
            .snapshot()
            .ok_or(UiFfiError::Closed)?
            .view;
        let caps = app.capabilities();
        let id = app.library.workspace_id();
        if !crate::library::valid_scope(id)
            || !id.starts_with("ui-smoke-")
            || id == "ui-smoke-"
            || workspace.workspace_id != id
            || connection.workspace_id != id
            || !caps.local_library
            || caps.remote_media
            || caps.remote_management
        {
            return Err(UiFfiError::PermissionDenied {
                message: "recording requires an isolated local UI smoke workspace".into(),
            });
        }
        Ok(())
    }
}

#[uniffi::export]
impl TroveUiCoordinatorHandle {
    pub async fn start_ui_smoke_recording(&self) -> Result<(), UiFfiError> {
        let mut generation = self.smoke_generation.lock().await;
        self.check_smoke_fixture().await?;
        let (inner, _, _) = self.smoke_context();
        if generation.is_some() {
            return Err(failure("smoke recording already started"));
        }
        // Reserve before awaiting so close can drain even a cancelled enable.
        *generation = Some(inner.recording_auth_generation());
        if let Err(error) = inner.enable_ui_smoke_recording().await {
            *generation = None;
            return Err(UiFfiError::FailedPrecondition {
                message: format!("smoke recording enable failed: {error}"),
            });
        }
        Ok(())
    }

    pub async fn finish_ui_smoke_recording(&self) -> Result<Vec<u8>, UiFfiError> {
        let mut generation = self.smoke_generation.clone().lock_owned().await;
        let auth = (*generation).ok_or_else(|| failure("smoke recording not started"))?;
        let scope = self.check_smoke_scope();
        let inner = self.smoke_context().0.clone();
        // Dropping the FFI wait detaches this task. Keep close serialized until
        // revocation drains, even when scope validation or export fails.
        let bytes = rust_runtime::spawn(async move {
            let exported = match scope {
                Ok(()) => {
                    let meta = TapeMeta {
                        dto_version: 1,
                        app_version: env!("CARGO_PKG_VERSION").into(),
                        ..TapeMeta::default()
                    };
                    let deadline = web_time::Instant::now() + SMOKE_EXPORT_QUIESCENCE_BUDGET;
                    loop {
                        match inner
                            .export_bundle_with_auth(meta.clone(), auth, Vec::new())
                            .await
                        {
                            Ok(bundle) => {
                                let unrecoverable =
                                    bundle.manifest.sessions.iter().any(|s| {
                                        s.evicted_prefix_events > 0 || !s.integrity_verified
                                    });
                                if bundle.manifest.consistency == ConsistencyMode::M2CausalClosed
                                    || unrecoverable
                                    || web_time::Instant::now() >= deadline
                                {
                                    break Ok(bundle);
                                }
                                weft_core::sleep(SMOKE_EXPORT_RETRY_INTERVAL).await;
                            }
                            Err(error) => {
                                break Err(UiFfiError::FailedPrecondition {
                                    message: format!("smoke bundle export failed: {error}"),
                                });
                            }
                        }
                    }
                }
                Err(error) => Err(error),
            };
            inner
                .revoke_flight_recording()
                .await
                .map_err(|_| failure("smoke recording revocation failed"))?;
            *generation = None;
            exported?
                .to_bytes(1)
                .map_err(|_| failure("smoke bundle encoding failed"))
        })
        .wait()
        .await
        .map_err(|_| failure("smoke recording task failed"))??;
        self.check_smoke_fixture().await?;
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::recording::Origin;

    #[cfg(unix)]
    #[tokio::test]
    async fn requires_fixture_and_drains_after_export_or_close() {
        use crate::{library::TroveLibrary, ui::TroveUiApp};

        let dir = tempfile::tempdir().unwrap();
        let library = TroveLibrary::initialize_local(
            dir.path().join("fixture").to_string_lossy().into_owned(),
            "ui-smoke-test".into(),
        )
        .await
        .unwrap();
        let app = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
        let handle = app.open_coordinator(None, None).await.unwrap();
        assert!(handle.start_ui_smoke_recording().await.is_err());
        trove_ui::smoke_fixture::seed(&handle.smoke_context().1.core_library)
            .await
            .unwrap();
        handle.start_ui_smoke_recording().await.unwrap();
        assert!(handle.start_ui_smoke_recording().await.is_err());
        let bytes = handle.finish_ui_smoke_recording().await.unwrap();
        let replay = trove_ui::smoke_replay::verify_bundle(&bytes).unwrap();
        let report: serde_json::Value = serde_json::from_str(&replay).unwrap();
        assert_eq!(report["consistency"], "M2CausalClosed");
        assert_eq!(report["unrecorded"], serde_json::json!([]));
        assert!(
            report["sessions"]
                .as_array()
                .is_some_and(|sessions| sessions
                    .iter()
                    .any(|s| s["kind"] == "thumbnails" && s["integrity_verified"] == true)),
            "thumbnails session must be recorded and integrity-verified in RSB1 bundle: {report}"
        );
        assert!(!handle.smoke_context().0.is_flight_recording_enabled());
        assert!(handle.finish_ui_smoke_recording().await.is_err());
        handle.start_ui_smoke_recording().await.unwrap();
        assert!(handle.close().await.clean);
        assert!(!handle.smoke_context().0.is_flight_recording_enabled());
        assert!(app.close().await.clean);
        assert!(library.close().await.first_error.is_none());
    }

    #[test]
    fn only_user_actions_get_opaque_ids() {
        let a = view_action(&ViewIntent::EnterSearch);
        let b = view_action(&ViewIntent::SubmitSearch);
        assert_eq!(a.origin, Origin::User);
        assert!(a.correlation_id.is_some());
        assert_ne!(a.correlation_id, b.correlation_id);
        assert_eq!(
            rating_action(&ActionIntent::ReconcilePending),
            DispatchMeta::default()
        );
    }
}
