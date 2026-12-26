//! Single-session Mac smoke capture on the window's live action driver.
use super::{
    ChildTag, ClosableSession, TroveUiActionCenter, TroveUiWorkspace, UiFfiError,
    smoke_recording::rating_action,
};
use rust_state::{
    Engine, RuntimeFeature,
    recording::{DispatchMeta, FlightConfig, RecordingPolicy, RecordingProfile, TapeMeta},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
};
use tokio::sync::Mutex;
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryPageRequest, ItemQueryScope, Library,
    catalog::{WORK_TYPE, facts::SOURCE_PROVIDER},
};

#[derive(serde::Deserialize)]
struct Fixture {
    works: BTreeMap<String, String>,
}

pub(super) struct Scope {
    workspace: Arc<TroveUiWorkspace>,
    fixture: Fixture,
}

pub(super) struct Recorder<I> {
    classify: fn(&I) -> DispatchMeta,
    active: Arc<Mutex<Option<Scope>>>,
}

impl<I> Recorder<I> {
    pub(super) fn user_action(&self, intent: &I) -> Option<DispatchMeta> {
        let meta = (self.classify)(intent);
        meta.action_name?;
        Some(meta)
    }

    // Keep a rating and its A1 metadata on the same side of the export cut.
    pub(super) async fn active(&self) -> Option<tokio::sync::MutexGuard<'_, Option<Scope>>> {
        let active = self.active.lock().await;
        active.as_ref()?;
        Some(active)
    }

    pub(super) async fn drain<S: RuntimeFeature>(
        &self,
        engine: &Engine<S>,
    ) -> Result<(), UiFfiError> {
        let mut active = self.active.lock().await;
        if active.is_some() {
            revoke(engine, &mut active).await?;
        }
        Ok(())
    }
}

async fn revoke<S: RuntimeFeature>(
    engine: &Engine<S>,
    active: &mut Option<Scope>,
) -> Result<Scope, UiFfiError> {
    engine
        .revoke_flight_recording()
        .await
        .map_err(|_| failure("smoke action revocation failed"))?;
    active
        .take()
        .ok_or_else(|| failure("smoke action recording not started"))
}

fn failure(message: &'static str) -> UiFfiError {
    UiFfiError::FailedPrecondition {
        message: message.into(),
    }
}

fn denied() -> UiFfiError {
    UiFfiError::PermissionDenied {
        message: "expected the active local UI smoke fixture".into(),
    }
}

pub(super) async fn fixture_works(
    library: &Library,
) -> Result<BTreeMap<String, String>, UiFfiError> {
    let page = library
        .query_page(ItemQueryPageRequest {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    ..Default::default()
                }
                .into(),
                order: Vec::new(),
            },
            after: String::new(),
            limit: 4,
            paths: vec![vec![SOURCE_PROVIDER.into()]],
        })
        .await
        .map_err(|_| failure("cannot verify smoke action fixture"))?;
    let works = page
        .page
        .entries
        .iter()
        .map(|entry| (entry.item.title.clone(), entry.item.id.clone()))
        .collect::<BTreeMap<_, _>>();
    if page.total != 4
        || !works.keys().map(String::as_str).eq([
            "Forest 01",
            "Sunset 01",
            "Sunset 02",
            "Sunset 03",
        ])
        || page.properties.len() != 4
        || page.properties.iter().any(|row| {
            row.values
                .first()
                .and_then(|v| v.value.as_ref())
                .and_then(serde_json::Value::as_str)
                != Some("fixture")
        })
    {
        return Err(denied());
    }
    Ok(works)
}

impl TroveUiActionCenter {
    fn check_scope(&self, scope: &Scope) -> Result<(), UiFfiError> {
        self.session.smoke_engine()?;
        scope.workspace.session.smoke_engine()?;
        let app = &self.coordinator;
        let id = app.library.workspace_id();
        #[cfg(unix)]
        let native_local = matches!(
            app.library.backing_identity(),
            crate::library::runtime::LibraryBackingIdentity::NativeLocal { .. }
        );
        #[cfg(not(unix))]
        let native_local = false;
        let caps = app.capabilities();
        let view = scope.workspace.session.current_view()?;
        if view.closed || self.session.current_view()?.closed || app.library.is_closed() {
            return Err(UiFfiError::Closed);
        }
        if !native_local
            || !crate::library::valid_scope(id)
            || !id.starts_with("ui-smoke-")
            || id == "ui-smoke-"
            || view.workspace_id != id
            || app.workspace_id != id
            || !caps.local_library
            || caps.remote_media
            || caps.remote_management
            || app.read_only_ceiling()
        {
            return Err(denied());
        }
        // Different apps can have identical workspace names, even on the same library.
        let workspace: Arc<dyn ClosableSession> = scope.workspace.clone();
        let weak = Arc::downgrade(&workspace);
        let state = app
            .registry
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if state.closing
            || !state.children.iter().any(|child| {
                matches!(child.tag, ChildTag::Workspace) && Weak::ptr_eq(&child.session, &weak)
            })
        {
            return Err(denied());
        }
        Ok(())
    }

    async fn check_fixture(&self, scope: &Scope) -> Result<(), UiFfiError> {
        self.check_scope(scope)?;
        if fixture_works(&self.core_library).await? != scope.fixture.works {
            return Err(denied());
        }
        self.check_scope(scope)
    }
}

#[uniffi::export]
impl TroveUiActionCenter {
    pub async fn start_ui_smoke_recording(
        &self,
        workspace: Arc<TroveUiWorkspace>,
        fixture_json: String,
    ) -> Result<(), UiFfiError> {
        let scope = Scope {
            workspace,
            fixture: serde_json::from_str(&fixture_json).map_err(|_| denied())?,
        };
        let recorder = self.session.smoke.get_or_init(|| Recorder {
            classify: rating_action,
            active: Arc::default(),
        });
        let mut active = recorder.active.lock().await;
        if active.is_some() {
            return Err(failure("smoke action recording already started"));
        }
        self.check_fixture(&scope).await?;
        let engine = self.session.smoke_engine()?;
        // Reserve before waiting so session shutdown also drains a cancelled enable.
        *active = Some(scope);
        if engine
            .enable_flight_recording(
                RecordingPolicy::Replayable,
                RecordingProfile::Flight,
                FlightConfig::default(),
                1,
            )
            .await
            .is_err()
        {
            *active = None;
            return Err(failure("smoke action recording enable failed"));
        }
        Ok(())
    }

    pub async fn finish_ui_smoke_recording(&self) -> Result<Vec<u8>, UiFfiError> {
        let missing = || failure("smoke action recording not started");
        let recorder = self.session.smoke.get().ok_or_else(missing)?;
        let mut active = recorder.active.clone().lock_owned().await;
        let scope = active.as_ref().ok_or_else(missing)?;
        let allowed = self.check_scope(scope).map(|()| {
            // RST4 has no custom tags. Bind this deployment to the live smoke workspace.
            let workspace = self.coordinator.library.workspace_id();
            TapeMeta {
                dto_version: 1,
                app_version: format!("{}+workspace.{workspace}", env!("CARGO_PKG_VERSION")),
                ..TapeMeta::default()
            }
        });
        let engine = self.session.smoke_engine()?.clone();
        // The task owns the lock until revocation completes, even if Swift stops waiting.
        let (scope, bytes) = rust_runtime::spawn(async move {
            let result = match allowed {
                Ok(meta) => engine
                    .export_flight_tape(None, meta)
                    .await
                    .map_err(|_| failure("smoke action export failed")),
                Err(error) => Err(error),
            };
            let scope = revoke(&engine, &mut active).await?;
            let bytes = result?
                .to_bytes()
                .map_err(|_| failure("smoke action encoding failed"))?;
            Ok::<_, UiFfiError>((scope, bytes))
        })
        .wait()
        .await
        .map_err(|_| failure("smoke action task failed"))??;
        self.check_fixture(&scope).await?;
        Ok(bytes)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{LibraryLocation, library::TroveLibrary, ui::TroveUiApp};
    use trove_ui::{ActionIntent, WorkRatingInput};

    async fn replay_actions(tape: &[u8]) -> serde_json::Value {
        use trove_ui::smoke_replay::{verify_action_tape, verify_environment};

        let report: serde_json::Value =
            serde_json::from_str(&verify_action_tape(tape).unwrap()).unwrap();
        let environment: serde_json::Value =
            serde_json::from_str(&verify_environment(tape).await.unwrap()).unwrap();
        assert_eq!(report["workspace_id"], "ui-smoke-action");
        let result = &environment["sessions"][0]["result"];
        assert_eq!(result["verified"], true);
        assert_eq!(result["events"], report["sessions"][0]["event_count"]);
        report
    }

    #[tokio::test]
    async fn live_action_capture_checks_fixture_and_drains_on_finish_and_close() {
        let dir = tempfile::tempdir().unwrap();
        let library = TroveLibrary::initialize_local(
            dir.path().join("fixture").to_string_lossy().into_owned(),
            "ui-smoke-action".into(),
        )
        .await
        .unwrap();
        let app = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
        let workspace = app.open_workspace(None).unwrap();
        let actions = app.open_action_center().unwrap();
        let engine = actions.session.smoke_engine().unwrap();
        let fixture = trove_ui::smoke_fixture::seed(&actions.core_library)
            .await
            .unwrap();
        let work = serde_json::from_str::<Fixture>(&fixture).unwrap().works["Sunset 01"].clone();
        let other = TroveUiApp::from_library(library.clone(), "local".into(), None).unwrap();
        assert!(
            actions
                .start_ui_smoke_recording(other.open_workspace(None).unwrap(), fixture.clone())
                .await
                .is_err()
        );
        assert!(other.close().await.clean);
        let wrong = fixture.replace(&work, "another-work");
        assert!(
            actions
                .start_ui_smoke_recording(workspace.clone(), wrong)
                .await
                .is_err()
        );
        assert!(engine.flight_recording_stats().await.unwrap().is_none());
        actions
            .start_ui_smoke_recording(workspace.clone(), fixture.clone())
            .await
            .unwrap();
        assert!(
            actions
                .start_ui_smoke_recording(workspace.clone(), fixture.clone())
                .await
                .is_err()
        );
        for intent in [
            ActionIntent::ReconcilePending,
            ActionIntent::RateWork {
                command_id: uuid::Uuid::now_v7().to_string(),
                work_id: work,
                binding_id: None,
                expected_version: None,
                previous_rating100: None,
                input: WorkRatingInput::Stars { stars: 4 },
                active_filter_may_exclude: false,
            },
        ] {
            actions
                .dispatch_json(serde_json::to_string(&intent).unwrap())
                .await
                .unwrap();
        }
        weft_core::timeout(
            std::time::Duration::from_secs(10),
            actions
                .session
                .wait_view_until(actions.session.subscribe_views(), |view| {
                    !view.commands.is_empty() && view.unresolved_count == 0
                }),
        )
        .await
        .unwrap();
        let tape = actions.finish_ui_smoke_recording().await.unwrap();
        let report = replay_actions(&tape).await;
        let users = report["user_actions"].as_array().unwrap();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0]["action_name"], "work.rate");
        assert!(users[0]["correlation_id"].is_string());
        assert!(engine.flight_recording_stats().await.unwrap().is_none());
        assert!(actions.finish_ui_smoke_recording().await.is_err());
        actions
            .start_ui_smoke_recording(workspace, fixture.clone())
            .await
            .unwrap();
        assert!(actions.close().await.clean);
        assert!(
            actions
                .session
                .smoke
                .get()
                .unwrap()
                .active
                .lock()
                .await
                .is_none()
        );
        assert!(app.close().await.clean);
        assert!(library.close().await.first_error.is_none());

        // The second launch opens the same fixture without issuing another rating.
        let reopened = TroveLibrary::open_existing(
            dir.path().join("fixture").to_string_lossy().into_owned(),
            "ui-smoke-action".into(),
            LibraryLocation::Local,
        )
        .await
        .unwrap();
        let app = TroveUiApp::from_library(reopened.clone(), "local".into(), None).unwrap();
        let actions = app.open_action_center().unwrap();
        actions
            .start_ui_smoke_recording(app.open_workspace(None).unwrap(), fixture)
            .await
            .unwrap();
        let tape = actions.finish_ui_smoke_recording().await.unwrap();
        let report = replay_actions(&tape).await;
        assert!(report["user_actions"].as_array().unwrap().is_empty());
        assert!(actions.close().await.clean);
        assert!(app.close().await.clean);
        assert!(reopened.close().await.first_error.is_none());
    }
}
