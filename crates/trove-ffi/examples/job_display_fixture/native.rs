//! Exercise the same Unix Management endpoint and UI state stream as Catalyst.
//! This verifies transport and row identity; only Catalyst can measure display time.
use super::*;
use futures::StreamExt;
use serde::Deserialize;
use trove_ffi::{TroveLibrary, TroveUiApp, TroveUiPortableManagement};
use trove_ui::{ActivityIntent, ActivitySnapshot, JobObservationKey, JobRowState};

#[derive(Deserialize)]
struct Snapshot {
    activity: ActivitySnapshot,
}

struct Native {
    app: Arc<TroveUiApp>,
    management: Arc<TroveUiPortableManagement>,
    keys: Vec<JobObservationKey>,
}

impl Native {
    async fn open(root: &Path) -> Self {
        let library = TroveLibrary::initialize_local(
            root.join("client").to_str().unwrap().into(),
            WORKSPACE.into(),
        )
        .await
        .unwrap();
        let app = TroveUiApp::from_library(library, "job-display-client".into(), None).unwrap();
        app.set_management_authorization(true, false, None)
            .await
            .unwrap();
        let management = app
            .open_portable_management_unix(
                root.join("management.sock").to_str().unwrap().into(),
                WORKSPACE.into(),
            )
            .unwrap();
        Self {
            app,
            management,
            keys: Vec::new(),
        }
    }

    async fn dispatch(&self, intent: ActivityIntent) {
        eprintln!("E07 dispatch {intent:?}");
        self.management
            .dispatch_activity_json(serde_json::to_string(&intent).unwrap())
            .await
            .unwrap();
    }

    async fn until(&self, check: impl Fn(&[JobRowState]) -> bool) -> Vec<JobRowState> {
        let mut states = self.management.states_json();
        loop {
            let json = states.next().await.unwrap().unwrap();
            let view: Snapshot = serde_json::from_str(&json).unwrap();
            if check(&view.activity.jobs) {
                return view.activity.jobs;
            }
        }
    }

    async fn load_jobs(&self) {
        self.dispatch(ActivityIntent::LoadJobs {
            status_filter: None,
            provider_filter: None,
            origin_filter: None,
            reset: true,
        })
        .await;
    }
    async fn release(&self) {
        for key in &self.keys {
            self.dispatch(ActivityIntent::ReleaseObservation {
                key: key.clone(),
                observer_id: "job-display".into(),
            })
            .await;
        }
    }

    async fn observe(&self) {
        for key in &self.keys {
            self.dispatch(ActivityIntent::AcquireObservation {
                key: key.clone(),
                observer_id: "job-display".into(),
            })
            .await;
        }
        self.until(|rows| {
            rows.len() == 2
                && rows
                    .iter()
                    .all(|j| !j.progress.observation_stale && j.progress.watermark.sequence > 0)
        })
        .await;
    }

    async fn receive(&mut self, event: &Event) {
        match event {
            Event::Ready { ids, node_id } => {
                let mut states = self.management.states_json();
                loop {
                    let json = states.next().await.unwrap().unwrap();
                    let view: Snapshot = serde_json::from_str(&json).unwrap();
                    eprintln!("E07 node_resolved={}", view.activity.node_id == *node_id);
                    if view.activity.node_id == *node_id {
                        break;
                    }
                }
                self.load_jobs().await;
                let jobs = self.until(|jobs| jobs.len() == 2).await;
                for job in jobs {
                    assert!(ids.contains(&job.run_command_id));
                    self.keys.push(JobObservationKey {
                        node_id: job.node_id,
                        workspace_id: job.workspace_id,
                        namespace: job.namespace,
                        run_command_id: job.run_command_id,
                    });
                }
                self.observe().await;
            }
            Event::Sample {
                id,
                watermark,
                completed,
                target_key,
                target_watermark,
                target_completed,
                child,
                at_ms,
            } => {
                let rows = self
                    .until(|rows| {
                        rows.iter().any(|j| {
                            j.run_command_id == *id
                            // A heartbeat may replace the non-visible header. A child
                            // must still match its own exact source watermark.
                            && (*child || j.progress.watermark == *watermark)
                            && j.progress.completed == *completed
                            && !j.progress.observation_stale
                            && j.targets.get(target_key).is_some_and(|t| {
                                t.watermark == *target_watermark
                                    && t.completed == *target_completed
                                    && !t.observation_stale
                            })
                        })
                    })
                    .await;
                let observed = rows.iter().find(|j| j.run_command_id == *id).unwrap();
                println!(
                    "E07 native_matched={} child={child} seq={} received_ms={}",
                    id,
                    if *child {
                        observed.targets[target_key].watermark.sequence
                    } else {
                        observed.progress.watermark.sequence
                    },
                    now_ms() - at_ms
                );
            }
            Event::Expand {
                id,
                expanded,
                completed,
            } => {
                self.dispatch(ActivityIntent::SetJobExpanded {
                    run_command_id: id.clone(),
                    expanded: *expanded,
                })
                .await;
                let rows = self
                    .until(|rows| {
                        rows.iter().any(|j| {
                            j.run_command_id == *id
                                && j.expanded == *expanded
                                && j.progress.completed == *completed
                                && (!expanded || j.next_target_cursor.is_some())
                        })
                    })
                    .await;
                if *expanded {
                    let mut page = rows.into_iter().find(|j| j.run_command_id == *id).unwrap();
                    let mut pages = 1;
                    while let Some(cursor) = &page.next_target_cursor {
                        assert!(pages < 6);
                        self.dispatch(ActivityIntent::LoadMoreTargets {
                            run_command_id: id.clone(),
                        })
                        .await;
                        let rows = self
                            .until(|rows| {
                                rows.iter().any(|j| {
                                    j.run_command_id == *id
                                        && j.next_target_cursor.as_ref() != Some(cursor)
                                })
                            })
                            .await;
                        let next = rows.into_iter().find(|j| j.run_command_id == *id).unwrap();
                        assert!(page.targets.keys().all(|k| next.targets.contains_key(k)));
                        assert_eq!(next.progress.completed, *completed);
                        page = next;
                        pages += 1;
                    }
                    let files = page.targets.values().filter(|t| !t.directory).count();
                    println!("E07 native_pages={pages} files={files} id={id}");
                    assert_eq!(files as u64, ITEMS);
                }
            }
            Event::Countdown => {
                let rows = self
                    .until(|rows| {
                        rows.len() == 2
                            && rows.iter().all(|job| {
                                job.progress.targets_known == ITEMS
                                    && job.progress.targets_final
                                    && job.progress.eta_seconds.is_some_and(|s| s > 0)
                                    && !job.progress.observation_stale
                            })
                    })
                    .await;
                println!(
                    "E07 native_eta_seconds={:?}",
                    rows.iter()
                        .map(|j| j.progress.eta_seconds.unwrap())
                        .collect::<Vec<_>>()
                );
            }
            Event::Cut { at_ms } => {
                self.until(|rows| {
                    rows.len() == 2
                        && rows.iter().all(|j| {
                            j.progress.observation_stale
                                && j.progress.eta_seconds.is_none()
                                && j.targets
                                    .values()
                                    .all(|t| t.observation_stale && t.eta_seconds.is_none())
                        })
                })
                .await;
                let elapsed = now_ms() - at_ms;
                println!("E07 native_stale_ms={elapsed}");
                assert!((0..=1000).contains(&elapsed));
                self.release().await;
            }
            Event::Restore => self.observe().await,
            Event::Leave => self.release().await,
            Event::Done {
                bytes, cancelled, ..
            } => {
                self.load_jobs().await;
                self.until(|rows| {
                    rows.len() == 2
                        && rows.iter().all(|job| {
                            if *cancelled {
                                job.progress.state == trove_ui::ObservedJobState::Cancelled
                            } else {
                                job.progress.state == trove_ui::ObservedJobState::Succeeded
                                    && Some(job.progress.completed) == *bytes
                            }
                        })
                })
                .await;
                assert!(self.management.close().await.clean);
                assert!(self.app.close().await.clean);
            }
        }
    }
}

pub async fn consume(root: &Path) {
    let mut control = tokio::net::UnixStream::connect(root.join("control.sock"))
        .await
        .unwrap();
    let mut client = Native::open(root).await;
    loop {
        let count = control.read_u32().await.unwrap();
        assert!((1..=65536).contains(&count));
        let mut payload = vec![0; count as usize];
        control.read_exact(&mut payload).await.unwrap();
        let event: Event = serde_json::from_slice(&payload).unwrap();
        client.receive(&event).await;
        control.write_u8(1).await.unwrap();
        if matches!(event, Event::Done { .. }) {
            break;
        }
    }
}
