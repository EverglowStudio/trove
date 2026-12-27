use super::*;
use crate::media_schedule::{
    DirectoryCorrection, DirectoryIndex, DirectorySegment, LocalDirectory, LocalRss, MediaSchedule,
};
use serde::Deserialize;
mod rules;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    InspectSchedule {
        workspace_id: String,
        subscription: String,
    },
    EditSchedule {
        workspace_id: String,
        subscription: String,
        revision: String,
        change: rules::Change,
    },
    ListSources {
        workspace_id: String,
        subscription: String,
    },
    EditSource {
        workspace_id: String,
        subscription: String,
        expected: Vec<String>,
        change: crate::media_schedule::RssSourceEdit,
    },
    PreviewDirectory {
        workspace_id: String,
        title: String,
        url: String,
        season: Option<u32>,
        allow_local: bool,
    },
    ApproveDirectory {
        workspace_id: String,
        title: String,
        url: String,
        season: Option<u32>,
        allow_local: bool,
    },
    EnableDirectory {
        workspace_id: String,
        subscription: String,
    },
    DisableDirectory {
        workspace_id: String,
        subscription: String,
    },
    EnableDirectoryImports {
        workspace_id: String,
        subscription: String,
    },
    DisableDirectoryImports {
        workspace_id: String,
        subscription: String,
    },
    InspectDirectory {
        workspace_id: String,
        subscription: String,
        file: Option<String>,
    },
    MapDirectory {
        workspace_id: String,
        subscription: String,
        file: String,
        source_id: String,
        original_number: u32,
        release_order: u32,
        segments: Vec<DirectorySegment>,
    },
    UnmapDirectory {
        workspace_id: String,
        subscription: String,
        file: String,
        source_id: String,
    },
    Preview {
        workspace_id: String,
        title: String,
        url: String,
    },
    Approve {
        workspace_id: String,
        title: String,
        url: String,
    },
    Enable {
        workspace_id: String,
        subscription: String,
    },
    Disable {
        workspace_id: String,
        subscription: String,
    },
    Refresh {
        workspace_id: String,
        subscription: String,
    },
}

pub(super) async fn admin(
    management: Arc<Management>,
    request: MediaFeedAdminInput,
) -> Result<MediaFeedAdminReceipt> {
    crate::store::known_fields(&request)?;
    if request.private_json.len() > MEDIA_FEED_MAX_BYTES {
        return Err(Error::Capacity);
    }
    let command: Command = serde_json::from_slice(&request.private_json)
        .map_err(|_| Error::Invalid("invalid media feed command"))?;
    // A failed handoff can reopen the same writer epoch. Keep the exact
    // generation admitted here until the last store operation has drained.
    let generation = management.acquire_owner_generation_guard()?;
    let _work = management.admit_work()?;
    let stop = generation.cancel_token();
    let active = || {
        if stop.is_cancelled() {
            Err(Error::Fenced)
        } else {
            Ok(())
        }
    };
    active()?;
    let store = &management.store;
    let mut reply = MediaFeedAdminReceipt::default();
    match command {
        Command::InspectSchedule {
            ref workspace_id,
            ref subscription,
        }
        | Command::EditSchedule {
            ref workspace_id,
            ref subscription,
            ..
        } => {
            let schedule = MediaSchedule::open(store, workspace_id, subscription).await?;
            reply.subscription = subscription.clone();
            let edit = if let Command::EditSchedule {
                revision, change, ..
            } = command
            {
                reply.action = "edit_schedule".into();
                Some((revision, change.parse()?))
            } else {
                reply.action = "inspect_schedule".into();
                None
            };
            active()?;
            reply.schedule = rules::snapshot(schedule.rss_rules(edit).await?).into();
            active()?;
            reply.scope = "local_rss_rules".into();
        }
        Command::ListSources {
            ref workspace_id,
            ref subscription,
        }
        | Command::EditSource {
            ref workspace_id,
            ref subscription,
            ..
        } => {
            let schedule = MediaSchedule::open(store, workspace_id, subscription).await?;
            reply.subscription = subscription.clone();
            active()?;
            if let Command::EditSource {
                expected, change, ..
            } = command
            {
                schedule.edit_rss_source(expected, change).await?;
                reply.action = "edit_source".into();
            } else {
                reply.action = "list_sources".into();
            }
            active()?;
            reply.feeds = schedule
                .rss_sources()
                .await?
                .into_iter()
                .map(|f| MediaRssSource {
                    key: f.key,
                    origin: f.origin,
                    ..Default::default()
                })
                .collect();
            reply.scope = "local_rss_sources".into();
        }
        Command::PreviewDirectory {
            ref workspace_id,
            ref title,
            ref url,
            season,
            allow_local,
        }
        | Command::ApproveDirectory {
            ref workspace_id,
            ref title,
            ref url,
            season,
            allow_local,
        } => {
            crate::store::text(workspace_id, 256)?;
            reply.origin = LocalDirectory::preview(title, url, season, allow_local)?;
            reply.scope = "directory_index_only".into();
            if matches!(command, Command::ApproveDirectory { .. }) {
                active()?;
                reply.subscription = LocalDirectory::approve(
                    store,
                    workspace_id,
                    title.clone(),
                    url.clone(),
                    season,
                    allow_local,
                )
                .await?;
                reply.action = "approve_directory".into();
            } else {
                reply.action = "preview_directory".into();
            }
        }
        Command::EnableDirectory {
            ref workspace_id,
            ref subscription,
        }
        | Command::DisableDirectory {
            ref workspace_id,
            ref subscription,
        } => {
            let schedule = MediaSchedule::open(store, workspace_id, subscription).await?;
            active()?;
            let enabled = matches!(command, Command::EnableDirectory { .. });
            schedule.set_directory_automatic(enabled).await?;
            reply.subscription = subscription.clone();
            reply.scope = "directory_index_only".into();
            reply.action = if enabled {
                "enable_directory"
            } else {
                "disable_directory"
            }
            .into();
        }
        Command::EnableDirectoryImports {
            ref workspace_id,
            ref subscription,
        }
        | Command::DisableDirectoryImports {
            ref workspace_id,
            ref subscription,
        } => {
            let schedule = MediaSchedule::open(store, workspace_id, subscription).await?;
            let enabled = matches!(command, Command::EnableDirectoryImports { .. });
            active()?;
            schedule.set_directory_imports(enabled).await?;
            active()?;
            reply.subscription = subscription.clone();
            reply.scope = if enabled {
                "directory_episode_on_request"
            } else {
                "directory_index_only"
            }
            .into();
            reply.action = if enabled {
                "enable_directory_imports"
            } else {
                "disable_directory_imports"
            }
            .into();
        }
        Command::InspectDirectory {
            workspace_id,
            subscription,
            file,
        } => {
            let schedule = MediaSchedule::open(store, &workspace_id, &subscription).await?;
            active()?;
            let (index, source) = schedule.inspect_directory(file.as_deref()).await?;
            reply.subscription = subscription;
            reply.scope = "directory_index_only".into();
            reply.action = "inspect_directory".into();
            if let Some(source) = source {
                reply.directory_source_id = source;
            }
            if let Some(index) = index {
                reply.directory_index = wire_directory(index).into();
            }
        }
        Command::MapDirectory {
            ref workspace_id,
            ref subscription,
            ref file,
            ref source_id,
            ..
        }
        | Command::UnmapDirectory {
            ref workspace_id,
            ref subscription,
            ref file,
            ref source_id,
        } => {
            let schedule = MediaSchedule::open(store, workspace_id, subscription).await?;
            active()?;
            let mapping = if let Command::MapDirectory {
                original_number,
                release_order,
                segments,
                ..
            } = command
            {
                Some(DirectoryCorrection {
                    source_id: source_id.clone(),
                    original_number,
                    release_order,
                    segments,
                })
            } else {
                None
            };
            reply.action = if mapping.is_some() {
                "map_directory"
            } else {
                "unmap_directory"
            }
            .into();
            let index = schedule
                .edit_directory_mapping(file, source_id, mapping)
                .await?;
            reply.subscription = subscription.clone();
            reply.scope = "directory_index_only".into();
            reply.directory_index = wire_directory(index).into();
        }
        Command::Preview {
            workspace_id,
            title,
            url,
        } => {
            crate::store::text(&workspace_id, 256)?;
            reply.action = "preview".into();
            reply.origin = LocalRss::preview(&title, &url)?;
            reply.scope = "all_episodes_on_request".into();
        }
        Command::Approve {
            workspace_id,
            title,
            url,
        } => {
            reply.origin = LocalRss::preview(&title, &url)?;
            active()?;
            let subscription = LocalRss::approve_imports(store, &workspace_id, title, url).await?;
            reply.action = "approve".into();
            reply.subscription = subscription;
            reply.scope = "all_episodes_on_request".into();
        }
        Command::Enable {
            ref workspace_id,
            ref subscription,
        }
        | Command::Disable {
            ref workspace_id,
            ref subscription,
        } => {
            let enabled = matches!(command, Command::Enable { .. });
            active()?;
            let schedule = MediaSchedule::open(store, workspace_id, subscription).await?;
            active()?;
            schedule.set_rss_imports(enabled).await?;
            reply.action = if enabled { "enable" } else { "disable" }.into();
            reply.subscription = subscription.clone();
        }
        Command::Refresh {
            workspace_id,
            subscription,
        } => {
            let schedule = MediaSchedule::open(store, &workspace_id, &subscription).await?;
            active()?;
            let cancel = weft_core::CancellationToken::new();
            let refresh = schedule.refresh_rss_calendar(&cancel);
            tokio::pin!(refresh);
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    cancel.cancel();
                    let _ = refresh.await;
                    return Err(Error::Fenced);
                }
                result = &mut refresh => result?,
            }
            active()?;
            reply.action = "refresh".into();
            reply.subscription = subscription;
        }
    }
    Ok(reply)
}

fn wire_directory(index: DirectoryIndex) -> MediaDirectoryIndex {
    MediaDirectoryIndex {
        indexed_at_ms: index.indexed_at_ms,
        matched_at_ms: index.matched_at_ms,
        scanned: index.scanned,
        hits: index
            .hits
            .into_iter()
            .map(|hit| {
                let mut row = MediaDirectoryHit {
                    season: hit.episode.season,
                    number: hit.episode.number,
                    edition: hit.edition,
                    source_id: hit.source_id,
                    kind: "episode".into(),
                    ..Default::default()
                };
                if let Some(edit) = hit.annotation {
                    row.manual = true;
                    row.original_number = edit.original_number;
                    row.release_order = edit.release_order;
                    row.kind = edit.part.label().into();
                    row.start_ms = edit.start_ms;
                    row.end_ms = edit.end_ms.unwrap_or(0);
                }
                row
            })
            .collect(),
        ..Default::default()
    }
}

#[cfg(all(test, unix))]
mod corrections;

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn local_media_changes_hold_the_original_generation_through_drain() {
        let host = crate::w2s_contracts::TestHost::open_with_time(
            tempfile::tempdir_in("/tmp").unwrap(),
            None,
        )
        .await;
        let management = &host.management;
        let request = MediaFeedAdminInput {
            private_json: serde_json::to_vec(&serde_json::json!({
                "action": "disable",
                "workspace_id": "media",
                "subscription": uuid::Uuid::now_v7().to_string()
            }))
            .unwrap(),
            ..Default::default()
        };
        let gate = management.store.subscription_gate.lock().await;
        let mut edit = Box::pin(admin(management.clone(), request.clone()));
        assert!(futures::poll!(&mut edit).is_pending());
        let (_, generation) = management.owner_gate.begin_preparing_handoff().unwrap();
        let generation = generation.unwrap();
        let mut draining = Box::pin(generation.drain());
        assert!(futures::poll!(&mut draining).is_pending());
        assert!(matches!(
            admin(management.clone(), request).await,
            Err(Error::Fenced)
        ));
        drop(gate);
        assert!(matches!(edit.await, Err(Error::Fenced)));
        draining.await;
        host.close().await;
    }
}

#[cfg(all(test, unix))]
mod folders;
