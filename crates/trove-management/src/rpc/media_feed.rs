use super::*;
use crate::media_schedule::{LocalRss, MediaSchedule};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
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
    let _work = management.admit_work()?;
    let stop = management.owner_epoch_token();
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
