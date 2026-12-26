use super::*;
use crate::media_schedule::{LocalRss, MediaSchedule, RssScope};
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

fn preview(title: &str, raw: &str) -> Result<String> {
    let invalid = Error::Invalid("invalid RSS source");
    let url = reqwest::Url::parse(raw).map_err(|_| invalid.clone())?;
    if title.trim().is_empty()
        || title.len() > 256
        || title.chars().any(char::is_control)
        || raw.len() > 2048
        || raw.chars().any(char::is_control)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.query().is_some()
        || !(url.scheme() == "https"
            || (url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]"))))
    {
        return Err(invalid);
    }
    Ok(url.origin().ascii_serialization())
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
    // Serialize local grant edits across socket connections. Refresh rechecks
    // its grant after I/O and must allow revocation while the feed is pending.
    static EDIT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _edit = match command {
        Command::Preview { .. } | Command::Refresh { .. } => None,
        _ => tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(Error::Fenced),
            guard = EDIT.lock() => Some(guard),
        },
    };
    let mut reply = MediaFeedAdminReceipt::default();
    match command {
        Command::Preview {
            workspace_id,
            title,
            url,
        } => {
            crate::store::text(&workspace_id, 256)?;
            reply.action = "preview".into();
            reply.origin = preview(&title, &url)?;
            reply.scope = "all_episodes_on_request".into();
        }
        Command::Approve {
            workspace_id,
            title,
            url,
        } => {
            reply.origin = preview(&title, &url)?;
            active()?;
            let existing = LocalRss::list(store, &workspace_id).await?;
            active()?;
            let subscription =
                LocalRss::approve(store, &workspace_id, title, url, RssScope::All).await?;
            if existing.iter().any(|source| source.id == subscription) {
                return Err(Error::Conflict);
            }
            let schedule = MediaSchedule::open(store, &workspace_id, &subscription).await?;
            active()?;
            schedule.set_rss_imports(true).await?;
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
            schedule.refresh_rss_calendar(&stop).await?;
            reply.action = "refresh".into();
            reply.subscription = subscription;
        }
    }
    Ok(reply)
}
