//! A single rolling window per subscription. The plugin owns its opaque boundary.
//! Ordinary checks, including operator requests, never consume this window.
use super::*;

pub(crate) const MARKER: &[u8] = b"trove.history.v1";

// A 4 KiB cursor can take 32 KiB after JSON escaping and base64. The other
// 4 KiB cover the window, timestamps and every unit/reason with u64 counters.
const MAX_HISTORY_WINDOW_BYTES: usize = 36 * 1024;

pub(super) fn pack_for_admission(queue: &[SubscriptionBackfillWindow]) -> Result<Vec<u8>> {
    let bytes = pack(&queue)?;
    if bytes.len() > MAX_STATE_BYTES - MAX_HISTORY_WINDOW_BYTES
        && let Some(window) = queue.iter().find(|w| w.history.is_set())
        && bytes.len() - pack(window)?.len() > MAX_STATE_BYTES - MAX_HISTORY_WINDOW_BYTES
    {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

pub(super) fn select(
    queue: &mut Vec<SubscriptionBackfillWindow>,
    item: &SubscriptionItem,
    caps: Option<&SubscriptionTargetCapabilities>,
    now: i64,
) -> Result<Option<SubscriptionBackfillWindow>> {
    if item.subscription.config.manual_only {
        return Ok(None);
    }
    let Some(caps) = caps.filter(|caps| caps.continuous_history) else {
        return Ok(None);
    };
    if next_window(queue, true).is_some() {
        return Ok(None);
    }
    let draft = &item.subscription;
    let config = &draft.config;
    let window = config
        .initial_window
        .clone()
        .or_else(|| caps.effective_default_initial_window());
    let since = match &window {
        Some(SubscriptionInitialWindow::HeadOnly) => return Ok(None),
        Some(SubscriptionInitialWindow::Since(date)) => {
            Some(canonical_rfc3339_utc(date).map_err(|_| Error::Schema)?)
        }
        _ => None,
    };
    let selectors = pack(&(
        &draft.external_id,
        &draft.kind,
        &config.account_ref,
        &config.filters,
        &config.parent_item_id,
        &since,
    ))?;
    let scope = blake3::hash(&selectors).to_hex().to_string();
    let slot = queue.iter().position(|w| w.history.is_set());
    if let Some(index) = slot {
        let current = &queue[index];
        let progress = current.history.as_option().ok_or(Error::Schema)?;
        if current.archived || progress.next_at_ms > now {
            return Ok(None);
        }
        if !current.completed && progress.scope == scope {
            return Ok(Some(current.clone()));
        }
    }
    let fresh = SubscriptionBackfillWindow {
        window_id: ::uuid::Uuid::now_v7().to_string(),
        after: MARKER.to_vec(),
        through: pack(&serde_json::json!({"cursor": null, "since": since}))?,
        revision: 1,
        history: Some(crate::api::SubscriptionHistoryProgress {
            started_at_ms: now,
            next_at_ms: now,
            scope,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    if let Some(index) = slot {
        queue[index] = fresh.clone();
    } else {
        queue.push(fresh.clone());
    }
    Ok(Some(fresh))
}
