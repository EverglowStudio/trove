use super::*;

#[cfg(all(test, unix))]
mod tests;

/// Applies only to different subscriptions on the same local node and account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunKind {
    Ordinary,
    History,
    Exclusive,
}

impl RunKind {
    pub(crate) fn conflicts(self, other: Self) -> bool {
        !matches!(
            (self, other),
            (Self::Ordinary, Self::History) | (Self::History, Self::Ordinary)
        )
    }

    pub(crate) fn scheduled(state: &states::Model, enabled: bool) -> Result<Self> {
        Ok(Self::selected(next_window(&windows(state)?, enabled)))
    }

    pub(super) fn selected(window: Option<&SubscriptionBackfillWindow>) -> Self {
        let Some(window) = window else {
            return Self::Ordinary;
        };
        if window.history.is_set()
            && window.after == history::MARKER
            && !window.window_id.is_empty()
            && !window.dry_run
            && !window.previewed
            && !window.archived
            && !window.completed
        {
            Self::History
        } else {
            Self::Exclusive
        }
    }

    pub(crate) fn frozen(state: &states::Model, run: &runs::Model) -> Result<Self> {
        if run.dry_request.is_some()
            || state.subscription_item_id != run.subscription_item_id
            || state.active_command_id.as_ref() != Some(&run.command_id)
            || run.finished_at_ms.is_some()
            || !matches!(run.state.as_str(), "running" | "retrying" | "failed")
        {
            return Ok(Self::Exclusive);
        }
        // Run-now admits an ordinary check. Its request is gated exclusively,
        // but the frozen occurrence has no distinct origin field.
        let Some(id) = &run.window_id else {
            return Ok(Self::Ordinary);
        };
        let queue = windows(state)?;
        let mut matching = queue.iter().filter(|w| &w.window_id == id);
        match (matching.next(), matching.next()) {
            (Some(window), None) => Ok(Self::selected(Some(window))),
            _ => Ok(Self::Exclusive),
        }
    }

    // Settlement pulls also freeze an ordinary check. Their reservation
    // records the actual command atomically, including across a restart.
    pub(crate) async fn stored(
        db: &impl ConnectionTrait,
        state: &states::Model,
        run: &runs::Model,
        account: &str,
    ) -> Result<Self> {
        let kind = Self::frozen(state, run)?;
        if kind == Self::Ordinary
            && records::list_inventory_auto_cancels_in(db, Some(account), None)
                .await?
                .iter()
                .any(|(_, reservation)| reservation.pull_command_ids.contains(&run.command_id))
        {
            return Ok(Self::Exclusive);
        }
        Ok(kind)
    }
}
