use super::*;

#[cfg(all(test, unix))]
mod tests;

/// Only a single registered process shares its local request and input budgets.
/// Activation changes the default, never the identity of a frozen binding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PairProcess {
    pub(crate) executor: String,
    pub(crate) provider: String,
    pub(crate) artifact: String,
    pub(crate) adopted: bool,
}

impl PairProcess {
    pub(crate) fn new(
        executor: impl Into<String>,
        provider: impl Into<String>,
        artifact: impl Into<String>,
    ) -> Self {
        Self {
            executor: executor.into(),
            provider: provider.into(),
            artifact: artifact.into(),
            adopted: false,
        }
    }

    pub(crate) fn adopted(
        provider: impl Into<String>,
        artifact: impl Into<String>,
        executor: impl Into<String>,
    ) -> Self {
        Self {
            executor: executor.into(),
            provider: provider.into(),
            artifact: artifact.into(),
            adopted: true,
        }
    }

    pub(crate) fn compatible_with(&self, other: &Self) -> bool {
        if self.adopted || other.adopted {
            self.provider == other.provider
        } else {
            self.executor == other.executor
                && self.provider == other.provider
                && self.artifact == other.artifact
        }
    }

    pub(crate) fn matches(a: Option<&Self>, b: Option<&Self>) -> bool {
        match (a, b) {
            (Some(a), Some(b)) => a.compatible_with(b),
            _ => false,
        }
    }

    pub(crate) async fn selected(
        store: &ManagementStore,
        provider: &str,
        artifact: &str,
    ) -> Result<Self> {
        Ok(Self {
            executor: crate::store::executor(store.plugin_defaults.read().await.as_ref())?,
            provider: provider.into(),
            artifact: artifact.into(),
            adopted: false,
        })
    }

    pub(crate) fn from_binding(binding: &Binding) -> Self {
        Self {
            executor: binding.executor.clone(),
            provider: binding.request.plugin_id.clone(),
            artifact: binding.request.artifact.clone(),
            adopted: false,
        }
    }

    pub(crate) async fn frozen(
        store: &ManagementStore,
        db: &impl ConnectionTrait,
        run: &runs::Model,
    ) -> Result<Self> {
        let binding = store.binding_connection(db, &run.command_id).await?;
        if binding.source_id != run.subscription_item_id
            || binding.request.target_node != run.execution_node_id
            || binding.request.incremental.is_none()
        {
            return Err(Error::Schema);
        }
        let mut process = Self::from_binding(&binding);
        if store.is_command_adopted(&run.command_id)
            || store.is_subscription_adopted(&run.subscription_item_id)
        {
            process.adopted = true;
        }
        Ok(process)
    }
}

/// Applies only to different subscriptions on the same local node and account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunKind {
    Ordinary,
    History,
    Exclusive,
    // Admission only. A frozen settlement always executes as Exclusive.
    ReserveAutoCancelPull,
}

impl RunKind {
    pub(crate) fn conflicts(self, other: Self) -> bool {
        !matches!(
            (self, other),
            (Self::Ordinary, Self::History) | (Self::History, Self::Ordinary)
        )
    }

    pub(crate) fn conflicts_in(
        self,
        process: Option<&PairProcess>,
        other: Self,
        owner: Option<&PairProcess>,
    ) -> bool {
        self.conflicts(other) || !PairProcess::matches(process, owner)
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
            || !matches!(
                run.state.as_str(),
                "running" | "retrying" | "failed" | "retry_wait"
            )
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

    pub(crate) async fn recovery(
        db: &impl ConnectionTrait,
        state: &states::Model,
        run: &runs::Model,
        account: &str,
        can_pair: bool,
    ) -> Result<Self> {
        if can_pair {
            Self::stored(db, state, run, account).await
        } else {
            Ok(Self::Exclusive)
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

// The caller already verified the incoming reservation under the management
// lock. Only a sibling's own latest, atomically recorded pull may queue beside it.
pub(super) async fn owns_active_pull(
    store: &ManagementStore,
    db: &impl ConnectionTrait,
    state: &states::Model,
    run: &runs::Model,
    reservations: &[(String, records::InventoryAutoCancelReservation)],
) -> Result<bool> {
    if RunKind::frozen(state, run)? != RunKind::Ordinary {
        return Ok(false);
    }
    let mut owners = reservations
        .iter()
        .filter(|(_, res)| res.pull_command_ids.contains(&run.command_id));
    let (Some((workspace, owner)), None) = (owners.next(), owners.next()) else {
        return Ok(false);
    };
    if owner.state != records::AutoCancelState::Pulling
        || owner.pull_command_ids.last() != Some(&run.command_id)
        || owner.subscription_item_id.as_ref() != Some(&run.subscription_item_id)
        || owner.frozen_execution_node_id.as_ref() != Some(&run.execution_node_id)
        || owner.expected_config_fingerprint.is_none()
        || workspace != &state.workspace_id
        || owner.provider_id != state.provider_id
    {
        return Ok(false);
    }
    let binding = store.binding_connection(db, &run.command_id).await?;
    let request = binding.request;
    Ok(binding.source_id == run.subscription_item_id
        && request.target_node == run.execution_node_id
        && request.space.workspace_id == state.workspace_id
        && request.plugin_id == owner.provider_id
        && request.artifact == owner.artifact
        && request.source == owner.target_key
        && matches!(
            request.incremental,
            Some(IncrementalDiscovery::Initial | IncrementalDiscovery::Checkpoint(_))
        ))
}
