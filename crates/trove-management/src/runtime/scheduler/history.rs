//! Opportunistic admissions. Do not make a future regular check due to run a history slice.
use super::*;
use std::collections::BTreeSet;

const RESERVE_BYTES: u128 = 500 * 1024 * 1024 * 1024;

#[derive(Default)]
struct Candidates {
    busy: BTreeSet<String>,
    ready: Vec<(i64, String, String)>,
}

impl Candidates {
    fn add(
        &mut self,
        now: i64,
        id: String,
        provider: String,
        due: i64,
        active: bool,
        windows: &[u8],
    ) -> Result<()> {
        if active {
            self.busy.insert(provider);
        } else if due > now
            && let Some(previous) = storage::history_priority(windows, now)?
        {
            self.ready.push((previous, id, provider));
        }
        Ok(())
    }

    fn available(mut self) -> Vec<(String, String)> {
        self.ready.sort_unstable();
        self.ready
            .into_iter()
            .filter_map(|(_, id, provider)| {
                (!self.busy.contains(&provider)).then_some((id, provider))
            })
            .collect()
    }
}

impl Management {
    pub(super) async fn try_history_scratch(
        &self,
        admission: Arc<ScratchAdmission>,
    ) -> Result<Option<ScratchReservation>> {
        // A new subscription has no known root or transfer frontier yet.
        let bytes = admission.reservation_for_directory(
            storage::MAX_FILE_BYTES,
            self.host.capacity().per_provider(),
            None,
        );
        let probe = tokio::task::spawn_blocking(move || admission.try_acquire(bytes));
        tokio::select! {
            biased;
            _ = self.stop.cancelled() => Ok(None),
            result = probe => match result? {
                Ok(guard) => Ok(guard),
                Err(ScratchWaitError::Io(error)) => Err(error.into()),
                Err(ScratchWaitError::Worker(error)) => Err(error.into()),
                Err(ScratchWaitError::ExceedsBudget) => Err(Error::Capacity),
                Err(ScratchWaitError::Closed | ScratchWaitError::Cancelled | ScratchWaitError::Paused) => Ok(None),
            }
        }
    }

    // A pending history page may have been submitted before shutdown. Its
    // durable account reservation blocks normal admission until it settles.
    pub(super) async fn due_before_recovery(
        &self,
        library: &Library,
        workspace: &str,
        current: &str,
        account: Option<&str>,
    ) -> Result<bool> {
        use states::Column as C;
        let now = self.store.now_ms();
        let mut after = String::new();
        loop {
            let page = states::Entity::find()
                .select_only()
                .column(C::SubscriptionItemId)
                .filter(C::WorkspaceId.eq(workspace))
                .filter(C::NextCheckAtMs.lte(now))
                .filter(C::PausedReason.is_null())
                .filter(C::SubscriptionItemId.gt(&after))
                .order_by_asc(C::SubscriptionItemId)
                .limit(u64::from(store::MAX_PAGE))
                .into_tuple::<String>()
                .all(&self.store.connection)
                .await?;
            for id in &page {
                if id == current {
                    return Ok(true);
                }
                if account.is_none() {
                    continue;
                }
                let Some(item) = current_subscription(library, id).await? else {
                    continue;
                };
                let config = &item.subscription.config;
                if config.execution_node_id == self.store.node_id
                    && config.account_ref.as_deref() == account
                    && self
                        .store
                        .subscription_route_in(&self.store.connection, workspace, &item)
                        .await?
                        .is_some()
                {
                    return Ok(true);
                }
            }
            if page.len() < store::MAX_PAGE as usize {
                return Ok(false);
            }
            after = page.into_iter().next_back().ok_or(Error::Schema)?;
        }
    }

    pub(super) async fn idle_history_candidates(
        &self,
        workspace: &str,
    ) -> Result<Vec<(String, String)>> {
        let Some(paths) = &self.store.operations else {
            return Ok(Vec::new());
        };
        let providers: Vec<_> = self
            .plugins
            .lock()
            .await
            .current
            .iter()
            .filter(|(_, p)| {
                p.metadata
                    .subscriptions
                    .as_ref()
                    .is_some_and(|subs| subs.targets.iter().any(|t| t.continuous_history))
            })
            .map(|(id, _)| id.clone())
            .collect();
        if providers.is_empty() {
            return Ok(Vec::new());
        }
        let path = paths.cas.clone();
        let space = tokio::task::spawn_blocking(move || {
            let fs = nix::sys::statvfs::statvfs(&path).map_err(std::io::Error::from)?;
            Ok::<_, Error>(u128::from(fs.fragment_size()) * u128::from(fs.blocks_available()))
        })
        .await??;
        if space <= RESERVE_BYTES {
            return Ok(Vec::new());
        }
        let mut rows = Candidates::default();
        let mut after = String::new();
        let now = self.store.now_ms();
        loop {
            use states::Column as C;
            let page = states::Entity::find()
                .select_only()
                .columns([
                    C::SubscriptionItemId,
                    C::ProviderId,
                    C::NextCheckAtMs,
                    C::ActiveCommandId,
                    C::BackfillWindows,
                ])
                .filter(C::WorkspaceId.eq(workspace))
                .filter(C::ProviderId.is_in(providers.iter().cloned()))
                .filter(C::PausedReason.is_null())
                .filter(C::NextCheckAtMs.is_not_null())
                .filter(C::SubscriptionItemId.gt(&after))
                .order_by_asc(C::SubscriptionItemId)
                .limit(u64::from(store::MAX_PAGE))
                .into_tuple::<(String, String, i64, Option<String>, Vec<u8>)>()
                .all(&self.store.connection)
                .await?;
            let full = page.len() == store::MAX_PAGE as usize;
            for (id, provider, due, active, windows) in page {
                after.clone_from(&id);
                rows.add(now, id, provider, due, active.is_some(), &windows)?;
            }
            if !full {
                break;
            }
        }
        Ok(rows.available())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_active_work_holds_the_provider_slot_across_pages() {
        let mut list = Candidates::default();
        let now = 75_000;
        for provider in ["due", "ready", "active"] {
            list.add(
                now,
                "first".into(),
                provider.into(),
                now + 60_000,
                false,
                b"[]",
            )
            .unwrap();
        }
        list.add(now, "second".into(), "due".into(), now - 1, false, b"[]")
            .unwrap();
        list.add(
            now,
            "third".into(),
            "active".into(),
            now + 120_000,
            true,
            b"[]",
        )
        .unwrap();
        list.add(now, "short".into(), "due".into(), now + 1_000, false, b"[]")
            .unwrap();
        assert_eq!(
            list.available(),
            vec![
                ("first".into(), "due".into()),
                ("first".into(), "ready".into()),
                ("short".into(), "due".into()),
            ]
        );
    }
}
