//! Opportunistic admissions. Do not make a future regular check due to run a history slice.
use super::*;
use std::collections::BTreeSet;

const RESERVE_BYTES: u128 = 500 * 1024 * 1024 * 1024;
const LEAD_MS: i64 = 30_000;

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
        if active || due <= now.saturating_add(LEAD_MS) {
            self.busy.insert(provider);
        } else if let Some(previous) = storage::history_priority(windows, now)? {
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
    fn due_and_active_work_hold_the_provider_slot_across_pages() {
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
        list.add(
            now,
            "second".into(),
            "due".into(),
            now + LEAD_MS,
            false,
            b"[]",
        )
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
        assert_eq!(list.available(), vec![("first".into(), "ready".into())]);
    }
}
