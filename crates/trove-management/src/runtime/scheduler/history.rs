//! Opportunistic admissions. Do not make a future regular check due to run a history slice.
use super::*;
use futures::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::collections::BTreeSet;

pub(super) const RESERVE_BYTES: u128 = 500 * 1024 * 1024 * 1024;
pub(super) const SCAN_MS: i64 = 8_000;
const LOOKAHEAD_MS: i64 = 2 * SCAN_MS;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Check {
    at: i64,
    id: String,
    revision: u64,
}

struct Turn {
    admitted_at: i64,
    waiting: Option<Check>,
}

// Only a committed new history occurrence grants another turn. Missing entries
// cover both cold starts and spent turns, including after a failed probe.
#[derive(Default)]
pub(super) struct Turns(BTreeMap<String, Turn>);

impl Turns {
    pub fn admitted(&mut self, account: &str, now: i64) {
        if account.is_empty() {
            return;
        }
        // Bound idle entries even if accounts are repeatedly replaced.
        if self.0.len() >= store::MAX_PAGE as usize
            && !self.0.contains_key(account)
            && let Some((oldest, _)) = self
                .0
                .iter()
                .min_by_key(|(_, turn)| (turn.waiting.is_some(), turn.admitted_at))
        {
            self.0.remove(&oldest.clone());
        }
        self.0.insert(
            account.to_owned(),
            Turn {
                admitted_at: now,
                waiting: None,
            },
        );
    }

    pub fn lookahead(&mut self, now: i64, history: bool) -> i64 {
        self.0
            .retain(|_, turn| turn.waiting.as_ref().is_none_or(|check| check.at > now));
        if history && self.0.values().any(|turn| turn.waiting.is_none()) {
            LOOKAHEAD_MS
        } else {
            0
        }
    }
}

impl AdmissionScan<'_> {
    pub(super) async fn index_upcoming(
        &mut self,
        library: &Library,
        row: (i64, String),
    ) -> Result<()> {
        if let Some(item) = current_subscription(library, &row.1).await?
            && let Some(account) = item.subscription.config.account_ref
            && let Some(turn) = self.turns.0.get(&account)
            && turn.waiting.is_none()
        {
            self.upcoming.entry(account).or_default().push(row);
        }
        Ok(())
    }

    pub(super) fn has_upcoming(&self, account: &str) -> bool {
        self.upcoming.contains_key(account)
            || self
                .turns
                .0
                .get(account)
                .is_some_and(|turn| turn.waiting.is_some())
    }

    // Fresh Catalog and runtime checks under the same gate as history admission.
    // A later check cannot replace or extend an existing deadline.
    pub(super) async fn yield_history(
        &mut self,
        manager: &Management,
        library: &Library,
        workspace: &str,
        current: &SubscriptionItem,
        account: &str,
    ) -> Result<bool> {
        let Some(turn) = self.turns.0.get_mut(account) else {
            return Ok(false);
        };
        let through = turn.waiting.as_ref().map_or_else(
            || manager.store.now_ms().saturating_add(LOOKAHEAD_MS),
            |check| check.at,
        );
        let check = async |id: String, scanned_due: Option<i64>| -> Result<Option<Check>> {
            let peer;
            let item = if id == current.item_id {
                current
            } else {
                let Some(item) = current_subscription(library, &id).await? else {
                    return Ok(None);
                };
                peer = item;
                &peer
            };
            let draft = &item.subscription;
            let config = &draft.config;
            if !config.enabled
                || config.execution_node_id != manager.store.node_id
                || config.account_ref.as_deref() != Some(account)
            {
                return Ok(None);
            }
            let supported = manager
                .plugins
                .lock()
                .await
                .current
                .get(&draft.source_provider)
                .is_some_and(|plugin| {
                    plugin
                        .metadata
                        .validate_subscription_config(draft.kind, &draft.external_id.value, config)
                        .is_ok()
                });
            if !supported {
                return Ok(None);
            }
            let Some((at, pending_route)) = manager
                .store
                .upcoming_ordinary(workspace, item, scanned_due, through)
                .await?
            else {
                return Ok(None);
            };
            if let Some(route) = pending_route
                && !manager
                    .manual_route_ready(&draft.source_provider, Some(&route))
                    .await?
            {
                return Ok(None);
            }
            Ok(Some(Check {
                at,
                id,
                revision: item.revision,
            }))
        };
        let first = if let Some(bound) = &turn.waiting {
            // Scheduled may have repaired a raw due time since the scan. Re-read
            // only the original target, keeping the original effective deadline.
            check(bound.id.clone(), None).await?
        } else {
            let Some(mut rows) = self.upcoming.remove(account) else {
                return Ok(false);
            };
            rows.sort_unstable();
            let mut first: Option<Check> = None;
            for (due, id) in rows {
                // A provider floor can only push a row further back in this order.
                if first
                    .as_ref()
                    .is_some_and(|check| (due, &id) >= (check.at, &check.id))
                {
                    break;
                }
                if let Some(next) = check(id, Some(due)).await?
                    && first.as_ref().is_none_or(|other| next < *other)
                {
                    first = Some(next);
                }
            }
            first
        };
        if first
            .as_ref()
            .is_some_and(|check| check.at <= manager.store.now_ms())
        {
            // It became due after the regular scan. Rescan before taking its slot.
            self.turns.0.remove(account);
            manager.wake_subscription_scheduler();
        } else if turn.waiting.is_some() && turn.waiting != first {
            self.turns.0.remove(account);
            return Ok(false);
        } else if first.is_some() {
            turn.waiting = first;
        } else {
            return Ok(false);
        }
        self.deferred_accounts.insert(account.to_owned());
        Ok(true)
    }
}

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

#[derive(PartialEq)]
pub(super) struct Request {
    pub id: String,
    pub revision: u64,
    pub provider: String,
    pub artifact: String,
    pub executor: String,
    pub bytes: u64,
}

pub(super) type Reserved = (Request, ScratchReservation);

// A probe may outlive a scan that closed the CAS gate or found the provider busy.
pub(super) fn retain_candidate(
    reserved: Reserved,
    candidates: &[(String, String)],
) -> Option<Reserved> {
    let request = &reserved.0;
    candidates
        .iter()
        .any(|(id, provider)| id == &request.id && provider == &request.provider)
        .then_some(reserved)
}

// The scheduler owns at most one probe per provider, with a host-wide bound.
// A blocked filesystem cannot pin a subscription, an account or the dispatch loop.
#[derive(Default)]
pub(super) struct Probes {
    providers: BTreeSet<String>,
    tasks: FuturesUnordered<BoxFuture<'static, (Request, Option<ScratchReservation>)>>,
}

impl Probes {
    pub fn available(&self, provider: &str) -> bool {
        self.tasks.len() < 4 && !self.providers.contains(provider)
    }

    pub fn start(
        &mut self,
        request: Request,
        admission: Arc<ScratchAdmission>,
        stop: CancellationToken,
    ) {
        self.providers.insert(request.provider.clone());
        self.tasks.push(async move {
            let bytes = request.bytes;
            let result = tokio::task::spawn_blocking(move || {
                admission.try_acquire_history(bytes, &stop)
            }).await;
            let guard = match result {
                Ok(Ok(guard)) => guard,
                Ok(Err(ScratchWaitError::Closed)) => None,
                _ => {
                    tracing::warn!(target: "trove::management", event="subscription.history",
                        diagnostic_label="scheduler/scratch_probe_failed", "history scratch probe failed");
                    None
                }
            };
            (request, guard)
        }.boxed());
    }

    pub async fn next(&mut self) -> Option<Reserved> {
        while let Some((request, guard)) = self.tasks.next().await {
            self.providers.remove(&request.provider);
            if let Some(guard) = guard {
                return Some((request, guard));
            }
        }
        None
    }
}

impl Management {
    // Both a completed probe and a recovered page can predate an ordinary check.
    pub(super) async fn ordinary_due(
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
        reserve: u128,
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
        if space <= reserve {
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

    #[tokio::test]
    async fn late_probe_releases_scratch_when_the_latest_scan_excludes_it() {
        use crate::scratch::{ScratchLocation, ScratchPolicy};
        let dir = tempfile::tempdir().unwrap();
        let admission = ScratchAdmission::new(
            ScratchLocation::explicit(dir.path().to_owned()),
            ScratchPolicy {
                min_headroom_bytes: 0,
                safety_margin_bytes: 0,
                ..Default::default()
            },
        );
        let mut probes = Probes::default();
        probes.start(
            Request {
                id: "first".into(),
                provider: "provider".into(),
                artifact: "artifact".into(),
                revision: 1,
                executor: "local".into(),
                bytes: 1,
            },
            admission.clone(),
            CancellationToken::new(),
        );
        let reserved = probes.next().await.unwrap();
        let rows = [("first".into(), "provider".into())];
        let retained = retain_candidate(reserved, &rows).unwrap();
        assert_eq!(admission.reserved_bytes(), 1);
        assert!(retain_candidate(retained, &[]).is_none());
        assert_eq!(admission.active_reservations(), 0);
    }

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
