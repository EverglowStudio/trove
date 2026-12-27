#[cfg(feature = "media-bt")]
pub(super) mod bt;
pub(super) mod directory;
pub(super) mod http;
mod manual;
mod publication;
pub(super) mod refresh;
#[cfg(test)]
mod restart;
#[cfg(test)]
mod revocation;
pub(super) mod rss;
use super::*;
use sea_orm::{
    ConnectionTrait,
    sea_query::{ColumnDef, Expr, ExprTrait, OnConflict, Query, Table},
};
use trove_core::library::catalog::SubscriptionItem;

const TABLE: &str = "trove_media_schedule";

/// One durable decision stream per workspace and Catalog subscription.
/// Opening a synchronized subscription never authorizes local execution.
#[derive(Clone)]
pub struct MediaSchedule {
    store: ManagementStore,
    workspace: String,
    subscription: String,
    import_ticket: Option<String>,
    rss_epoch: Option<String>,
    #[cfg(test)]
    pub(super) after_import_marker: Option<fn(&weft_core::CancellationToken) -> Result<()>>,
    #[cfg(test)]
    pub(super) hold_blob_after_commit:
        Option<std::sync::Arc<std::sync::OnceLock<std::path::PathBuf>>>,
}

impl MediaSchedule {
    pub(crate) fn is_local_feed(source: &str) -> bool {
        matches!(source, directory::SOURCE | rss::SOURCE)
    }

    pub async fn open(
        store: &ManagementStore,
        workspace: &str,
        subscription: &str,
    ) -> Result<Self> {
        store::text(workspace, 256)?;
        store::uuid(subscription)?;
        Self::ensure_table(store).await?;
        Ok(Self {
            store: store.clone(),
            workspace: workspace.to_owned(),
            subscription: subscription.to_owned(),
            import_ticket: None,
            rss_epoch: None,
            #[cfg(test)]
            after_import_marker: None,
            #[cfg(test)]
            hold_blob_after_commit: None,
        })
    }

    async fn ensure_table(store: &ManagementStore) -> Result<()> {
        let tx = store.begin().await?;
        let result = async {
            ManagementStore::lock(&tx).await?;
            tx.execute(
                Table::create()
                    .table(TABLE)
                    .if_not_exists()
                    .col(ColumnDef::new("subscription").text().primary_key())
                    .col(ColumnDef::new("workspace").text().not_null())
                    .col(ColumnDef::new("state").text().not_null()),
            )
            .await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    pub(super) async fn change<T>(
        &self,
        edit: impl FnOnce(&mut State, &SubscriptionItem, i64) -> Result<T>,
    ) -> Result<T> {
        let _gate = self.store.subscription_gate.lock().await;
        self.change_locked(edit).await
    }

    async fn change_locked<T>(
        &self,
        edit: impl FnOnce(&mut State, &SubscriptionItem, i64) -> Result<T>,
    ) -> Result<T> {
        let item = self
            .store
            .library(&self.workspace)?
            .catalog()
            .subscription(self.subscription.clone())
            .await
            .map_err(|e| Error::Catalog(e.into()))?;
        let tx = self.store.begin().await?;
        let result = async {
            ManagementStore::lock(&tx).await?;
            let row = tx
                .query_one(
                    Query::select()
                        .columns(["workspace", "state"])
                        .from(TABLE)
                        .and_where(Expr::col("subscription").eq(&self.subscription)),
                )
                .await?;
            let mut state = State::default();
            let mut previous = None;
            if let Some(row) = row {
                if row.try_get_by_index::<String>(0)? != self.workspace {
                    return Err(Error::Conflict);
                }
                let data = row.try_get_by_index::<String>(1)?;
                state = serde_json::from_str(&data).map_err(|_| Error::Schema)?;
                previous = Some(data);
            }
            let value = edit(&mut state, &item, self.store.now_ms())?;
            let data = serde_json::to_string(&state).map_err(|_| Error::Schema)?;
            if data.len() > 4 * 1024 * 1024 {
                return Err(Error::Capacity);
            }
            if previous.as_ref() != Some(&data) {
                tx.execute(
                    Query::insert()
                        .into_table(TABLE)
                        .columns(["subscription", "workspace", "state"])
                        .values_panic([
                            self.subscription.clone().into(),
                            self.workspace.clone().into(),
                            data.into(),
                        ])
                        .on_conflict(
                            OnConflict::column("subscription")
                                .update_column("state")
                                .to_owned(),
                        ),
                )
                .await?;
            }
            Ok(value)
        }
        .await;
        store::finish(tx, result).await
    }

    fn executor(&self, item: &SubscriptionItem) -> Result<()> {
        if item.subscription.config.manual_only {
            return Err(Error::Disabled);
        }
        self.local_executor(item)
    }

    fn local_executor(&self, item: &SubscriptionItem) -> Result<()> {
        let config = &item.subscription.config;
        if cfg!(target_os = "tvos")
            || !config.enabled
            || config.manual_only
                != matches!(
                    item.subscription.source_provider.as_str(),
                    rss::SOURCE | directory::SOURCE
                )
            || config.execution_node_id != self.store.node_id
        {
            return Err(Error::Disabled);
        }
        Ok(())
    }

    /// Explicit activation only. On reassignment call this after the old
    /// executor has drained, relinquished and acknowledged the handoff.
    pub async fn configure(&self, revision: u64, preferences: Preferences) -> Result<()> {
        preferences.validate()?;
        self.change(|state, item, _| {
            self.executor(item)?;
            if state.rss.is_some() || state.directory.is_some() {
                // Local grants have their own consent-fenced editing operations.
                return Err(Error::Disabled);
            }
            if item.revision != revision
                || state.retired == Some(revision)
                || state.slots.values().any(|s| s.pending.is_some())
            {
                return Err(Error::Conflict);
            }
            if state.revision != revision || state.preferences.as_ref() != Some(&preferences) {
                for slot in state.slots.values_mut() {
                    slot.watch = None;
                }
                state.preferences = Some(preferences);
                state.revision = revision;
            }
            Ok(())
        })
        .await
    }

    /// Stop accepting claims before changing the Catalog execution node.
    pub async fn relinquish(&self) -> Result<()> {
        self.change(|state, _, _| {
            if state.slots.values().any(|s| s.pending.is_some()) {
                return Err(Error::Conflict);
            }
            if state.revision != 0 {
                state.retired = Some(state.revision);
                state.revision = 0;
            }
            Ok(())
        })
        .await?;
        self.store.directory_reads.drain(&self.subscription).await;
        Ok(())
    }

    pub async fn preferences(&self) -> Result<Option<Preferences>> {
        self.change(|state, _, _| Ok(state.preferences.clone()))
            .await
    }

    /// For reconciliation, including draining a disabled subscription.
    pub async fn pending(&self) -> Result<Vec<Claim>> {
        self.change(|state, _, _| {
            Ok(state
                .slots
                .values()
                .filter_map(|s| s.pending.clone())
                .collect())
        })
        .await
    }

    pub async fn observe(&self, sample: &Observation) -> Result<Decision> {
        self.decide(sample, None).await
    }

    /// Verify the exact probed object and recheck a fresh engine snapshot in
    /// the same transaction that records the winning command. A changed
    /// observation invalidates the probe, even if a new probe is already due.
    pub async fn confirm(
        &self,
        probe: &Probe,
        proof: &RangeProof,
        latest: &Observation,
    ) -> Result<Decision> {
        if probe.target != latest.target || !proof.matches(&probe.release) {
            return Err(Error::Invalid("media probe mismatch"));
        }
        self.decide(latest, Some(probe)).await
    }

    async fn decide(&self, sample: &Observation, probe: Option<&Probe>) -> Result<Decision> {
        let key = sample.target.key()?;
        self.change(|state, item, now| {
            self.executor(item)?;
            if state.revision != item.revision {
                return Err(Error::Conflict);
            }
            let preferences = state.preferences.as_ref().ok_or(Error::Disabled)?;
            let slot = state.slots.entry(key).or_default();
            let result = slot.observe(preferences, sample, now)?;
            if let (Some(expected), Decision::Probe(current)) = (probe, &result)
                && current == expected
            {
                return Ok(slot.confirm(current));
            }
            Ok(result)
        })
        .await
    }

    /// Reconcile the original command with the engine first. If the transfer
    /// never started, require a fresh probe and matching state before applying
    /// the same command. A manual pause or a newer task blocks recovery.
    pub async fn recheck(
        &self,
        claim: &Claim,
        proof: &RangeProof,
        latest: &Observation,
    ) -> Result<bool> {
        let key = claim.target.key()?;
        self.change(|state, item, _| {
            self.executor(item)?;
            let owns_pause = matches!((&claim.expected, &latest.transfer),
                (Transfer::Downloading {task,..}, Transfer::RulePaused {task:paused,command})
                    if task == paused && command == &claim.command);
            Ok(state.revision == item.revision
                && state.slots.get(&key).and_then(|s| s.pending.as_ref()) == Some(claim)
                && !latest.unidentified_pending
                && latest.target == claim.target
                && (latest.transfer == claim.expected || owns_pause)
                && latest.releases.contains(&claim.release)
                && proof.matches(&claim.release))
        })
        .await
    }

    /// Acknowledge only after publication or a confirmed abort. An unknown
    /// external outcome remains pending under its original command ID.
    pub async fn finish(&self, claim: &Claim, outcome: Outcome) -> Result<()> {
        let key = claim.target.key()?;
        self.change(|state, _, _| {
            let slot = state.slots.get_mut(&key).ok_or(Error::NotFound)?;
            if (outcome == Outcome::Published && slot.published.as_ref() == Some(&claim.command))
                || (outcome == Outcome::Aborted && slot.aborted.as_ref() == Some(&claim.command))
            {
                return Ok(());
            }
            if slot.pending.as_ref() != Some(claim) {
                return Err(Error::Conflict);
            }
            slot.pending = None;
            if outcome == Outcome::Published {
                if let Some(grant) = &mut state.rss {
                    grant.acknowledge(&claim.target);
                }
                if let Some(grant) = &mut state.directory {
                    grant.acknowledge(claim);
                }
                slot.published = Some(claim.command.clone());
                slot.hold = None;
            } else {
                slot.aborted = Some(claim.command.clone());
            }
            Ok(())
        })
        .await
    }
}
