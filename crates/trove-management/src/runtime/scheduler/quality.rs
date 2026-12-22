//! A separate, opt-in background lane. It never owns a subscription checkpoint.
mod allowance;
mod inventory;
mod publication;
mod single;
mod transfer;

use super::*;
use crate::{
    quality_index::{self, Candidate, Evidence, EvidenceRow},
    runtime::subscriptions::catalog_error,
    store::quality::{Claim, Outcome, Pending, Selection},
};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use trove_core::library::catalog::{SubscriptionRoute, projection::SOURCE_VARIANT};
use weft_route::RouteSelection;

const RECHECK_MS: i64 = 15 * 60 * 1000;
const LEASE_MS: i64 = 15 * 60 * 1000;

#[derive(Deserialize, PartialEq, Eq, Serialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Preview,
    Single,
    Continuous,
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Config {
    mode: Mode,
    workspace: String,
    execution_node_id: String,
    provider: String,
    #[serde(default)]
    account_ref: String,
    quota_account_ref: Option<String>,
    allowance_check: Option<allowance::Check>,
    single_request: Option<allowance::Check>,
    single_task_id: Option<String>,
    #[serde(default)]
    route: SubscriptionRoute,
    evidence: Option<PathBuf>,
}

impl Config {
    fn selection(&self) -> Result<RouteSelection> {
        match &self.route {
            SubscriptionRoute::Direct => Ok(RouteSelection::Direct),
            SubscriptionRoute::Node(id) => Ok(RouteSelection::Node(id.clone())),
            SubscriptionRoute::Pool(id) => Ok(RouteSelection::Pool(id.clone())),
            _ => Err(Error::Invalid("quality requires an explicit network route")),
        }
    }

    fn accounts(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.account_ref.as_str()).chain(self.quota_account_ref.as_deref())
    }
}

struct Plan {
    config: Config,
    root: PathBuf,
    evidence: Evidence,
}

struct PageRun<'a> {
    manager: &'a Management,
    library: &'a Library,
    plan: &'a Plan,
    claim: &'a Claim,
    stop: &'a CancellationToken,
}

enum Phase {
    Preflight,
    Unsent,
    Dispatched,
    Blocked(&'static str),
    Account(i64),
    Page(i64),
    Staged,
}

impl Phase {
    // Only classify the authenticated Describe response. A later Read or
    // cleanup failure must never authorize another charge.
    fn describe_error(&mut self, error: &weft_plugin_host::Error, now: i64) {
        use connectrpc::ErrorCode::*;
        let weft_plugin_host::Error::Rpc(rpc) = error else {
            return;
        };
        let delay = match store::retry::rpc_wait_ms(rpc, now) {
            0 => RECHECK_MS,
            ms => ms,
        };
        *self = match (rpc.code, rpc.message.as_deref()) {
            (ResourceExhausted, Some("quality_page_deferred")) => Self::Page(delay),
            (ResourceExhausted, Some("quality_account_deferred" | "quality_rate_limited")) => {
                Self::Account(delay)
            }
            (FailedPrecondition, Some("quality_source_unavailable")) => {
                Self::Blocked("source_unavailable")
            }
            (FailedPrecondition, Some("quality_revision_changed")) => {
                Self::Blocked("revision_changed")
            }
            (FailedPrecondition, Some("quality_source_invalid")) => Self::Blocked("source_invalid"),
            _ => Self::Dispatched,
        };
    }
}

impl PageRun<'_> {
    async fn skip_keys(&self) -> Result<Vec<String>> {
        let Some(id) = &self.claim.candidate.subscription_id else {
            return Ok(Vec::new());
        };
        let key = SubscriptionKey {
            workspace_id: self.plan.config.workspace.clone(),
            item_id: id.clone(),
            ..Default::default()
        };
        let state = storage::state_in(&self.manager.store.connection, &key).await?;
        if state.paused_reason.is_some() {
            return Err(Error::Disabled);
        }
        Ok(storage::runtime_wire(&state)?.skip_keys)
    }

    async fn eligible(&self) -> Result<bool> {
        let c = &self.claim.candidate;
        let config = &self.plan.config;
        if let Some(id) = &c.subscription_id {
            let Some(item) = current_subscription(self.library, id).await? else {
                return Ok(false);
            };
            let binding = item.subscription.config;
            if !binding.enabled
                || binding.execution_node_id != config.execution_node_id
                || binding
                    .account_ref
                    .as_deref()
                    .is_some_and(|id| id != config.account_ref)
            {
                return Ok(false);
            }
            self.skip_keys().await?;
        }
        quality_index::recheck(self.library, &self.manager.store, c, &self.plan.evidence).await
    }

    async fn execute(&self) -> Result<()> {
        let store = &self.manager.store;
        let config = &self.plan.config;
        let mut phase = Phase::Preflight;
        let mut staged = self.claim.pending.clone();
        let result = async {
            if self.stop.is_cancelled() {
                return Ok(Outcome::Cancelled);
            }
            if let Some(pending) = &staged {
                phase = Phase::Staged;
                return Box::pin(self.publish(pending)).await;
            }
            if !self.eligible().await? {
                return Ok(Outcome::Blocked("binding_changed".into()));
            }
            let pending = staged.insert(Box::pin(self.download(&mut phase)).await?);
            Box::pin(self.publish(pending)).await
        }
        .await;
        let now = store.now_ms();
        let defer = |delay, reason: &str| Outcome::Defer {
            not_before_ms: now.saturating_add(delay),
            reason: reason.into(),
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(error) => match phase {
                Phase::Unsent => Outcome::Unsent,
                _ if self.stop.is_cancelled() => Outcome::Cancelled,
                Phase::Dispatched => Outcome::Unknown,
                Phase::Blocked(reason) => Outcome::Blocked(reason.into()),
                Phase::Page(delay) => defer(delay, "page_deferred"),
                Phase::Account(delay) => {
                    store
                        .quality_pause(
                            &config.workspace,
                            &config.provider,
                            SOURCE_VARIANT,
                            now.saturating_add(delay),
                        )
                        .await?;
                    defer(delay, "account_deferred")
                }
                Phase::Staged => defer(30_000, "publication_pending"),
                Phase::Preflight => {
                    if matches!(
                        error,
                        Error::CredentialUnavailable(_) | Error::Private(_) | Error::Disabled
                    ) {
                        store
                            .quality_pause(
                                &config.workspace,
                                &config.provider,
                                SOURCE_VARIANT,
                                now.saturating_add(60_000),
                            )
                            .await?;
                    }
                    defer(60_000, "admission_deferred")
                }
            },
        };
        let published = matches!(outcome, Outcome::Succeeded);
        store.quality_settle(self.claim, outcome).await?;
        if published && let Some(pending) = staged {
            match tokio::fs::remove_file(self.plan.staged_path(&pending)).await {
                Ok(()) => (),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

impl Plan {
    fn staged_path(&self, pending: &Pending) -> PathBuf {
        self.root
            .join(format!("quality-{}.part", pending.command_id))
    }

    async fn account_guards(
        &self,
        manager: &Management,
        library: &Library,
        reserve: u128,
        stop: &CancellationToken,
    ) -> Result<Option<Vec<AccountRunGuard>>> {
        let store = &manager.store;
        let config = &self.config;
        let workspace = &config.workspace;
        let provider = &config.provider;
        if stop.is_cancelled() || !manager.has_background_space(reserve).await? {
            return Ok(None);
        }
        let mut guards = Vec::new();
        for account in config.accounts() {
            if manager
                .ordinary_due(library, workspace, "", Some(account), None, None)
                .await?
                || store
                    .check_account_hold(workspace, provider, account)
                    .await?
                    .is_some()
            {
                return Ok(None);
            }
            let Ok(guard) =
                manager.try_acquire_account_slot(account, "quality", RunKind::Exclusive, None)
            else {
                return Ok(None);
            };
            guards.push(guard);
        }
        Ok(Some(guards))
    }

    async fn advance(
        &self,
        manager: &Management,
        library: &Library,
        reserve: u128,
        stop: &CancellationToken,
        staged_only: Option<&str>,
    ) -> Result<()> {
        let store = &manager.store;
        let config = &self.config;
        let workspace = &config.workspace;
        let provider = &config.provider;
        let Some(_guards) = self.account_guards(manager, library, reserve, stop).await? else {
            return Ok(());
        };
        let selection = match staged_only {
            Some(id) => Some(Selection::Staged(id)),
            None => config.single_task_id.as_deref().map(Selection::Fresh),
        };
        let claim = store
            .quality_claim(workspace, provider, SOURCE_VARIANT, LEASE_MS, selection)
            .await?;
        let Some(claim) = claim else {
            return Ok(());
        };
        Box::pin(
            PageRun {
                manager,
                library,
                plan: self,
                claim: &claim,
                stop,
            }
            .execute(),
        )
        .await
    }
}

pub(super) use inventory::Runner;
