use super::*;
use crate::store::subscriptions::RunKind;

impl Management {
    pub(super) async fn active_digest(
        &self,
        workspace: Option<&str>,
        limit: u32,
        mut live: BTreeMap<String, JobProgress>,
    ) -> Result<StatusDigest> {
        let (running, running_jobs_truncated) = self.store.active_jobs("running", limit).await?;
        let (queued, queued_jobs_truncated) = self.store.active_jobs("pending", limit).await?;
        let mut jobs = |rows: Vec<Job>| {
            rows.into_iter()
                .map(|job| {
                    let progress = live
                        .remove(&job.command_id)
                        .filter(|p| p.attempt.is_none() || p.attempt == job.attempt);
                    ActiveJobDigest {
                        job: Some(job).into(),
                        progress: progress.into(),
                        ..Default::default()
                    }
                })
                .collect()
        };
        let (mut subscriptions, subscriptions_truncated, kinds) =
            self.store.active_subscriptions(workspace, limit).await?;
        let mut owners = BTreeMap::<_, BTreeMap<String, RunKind>>::new();
        for sub in &subscriptions {
            if sub.active_command_id.is_some()
                && !sub.paused_for_credentials
                && sub.run_state.as_deref() != Some("projecting")
                && let (Some(node), Some(account)) = (&sub.execution_node_id, &sub.account_id)
            {
                let kind = if node == &self.store.node_id {
                    kinds[&sub.subscription_id]
                } else {
                    RunKind::Exclusive
                };
                owners
                    .entry((node.clone(), account.clone()))
                    .or_default()
                    .insert(sub.subscription_id.clone(), kind);
            }
        }
        for (account, slot) in self
            .subscription_accounts
            .lock()
            .expect("subscription account slots")
            .iter()
        {
            owners
                .entry((self.store.node_id.clone(), account.clone()))
                .or_default()
                .extend(slot.owners.clone());
        }
        let plugins = self.plugins.lock().await;
        for sub in &mut subscriptions {
            let reason = if sub.paused_for_credentials {
                Some(SubscriptionBlockReason::Credentials)
            } else if !sub.due {
                None
            } else if !plugins.current.contains_key(&sub.provider_id) {
                Some(SubscriptionBlockReason::ProviderUnregistered)
            } else if let Some(node) = &sub.execution_node_id {
                let requested = if node == &self.store.node_id
                    && self.supports_pair(&plugins.current[&sub.provider_id])
                {
                    kinds[&sub.subscription_id]
                } else {
                    RunKind::Exclusive
                };
                sub.blocked_by_subscription_id = sub
                    .account_id
                    .as_ref()
                    .and_then(|account| owners.get(&(node.clone(), account.clone())))
                    .and_then(|peers| {
                        peers.iter().find(|(id, kind)| {
                            **id != sub.subscription_id && requested.conflicts(**kind)
                        })
                    })
                    .map(|(id, _)| id.clone());
                sub.blocked_by_subscription_id
                    .as_ref()
                    .map(|_| SubscriptionBlockReason::AccountBusy)
            } else {
                Some(SubscriptionBlockReason::ConfigurationUnavailable)
            };
            sub.blocked_reason = reason.map(Into::into);
        }
        Ok(StatusDigest {
            subscriptions,
            subscriptions_truncated,
            running_jobs: jobs(running),
            queued_jobs: jobs(queued),
            running_jobs_truncated,
            queued_jobs_truncated,
            ..Default::default()
        })
    }
}
