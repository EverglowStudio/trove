use super::*;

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
        let (mut subscriptions, subscriptions_truncated) =
            self.store.active_subscriptions(workspace, limit).await?;
        let mut owners = BTreeMap::new();
        for sub in &subscriptions {
            if sub.active_command_id.is_some()
                && !sub.paused_for_credentials
                && sub.run_state.as_deref() != Some("projecting")
                && let (Some(node), Some(account)) = (&sub.execution_node_id, &sub.account_id)
            {
                owners.insert((node.clone(), account.clone()), sub.subscription_id.clone());
            }
        }
        for (account, slot) in self
            .subscription_accounts
            .lock()
            .expect("subscription account slots")
            .iter()
        {
            owners.insert(
                (self.store.node_id.clone(), account.clone()),
                slot.subscription_item_id.clone(),
            );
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
                sub.blocked_by_subscription_id = sub
                    .account_id
                    .as_ref()
                    .and_then(|account| owners.get(&(node.clone(), account.clone())))
                    .filter(|owner| **owner != sub.subscription_id)
                    .cloned();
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
