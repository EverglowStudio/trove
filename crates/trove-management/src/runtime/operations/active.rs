use super::*;
use crate::store::subscriptions::{PairProcess, RunKind};

impl Management {
    pub(super) async fn active_digest(
        &self,
        workspace: Option<&str>,
        limit: u32,
        mut live: BTreeMap<String, JobProgress>,
    ) -> Result<StatusDigest> {
        let (running, running_jobs_truncated) =
            self.store.active_jobs("running", workspace, limit).await?;
        let (queued, queued_jobs_truncated) =
            self.store.active_jobs("pending", workspace, limit).await?;
        let mut running_jobs = Vec::with_capacity(running.len());
        for (mut job, binding) in running {
            self.apply_job_capabilities(&binding, &mut job).await?;
            let progress = live
                .remove(&job.command_id)
                .filter(|p| p.attempt.is_none() || p.attempt == job.attempt);
            running_jobs.push(ActiveJobDigest {
                job: Some(job).into(),
                progress: progress.into(),
                ..Default::default()
            });
        }
        let mut queued_jobs = Vec::with_capacity(queued.len());
        for (mut job, binding) in queued {
            self.apply_job_capabilities(&binding, &mut job).await?;
            let progress = live
                .remove(&job.command_id)
                .filter(|p| p.attempt.is_none() || p.attempt == job.attempt);
            queued_jobs.push(ActiveJobDigest {
                job: Some(job).into(),
                progress: progress.into(),
                ..Default::default()
            });
        }
        let (mut subscriptions, subscriptions_truncated, kinds) =
            self.store.active_subscriptions(workspace, limit).await?;
        let local = &self.store.node_id;
        let mut owners = BTreeMap::<_, BTreeMap<_, _>>::new();
        for (account, slot) in self
            .subscription_accounts
            .lock()
            .expect("subscription account slots")
            .iter()
        {
            owners.insert((local.clone(), account.clone()), slot.owners.clone());
        }
        let due_accounts: BTreeSet<_> = subscriptions
            .iter()
            .filter(|sub| sub.due && sub.execution_node_id.as_ref() == Some(local))
            .filter_map(|sub| sub.account_id.as_ref())
            .collect();
        for sub in &subscriptions {
            if let Some(command) = &sub.active_command_id
                && !sub.paused_for_credentials
                && !matches!(sub.run_state.as_deref(), Some("projecting" | "retry_wait"))
                && let (Some(node), Some(account)) = (&sub.execution_node_id, &sub.account_id)
            {
                let peers = owners.entry((node.clone(), account.clone())).or_default();
                if peers.contains_key(&sub.subscription_id) {
                    continue;
                }
                let kind = kinds[&sub.subscription_id];
                // Only a due ordinary check can pair with a recovering history run.
                // Inspect its frozen binding only when the live guard is absent.
                let process = if node == local
                    && kind == RunKind::History
                    && due_accounts.contains(account)
                {
                    match self.store.binding(command).await {
                        Ok(binding)
                            if binding.source_id == sub.subscription_id
                                && binding.request.incremental.is_some() =>
                        {
                            let mut process = PairProcess::from_binding(&binding);
                            if self.store.is_command_adopted(command)
                                || self.store.is_subscription_adopted(&sub.subscription_id)
                            {
                                process.adopted = true;
                            }
                            Some(process)
                        }
                        Ok(_) | Err(Error::NotFound) => None,
                        Err(error) => return Err(error),
                    }
                } else {
                    None
                };
                peers.insert(sub.subscription_id.clone(), (kind, process));
            }
        }
        // A missing selected executor keeps status available but prevents pairing.
        let executor = store::executor(self.store.plugin_defaults.read().await.as_ref()).ok();
        let plugins = self.plugins.lock().await;
        for sub in &mut subscriptions {
            let reason = if sub.paused_for_credentials {
                Some(SubscriptionBlockReason::Credentials)
            } else if !sub.due {
                None
            } else if !plugins.current.contains_key(&sub.provider_id) {
                Some(SubscriptionBlockReason::ProviderUnregistered)
            } else if let Some(node) = &sub.execution_node_id {
                let plugin = &plugins.current[&sub.provider_id];
                let requested = kinds[&sub.subscription_id];
                let process = executor
                    .as_ref()
                    .filter(|_| node == local && self.supports_pair(plugin))
                    .map(|executor| {
                        PairProcess::new(
                            executor.clone(),
                            sub.provider_id.clone(),
                            plugin.handle.manifest().artifact.clone(),
                        )
                    });
                sub.blocked_by_subscription_id = sub
                    .account_id
                    .as_ref()
                    .and_then(|account| owners.get(&(node.clone(), account.clone())))
                    .and_then(|peers| {
                        peers.iter().find(|(id, (kind, owner))| {
                            **id != sub.subscription_id
                                && requested.conflicts_in(process.as_ref(), *kind, owner.as_ref())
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
            running_jobs,
            queued_jobs,
            running_jobs_truncated,
            queued_jobs_truncated,
            ..Default::default()
        })
    }
}
