//! Account queries share the existing external admission, owned call and close.
use super::*;
use crate::query::{AccountQueryReceipt, ResolveAccount};

impl Management {
    pub async fn resolve_account(
        &self,
        input: ResolveAccount,
    ) -> std::result::Result<AccountQueryReceipt, Failure> {
        let admit = || {
            input.validate()?;
            let fingerprint = digest(&(
                "resolve_account",
                input.command_id,
                input.account_id,
                &input.provider_id,
                &input.expected_artifact,
                &input.target,
                &input.route,
            ))?;
            self.external_admit(
                input.command_id,
                None,
                fingerprint,
                Command::ResolveAccount(Box::new(input)),
            )
        };
        query_reply(admit().map_err(|e| Failure::record(e, "account_query_admission"))?).await
    }

    /// Signal and drain the original query. Observer drop only detaches a wait.
    pub async fn cancel_account_query(
        &self,
        command_id: Uuid,
    ) -> std::result::Result<AccountQueryReceipt, Failure> {
        let done = {
            let admission = self.admission.lock().expect("management admission");
            admission
                .external
                .active
                .get(&command_id)
                .filter(|value| value.account_query)
                .map(|value| {
                    value.cancel.cancel();
                    value.done.clone()
                })
        }
        .ok_or_else(|| Failure::record(Error::NotFound, "account_query_cancel"))?;
        query_reply(done).await
    }
}

async fn query_reply(done: Completion<Reply>) -> std::result::Result<AccountQueryReceipt, Failure> {
    match done.await? {
        Reply::AccountQuery(value) => Ok(*value),
        _ => Err(Failure::record(Error::Schema, "account_query_reply")),
    }
}

impl Worker {
    async fn query_plugin(&self, input: &ResolveAccount) -> Result<PluginHandle> {
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        let plugin = self
            .plugins
            .lock()
            .await
            .get(&input.provider_id)
            .map(|value| value.handle.clone())
            .ok_or(Error::NotFound)?;
        let manifest = plugin.manifest();
        if manifest.plugin_id != input.provider_id || manifest.artifact != input.expected_artifact {
            return Err(Error::Conflict);
        }
        if !manifest.capabilities.iter().any(|value| value == "resolve") {
            return Err(Error::Invalid("provider Resolve capability required"));
        }
        Ok(plugin)
    }

    pub(super) async fn resolve_account(
        &self,
        input: ResolveAccount,
    ) -> Result<AccountQueryReceipt> {
        input.validate()?;
        let plugin = self.query_plugin(&input).await?;
        let account = input.account_id.to_string();
        let before = self
            .store
            .credential_snapshot(&account, &input.provider_id)
            .await?;
        let credentials = store::json_context(&before.payload)?;
        if credentials.is_empty() {
            return Err(Error::Invalid("account query requires stored credentials"));
        }
        let attempt = Attempt::new(input.command_id.to_string(), 1)?;
        // Acquisition can be cancelled, but an admitted route must outlive
        // the SDK call's cancellation cleanup. Linking it to self.cancel would
        // let RouteRuntime reap the route before Host finishes draining.
        let (context, permit) = {
            let route_stop = CancellationToken::new();
            let acquiring = self.route_context(
                &input.provider_id,
                credentials,
                &input.route,
                attempt.invocation(),
                route_stop.clone(),
            );
            tokio::pin!(acquiring);
            tokio::select! { biased;
                _ = self.cancel.cancelled() => {
                    route_stop.cancel();
                    return match acquiring.await {
                        Ok((_, permit)) => Error::combine(
                            Err(Error::Closed), permit.release().await.map_err(Error::from)),
                        Err(error) => Err(error),
                    };
                }
                result = &mut acquiring => result?,
            }
        };
        let result = async {
            // Waiting for a route cannot authorize a superseded generation.
            let ready = self
                .store
                .credential_snapshot(&account, &input.provider_id)
                .await?;
            if before != ready {
                return Err(Error::Conflict);
            }
            self.query_plugin(&input).await?;
            let response = self
                .call(
                    &attempt,
                    &permit,
                    plugin.resolve(
                        &attempt,
                        weft_plugin_sdk::ResolveRequest {
                            target: input.target.clone(),
                            context,
                            ..Default::default()
                        },
                        Duration::from_secs(30),
                    ),
                )
                .await?;
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            let after = self
                .store
                .credential_snapshot(&account, &input.provider_id)
                .await?;
            if before != after {
                return Err(Error::Conflict);
            }
            self.query_plugin(&input).await?;
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            Ok(AccountQueryReceipt {
                command_id: input.command_id,
                account_revision: before.account_revision,
                credential_revision: before.credential_revision,
                provider_id: input.provider_id,
                artifact: input.expected_artifact,
                target: response
                    .target
                    .into_option()
                    .ok_or(Error::Invalid("resolved target missing"))?,
            })
        }
        .await;
        // Host Resolve finishes its original Cancel/Observe before returning.
        // Retain the permit through that drain and the credential postcheck.
        Error::combine(result, permit.release().await.map_err(Error::from))
    }
}
