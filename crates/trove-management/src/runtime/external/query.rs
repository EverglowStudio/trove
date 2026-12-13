//! Read-only queries share the existing external admission, owned call and close.
use super::*;
use crate::query::{
    AccountQueryReceipt, PageMetadataQuery, PageMetadataReceipt, ResolveAccount,
    decode_page_metadata, page_metadata_error,
};
use tokio::time::{Instant, sleep_until, timeout_at};
use trove_browser_contract::metadata::{ACTION, PageMetadataRequest};

impl Management {
    pub async fn query_page_metadata(
        &self,
        input: PageMetadataQuery,
    ) -> std::result::Result<PageMetadataReceipt, Failure> {
        let admit = || {
            input.validate()?;
            let fingerprint = digest(&(
                "page_metadata_query",
                input.command_id,
                &input.provider_id,
                &input.expected_artifact,
                &input.url,
                &input.route,
            ))?;
            self.external_admit(
                input.command_id,
                None,
                fingerprint,
                Command::PageMetadata(Box::new(input)),
            )
        };
        page_metadata_reply(
            admit().map_err(|e| Failure::record(e, "page_metadata_query_admission"))?,
        )
        .await
    }

    /// Cancel and await the original Completion, including SDK and route drain.
    pub async fn cancel_page_metadata_query(
        &self,
        command_id: Uuid,
    ) -> std::result::Result<PageMetadataReceipt, Failure> {
        let done = {
            let admission = self.admission.lock().expect("management admission");
            admission
                .external
                .active
                .get(&command_id)
                .filter(|value| value.page_metadata_query)
                .map(|value| {
                    value.cancel.cancel();
                    value.done.clone()
                })
        }
        .ok_or_else(|| Failure::record(Error::NotFound, "page_metadata_query_cancel"))?;
        page_metadata_reply(done).await
    }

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

async fn page_metadata_reply(
    done: Completion<Reply>,
) -> std::result::Result<PageMetadataReceipt, Failure> {
    match done.await? {
        Reply::PageMetadata(value) => Ok(*value),
        _ => Err(Failure::record(Error::Schema, "page_metadata_query_reply")),
    }
}

async fn query_reply(done: Completion<Reply>) -> std::result::Result<AccountQueryReceipt, Failure> {
    match done.await? {
        Reply::AccountQuery(value) => Ok(*value),
        _ => Err(Failure::record(Error::Schema, "account_query_reply")),
    }
}

enum QueryVersion<'a> {
    Current(&'a str, &'a str),
    Admitted(&'a PluginHandle),
}

impl Worker {
    async fn query_plugin(
        &self,
        version: QueryVersion<'_>,
        capability: &str,
    ) -> Result<PluginHandle> {
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        // The caller's expectation is a precondition, never a version selector.
        // Only the handle acquired before credentials and routing can pin a recheck.
        let (provider_id, expected_artifact, pinned) = match version {
            QueryVersion::Current(id, expected) => (id, expected, None),
            QueryVersion::Admitted(handle) => {
                let manifest = handle.manifest();
                let artifact = manifest.artifact.as_str();
                (manifest.plugin_id.as_str(), artifact, Some(artifact))
            }
        };
        let (plugin, _) = self
            .registry
            .resolve(provider_id, pinned)
            .await
            .map_err(|error| {
                if matches!(error, Error::NotFound) {
                    Error::Conflict
                } else {
                    error
                }
            })?;
        let manifest = plugin.manifest();
        if manifest.plugin_id != provider_id || manifest.artifact != expected_artifact {
            return Err(Error::Conflict);
        }
        crate::runtime::operations::bind_operation_provider(&manifest.plugin_id);
        if !manifest
            .capabilities
            .iter()
            .any(|value| value == capability)
        {
            return Err(if capability == "discover" {
                Error::Invalid("provider Discover capability required")
            } else {
                Error::Plugin(
                    connectrpc::ConnectError::unimplemented("provider Action capability required")
                        .into(),
                )
            });
        }
        Ok(plugin)
    }

    async fn query_route(
        &self,
        provider_id: &str,
        context: serde_json::Map<String, serde_json::Value>,
        route: &RouteChoice,
        attempt: &Attempt,
        deadline: Option<Instant>,
    ) -> Result<(Vec<u8>, RoutePermit)> {
        // Cancel acquisition, then await that same future. An admitted permit
        // must outlive the SDK's own Cancel/Observe/finish_call cleanup.
        let route_stop = CancellationToken::new();
        let acquiring = self.route_context(
            provider_id,
            context,
            route,
            attempt.invocation(),
            route_stop.clone(),
        );
        tokio::pin!(acquiring);
        let expired = async {
            match deadline {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! { biased;
            _ = self.cancel.cancelled() => {
                route_stop.cancel();
                match acquiring.await {
                    Ok((_, permit)) => Error::combine(
                        Err(Error::Closed), permit.release().await.map_err(Error::from)),
                    Err(error) => Err(error),
                }
            }
            _ = expired => {
                route_stop.cancel();
                let timeout = Err(Error::Plugin(weft_plugin_host::Error::Timeout));
                // Cancellation only signals the original acquisition. It may
                // race a grant or a release failure, both of which must drain.
                match acquiring.await {
                    Ok((_, permit)) => Error::combine(
                        timeout, permit.release().await.map_err(Error::from)),
                    Err(Error::Route(weft_route::RouteError::Cancelled)) => timeout,
                    Err(error) => Error::combine(timeout, Err(error)),
                }
            }
            result = &mut acquiring => result,
        }
    }

    pub(super) async fn query_page_metadata(
        &self,
        input: PageMetadataQuery,
    ) -> Result<PageMetadataReceipt> {
        let deadline = Instant::now() + Duration::from_secs(30);
        input.validate()?;
        let plugin = timeout_at(
            deadline,
            self.query_plugin(
                QueryVersion::Current(&input.provider_id, &input.expected_artifact),
                "action",
            ),
        )
        .await
        .map_err(|_| Error::Plugin(weft_plugin_host::Error::Timeout))??;
        let payload = PageMetadataRequest {
            url: input.url.clone(),
        }
        .encode()
        .map_err(page_metadata_error)?;
        let attempt = Attempt::new(input.command_id.to_string(), 1)?;
        let (context, permit) = self
            .query_route(
                &input.provider_id,
                serde_json::Map::new(),
                &input.route,
                &attempt,
                Some(deadline),
            )
            .await?;
        let result = async {
            timeout_at(
                deadline,
                self.query_plugin(QueryVersion::Admitted(&plugin), "action"),
            )
            .await
            .map_err(|_| Error::Plugin(weft_plugin_host::Error::Timeout))??;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(Error::Plugin(weft_plugin_host::Error::Timeout));
            }
            let response = self
                .call(
                    &attempt,
                    &permit,
                    plugin.action(
                        &attempt,
                        weft_plugin_sdk::ActionRequest {
                            action: ACTION.into(),
                            payload,
                            context,
                            ..Default::default()
                        },
                        // Route queueing and the SDK call consume one budget.
                        // The owned SDK future still drains after its timeout.
                        remaining,
                    ),
                )
                .await?;
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            let metadata = decode_page_metadata(&response.payload)?;
            self.query_plugin(QueryVersion::Admitted(&plugin), "action")
                .await?;
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            Ok(PageMetadataReceipt {
                command_id: input.command_id,
                provider_id: input.provider_id,
                artifact: input.expected_artifact,
                node_id: self.store.node_id.clone(),
                route_node_id: permit.lease().node_id.clone(),
                metadata,
            })
        }
        .await;
        Error::combine(result, permit.release().await.map_err(Error::from))
    }

    pub(super) async fn resolve_account(
        &self,
        input: ResolveAccount,
    ) -> Result<AccountQueryReceipt> {
        input.validate()?;
        let plugin = self
            .query_plugin(
                QueryVersion::Current(&input.provider_id, &input.expected_artifact),
                "discover",
            )
            .await?;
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
        let (context, permit) = self
            .query_route(
                &input.provider_id,
                credentials,
                &input.route,
                &attempt,
                None,
            )
            .await?;
        let result = async {
            // Waiting for a route cannot authorize a superseded generation.
            let ready = self
                .store
                .credential_snapshot(&account, &input.provider_id)
                .await?;
            if before != ready {
                return Err(Error::Conflict);
            }
            self.query_plugin(QueryVersion::Admitted(&plugin), "discover")
                .await?;
            let target = self
                .call(
                    &attempt,
                    &permit,
                    plugin.describe(
                        &attempt,
                        weft_plugin_sdk::DiscoverRequest {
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
            self.query_plugin(QueryVersion::Admitted(&plugin), "discover")
                .await?;
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            Ok(AccountQueryReceipt {
                command_id: input.command_id,
                account_revision: before.account_revision,
                credential_revision: before.credential_revision,
                provider_id: input.provider_id,
                artifact: input.expected_artifact,
                target,
            })
        }
        .await;
        // Host discovery drains the describe-only stream before returning.
        // Retain the permit through that drain and the credential postcheck.
        Error::combine(result, permit.release().await.map_err(Error::from))
    }
}
