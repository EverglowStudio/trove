//! Capability-neutral work inside the original Management admission and owner.
mod auto_cancel;
mod inventory;
mod publication;
mod query;
mod session;
#[cfg(test)]
mod tests;

use super::*;
use crate::external::{api::*, codec::*, entities::operation};
use trove_integration_protocol as wire;
use trove_integration_sdk::{CallError, Client};
use uuid::Uuid;
use weft_plugin_host::Attempt;
use weft_route::{AcquireRoute, RoutePermit, RouteSelection};

#[derive(Clone)]
enum Reply {
    AccountInventory(Box<std::result::Result<crate::account_inventory::Reply, Failure>>),
    InventoryPull(Box<Result<crate::account_inventory::Reply>>),
    AccountQuery(Box<crate::query::AccountQueryReceipt>),
    PageMetadata(Box<crate::query::PageMetadataReceipt>),
    Session(Box<crate::session::SessionReceipt>),
    Operation(Box<OperationReceipt>),
    Operations(Operations),
}

#[derive(Clone)]
struct Active {
    inventory_pull: bool,
    account_query: bool,
    page_metadata_query: bool,
    session: bool,
    operation: Option<Uuid>,
    digest: wire::Digest,
    cancel: CancellationToken,
    done: Completion<Reply>,
}

#[derive(Default)]
pub(super) struct ExternalAdmission {
    active: BTreeMap<Uuid, Active>,
}

impl ExternalAdmission {
    pub(super) fn running(&self) -> usize {
        self.active
            .values()
            .filter(|value| value.done.completed().is_none())
            .count()
    }
}

#[derive(Clone)]
struct Worker {
    owner: std::sync::Weak<Management>,
    platform: Arc<Store>,
    download_admission: Option<DownloadAdmission>,
    scratch_admission: Option<Arc<ScratchAdmission>>,
    store: ManagementStore,
    ingest: Arc<IngestRuntime>,
    plugins: RegisteredPlugins,
    registry: PluginRegistry,
    routes: Option<Arc<RouteRuntime>>,
    projection_locks: Arc<Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    shutdown: CancellationToken,
    cancel: CancellationToken,
}

impl Worker {
    fn projection_lock(&self, workspace_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.projection_locks
            .lock()
            .expect("management projection locks")
            .entry(workspace_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

enum Command {
    AccountInventory(Box<crate::account_inventory::Action>),
    InventoryPull(Box<crate::account_inventory::Action>),
    ResolveAccount(Box<crate::query::ResolveAccount>),
    PageMetadata(Box<crate::query::PageMetadataQuery>),
    Session(Box<crate::session::InspectSession>),
    Select(Box<SelectOperation>),
    Quote(QuoteOperation),
    Confirm(ConfirmOperation),
    Dispatch(DispatchOperation),
    Inspect(InspectOperation),
    Publish(PublishOperation),
    Cancel(CancelOperation, Vec<Completion<Reply>>),
    Get(Uuid),
    List(OperationPage),
}

impl Command {
    fn allowed_during_drain(&self) -> bool {
        use crate::account_inventory::Action;
        match self {
            // Only the scheduler can construct InventoryPull. Its original
            // admission spans the claim, refresh, apply and settlement.
            Self::InventoryPull(_) | Self::Cancel(..) | Self::Get(_) | Self::List(_) => true,
            Self::AccountInventory(action) => matches!(
                action.as_ref(),
                Action::GetBatch { .. }
                    | Action::GetRule { .. }
                    | Action::ListAssociations { .. }
                    | Action::List { .. }
                    | Action::GetCancellation { .. }
                    | Action::ListAutoCancels { .. }
                    | Action::RevokeAutoCancel { .. }
            ),
            _ => false,
        }
    }
}

fn call_error(error: CallError) -> Error {
    Error::IntegrationCall(Arc::new(error))
}

impl Management {
    fn external_admit(
        &self,
        id: Uuid,
        operation: Option<Uuid>,
        digest: wire::Digest,
        mut command: Command,
    ) -> Result<Completion<Reply>> {
        if id.is_nil() {
            return Err(Error::Invalid("external command identity"));
        }
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        let inventory_pull = matches!(&command, Command::InventoryPull(_));
        let account_query = matches!(&command, Command::ResolveAccount(_));
        let page_metadata_query = matches!(&command, Command::PageMetadata(_));
        let session = matches!(&command, Command::Session(_));
        if let Some(previous) = admission.external.active.get(&id) {
            if previous.digest != digest
                || previous.inventory_pull != inventory_pull
                || previous.operation != operation
                || previous.session != session
                || previous.account_query != account_query
                || previous.page_metadata_query != page_metadata_query
            {
                return Err(Error::Conflict);
            }
            if !matches!(&command, Command::Publish(_)) || previous.done.completed().is_none() {
                return Ok(previous.done.clone());
            }
            // Explicit Publish may resume the same original weft-ingest command after
            // an interrupted local attempt. Paid Dispatch never uses this path.
        }
        if !command.allowed_during_drain() {
            admission.require_open()?;
        }
        let active = &mut admission.external.active;
        active.retain(|_, value| value.done.completed().is_none());
        if active.len() >= 128 {
            return Err(Error::Capacity);
        }
        if let Command::Cancel(_, peers) = &mut command {
            for value in active.values().filter(|v| v.operation == operation) {
                value.cancel.cancel();
                peers.push(value.done.clone());
            }
        }
        let cancel = self.stop.child_token();
        let worker = Worker {
            owner: self.self_weak(),
            platform: self.platform.clone(),
            download_admission: self.download_admission.clone(),
            scratch_admission: self.scratch_admission.clone(),
            store: self.store.clone(),
            ingest: self.ingest.clone(),
            plugins: self.plugins.clone(),
            registry: self.registry.clone(),
            routes: self.routes_runtime().cloned(),
            projection_locks: self.projection_locks.clone(),
            shutdown: self.current_active_token(),
            cancel: cancel.clone(),
        };
        // No pool wait, descriptor call, route acquisition or credential read
        // happens before admission. Observer cancellation cannot drop this work.
        let done = match command {
            // Keep the inventory poll frame independent of the external
            // delivery state machine while sharing admission and drainage.
            Command::AccountInventory(action) | Command::InventoryPull(action) => owned(
                async move {
                    let value = Box::pin(worker.account_inventory(id, digest, *action)).await;
                    // The scheduler records the typed cause once with its claim and retry context.
                    if inventory_pull {
                        return Ok(Reply::InventoryPull(Box::new(value)));
                    }
                    let value = value.map_err(|error| Failure::record(error, "account_inventory"));
                    Ok(Reply::AccountInventory(Box::new(value)))
                },
                "external_operation",
                &self.logging,
                self.failures.clone(),
            ),
            command => owned(
                worker.run(command, id, digest),
                "external_operation",
                &self.logging,
                self.failures.clone(),
            ),
        };
        active.insert(
            id,
            Active {
                inventory_pull,
                account_query,
                page_metadata_query,
                session,
                operation,
                digest,
                cancel,
                done: done.clone(),
            },
        );
        Ok(done)
    }

    async fn external_receipt(
        &self,
        id: Uuid,
        operation: Uuid,
        digest: wire::Digest,
        command: Command,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let done = self
            .external_admit(id, Some(operation), digest, command)
            .map_err(|e| Failure::record(e, "external_admission"))?;
        match done.await? {
            Reply::Operation(value) => Ok(*value),
            _ => Err(Failure::record(Error::Schema, "external_reply")),
        }
    }

    pub async fn select_operation(
        &self,
        input: SelectOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        if !input.execution.binding.is_one_time_source() {
            return Err(Failure::record(
                Error::Invalid("external operation requires a one-time source"),
                "external_input",
            ));
        }
        let digest = digest(&input).map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation.id,
            digest,
            Command::Select(Box::new(input)),
        )
        .await
    }
    pub async fn quote_operation(
        &self,
        input: QuoteOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let digest = control_digest(
            "quote",
            input.command_id,
            input.operation_id,
            input.expected_revision,
            &input.route,
            &input.context,
            &(),
        )
        .map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation_id,
            digest,
            Command::Quote(input),
        )
        .await
    }
    pub async fn confirm_operation(
        &self,
        input: ConfirmOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let digest = digest(&input).map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation_id,
            digest,
            Command::Confirm(input),
        )
        .await
    }
    pub async fn dispatch_operation(
        &self,
        input: DispatchOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let digest = control_digest(
            "dispatch",
            input.command_id,
            input.operation_id,
            input.expected_revision,
            &input.route,
            &input.context,
            &input.confirmation_id,
        )
        .map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation_id,
            digest,
            Command::Dispatch(input),
        )
        .await
    }
    pub async fn inspect_operation(
        &self,
        input: InspectOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let digest = control_digest(
            "inspect",
            input.command_id,
            input.operation_id,
            input.expected_revision,
            &input.route,
            &input.context,
            &(),
        )
        .map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation_id,
            digest,
            Command::Inspect(input),
        )
        .await
    }
    pub async fn publish_operation(
        &self,
        input: PublishOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let digest = control_digest(
            "publish",
            input.command_id,
            input.operation_id,
            input.expected_revision,
            &input.route,
            &input.context,
            &(
                &input.ready_digest,
                &input.publication_scope,
                &input.parent_item_id,
                &input.name,
                input.max_file_bytes,
            ),
        )
        .map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation_id,
            digest,
            Command::Publish(input),
        )
        .await
    }
    pub async fn cancel_operation(
        &self,
        input: CancelOperation,
    ) -> std::result::Result<OperationReceipt, Failure> {
        let digest = digest(&input).map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(
            input.command_id,
            input.operation_id,
            digest,
            Command::Cancel(input, Vec::new()),
        )
        .await
    }
    pub async fn get_operation(&self, id: Uuid) -> std::result::Result<OperationReceipt, Failure> {
        let digest = digest(&id).map_err(|e| Failure::record(e, "external_input"))?;
        self.external_receipt(Uuid::now_v7(), id, digest, Command::Get(id))
            .await
    }
    pub async fn list_operations(
        &self,
        page: OperationPage,
    ) -> std::result::Result<Operations, Failure> {
        let digest = digest(&page).map_err(|e| Failure::record(e, "external_input"))?;
        let done = self
            .external_admit(Uuid::now_v7(), None, digest, Command::List(page))
            .map_err(|e| Failure::record(e, "external_admission"))?;
        match done.await? {
            Reply::Operations(value) => Ok(value),
            _ => Err(Failure::record(Error::Schema, "external_reply")),
        }
    }

    pub(super) async fn close_external(&self) {
        let pending = {
            let admission = self.admission.lock().expect("management admission");
            admission
                .external
                .active
                .values()
                .map(|value| {
                    value.cancel.cancel();
                    value.done.clone()
                })
                .collect::<Vec<_>>()
        };
        for done in pending {
            if let Err(error) = done.await
                && !storage_exhausted(&error.cause)
            {
                self.failures
                    .lock()
                    .expect("management failure")
                    .retain(error, None);
            }
        }
    }
}

fn control_digest(
    kind: &str,
    id: Uuid,
    operation: Uuid,
    revision: u64,
    route: &RouteChoice,
    context: &[u8],
    extra: &impl serde::Serialize,
) -> Result<wire::Digest> {
    if context.len() > store::MAX_CONTEXT_BYTES {
        return Err(Error::Capacity);
    }
    digest(&(
        kind,
        id,
        operation,
        revision,
        store::encode(route)?,
        wire::digest_bytes(context),
        extra,
    ))
}

impl Worker {
    async fn run(self, command: Command, id: Uuid, input_digest: wire::Digest) -> Result<Reply> {
        let result = match command {
            Command::AccountInventory(_) | Command::InventoryPull(_) => return Err(Error::Schema),
            Command::ResolveAccount(input) => {
                return self
                    .resolve_account(*input)
                    .await
                    .map(Box::new)
                    .map(Reply::AccountQuery);
            }
            Command::PageMetadata(input) => {
                return self
                    .query_page_metadata(*input)
                    .await
                    .map(Box::new)
                    .map(Reply::PageMetadata);
            }
            Command::Session(input) => {
                return self
                    .inspect_session(*input)
                    .await
                    .map(Box::new)
                    .map(Reply::Session);
            }
            Command::Get(id) => {
                return self
                    .store
                    .get_operation(id)
                    .await
                    .map(Box::new)
                    .map(Reply::Operation);
            }
            Command::List(page) => {
                return self
                    .store
                    .list_operations(page)
                    .await
                    .map(Reply::Operations);
            }
            Command::Select(input) => {
                let client = self
                    .client(&input.execution.binding.provider.provider_id)
                    .await?;
                self.store
                    .external_select(*input, client.descriptor().clone())
                    .await
            }
            Command::Confirm(input) => self.store.external_confirm(input).await,
            Command::Cancel(input, peers) => {
                if !self
                    .store
                    .external_claim(id, input.operation_id, "cancel", input_digest)
                    .await?
                {
                    return self
                        .store
                        .external_command(id)
                        .await
                        .map(Box::new)
                        .map(Reply::Operation);
                }
                let cancelled = self.store.external_cancel(&input).await;
                // Do not abandon an admitted dispatch even if this cancel's
                // revision lost a race. The original worker retains first cause.
                for peer in peers {
                    let _ = peer.await;
                }
                cancelled?;
                self.store.external_complete(id, input.operation_id).await
            }
            Command::Quote(input) => {
                if !self
                    .store
                    .external_claim(id, input.operation_id, "quote", input_digest)
                    .await?
                {
                    return self
                        .store
                        .external_command(id)
                        .await
                        .map(Box::new)
                        .map(Reply::Operation);
                }
                let request = self.store.external_quote_plan(&input).await?;
                let row = self.store.external_plan(input.operation_id).await?;
                let client = self
                    .bound_client(&row.provider, Some(&row.artifact))
                    .await?;
                self.descriptor(&row, &client)?;
                let attempt = Attempt::new(input.command_id.to_string(), 1)?;
                let (context, permit) = self
                    .prepare(
                        &row,
                        &input.route,
                        &input.context,
                        attempt.invocation(),
                        self.cancel.clone(),
                    )
                    .await?;
                let result = self
                    .call(
                        &attempt,
                        &permit,
                        client.quote(&attempt, request.clone(), context, Duration::from_secs(30)),
                    )
                    .await;
                let release = permit.release().await.map_err(Error::from);
                let pause = self.account_failure(&row, &result).await;
                let response = Error::combine(Error::combine(result, pause), release)?;
                self.store.external_quoted(&input, &request, response).await
            }
            Command::Dispatch(input) => self.dispatch(input).await,
            Command::Inspect(input) => {
                if !self
                    .store
                    .external_claim(id, input.operation_id, "inspect", input_digest)
                    .await?
                {
                    return self
                        .store
                        .external_command(id)
                        .await
                        .map(Box::new)
                        .map(Reply::Operation);
                }
                let request = self.store.external_inspect_plan(&input).await?;
                let row = self.store.external_plan(input.operation_id).await?;
                let client = self
                    .bound_client(&row.provider, Some(&row.artifact))
                    .await?;
                self.descriptor(&row, &client)?;
                let attempt = Attempt::new(input.command_id.to_string(), 1)?;
                let (context, permit) = self
                    .prepare(
                        &row,
                        &input.route,
                        &input.context,
                        attempt.invocation(),
                        self.cancel.clone(),
                    )
                    .await?;
                let result = self
                    .call(
                        &attempt,
                        &permit,
                        client.inspect_external(
                            &attempt,
                            request,
                            context,
                            Duration::from_secs(30),
                        ),
                    )
                    .await;
                let release = permit.release().await.map_err(Error::from);
                let pause = self.account_failure(&row, &result).await;
                let response = Error::combine(Error::combine(result, pause), release)?;
                self.store.external_inspected(&input, response).await
            }
            Command::Publish(input) => self.publish(input, input_digest).await,
        }?;
        Ok(Reply::Operation(Box::new(result)))
    }

    async fn client(&self, provider: &str) -> Result<Client> {
        self.bound_client(provider, None).await
    }

    async fn bound_client(&self, provider: &str, artifact: Option<&str>) -> Result<Client> {
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        if let Some(artifact) = artifact
            && let Some(owner) = self.owner.upgrade()
            && self
                .plugins
                .lock()
                .await
                .version(provider, artifact)
                .is_none()
        {
            owner
                .ensure_plugin_generation(provider, artifact, store::BUILTIN)
                .await?;
        }
        let (handle, _) = self.registry.resolve(provider, artifact).await?;
        let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
        super::operations::bind_operation_provider(&handle.manifest().plugin_id);
        let pending = Client::attach(handle, &attempt, Duration::from_secs(30));
        tokio::pin!(pending);
        tokio::select! { biased;
            _ = self.cancel.cancelled() => { attempt.cancel(); pending.await.map_err(call_error) }
            value = &mut pending => value.map_err(call_error),
        }
    }
    fn descriptor(&self, row: &operation::Model, client: &Client) -> Result<()> {
        if decode::<wire::Descriptor>(&row.descriptor)? != *client.descriptor() {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    async fn prepare(
        &self,
        row: &operation::Model,
        choice: &RouteChoice,
        additional: &[u8],
        invocation: weft_plugin_sdk::Invocation,
        stop: CancellationToken,
    ) -> Result<(Vec<u8>, RoutePermit)> {
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        let bytes = self
            .store
            .external_credentials(Uuid::parse_str(&row.id).map_err(|_| Error::Schema)?)
            .await?;
        let delay = self
            .store
            .external_gate(&row.account_id, row.credential_revision as u64, 0)
            .await?;
        if delay > 0 {
            tokio::select! { biased;
                _ = stop.cancelled() => return Err(Error::Closed),
                _ = tokio::time::sleep(Duration::from_millis(delay)) => {}
            }
        }
        let mut context = store::json_context(&bytes)?;
        if !additional.is_empty() {
            for (key, value) in store::json_context(additional)? {
                if context.insert(key, value).is_some() {
                    return Err(Error::Invalid("call context overrides credentials"));
                }
            }
        }
        self.route_context(&row.provider, context, choice, invocation, stop)
            .await
    }

    async fn route_context(
        &self,
        provider: &str,
        mut context: serde_json::Map<String, serde_json::Value>,
        choice: &RouteChoice,
        invocation: weft_plugin_sdk::Invocation,
        stop: CancellationToken,
    ) -> Result<(Vec<u8>, RoutePermit)> {
        if context.contains_key("route") {
            return Err(Error::Invalid("route is host owned"));
        }
        let selection = match choice.selection.as_ref() {
            Some(route_choice::Selection::Direct(true)) => RouteSelection::Direct,
            Some(route_choice::Selection::Node(id)) => RouteSelection::Node(id.clone()),
            Some(route_choice::Selection::Pool(id)) => RouteSelection::Pool(id.clone()),
            _ => return Err(Error::Invalid("explicit network route required")),
        };
        let routes = self
            .routes
            .as_ref()
            .ok_or(Error::Invalid("route runtime is not attached"))?;
        let permit = routes
            .acquire(
                AcquireRoute {
                    plugin_id: provider.into(),
                    request_id: invocation.request_id,
                    attempt: invocation.attempt,
                    selection,
                },
                stop,
            )
            .await?;
        // The original common RouteLease is passed intact. Only the plugin
        // interprets its own Browser context; no site JSON is constructed here.
        let result = (|| {
            context.insert(
                "route".into(),
                serde_json::to_value(permit.lease()).map_err(|_| Error::Schema)?,
            );
            wire::encode_bounded(&context, store::MAX_CONTEXT_BYTES).map_err(invalid)
        })();
        match result {
            Ok(bytes) => Ok((bytes, permit)),
            Err(error) => Error::combine(Err(error), permit.release().await.map_err(Error::from)),
        }
    }

    async fn call<T, E: Into<Error>>(
        &self,
        attempt: &Attempt,
        permit: &RoutePermit,
        future: impl Future<Output = std::result::Result<T, E>>,
    ) -> Result<T> {
        let revoked = permit.cancellation();
        tokio::pin!(future);
        tokio::select! { biased;
            _ = self.cancel.cancelled() => { attempt.cancel(); future.await.map_err(Into::into) }
            _ = revoked.cancelled() => { attempt.cancel(); future.await.map_err(Into::into) }
            value = &mut future => value.map_err(Into::into),
        }
    }

    async fn account_failure<T>(&self, row: &operation::Model, result: &Result<T>) -> Result<()> {
        if let Err(Error::IntegrationCall(error)) = result
            && let trove_integration_sdk::CallFailure::Transport(error) = &error.source
        {
            // Borrow the call cause for classification; leave the original
            // result and its cleanup failure intact for the caller.
            let mut cause = error;
            while let weft_plugin_host::Error::CallCleanup { cause: primary, .. }
            | weft_plugin_host::Error::CallObservation { cause: primary, .. } = cause
            {
                cause = primary.as_ref();
            }
            if let weft_plugin_host::Error::Rpc(error) = cause
                && error.code == connectrpc::ErrorCode::Unauthenticated
            {
                self.store
                    .external_pause(&row.account_id, row.credential_revision as u64, true, None)
                    .await?;
            }
        }
        Ok(())
    }

    async fn dispatch(&self, input: DispatchOperation) -> Result<OperationReceipt> {
        let input_digest = control_digest(
            "dispatch",
            input.command_id,
            input.operation_id,
            input.expected_revision,
            &input.route,
            &input.context,
            &input.confirmation_id,
        )?;
        if !self
            .store
            .external_claim(
                input.command_id,
                input.operation_id,
                "dispatch",
                input_digest,
            )
            .await?
        {
            return self.store.external_command(input.command_id).await;
        }
        let row = self.store.external_plan(input.operation_id).await?;
        let client = self
            .bound_client(&row.provider, Some(&row.artifact))
            .await?;
        self.descriptor(&row, &client)?;
        let attempt = Attempt::new(input.command_id.to_string(), 1)?;
        let (context, permit) = self
            .prepare(
                &row,
                &input.route,
                &input.context,
                attempt.invocation(),
                self.cancel.clone(),
            )
            .await?;
        let prepared = async {
            if self.cancel.is_cancelled() {
                return Err(Error::Closed);
            }
            let request = self.store.external_fence(&input).await?;
            // Anything after a committed fence is uncertain unless the one
            // original provider call returns a validated typed fact.
            let called = self
                .call(
                    &attempt,
                    &permit,
                    client.dispatch(&attempt, request, context, Duration::from_secs(30)),
                )
                .await;
            match called {
                Ok(value) => {
                    self.store
                        .external_dispatched(input.command_id, Some(value))
                        .await
                }
                Err(error) => {
                    let saved = self.store.external_dispatched(input.command_id, None).await;
                    Error::combine(Err(error), saved.map(|_| ()))
                }
            }
        }
        .await;
        Error::combine(prepared, permit.release().await.map_err(Error::from))
    }
}
