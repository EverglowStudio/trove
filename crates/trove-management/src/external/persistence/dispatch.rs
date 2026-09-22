use super::*;
use entities::dispatch as fence;

pub(crate) fn outcome_phase(outcome: &wire::DispatchOutcome) -> Phase {
    match outcome {
        wire::DispatchOutcome::Accepted { .. } => Phase::Accepted,
        wire::DispatchOutcome::NeedConfirm { .. } => Phase::NeedConfirm,
        wire::DispatchOutcome::Rejected { .. } => Phase::Rejected,
        wire::DispatchOutcome::NotSent { .. } => Phase::NotSent,
        wire::DispatchOutcome::Unknown { .. } => Phase::Unknown,
    }
}

impl ManagementStore {
    /// The returned request is one in-memory dispatch right. Reloading a fence
    /// or repeating its command can only read it, never recreate that right.
    pub(crate) async fn external_fence(
        &self,
        input: &DispatchOperation,
    ) -> Result<wire::DispatchRequest> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, input.operation_id).await?;
            executing(self, &tx, &row).await?;
            if row.phase != "quoted"
                || row.cancel_requested
                || row.revision as u64 != input.expected_revision
                || row.confirmation_id.as_deref()
                    != Some(input.confirmation_id.to_string().as_str())
            {
                return Err(Error::Conflict);
            }
            let command = command::Entity::find_by_id(input.command_id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            if command.operation_id != row.id
                || command.node_id != row.node_id
                || command.kind != "dispatch"
                || command.result.is_some()
                || fence::Entity::find_by_id(input.command_id.to_string())
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Err(Error::Conflict);
            }
            let quote: wire::QuoteProposal = decode(row.quote.as_deref().ok_or(Error::Schema)?)?;
            let consent: wire::Consent = decode(row.consent.as_deref().ok_or(Error::Conflict)?)?;
            let request = wire::DispatchRequest {
                execution: decode(&row.execution)?,
                dispatch: wire::DispatchCorrelation {
                    binding_digest: quote.binding_digest,
                    operation: operation_ref(&row)?,
                    expected_revision: input.expected_revision,
                    fence_revision: input
                        .expected_revision
                        .checked_add(1)
                        .ok_or(Error::Capacity)?,
                    fence_id: input.command_id,
                    quote_id: quote.quote_id,
                    quote_digest: digest(&quote)?,
                    request_digest: quote.request_digest,
                    consent_digest: digest(&consent)?,
                    previous_confirmation: quote.previous_confirmation,
                },
                quote,
                consent,
            };
            wire::validate_request(
                &wire::Request::Dispatch(request.clone()),
                &decode(&row.descriptor)?,
            )
            .map_err(invalid)?;
            let bytes = encode(&request)?;
            if source_guard::Entity::find_by_id(row.guard_key.clone())
                .one(&tx)
                .await?
                .is_none()
            {
                source_guard::Entity::insert(source_guard::ActiveModel {
                    key: Set(row.guard_key.clone()),
                    node_id: Set(row.node_id.clone()),
                    workspace_id: Set(row.workspace_id.clone()),
                    source_id: Set(row.source_id.clone()),
                    account_id: Set(row.account_id.clone()),
                    provider: Set(row.provider.clone()),
                    capability: Set(row.capability.clone()),
                    identity_format: Set(row.identity_format.clone()),
                    identity_version: Set(row.identity_version),
                    source_key: Set(row.source_key.clone()),
                    operation_id: Set(row.id.clone()),
                })
                .exec_without_returning(&tx)
                .await?;
            }
            fence::Entity::insert(fence::ActiveModel {
                id: Set(input.command_id.to_string()),
                node_id: Set(row.node_id.clone()),
                operation_id: Set(row.id.clone()),
                parent_id: Set(row.parent_dispatch.clone()),
                operation_revision: Set(row.revision),
                confirmation_id: Set(input.confirmation_id.to_string()),
                quote_digest: Set(hex(request.dispatch.quote_digest)),
                request_digest: Set(hex(request.dispatch.request_digest)),
                quote: Set(encode(&request.quote)?),
                request: Set(bytes),
                consent_source: Set(row.consent_source.clone().ok_or(Error::Schema)?),
                confirmed_at_ms: Set(row.confirmed_at_ms.ok_or(Error::Schema)?),
                phase: Set("dispatch_fenced".into()),
                outcome: Set(None),
                uncertainty: Set(None),
            })
            .exec_without_returning(&tx)
            .await?;
            bump(&mut row)?;
            row.phase = "dispatch_fenced".into();
            row.last_dispatch = Some(input.command_id.to_string());
            row.locally_drained = false;
            save(&tx, row).await?;
            Ok(request)
        }
        .await;
        store::finish(tx, result).await
    }

    /// Called after SDK owned finish even when the observer has disappeared.
    /// None represents lost completion, never proof of an unsent HTTP request.
    pub(crate) async fn external_dispatched(
        &self,
        id: Uuid,
        response: Option<wire::DispatchResponse>,
    ) -> Result<OperationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let dispatched = fence::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            let operation_id =
                Uuid::parse_str(&dispatched.operation_id).map_err(|_| Error::Schema)?;
            let mut row = own(self, &tx, operation_id).await?;
            if row.phase != "dispatch_fenced"
                || row.last_dispatch != Some(id.to_string())
                || dispatched.phase != "dispatch_fenced"
            {
                return Err(Error::Conflict);
            }
            let request: wire::DispatchRequest = decode(&dispatched.request)?;
            let descriptor = decode(&row.descriptor)?;
            let mut uncertainty = None;
            let response = match response {
                Some(value)
                    if wire::validate_response(
                        &wire::Request::Dispatch(request),
                        &wire::Response::Dispatch(value.clone()),
                        &descriptor,
                    )
                    .is_ok()
                        && encode(&value).is_ok() =>
                {
                    Some(value)
                }
                Some(_) => {
                    uncertainty = Some("invalid_completion".to_owned());
                    None
                }
                None => {
                    uncertainty = Some("lost_completion".to_owned());
                    None
                }
            };
            let phase = response
                .as_ref()
                .map(|v| outcome_phase(&v.outcome))
                .unwrap_or(Phase::Unknown);
            row.reference = match &response {
                Some(wire::DispatchResponse {
                    dispatch,
                    outcome: wire::DispatchOutcome::Accepted { reference, receipt },
                }) => Some(encode(&wire::AcceptedReference {
                    dispatch: dispatch.clone(),
                    reference: reference.clone(),
                    receipt_digest: digest(receipt)?,
                })?),
                _ => None,
            };
            row.phase = phase.as_str().into();
            row.locally_drained = true;
            bump(&mut row)?;
            let row = save(&tx, row).await?;
            let mut updated = dispatched.into_active_model();
            updated.phase = Set(phase.as_str().into());
            updated.outcome = Set(response.as_ref().map(encode).transpose()?);
            updated.uncertainty = Set(uncertainty);
            fence::Entity::update(updated).exec(&tx).await?;
            finish_command(&tx, id, &row).await
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_inspect_plan(
        &self,
        input: &InspectOperation,
    ) -> Result<wire::InspectExternalRequest> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = own(self, &tx, input.operation_id).await?;
            executing(self, &tx, &row).await?;
            if row.phase != "accepted" || row.revision as u64 != input.expected_revision {
                return Err(Error::Conflict);
            }
            Ok(wire::InspectExternalRequest {
                execution: decode(&row.execution)?,
                accepted: decode(row.reference.as_deref().ok_or(Error::Schema)?)?,
            })
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_inspected(
        &self,
        input: &InspectOperation,
        response: wire::InspectExternalResponse,
    ) -> Result<OperationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, input.operation_id).await?;
            executing(self, &tx, &row).await?;
            if row.phase != "accepted" || row.revision as u64 != input.expected_revision {
                return Err(Error::Conflict);
            }
            let request = wire::InspectExternalRequest {
                execution: decode(&row.execution)?,
                accepted: decode(row.reference.as_deref().ok_or(Error::Schema)?)?,
            };
            wire::validate_response(
                &wire::Request::InspectExternal(request),
                &wire::Response::InspectExternal(response.clone()),
                &decode(&row.descriptor)?,
            )
            .map_err(invalid)?;
            row.observation = Some(encode(&response)?);
            bump(&mut row)?;
            let row = save(&tx, row).await?;
            finish_command(&tx, input.command_id, &row).await
        }
        .await;
        store::finish(tx, result).await
    }
}
