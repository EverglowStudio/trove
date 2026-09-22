use super::*;

async fn previous(
    db: &impl ConnectionTrait,
    row: &operation::Model,
) -> Result<Option<wire::NeedConfirmReceipt>> {
    let id = if row.phase == "need_confirm" {
        row.last_dispatch.as_ref()
    } else {
        row.parent_dispatch.as_ref()
    };
    let Some(id) = id else {
        return Ok(None);
    };
    let saved = entities::dispatch::Entity::find_by_id(id.clone())
        .one(db)
        .await?
        .ok_or(Error::Schema)?;
    let response: wire::DispatchResponse = decode(saved.outcome.as_deref().ok_or(Error::Schema)?)?;
    let wire::DispatchOutcome::NeedConfirm { receipt } = response.outcome else {
        return Err(Error::Schema);
    };
    Ok(Some(wire::NeedConfirmReceipt {
        dispatch: response.dispatch,
        receipt,
    }))
}

impl ManagementStore {
    pub(crate) async fn external_quote_plan(
        &self,
        input: &QuoteOperation,
    ) -> Result<wire::QuoteRequest> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = own(self, &tx, input.operation_id).await?;
            executing(self, &tx, &row).await?;
            if row.cancel_requested
                || row.revision as u64 != input.expected_revision
                || !(Phase::parse(&row.phase)?.allows_new_quote() || row.phase == "need_confirm")
            {
                return Err(Error::Conflict);
            }
            let request = wire::QuoteRequest {
                execution: decode(&row.execution)?,
                operation: operation_ref(&row)?,
                operation_revision: input
                    .expected_revision
                    .checked_add(1)
                    .ok_or(Error::Capacity)?,
                selection: decode(&row.selection)?,
                previous_confirmation: previous(&tx, &row).await?,
            };
            wire::validate_request(
                &wire::Request::Quote(request.clone()),
                &decode(&row.descriptor)?,
            )
            .map_err(invalid)?;
            Ok(request)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_quoted(
        &self,
        input: &QuoteOperation,
        request: &wire::QuoteRequest,
        response: wire::QuoteResponse,
    ) -> Result<OperationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, input.operation_id).await?;
            executing(self, &tx, &row).await?;
            if row.cancel_requested
                || row.revision as u64 != input.expected_revision
                || request.execution != decode::<wire::Execution>(&row.execution)?
                || request.selection != decode::<wire::SelectedMaterial>(&row.selection)?
                || request.previous_confirmation != previous(&tx, &row).await?
            {
                return Err(Error::Conflict);
            }
            wire::validate_response(
                &wire::Request::Quote(request.clone()),
                &wire::Response::Quote(response.clone()),
                &decode(&row.descriptor)?,
            )
            .map_err(invalid)?;
            let quote = response.proposal;
            bump(&mut row)?;
            if quote.operation != operation_ref(&row)?
                || quote.operation_revision != row.revision as u64
            {
                return Err(Error::Conflict);
            }
            row.phase = "quoted".into();
            row.quote_revision = Some(row.revision);
            row.quote_digest = Some(hex(digest(&quote)?));
            row.request_digest = Some(hex(quote.request_digest));
            row.quote = Some(encode(&quote)?);
            row.consent = None;
            row.confirmation_id = None;
            row.consent_source = None;
            row.confirmed_at_ms = None;
            row.parent_dispatch = request
                .previous_confirmation
                .as_ref()
                .map(|p| p.dispatch.fence_id.to_string());
            let row = save(&tx, row).await?;
            finish_command(&tx, input.command_id, &row).await
        }
        .await;
        store::finish(tx, result).await
    }

    /// Called only by the trusted local Management command path. A selection or
    /// Quote RPC cannot manufacture this independent consent transaction.
    pub(crate) async fn external_confirm(
        &self,
        input: ConfirmOperation,
    ) -> Result<OperationReceipt> {
        if !input.accept_exact_request || input.command_id != input.consent.confirmation_id {
            return Err(Error::Invalid(
                "explicit confirmation of the exact request required",
            ));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, input.operation_id).await?;
            if !claim(
                &tx,
                &self.node_id,
                input.command_id,
                input.operation_id,
                "confirm",
                digest(&input)?,
            )
            .await?
            {
                return finish_command(&tx, input.command_id, &row).await;
            }
            executing(self, &tx, &row).await?;
            if row.phase != "quoted"
                || row.cancel_requested
                || row.consent.is_some()
                || row.revision as u64 != input.expected_revision
            {
                return Err(Error::Conflict);
            }
            let quote: wire::QuoteProposal = decode(row.quote.as_deref().ok_or(Error::Schema)?)?;
            let c = &input.consent;
            if c.operation_revision != quote.operation_revision
                || c.quote_digest != digest(&quote)?
                || c.request_digest != quote.request_digest
                || c.confirmation_digest != digest(&quote.confirmation)?
                || c.previous_confirmation != quote.previous_confirmation
            {
                return Err(Error::Conflict);
            }
            row.confirmation_id = Some(c.confirmation_id.to_string());
            row.consent = Some(encode(c)?);
            row.consent_source = Some("trusted_local_management_command".into());
            row.confirmed_at_ms = Some(facts::now_ms()?);
            bump(&mut row)?;
            let row = save(&tx, row).await?;
            finish_command(&tx, input.command_id, &row).await
        }
        .await;
        store::finish(tx, result).await
    }
}
