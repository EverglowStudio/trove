use super::*;
use sea_orm::PaginatorTrait;

impl ManagementStore {
    pub(crate) async fn external_select(
        &self,
        input: SelectOperation,
        descriptor: wire::Descriptor,
    ) -> Result<OperationReceipt> {
        descriptor.validate().map_err(invalid)?;
        let request = wire::QuoteRequest {
            execution: input.execution.clone(),
            operation: input.operation.clone(),
            operation_revision: 2,
            selection: input.selection.clone(),
            previous_confirmation: None,
        };
        wire::validate_request(&wire::Request::Quote(request), &descriptor).map_err(invalid)?;
        wire::encode_bounded(&input, wire::MAX_MATERIAL_BYTES).map_err(invalid)?;
        let input_digest = digest(&input)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if !claim(
                &tx,
                &self.node_id,
                input.command_id,
                input.operation.id,
                "select",
                input_digest,
            )
            .await?
            {
                let row = own(self, &tx, input.operation.id).await?;
                return finish_command(&tx, input.command_id, &row).await;
            }
            if operation::Entity::find_by_id(input.operation.id.to_string())
                .one(&tx)
                .await?
                .is_some()
            {
                return Err(Error::Conflict);
            }
            if operation::Entity::find().count(&tx).await? >= facts::MAX_OPERATIONS {
                return Err(Error::Capacity);
            }
            let b = &input.execution.binding;
            if b.node_id != self.node_id
                || input.operation.key != input.selection.selected
                || input.operation.key.format != b.identity_format
            {
                return Err(Error::Conflict);
            }
            let owner = selection_delegated_owner(&input.selection, &b.provider.provider_id)?;
            // The originating provider's typed selection is an observation,
            // never payment authority. Its local owners must still exist.
            let origin = &input.selection.origin;
            let origin_source = store::read(&tx, "source", &origin.source.id.to_string()).await?;
            let origin_account =
                store::read(&tx, "account", &origin.account.id.to_string()).await?;
            if origin_source.revision != origin.source.revision
                || origin_account.revision != origin.account.revision
            {
                return Err(Error::Conflict);
            }
            match (origin_source.value, origin_account.value) {
                (
                    Some(crate::api::record::Value::Source(source)),
                    Some(crate::api::record::Value::Account(account)),
                ) if source.enabled
                    && account.enabled
                    && owner
                        .as_ref()
                        .and_then(|value| value.source_key.as_ref())
                        .is_none_or(|key| key == &source.remote_id)
                    && source.provider == origin.provider.provider_id
                    && account.provider == origin.provider.provider_id
                    && source.workspace_id == b.workspace_id => {}
                _ => return Err(Error::Conflict),
            }
            let credentials = self
                .credential_snapshot_in(&tx, &b.account.id.to_string(), &b.provider.provider_id)
                .await?;
            let positive = |v: u64| {
                i64::try_from(v)
                    .ok()
                    .filter(|v| *v > 0 && *v < i64::MAX)
                    .ok_or(Error::Capacity)
            };
            let mut row = operation::Model {
                id: input.operation.id.to_string(),
                node_id: b.node_id.clone(),
                workspace_id: b.workspace_id.clone(),
                source_id: b.source.id.to_string(),
                source_revision: positive(b.source.revision)?,
                account_id: b.account.id.to_string(),
                account_revision: positive(b.account.revision)?,
                credential_revision: positive(b.credential_revision)?,
                remote_account_id: b
                    .remote_account
                    .as_ref()
                    .ok_or(Error::Conflict)?
                    .reference
                    .key
                    .clone(),
                credential_digest: hex(wire::digest_bytes(&credentials.payload)),
                provider: b.provider.provider_id.clone(),
                artifact: b.provider.artifact.clone(),
                capability: "external_operation".into(),
                identity_format: input.operation.key.format.name.clone(),
                identity_version: i32::try_from(input.operation.key.format.version)
                    .map_err(|_| Error::Capacity)?,
                source_key: input.operation.key.key.clone(),
                guard_key: String::new(),
                selection_format: input.selection.material.format.name.clone(),
                selection_version: i32::try_from(input.selection.material.format.version)
                    .map_err(|_| Error::Capacity)?,
                selection_digest: hex(digest(&input.selection)?),
                selection: encode(&input.selection)?,
                execution: encode(&input.execution)?,
                descriptor: encode(&descriptor)?,
                revision: 1,
                phase: "selected".into(),
                quote_revision: None,
                quote_digest: None,
                request_digest: None,
                quote: None,
                confirmation_id: None,
                consent: None,
                consent_source: None,
                confirmed_at_ms: None,
                parent_dispatch: None,
                last_dispatch: None,
                reference: None,
                observation: None,
                publication: None,
                cancel_requested: false,
                locally_drained: true,
            };
            row.guard_key = facts::guard_key(&row);
            executing(self, &tx, &row).await?;
            validate_row(&row)?;
            operation::Entity::insert(row.clone().into_active_model())
                .exec_without_returning(&tx)
                .await?;
            finish_command(&tx, input.command_id, &row).await
        }
        .await;
        store::finish(tx, result).await
    }
}
