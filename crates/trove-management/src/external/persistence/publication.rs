use super::*;
use weft_ingest::jobs::{JobKey, SourceTarget, SubmitJob};

impl ManagementStore {
    pub(crate) async fn external_publication_plan(
        &self,
        input: &PublishOperation,
        input_digest: wire::Digest,
        view: Option<trove_core::library::views::ProviderViewSpec>,
    ) -> Result<OperationPublication> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, input.operation_id).await?;
            let fresh = claim(
                &tx,
                &self.node_id,
                input.command_id,
                input.operation_id,
                "publish",
                input_digest,
            )
            .await?;
            if !fresh {
                let saved = command::Entity::find_by_id(input.command_id.to_string())
                    .one(&tx)
                    .await?
                    .ok_or(Error::Schema)?;
                return decode(saved.publication.as_deref().ok_or(Error::Conflict)?);
            }
            executing(self, &tx, &row).await?;
            if row.phase != "accepted"
                || row.cancel_requested
                || row.revision as u64 != input.expected_revision
            {
                return Err(Error::Conflict);
            }
            let observation: wire::InspectExternalResponse =
                decode(row.observation.as_deref().ok_or(Error::Conflict)?)?;
            let wire::InspectExternalOutcome::Ready { version: ready } = observation.outcome else {
                return Err(Error::Conflict);
            };
            if digest(&ready)? != input.ready_digest {
                return Err(Error::Conflict);
            }
            let request = SubmitJob {
                incremental: None,
                key: JobKey {
                    namespace: "trove".into(),
                    command_id: input.command_id.to_string(),
                },
                publication_scope: input.publication_scope.clone(),
                target_node: row.node_id.clone(),
                plugin_id: row.provider.clone(),
                artifact: row.artifact.clone(),
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: row.workspace_id.clone(),
                },
                parent_item_id: input.parent_item_id.clone(),
                source: ready.target.id.clone(),
                name: input.name.clone(),
                max_file_bytes: input.max_file_bytes,
                expected_root: Some(SourceTarget {
                    public_metadata: ready.target.public_metadata.clone(),
                    id: ready.target.id.clone(),
                    name: ready.target.display_name.clone(),
                    directory: ready.target.directory,
                    version: ready.target.version.clone(),
                    size: ready.target.size,
                }),
            };
            request.validate()?;
            let selection: wire::SelectedMaterial = decode(&row.selection)?;
            let owner = selection_delegated_owner(&selection, &row.provider)?;
            let plan = OperationPublication {
                request,
                ready,
                view,
                owner,
                job: None,
                proof: None,
                completed: None,
            };
            let bytes = encode(&plan)?;
            let saved = command::Entity::find_by_id(input.command_id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            let mut update = saved.into_active_model();
            update.publication = Set(Some(bytes.clone()));
            command::Entity::update(update).exec(&tx).await?;
            row.publication = Some(bytes);
            bump(&mut row)?;
            save(&tx, row).await?;
            Ok(plan)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn external_publication_saved(
        &self,
        operation_id: Uuid,
        plan: &OperationPublication,
        finished: bool,
    ) -> Result<OperationReceipt> {
        let id = Uuid::parse_str(&plan.request.key.command_id).map_err(|_| Error::Schema)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut row = own(self, &tx, operation_id).await?;
            let command = command::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::Schema)?;
            let original: OperationPublication =
                decode(command.publication.as_deref().ok_or(Error::Schema)?)?;
            if command.operation_id != row.id
                || original.request != plan.request
                || original.ready != plan.ready
            {
                return Err(Error::Conflict);
            }
            super::super::codec::validate_publication(plan, &row)?;
            if let Some(bytes) = &command.result {
                return receipt_decode(bytes);
            }
            // Both rows received the same plan bytes, including the command key.
            // A superseded command still owns its receipt, but no longer the operation.
            let current = row.publication == command.publication;
            let bytes = encode(plan)?;
            let mut updated = command.into_active_model();
            updated.publication = Set(Some(bytes.clone()));
            command::Entity::update(updated).exec(&tx).await?;
            row.publication = Some(bytes);
            if current {
                bump(&mut row)?;
                row = save(&tx, row).await?;
            }
            if finished {
                finish_command(&tx, id, &row).await
            } else {
                receipt(&row, id)
            }
        }
        .await;
        store::finish(tx, result).await
    }
}
