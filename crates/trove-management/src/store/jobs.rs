use super::{entities::binding, *};
use weft_storage::{
    items::ItemSpaceKey,
    jobs::{JobKey as DurableKey, SubmitJob},
};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct Binding {
    pub source_id: String,
    pub source_revision: u64,
    pub association_id: Option<String>,
    pub request: SubmitJob,
}
pub(super) fn publication_scope(source: &Source) -> Result<String> {
    Ok(blake3::hash(&encode(&(
        "trove.management-file.scope.v1",
        &source.id,
        &source.provider,
        &source.execution_node_id,
        "trove",
        &source.workspace_id,
    ))?)
    .to_hex()
    .to_string())
}

pub(crate) fn job_key(command_id: &str) -> Result<DurableKey> {
    uuid(command_id)?;
    Ok(DurableKey {
        namespace: "trove".into(),
        command_id: command_id.into(),
    })
}
impl ManagementStore {
    /// Freeze one product intent in a real transaction. The ingest submission
    /// follows explicitly and idempotently; an interrupted dispatch leaves this
    /// intent available for replay, never a fabricated successful ingest receipt.
    pub(crate) async fn bind_job(&self, submit: Submit) -> Result<Binding> {
        let key = job_key(&submit.command_id)?;
        uuid(&submit.source_id)?;
        text(&submit.artifact, 256)?;
        if let Some(id) = &submit.association_id {
            uuid(id)?;
        }
        let digest = blake3::hash(&encode(&submit)?).to_hex().to_string();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let source = read(&tx, "source", &submit.source_id).await?;
            let revision = source.revision;
            let Some(record::Value::Source(source)) = source.value else {
                return Err(Error::Schema);
            };
            if source.execution_node_id != self.node_id {
                return Err(Error::Conflict);
            }
            if let Some(row) = binding::Entity::find_by_id(submit.command_id.clone())
                .one(&tx)
                .await?
            {
                if row.digest != digest {
                    return Err(Error::Conflict);
                }
                let binding: Binding = decode(&row.payload)?;
                if binding.request.target_node != source.execution_node_id {
                    return Err(Error::Conflict);
                }
                return Ok(binding);
            }
            use sea_orm::PaginatorTrait;
            if binding::Entity::find().count(&tx).await? >= u64::from(weft_storage::jobs::MAX_JOBS)
            {
                return Err(Error::Capacity);
            }
            if !source.enabled {
                return Err(Error::Disabled);
            }
            if let Some(id) = &submit.association_id {
                let association = read(&tx, "association", id).await?;
                let Some(record::Value::Association(association)) = association.value else {
                    return Err(Error::Schema);
                };
                if association.source_id != source.id {
                    return Err(Error::Conflict);
                }
                let subscription = read(&tx, "subscription", &association.subscription_id).await?;
                let Some(record::Value::Subscription(subscription)) = subscription.value else {
                    return Err(Error::Schema);
                };
                if !association.enabled || !subscription.enabled {
                    return Err(Error::Disabled);
                }
            }
            let publication_scope = publication_scope(&source)?;
            let binding = Binding {
                source_id: source.id,
                source_revision: revision,
                association_id: submit.association_id,
                request: SubmitJob {
                    key,
                    publication_scope,
                    expected_root: None,
                    target_node: self.node_id.clone(),
                    plugin_id: source.provider,
                    artifact: submit.artifact,
                    space: ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: source.workspace_id,
                    },
                    parent_item_id: source.parent_item_id,
                    source: source.remote_id,
                    name: source.entry_name,
                    max_file_bytes: submit.max_file_bytes,
                },
            };
            binding.request.validate()?;
            binding::Entity::insert(binding::ActiveModel {
                command_id: Set(submit.command_id),
                digest: Set(digest),
                source_id: Set(submit.source_id),
                payload: Set(encode(&binding)?),
            })
            .exec_without_returning(&tx)
            .await?;
            Ok(binding)
        }
        .await;
        finish(tx, result).await
    }
    /// Page this product's file intents; scan/external jobs share the P12
    /// namespace but have their own typed Management queries and receipts.
    pub(crate) async fn binding_ids(&self, after: &str, limit: u32) -> Result<Vec<String>> {
        if !after.is_empty() {
            uuid(after)?;
        }
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Error::Invalid("invalid page size"));
        }
        Ok(binding::Entity::find()
            .select_only()
            .column(binding::Column::CommandId)
            .filter(binding::Column::CommandId.gt(after))
            .order_by_asc(binding::Column::CommandId)
            .limit(u64::from(limit))
            .into_tuple::<String>()
            .all(&self.connection)
            .await?)
    }

    pub(crate) async fn binding(&self, command_id: &str) -> Result<Binding> {
        uuid(command_id)?;
        let row = binding::Entity::find_by_id(command_id.to_owned())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        let value: Binding = decode(&row.payload)?;
        if value.request.key != job_key(command_id)? || value.source_id != row.source_id {
            return Err(Error::Schema);
        }
        value.request.validate()?;
        let source = read(&self.connection, "source", &value.source_id).await?;
        let Some(record::Value::Source(source)) = source.value else {
            return Err(Error::Schema);
        };
        if source.execution_node_id != self.node_id
            || value.request.target_node != source.execution_node_id
        {
            return Err(Error::Conflict);
        }
        Ok(value)
    }
}
