//! One immutable revision Item per accepted batch, committed with its Work.
use super::*;

pub(crate) const REVISION: &str = "trove:media_metadata_revision";
const COMMAND: &str = "trove:media_metadata_command";
const CHANGES: &str = "trove:media_metadata_changes";

pub(super) fn declare(schema: &mut SchemaSet) {
    schema
        .item_type(REVISION)
        .property(
            COMMAND,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        )
        .property(
            CHANGES,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            false,
        );
}

pub(super) fn atomic(item: ItemRef, key: &str, value: serde_json::Value) -> ItemMutation {
    ItemMutation::EditProperties {
        item,
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![],
            key: key.into(),
            value: ItemPropertyValue::Atomic(value),
        }],
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MetadataUndo {
    pub restored: Vec<String>,
    pub skipped: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct Change {
    previous: Option<String>,
    before: Option<MetadataOrigin>,
    after: MetadataOrigin,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Revision {
    work_id: String,
    title: Option<Change>,
    summary: Option<Change>,
    pub(super) authors: Vec<authors::AuthorChange>,
}

impl Revision {
    pub(super) fn new(work_id: &str) -> Self {
        Self {
            work_id: work_id.into(),
            title: None,
            summary: None,
            authors: vec![],
        }
    }

    pub(super) fn capture(
        &mut self,
        field: &str,
        value: Option<&str>,
        before: Option<MetadataOrigin>,
        after: MetadataOrigin,
    ) {
        let change = Some(Change {
            previous: value.map(str::to_owned),
            before,
            after,
        });
        if field == "title" {
            self.title = change;
        } else {
            self.summary = change;
        }
    }

    pub(super) fn append(self, command: &str, mutations: &mut Vec<ItemMutation>) {
        mutations.push(ItemMutation::Create {
            temp_id: format!("revision-{command}"),
            kind: ItemContentKind::Metadata,
            types: vec![REVISION.into()],
            title: "Metadata revision".into(),
            // Undo reads one immutable payload by command. Recording it as one
            // scalar keeps its internal keys out of the projected path budget.
            properties: [
                (COMMAND.into(), command.into()),
                (CHANGES.into(), serde_json::json!(self).to_string().into()),
            ]
            .into(),
            file: None,
        });
    }
}

impl MediaLibrary<'_> {
    pub(super) async fn revision(
        &self,
        work_id: &str,
        command_id: &str,
    ) -> Result<Revision, ConnectError> {
        identifier(command_id)?;
        let page = self
            .0
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![REVISION.into()],
                        properties: vec![ItemPropertyFilter {
                            path: vec![COMMAND.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(command_id.into()),
                        }],
                    }
                    .into(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await?;
        let invalid = || ConnectError::failed_precondition("invalid metadata revision");
        let [entry] = page.entries.as_slice() else {
            return Err(ConnectError::not_found("expected one metadata revision"));
        };
        if page.has_more {
            return Err(invalid());
        }
        let item = self.0.get(entry.item.id.clone()).await?;
        let revision: Revision = serde_json::from_str(
            item.properties
                .get(CHANGES)
                .and_then(|value| value.as_str())
                .ok_or_else(invalid)?,
        )
        .map_err(|_| invalid())?;
        if revision.work_id != work_id {
            return Err(invalid());
        }
        Ok(revision)
    }

    /// Undo just the still-owned fields of an accepted batch. Changes to the
    /// Work or its locks racing this operation abort the entire patch.
    pub async fn undo_metadata(
        &self,
        work_id: &str,
        command_id: &str,
    ) -> Result<MetadataUndo, ConnectError> {
        Box::pin(self.undo_fields(work_id, command_id, None)).await
    }

    /// Undo one field while leaving other fields of the same batch intact.
    pub async fn undo_metadata_field(
        &self,
        work_id: &str,
        command_id: &str,
        field: MetadataField,
    ) -> Result<bool, ConnectError> {
        Ok(
            !Box::pin(self.undo_fields(work_id, command_id, Some(field.name())))
                .await?
                .restored
                .is_empty(),
        )
    }

    pub async fn undo_metadata_authors(
        &self,
        work_id: &str,
        command_id: &str,
    ) -> Result<bool, ConnectError> {
        Ok(
            !Box::pin(self.undo_fields(work_id, command_id, Some("authors")))
                .await?
                .restored
                .is_empty(),
        )
    }

    async fn undo_fields(
        &self,
        work_id: &str,
        command_id: &str,
        only: Option<&str>,
    ) -> Result<MetadataUndo, ConnectError> {
        let version = self.0.state().await?.applied_version;
        let revision = self.revision(work_id, command_id).await?;
        let item = self.0.catalog().get(work_id.into()).await?;
        let locked = facts::read_locked_fields(&item);
        let mut result = MetadataUndo::default();
        let mut patch = WorkMetadataPatch::default();
        let mut mutations = vec![];
        let target = ItemRef::Id(work_id.into());
        for (field, key, value, change) in [
            (
                "title",
                TITLE_ORIGIN,
                Some(item.summary.title.as_str()),
                revision.title,
            ),
            ("summary", SUMMARY_ORIGIN, summary(&item), revision.summary),
        ] {
            if only.is_some_and(|requested| requested != field) {
                continue;
            }
            let Some(change) = change else { continue };
            if change.after.command_id != command_id
                || facts::is_field_locked(&locked, field)
                || value.is_none()
                || origin(&item, key, value.unwrap_or_default())?.as_ref() != Some(&change.after)
            {
                result.skipped.push(field.into());
                continue;
            }
            if field == "title" {
                patch.title =
                    Some(change.previous.ok_or_else(|| {
                        ConnectError::failed_precondition("missing previous title")
                    })?);
            } else if let Some(text) = change.previous {
                if text.len() > facts::MAX_SUMMARY_BYTES {
                    return Err(ConnectError::failed_precondition(
                        "invalid previous summary",
                    ));
                }
                patch.summary = Some(text);
            } else {
                mutations.push(ItemMutation::SetProperty {
                    item: target.clone(),
                    key: facts::SUMMARY_PROPERTY.into(),
                    value: None,
                });
            }
            mutations.push(match change.before {
                Some(old) => atomic(target.clone(), key, serde_json::json!(old)),
                None => ItemMutation::SetProperty {
                    item: target.clone(),
                    key: key.into(),
                    value: None,
                },
            });
            result.restored.push(field.into());
        }
        if only.is_none_or(|field| field == "authors") && !revision.authors.is_empty() {
            if facts::is_field_locked(&locked, "authors") {
                result.skipped.push("authors".into());
            } else {
                let count = revision.authors.len();
                let owned = self
                    .owned_author_edges(work_id, command_id, revision.authors)
                    .await?;
                if owned.len() < count {
                    result.skipped.push("authors".into());
                }
                if !owned.is_empty() {
                    result.restored.push("authors".into());
                    mutations.extend(
                        owned
                            .into_iter()
                            .map(|(edge_id, _)| ItemMutation::Unlink { edge_id }),
                    );
                }
            }
        }
        if !mutations.is_empty() {
            Box::pin(self.0.catalog().patch_work_metadata_with_extra_mutations(
                work_id,
                &patch,
                mutations,
                Some(version),
                None,
            ))
            .await?;
        }
        Ok(result)
    }
}
