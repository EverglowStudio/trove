use super::*;
use crate::library::views::date_layout::{
    FOLDER_CLAIM, HISTORICAL_DATE_EXCLUDED, HISTORICAL_IMPORT_DAY, WORK_FOLDER, WORK_OWNER,
};
use facts::{MediaFacts, PresentationFacts};
use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

struct BindingPublication<'a> {
    name: &'a str,
    assertion: Assertion,
    facts: Facts,
    reimport_is_new: bool,
}

impl Catalog<'_> {
    pub(super) async fn publication_member(
        &self,
        provider: &str,
        publication: PublishedFile<'_>,
        public: &PublicMetadata,
        work: &ItemRef,
        file: &Item,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<(), ConnectError> {
        // Import scopes and the CAS hash are independent of the logical member.
        let external_id = public.member_external_id(provider)?;
        let key = external_id.key()?;
        let existing = self
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                external_id.clone(),
                String::new(),
                2,
            )
            .await?;
        let existing = match existing.entries.as_slice() {
            [] => None,
            [entry] if entry.item.kind == ItemContentKind::Metadata => {
                Some(self.library.get(entry.item.id.clone()).await?)
            }
            _ => {
                return Err(ConnectError::failed_precondition(
                    "ambiguous publication member",
                ));
            }
        };
        let source = SourceFacts {
            provider: Some(
                publication
                    .view_source(provider)
                    .or_else(|| observed_string(&existing, facts::SOURCE_PROVIDER))
                    .unwrap_or(provider)
                    .into(),
            ),
            key,
        };
        let first_import =
            observed_time(&existing, TimeField::FirstImport).or(publication.first_published_at_ms);
        let previous_import = observed_time(&existing, TimeField::LatestImport).or(first_import);
        let latest_import = previous_import.max(publication.reimported_at_ms);
        let reimport_is_new = latest_import > previous_import;
        let retain_historical_placement = !reimport_is_new
            && existing
                .as_ref()
                .is_some_and(|item| item.properties.contains_key(HISTORICAL_IMPORT_DAY));
        let media = MediaFacts {
            kind: public.media.kind,
            mime: public.media.mime.clone(),
            role: public.media.role.unwrap_or(MediaRole::Primary),
            display_unit_ref: None,
            page_ordinal: public.media.page_ordinal,
        };
        let presentation = PresentationFacts {
            original_name: Some(public.media.name.clone()),
            provider_work_id: Some(public.work.external_id.value.clone()),
            provider_file_id: Some(public.media.external_id.value.clone()),
            collection: public.media.collection.clone(),
            binding_key: Some(external_id.value.clone()),
            ..PresentationFacts::default()
        };
        let artifact_facts = Facts {
            times: import_times(
                &source,
                [
                    (
                        TimeField::FirstImport,
                        first_import,
                        "/publication/first_published_at_ms",
                    ),
                    (
                        TimeField::LatestImport,
                        latest_import,
                        if latest_import == first_import {
                            "/publication/first_published_at_ms"
                        } else {
                            "/publication/replaced_at_ms"
                        },
                    ),
                ],
            ),
            source: Some(source.clone()),
            media: Some(media.clone()),
            presentation: Some(presentation.clone()),
            ..Facts::default()
        };
        let (date_names, binding_names) = if retain_historical_placement {
            (ItemProperties::new(), ItemProperties::new())
        } else {
            self.publication_name(
                publication,
                public,
                existing.as_ref(),
                latest_import,
                &external_id.value,
                &artifact_facts,
            )
            .await?
        };
        let artifact = match existing {
            Some(existing) => {
                if !retain_historical_placement {
                    for property in [HISTORICAL_IMPORT_DAY, FOLDER_CLAIM, WORK_FOLDER, WORK_OWNER] {
                        if existing.properties.contains_key(property)
                            && !date_names.contains_key(property)
                        {
                            mutations.push(ItemMutation::SetProperty {
                                item: ItemRef::Id(existing.summary.id.clone()),
                                key: property.into(),
                                value: None,
                            });
                        }
                    }
                }
                let mut properties = facts::fact_properties(&artifact_facts)?;
                properties.extend(date_names);
                update_properties(&existing, properties, mutations);
                ItemRef::Id(existing.summary.id)
            }
            None => {
                mutations.push(record_with_facts_mutation(
                    "artifact".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: public.media.name.clone(),
                        external_id: Some(external_id),
                        properties: date_names,
                    },
                    &artifact_facts,
                )?);
                ItemRef::Temp("artifact".into())
            }
        };
        self.publication_edge(
            WORK_ARTIFACT_RELATION,
            work,
            &artifact,
            provider,
            EdgePresentation::Plain,
            mutations,
        )
        .await?;
        let binding = Facts {
            times: import_times(
                &source,
                [(
                    TimeField::BindingImported,
                    first_import,
                    "/publication/first_published_at_ms",
                )],
            ),
            source: Some(source),
            media: Some(media),
            presentation: Some(presentation),
            ..Facts::default()
        };
        self.bind_publication_member(
            artifact,
            file,
            BindingPublication {
                name: &public.media.name,
                assertion: Assertion {
                    source: provider.into(),
                    confirmed: false,
                    role: None,
                    properties: binding_names,
                },
                facts: binding,
                reimport_is_new,
            },
            mutations,
        )
        .await
    }

    async fn bind_publication_member(
        &self,
        artifact: ItemRef,
        file: &Item,
        publication: BindingPublication<'_>,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<(), ConnectError> {
        let BindingPublication {
            name,
            assertion,
            facts,
            reimport_is_new,
        } = publication;
        if let ItemRef::Id(parent) = &artifact {
            let existing = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Children {
                            parent: parent.clone(),
                            relation: ARTIFACT_FILE_RELATION.into(),
                        },
                        predicate: Default::default(),
                        order: Vec::new(),
                    },
                    String::new(),
                    2,
                )
                .await?;
            match existing.entries.as_slice() {
                [] => {}
                [entry] => {
                    let same_content = entry
                        .item
                        .file
                        .as_ref()
                        .zip(file.summary.file.as_ref())
                        .is_some_and(|(a, b)| a.hash == b.hash && a.size == b.size);
                    if !same_content {
                        return Err(ConnectError::failed_precondition(
                            "publication member is already bound to different bytes",
                        ));
                    }
                    let edge = entry
                        .edge
                        .as_ref()
                        .ok_or_else(|| ConnectError::internal("missing publication binding"))?;
                    if edge.name != name {
                        mutations.push(ItemMutation::SetEdgeName {
                            edge_id: edge.id.clone(),
                            name: name.into(),
                        });
                    }
                    let mut properties = assertion.properties;
                    properties.extend(facts::fact_properties(&facts)?);
                    let mut changes: Vec<_> = properties
                        .into_iter()
                        .filter(|(key, value)| edge.properties.get(key) != Some(value))
                        .map(|(key, value)| ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key,
                            value: ItemPropertyValue::Atomic(value),
                        })
                        .collect();
                    if reimport_is_new
                        && edge.child == file.summary.id
                        && edge.properties.contains_key(HISTORICAL_DATE_EXCLUDED)
                    {
                        changes.push(ItemPropertyMutation::MapDelete {
                            path: Vec::new(),
                            key: HISTORICAL_DATE_EXCLUDED.into(),
                        });
                    }
                    if !changes.is_empty() {
                        mutations.push(ItemMutation::EditEdgeProperties {
                            edge_id: edge.id.clone(),
                            mutations: changes,
                        });
                    }
                    return Ok(());
                }
                _ => {
                    return Err(ConnectError::failed_precondition(
                        "ambiguous publication binding",
                    ));
                }
            }
        }
        let mut assertion = assertion_with_facts_mutation(
            "artifact-file".into(),
            ARTIFACT_FILE_RELATION.into(),
            artifact,
            ItemRef::Id(file.summary.id.clone()),
            assertion,
            &facts,
        )?;
        if let ItemMutation::Link { name: label, .. } = &mut assertion {
            *label = name.into();
        }
        mutations.push(assertion);
        Ok(())
    }
}

fn observed_string<'a>(item: &'a Option<Item>, property: &str) -> Option<&'a str> {
    item.as_ref()?.properties.get(property)?.as_str()
}

fn observed_time(item: &Option<Item>, field: TimeField) -> Option<i64> {
    item.as_ref()?.properties.get(field.property())?.as_i64()
}

fn import_times(
    source: &SourceFacts,
    times: impl IntoIterator<Item = (TimeField, Option<i64>, &'static str)>,
) -> Vec<facts::TimeFact> {
    times
        .into_iter()
        .filter_map(|(field, ms, fact)| {
            ms.map(|ms| {
                normalize_time(
                    field,
                    Some(TimeInput::EpochMilliseconds(ms)),
                    FactOrigin {
                        source_key: source.key.clone(),
                        field: fact.into(),
                    },
                    None,
                )
            })
        })
        .collect()
}
