use super::*;
use facts::{MediaFacts, PresentationFacts};
use weft_core::items::{ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue};

struct BindingPublication<'a> {
    name: &'a str,
    variant_key: &'a str,
    explicit_preferred: Option<bool>,
    assertion: Assertion,
    facts: Facts,
    ext: Option<&'a Map<String, Value>>,
}

struct LocationPublication<'a> {
    provider: &'a str,
    effective_provider: &'a str,
    root_id: &'a str,
    artifact_external_id: &'a ExternalId,
    source_path: &'a NormalizedSourcePath,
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
        // Import scopes and CAS hashes are independent of the logical member.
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
        let media = MediaFacts {
            kind: public.media.kind,
            mime: public.media.mime.clone(),
            role: public.media.role.unwrap_or(MediaRole::Primary),
            display_unit_ref: None,
            page_ordinal: public.media.page_ordinal,
        };
        let collection = public
            .media
            .collection
            .clone()
            .or_else(|| public.work.collection.clone());
        let source_path = public.media.normalized_source_path()?;
        let explicit_root_id = public.media.source_root_id()?;
        let presentation = PresentationFacts {
            original_name: Some(public.media.name.clone()),
            provider_work_id: Some(public.work.external_id.value.clone()),
            provider_file_id: Some(public.media.external_id.value.clone()),
            source_relative_path: source_path.as_ref().map(|path| path.rel_path.clone()),
            collection,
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
        let mut extra_media_props = ItemProperties::new();
        if let Some(width) = public.media.width {
            extra_media_props.insert(facts::WIDTH.into(), width.into());
        }
        if let Some(height) = public.media.height {
            extra_media_props.insert(facts::HEIGHT.into(), height.into());
        }
        if let Some(duration_ms) = public.media.duration_ms {
            extra_media_props.insert(facts::DURATION_MS.into(), duration_ms.into());
        }
        if let Some(url) = &public.media.source_url {
            extra_media_props.insert(facts::SOURCE_URL.into(), url.clone().into());
        }
        if let Some(host) = derive_source_host(
            public.media.source_host.as_deref(),
            public.media.source_url.as_deref(),
        ) {
            extra_media_props.insert(facts::SOURCE_HOST.into(), host.into());
        }
        let artifact = match existing {
            Some(existing) => {
                let mut properties = facts::fact_properties(&artifact_facts)?;
                properties.extend(extra_media_props.clone());
                if let Some(ext) = &public.media.ext
                    && !ext.is_empty()
                {
                    properties.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
                }
                update_properties(&existing, properties, mutations)?;
                ItemRef::Id(existing.summary.id)
            }
            None => {
                let mut initial_props = extra_media_props.clone();
                if let Some(ext) = &public.media.ext
                    && !ext.is_empty()
                {
                    initial_props.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
                }
                mutations.push(record_with_facts_mutation(
                    "artifact".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: public.media.name.clone(),
                        external_id: Some(external_id.clone()),
                        properties: initial_props,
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
        if let Some(source_path) = source_path.as_ref() {
            let effective_provider = source.provider.as_deref().unwrap_or(provider);
            let root_id = explicit_root_id.unwrap_or(effective_provider);
            self.upsert_publication_location(
                &artifact,
                LocationPublication {
                    provider,
                    effective_provider,
                    root_id,
                    artifact_external_id: &external_id,
                    source_path,
                },
                mutations,
            )
            .await?;
        }
        let variant_key = public
            .media
            .variant_key
            .as_deref()
            .unwrap_or(facts::DEFAULT_VARIANT_KEY);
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
                variant_key,
                explicit_preferred: public.media.is_preferred,
                assertion: Assertion {
                    source: provider.into(),
                    confirmed: false,
                    role: None,
                    properties: extra_media_props,
                },
                facts: binding,
                ext: public.media.ext.as_ref().filter(|ext| !ext.is_empty()),
            },
            mutations,
        )
        .await
    }

    async fn upsert_publication_location(
        &self,
        artifact: &ItemRef,
        location: LocationPublication<'_>,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<(), ConnectError> {
        let LocationPublication {
            provider,
            effective_provider,
            root_id,
            artifact_external_id,
            source_path,
        } = location;
        let location_external_id = publication_location_external_id(artifact_external_id, root_id);
        let mut properties = ItemProperties::new();
        properties.insert(facts::SOURCE_PROVIDER.into(), effective_provider.into());
        properties.insert(facts::SOURCE_ROOT_ID.into(), root_id.into());
        properties.insert(
            facts::SOURCE_PARENT_DIR.into(),
            source_path.parent_dir.clone().into(),
        );
        properties.insert(
            facts::SOURCE_REL_PATH.into(),
            source_path.rel_path.clone().into(),
        );
        properties.insert(
            facts::SOURCE_DIR_COMPONENTS.into(),
            serde_json::json!(source_path.dir_components),
        );
        let matches = self
            .lookup(
                Some(SOURCE_LOCATION_TYPE.into()),
                location_external_id.clone(),
                String::new(),
                2,
            )
            .await?;
        let location_ref = match matches.entries.as_slice() {
            [] => {
                mutations.push(record_mutation(
                    "source-location".into(),
                    Record {
                        type_id: SOURCE_LOCATION_TYPE.into(),
                        title: source_path.leaf.clone(),
                        external_id: Some(location_external_id),
                        properties,
                    },
                )?);
                ItemRef::Temp("source-location".into())
            }
            [entry] if entry.item.kind == ItemContentKind::Metadata => {
                let existing = self.library.get(entry.item.id.clone()).await?;
                update_properties(&existing, properties, mutations)?;
                let id = ItemRef::Id(existing.summary.id);
                if existing.summary.title != source_path.leaf {
                    mutations.push(ItemMutation::SetTitle {
                        item: id.clone(),
                        title: source_path.leaf.clone(),
                    });
                }
                id
            }
            _ => {
                return Err(ConnectError::failed_precondition(
                    "ambiguous publication source location",
                ));
            }
        };
        self.publication_edge(
            LOCATED_AT_RELATION,
            artifact,
            &location_ref,
            provider,
            EdgePresentation::Plain,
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
            variant_key,
            explicit_preferred,
            mut assertion,
            facts,
            ext,
        } = publication;
        let existing_entries = if let ItemRef::Id(parent) = &artifact {
            let page = self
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
                    128,
                )
                .await?;
            if page.has_more {
                return Err(ConnectError::resource_exhausted(
                    "artifact representation budget exceeded",
                ));
            }
            page.entries
        } else {
            Vec::new()
        };

        let mut matching: Vec<_> = existing_entries
            .iter()
            .filter(|entry| {
                entry
                    .edge
                    .as_ref()
                    .is_some_and(|edge| edge_variant_key(edge) == variant_key)
            })
            .collect();

        if matching.is_empty() {
            let any_preferred = existing_entries
                .iter()
                .any(|entry| entry.edge.as_ref().is_some_and(edge_is_preferred));
            let is_preferred = explicit_preferred.unwrap_or(!any_preferred);
            if is_preferred {
                clear_other_preferred(
                    &existing_entries,
                    None,
                    &std::collections::BTreeSet::new(),
                    mutations,
                );
            }
            assertion
                .properties
                .insert(facts::VARIANT_KEY.into(), variant_key.into());
            assertion
                .properties
                .insert(facts::IS_PREFERRED.into(), is_preferred.into());
            if let Some(ext) = ext {
                assertion
                    .properties
                    .insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
            }
            let mut link_mutation = assertion_with_facts_mutation(
                format!("artifact-file-{}", mutations.len()),
                ARTIFACT_FILE_RELATION.into(),
                artifact,
                ItemRef::Id(file.summary.id.clone()),
                assertion,
                &facts,
            )?;
            if let ItemMutation::Link { name: label, .. } = &mut link_mutation {
                *label = name.into();
            }
            mutations.push(link_mutation);
            return Ok(());
        }

        // Verify all replica bindings for this `(artifact, variant_key)` agree on bytes.
        for candidate in &matching {
            let same_content = candidate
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
        }
        // Deterministically elect the lowest edge ID as canonical and unlink any
        // duplicate replica edges so concurrent appends converge cleanly.
        matching.sort_by(|a, b| {
            let ea = a.edge.as_ref().map(|e| e.id.as_str()).unwrap_or_default();
            let eb = b.edge.as_ref().map(|e| e.id.as_str()).unwrap_or_default();
            ea.cmp(eb).then_with(|| a.item.id.cmp(&b.item.id))
        });
        let entry = matching[0];
        let edge = entry
            .edge
            .as_ref()
            .ok_or_else(|| ConnectError::internal("missing publication binding"))?;
        let mut unlinked_edges = std::collections::BTreeSet::new();
        for duplicate in &matching[1..] {
            let dup_edge = duplicate
                .edge
                .as_ref()
                .ok_or_else(|| ConnectError::internal("missing duplicate publication binding"))?;
            unlinked_edges.insert(dup_edge.id.as_str());
            mutations.push(ItemMutation::Unlink {
                edge_id: dup_edge.id.clone(),
            });
        }
        if edge.name != name {
            mutations.push(ItemMutation::SetEdgeName {
                edge_id: edge.id.clone(),
                name: name.into(),
            });
        }
        let any_matching_preferred = matching
            .iter()
            .any(|candidate| candidate.edge.as_ref().is_some_and(edge_is_preferred));
        let is_preferred = explicit_preferred.unwrap_or_else(|| {
            if any_matching_preferred {
                true
            } else {
                edge.properties
                    .get(facts::IS_PREFERRED)
                    .and_then(Value::as_bool)
                    .unwrap_or(true)
            }
        });
        if is_preferred {
            clear_other_preferred(
                &existing_entries,
                Some(edge.id.as_str()),
                &unlinked_edges,
                mutations,
            );
        }
        let mut properties = assertion.properties;
        properties.insert(facts::VARIANT_KEY.into(), variant_key.into());
        properties.insert(facts::IS_PREFERRED.into(), is_preferred.into());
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
        if let Some(patch) = ext {
            let existing_ext = edge
                .properties
                .get(facts::EXT_PROPERTY)
                .and_then(Value::as_object);
            let mut merged = existing_ext.cloned().unwrap_or_default();
            let mut changed_ext = Vec::new();
            for (key, value) in patch {
                if merged.get(key) != Some(value) {
                    merged.insert(key.clone(), value.clone());
                    changed_ext.push((key.clone(), value.clone()));
                }
            }
            facts::validate_ext(&merged)?;
            if !changed_ext.is_empty() {
                if existing_ext.is_none() {
                    changes.push(ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: facts::EXT_PROPERTY.into(),
                        value: ItemPropertyValue::Json(Value::Object(merged)),
                    });
                } else {
                    let path = vec![ItemPropertyPathSegment::Key(facts::EXT_PROPERTY.into())];
                    for (key, value) in changed_ext {
                        changes.push(ItemPropertyMutation::MapSet {
                            path: path.clone(),
                            key,
                            value: ItemPropertyValue::Atomic(value),
                        });
                    }
                }
            }
        }
        if !changes.is_empty() {
            mutations.push(ItemMutation::EditEdgeProperties {
                edge_id: edge.id.clone(),
                mutations: changes,
            });
        }
        Ok(())
    }
}

pub(super) fn edge_variant_key(edge: &crate::library::ItemEdge) -> &str {
    edge.properties
        .get(facts::VARIANT_KEY)
        .and_then(Value::as_str)
        .unwrap_or(facts::DEFAULT_VARIANT_KEY)
}

pub(super) fn edge_is_preferred(edge: &crate::library::ItemEdge) -> bool {
    edge.properties
        .get(facts::IS_PREFERRED)
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn clear_other_preferred(
    entries: &[crate::library::ItemEntry],
    keep_edge_id: Option<&str>,
    unlinked_edges: &std::collections::BTreeSet<&str>,
    mutations: &mut Vec<ItemMutation>,
) {
    for entry in entries {
        let Some(edge) = &entry.edge else {
            continue;
        };
        if keep_edge_id == Some(edge.id.as_str()) || unlinked_edges.contains(edge.id.as_str()) {
            continue;
        }
        if edge_is_preferred(edge) {
            mutations.push(ItemMutation::EditEdgeProperties {
                edge_id: edge.id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: facts::IS_PREFERRED.into(),
                    value: ItemPropertyValue::Atomic(Value::Bool(false)),
                }],
            });
        }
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
