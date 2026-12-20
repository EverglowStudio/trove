use super::*;
use facts::{MediaFacts, PresentationFacts};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::items::{ItemPropertyMutation, ItemPropertyPathSegment, ItemPropertyValue};

struct BindingPublication<'a> {
    name: &'a str,
    member_external_id: &'a ExternalId,
    variant_key: &'a str,
    explicit_preferred: Option<bool>,
    assertion: Assertion,
    facts: Facts,
    ext: Option<&'a Map<String, Value>>,
    allowed_transfer_file_keys: &'a BTreeSet<String>,
}

struct LocationContext<'a> {
    provider: &'a str,
    effective_provider: &'a str,
    account_scope: &'a AccountScope,
    root_id: &'a str,
    primary_path: &'a NormalizedSourcePath,
    mode: &'a SourceLocationMode,
}

impl Catalog<'_> {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn publication_member(
        &self,
        provider: &str,
        source_provider: &str,
        record_pub_provider: bool,
        effective_scope: &AccountScope,
        publication: PublishedFile<'_>,
        public: &PublicMetadata,
        media_input: &PublicMedia,
        work: &ItemRef,
        file: &Item,
        allowed_transfer_file_keys: &BTreeSet<String>,
        variant_key_override: Option<&str>,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        let Some(member_identity) = public.member_identity(provider, effective_scope)? else {
            return Err(ConnectError::invalid_argument(
                "publication_member requires media metadata",
            ));
        };
        let external_id = member_identity.external_id()?;
        let key = external_id.key()?;
        let existing = self.publication_artifact(&external_id).await?;
        let existing_entries = if let Some(artifact) = &existing {
            self.publication_bindings(&artifact.summary.id).await?
        } else {
            Vec::new()
        };
        let variant_key = variant_key_override
            .or(media_input.variant_key.as_deref())
            .unwrap_or(facts::DEFAULT_VARIANT_KEY);
        if quality::skip_replay(
            media_input,
            variant_key,
            existing.as_ref(),
            &existing_entries,
            file,
        )? {
            return Ok(());
        }
        let effective_provider =
            if public.work.site_provider.is_some() || publication.view_source(provider).is_some() {
                source_provider.to_owned()
            } else {
                observed_string(&existing, facts::SOURCE_PROVIDER)
                    .and_then(|stored| canonical_provider_slug(stored).ok())
                    .unwrap_or_else(|| source_provider.to_owned())
            };
        let source = SourceFacts {
            provider: Some(effective_provider.clone()),
            key,
        };
        let first_import =
            observed_time(&existing, TimeField::FirstImport).or(publication.first_published_at_ms);
        let previous_import = observed_time(&existing, TimeField::LatestImport).or(first_import);
        let latest_import = previous_import.max(publication.reimported_at_ms);
        let media = MediaFacts {
            kind: media_input.kind,
            mime: media_input.mime.clone(),
            role: media_input.role.unwrap_or(MediaRole::Primary),
            display_unit_ref: None,
            page_ordinal: media_input.page_ordinal,
        };
        let collection = media_input
            .collection
            .clone()
            .or_else(|| public.work.collection.clone());
        let source_path = media_input.normalized_source_path()?;
        let explicit_root_id = media_input.source_root_id()?;
        let presentation = PresentationFacts {
            original_name: Some(media_input.name.clone()),
            provider_work_id: Some(public.work.external_id.value.clone()),
            provider_file_id: Some(media_input.external_id.value.clone()),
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
        if let Some(width) = media_input.width {
            extra_media_props.insert(facts::WIDTH.into(), width.into());
        }
        if let Some(height) = media_input.height {
            extra_media_props.insert(facts::HEIGHT.into(), height.into());
        }
        if let Some(duration_ms) = media_input.duration_ms {
            extra_media_props.insert(facts::DURATION_MS.into(), duration_ms.into());
        }
        if let Some(url) = &media_input.source_url {
            extra_media_props.insert(facts::SOURCE_URL.into(), url.clone().into());
        }
        if let Some(host) = derive_source_host(
            media_input.source_host.as_deref(),
            media_input.source_url.as_deref(),
        ) {
            extra_media_props.insert(facts::SOURCE_HOST.into(), host.into());
        }
        let artifact = match existing {
            Some(existing) => {
                let mut properties = facts::fact_properties(&artifact_facts)?;
                properties.extend(extra_media_props.clone());
                if record_pub_provider {
                    properties.insert(PUBLICATION_PROVIDER.into(), provider.into());
                }
                if let Some(ext) = &media_input.ext
                    && !ext.is_empty()
                {
                    properties.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
                }
                update_properties(&existing, properties, &mut plan.mutations)?;
                plan.snapshots
                    .insert(existing.summary.id.clone(), existing.properties);
                let id = ItemRef::Id(existing.summary.id);
                if existing.summary.title != media_input.name {
                    plan.mutations.push(ItemMutation::SetTitle {
                        item: id.clone(),
                        title: media_input.name.clone(),
                    });
                }
                id
            }
            None => {
                let mut initial_props = extra_media_props.clone();
                if record_pub_provider {
                    initial_props.insert(PUBLICATION_PROVIDER.into(), provider.into());
                }
                if let Some(ext) = &media_input.ext
                    && !ext.is_empty()
                {
                    initial_props.insert(facts::EXT_PROPERTY.into(), Value::Object(ext.clone()));
                }
                plan.mutations.push(record_with_facts_mutation(
                    "artifact".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: media_input.name.clone(),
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
            &mut plan.mutations,
        )
        .await?;
        if let Some(source_path) = source_path.as_ref() {
            // A browser site's display directory is not the native publisher's location root.
            let root_id = explicit_root_id.unwrap_or(if identity::is_browser_provider(provider) {
                identity::BROWSER_PROVIDER_SLUG
            } else {
                &effective_provider
            });
            self.upsert_publication_locations(
                &artifact,
                LocationContext {
                    provider,
                    effective_provider: effective_provider.as_str(),
                    account_scope: effective_scope,
                    root_id,
                    primary_path: source_path,
                    mode: &media_input.location_mode,
                },
                plan,
            )
            .await?;
        }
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
            &existing_entries,
            BindingPublication {
                name: &media_input.name,
                member_external_id: &external_id,
                variant_key,
                explicit_preferred: media_input.is_preferred,
                assertion: Assertion {
                    source: provider.into(),
                    confirmed: false,
                    role: None,
                    properties: extra_media_props,
                },
                facts: binding,
                ext: media_input.ext.as_ref().filter(|ext| !ext.is_empty()),
                allowed_transfer_file_keys,
            },
            plan,
        )
        .await
    }

    async fn upsert_publication_locations(
        &self,
        artifact: &ItemRef,
        ctx: LocationContext<'_>,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        match ctx.mode {
            SourceLocationMode::Observe => {
                self.bind_single_location(
                    artifact,
                    ctx.provider,
                    ctx.effective_provider,
                    ctx.account_scope,
                    ctx.root_id,
                    ctx.primary_path,
                    None,
                    plan,
                )
                .await
            }
            SourceLocationMode::ExplicitMove {
                prior_root_id,
                prior_rel_path,
                prior_binding_edge_id,
            } => {
                nonempty(prior_binding_edge_id, 128, "prior binding edge id")?;
                let ItemRef::Id(artifact_id) = artifact else {
                    return Err(ConnectError::failed_precondition(
                        "explicit move requires an existing member with a prior location binding",
                    ));
                };
                let prior_root = prior_root_id.as_deref().unwrap_or(ctx.root_id);
                let prior_ext = identity::source_location_external_id(
                    ctx.account_scope,
                    prior_root,
                    prior_rel_path,
                )?;
                let prior_key = prior_ext.key()?;
                let new_ext = identity::source_location_external_id(
                    ctx.account_scope,
                    ctx.root_id,
                    &ctx.primary_path.rel_path,
                )?;
                let new_key = new_ext.key()?;

                let current_locations = self.children_all(artifact_id, LOCATED_AT_RELATION).await?;
                let mut exact_prior_match: Option<(String, String)> = None;
                let mut prior_path_exists = false;
                let mut move_already_applied = false;
                for entry in &current_locations {
                    let Some(edge) = &entry.edge else {
                        continue;
                    };
                    let item = self.library.get(entry.item.id.clone()).await?;
                    let Some(ext_key) = item
                        .properties
                        .get(EXTERNAL_ID_PROPERTY)
                        .and_then(Value::as_str)
                    else {
                        continue;
                    };
                    if ext_key == prior_key {
                        prior_path_exists = true;
                        if edge.id == *prior_binding_edge_id {
                            exact_prior_match = Some((edge.id.clone(), item.summary.id.clone()));
                        }
                    }
                    if ext_key == new_key && edge_records_moved_from(edge, prior_binding_edge_id) {
                        move_already_applied = true;
                    }
                }

                if move_already_applied {
                    // Idempotent replay of an already-applied move: never unlink a newly
                    // observed copy at `prior_rel_path` (which has a distinct binding edge ID).
                    return self
                        .bind_single_location(
                            artifact,
                            ctx.provider,
                            ctx.effective_provider,
                            ctx.account_scope,
                            ctx.root_id,
                            ctx.primary_path,
                            None,
                            plan,
                        )
                        .await;
                }

                if prior_key == new_key {
                    if exact_prior_match.is_none() {
                        return Err(ConnectError::failed_precondition(if prior_path_exists {
                            "explicit move prior binding edge id mismatch"
                        } else {
                            "explicit move prior location binding not found on member"
                        }));
                    }
                    return self
                        .bind_single_location(
                            artifact,
                            ctx.provider,
                            ctx.effective_provider,
                            ctx.account_scope,
                            ctx.root_id,
                            ctx.primary_path,
                            None,
                            plan,
                        )
                        .await;
                }

                if let Some((prior_edge_id, prior_loc_id)) = exact_prior_match {
                    plan.mutations.push(ItemMutation::Unlink {
                        edge_id: prior_edge_id.clone(),
                    });
                    self.delete_location_if_orphaned(
                        &prior_loc_id,
                        &prior_edge_id,
                        &mut plan.mutations,
                    )
                    .await?;
                    return self
                        .bind_single_location(
                            artifact,
                            ctx.provider,
                            ctx.effective_provider,
                            ctx.account_scope,
                            ctx.root_id,
                            ctx.primary_path,
                            Some(prior_binding_edge_id),
                            plan,
                        )
                        .await;
                }

                Err(ConnectError::failed_precondition(if prior_path_exists {
                    "explicit move prior binding edge id mismatch"
                } else {
                    "explicit move prior location binding not found on member"
                }))
            }
            SourceLocationMode::CompleteScan {
                additional_rel_paths,
            } => {
                let mut scanned: BTreeMap<String, NormalizedSourcePath> = BTreeMap::new();
                let primary_ext = identity::source_location_external_id(
                    ctx.account_scope,
                    ctx.root_id,
                    &ctx.primary_path.rel_path,
                )?;
                scanned.insert(primary_ext.key()?, ctx.primary_path.clone());
                for extra in additional_rel_paths {
                    let normalized = normalize_source_rel_path(extra)?;
                    let ext = identity::source_location_external_id(
                        ctx.account_scope,
                        ctx.root_id,
                        &normalized.rel_path,
                    )?;
                    scanned.insert(ext.key()?, normalized);
                }

                if let ItemRef::Id(artifact_id) = artifact {
                    let current_locations =
                        self.children_all(artifact_id, LOCATED_AT_RELATION).await?;
                    for entry in current_locations {
                        let Some(edge) = &entry.edge else {
                            continue;
                        };
                        let item = self.library.get(entry.item.id.clone()).await?;
                        let Some(ext_key) = item
                            .properties
                            .get(EXTERNAL_ID_PROPERTY)
                            .and_then(Value::as_str)
                        else {
                            continue;
                        };
                        if let Some((loc_scope, loc_root)) =
                            identity::parse_source_location_scope_and_root(ext_key)
                            && loc_scope == *ctx.account_scope
                            && loc_root == ctx.root_id
                            && !scanned.contains_key(ext_key)
                        {
                            let start = plan.mutations.len();
                            plan.mutations.push(ItemMutation::Unlink {
                                edge_id: edge.id.clone(),
                            });
                            self.delete_location_if_orphaned(
                                &item.summary.id,
                                &edge.id,
                                &mut plan.mutations,
                            )
                            .await?;
                            plan.finish_unit(start);
                        }
                    }
                }

                for path in scanned.values() {
                    let start = plan.mutations.len();
                    self.bind_single_location(
                        artifact,
                        ctx.provider,
                        ctx.effective_provider,
                        ctx.account_scope,
                        ctx.root_id,
                        path,
                        None,
                        plan,
                    )
                    .await?;
                    plan.finish_unit(start);
                }
                Ok(())
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn bind_single_location(
        &self,
        artifact: &ItemRef,
        provider: &str,
        effective_provider: &str,
        account_scope: &AccountScope,
        root_id: &str,
        source_path: &NormalizedSourcePath,
        moved_from_binding: Option<&str>,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        let mutations = &mut plan.mutations;
        let location_external_id =
            identity::source_location_external_id(account_scope, root_id, &source_path.rel_path)?;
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
                let temp_id = format!("source-location-{}", mutations.len());
                mutations.push(record_mutation(
                    temp_id.clone(),
                    Record {
                        type_id: SOURCE_LOCATION_TYPE.into(),
                        title: source_path.leaf.clone(),
                        external_id: Some(location_external_id),
                        properties,
                    },
                )?);
                ItemRef::Temp(temp_id)
            }
            [entry] if entry.item.kind == ItemContentKind::Metadata => {
                let existing = self.library.get(entry.item.id.clone()).await?;
                update_properties(&existing, properties, mutations)?;
                plan.snapshots
                    .insert(existing.summary.id.clone(), existing.properties);
                let id = ItemRef::Id(existing.summary.id.clone());
                if existing.summary.title != source_path.leaf {
                    mutations.push(ItemMutation::SetTitle {
                        item: id.clone(),
                        title: source_path.leaf.clone(),
                    });
                }
                // One exact `(account_scope, root_id, rel_path)` coordinate holds one
                // current member at a time: if a different member previously occupied
                // this path, retire its stale `located_at` edge cleanly.
                let parents = self
                    .parents_all(&existing.summary.id, LOCATED_AT_RELATION)
                    .await?;
                let current_artifact_id = match artifact {
                    ItemRef::Id(id) => Some(id.as_str()),
                    ItemRef::Temp(_) => None,
                };
                for parent in parents {
                    if current_artifact_id != Some(parent.item.id.as_str())
                        && let Some(edge) = parent.edge
                    {
                        mutations.push(ItemMutation::Unlink { edge_id: edge.id });
                    }
                }
                id
            }
            _ => {
                return Err(ConnectError::failed_precondition(
                    "ambiguous publication source location",
                ));
            }
        };
        if let (ItemRef::Id(parent_id), ItemRef::Id(child_id)) = (artifact, &location_ref) {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Children {
                            parent: parent_id.clone(),
                            relation: LOCATED_AT_RELATION.into(),
                        },
                        predicate: ItemPredicate::And {
                            predicates: vec![
                                ItemPredicate::Ids {
                                    ids: vec![child_id.clone()],
                                },
                                ItemPredicate::ScopeEdge {
                                    predicate: ItemFilter {
                                        types: Vec::new(),
                                        properties: vec![equal(
                                            SOURCE_PROPERTY,
                                            ItemScalar::String(provider.into()),
                                        )],
                                    }
                                    .into(),
                                },
                            ],
                        },
                        order: Vec::new(),
                    },
                    String::new(),
                    2,
                )
                .await?;
            match page.entries.as_slice() {
                [] => {}
                [entry] => {
                    if let Some(prior_binding) = moved_from_binding {
                        let edge = entry
                            .edge
                            .as_ref()
                            .ok_or_else(|| ConnectError::internal("missing location edge"))?;
                        if !edge_records_moved_from(edge, prior_binding) {
                            let mut recorded = edge_moved_from_bindings(edge);
                            recorded.push(prior_binding.to_owned());
                            recorded.sort();
                            recorded.dedup();
                            mutations.push(ItemMutation::EditEdgeProperties {
                                edge_id: edge.id.clone(),
                                mutations: vec![ItemPropertyMutation::MapSet {
                                    path: Vec::new(),
                                    key: facts::MOVED_FROM_BINDINGS_PROPERTY.into(),
                                    value: ItemPropertyValue::Atomic(serde_json::json!(recorded)),
                                }],
                            });
                        }
                    }
                    return Ok(());
                }
                _ => {
                    return Err(ConnectError::failed_precondition(
                        "ambiguous publication assertion",
                    ));
                }
            }
        }
        let mut edge_properties = ItemProperties::new();
        if let Some(prior_binding) = moved_from_binding {
            edge_properties.insert(
                facts::MOVED_FROM_BINDINGS_PROPERTY.into(),
                serde_json::json!([prior_binding]),
            );
        }
        let temp = format!("edge-{}", mutations.len());
        let mutation = assertion_mutation(
            temp,
            LOCATED_AT_RELATION.into(),
            artifact.clone(),
            location_ref,
            Assertion {
                source: provider.into(),
                confirmed: false,
                role: None,
                properties: edge_properties,
            },
        )?;
        mutations.push(mutation);
        Ok(())
    }

    async fn delete_location_if_orphaned(
        &self,
        location_id: &str,
        unlinking_edge_id: &str,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<(), ConnectError> {
        let parents = self.parents_all(location_id, LOCATED_AT_RELATION).await?;
        let has_remaining_parent = parents.iter().any(|entry| {
            entry
                .edge
                .as_ref()
                .is_some_and(|edge| edge.id != unlinking_edge_id)
        });
        if !has_remaining_parent {
            mutations.push(ItemMutation::Delete {
                item: ItemRef::Id(location_id.to_owned()),
            });
        }
        Ok(())
    }

    pub(super) async fn publication_artifact(
        &self,
        external_id: &ExternalId,
    ) -> Result<Option<Item>, ConnectError> {
        let existing = self
            .lookup(
                Some(ARTIFACT_TYPE.into()),
                external_id.clone(),
                String::new(),
                2,
            )
            .await?;
        Ok(match existing.entries.as_slice() {
            [] => None,
            [entry] if entry.item.kind == ItemContentKind::Metadata => {
                Some(self.library.get(entry.item.id.clone()).await?)
            }
            _ => {
                return Err(ConnectError::failed_precondition(
                    "ambiguous publication member",
                ));
            }
        })
    }

    pub(super) async fn publication_bindings(
        &self,
        parent: &str,
    ) -> Result<Vec<crate::library::ItemEntry>, ConnectError> {
        let page = self
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: parent.to_owned(),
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
        Ok(page.entries)
    }

    pub(super) async fn ensure_file_claimed(
        &self,
        target_file: &Item,
        expected_file_ext: &ExternalId,
        expected_file_key: &str,
        allowed_transfer_file_keys: &BTreeSet<String>,
        check_other_claims: bool,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<(), ConnectError> {
        if let Some(stored) = target_file
            .properties
            .get(EXTERNAL_ID_PROPERTY)
            .and_then(Value::as_str)
            && stored != expected_file_key
            && !allowed_transfer_file_keys.contains(stored)
        {
            return Err(ConnectError::failed_precondition(
                "file item is already claimed by a different member or variant",
            ));
        }
        if check_other_claims {
            let owners = self
                .lookup(
                    Some(FILE_TYPE.into()),
                    expected_file_ext.clone(),
                    String::new(),
                    2,
                )
                .await?;
            if owners
                .entries
                .iter()
                .any(|entry| entry.item.id != target_file.summary.id)
            {
                return Err(ConnectError::failed_precondition(
                    "member variant file identity is already claimed by another File item",
                ));
            }
        }
        if !target_file
            .summary
            .types
            .iter()
            .any(|ty| ty == CATALOG_TYPE)
        {
            mutations.push(ItemMutation::AddType {
                item: ItemRef::Id(target_file.summary.id.clone()),
                type_id: CATALOG_TYPE.into(),
            });
        }
        if !target_file.summary.types.iter().any(|ty| ty == FILE_TYPE) {
            mutations.push(ItemMutation::AddType {
                item: ItemRef::Id(target_file.summary.id.clone()),
                type_id: FILE_TYPE.into(),
            });
        }
        if target_file
            .properties
            .get(EXTERNAL_ID_PROPERTY)
            .and_then(Value::as_str)
            != Some(expected_file_key)
        {
            mutations.push(ItemMutation::SetProperty {
                item: ItemRef::Id(target_file.summary.id.clone()),
                key: EXTERNAL_ID_PROPERTY.into(),
                value: Some(expected_file_key.into()),
            });
        }
        Ok(())
    }

    async fn bind_publication_member(
        &self,
        artifact: ItemRef,
        file: &Item,
        existing_entries: &[crate::library::ItemEntry],
        publication: BindingPublication<'_>,
        plan: &mut PublicationPlan,
    ) -> Result<(), ConnectError> {
        let mutations = &mut plan.mutations;
        let BindingPublication {
            name,
            member_external_id,
            variant_key,
            explicit_preferred,
            mut assertion,
            facts,
            ext,
            allowed_transfer_file_keys,
        } = publication;
        let expected_file_ext = identity::file_external_id(member_external_id, variant_key)?;
        let expected_file_key = expected_file_ext.key()?;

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
            self.ensure_file_claimed(
                file,
                &expected_file_ext,
                &expected_file_key,
                allowed_transfer_file_keys,
                true,
                mutations,
            )
            .await?;

            let any_preferred = existing_entries
                .iter()
                .any(|entry| entry.edge.as_ref().is_some_and(edge_is_preferred));
            let is_preferred = explicit_preferred.unwrap_or(!any_preferred);
            if is_preferred {
                clear_other_preferred(existing_entries, None, &BTreeSet::new(), mutations);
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
        // Reject if caller passed a File already claimed by an unrelated member/variant.
        if let Some(stored) = file
            .properties
            .get(EXTERNAL_ID_PROPERTY)
            .and_then(Value::as_str)
            && stored != expected_file_key
            && !allowed_transfer_file_keys.contains(stored)
        {
            return Err(ConnectError::failed_precondition(
                "file item is already claimed by a different member or variant",
            ));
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
        let canonical_file = if entry.item.id == file.summary.id {
            file.clone()
        } else {
            self.library.get(entry.item.id.clone()).await?
        };
        self.ensure_file_claimed(
            &canonical_file,
            &expected_file_ext,
            &expected_file_key,
            allowed_transfer_file_keys,
            false,
            mutations,
        )
        .await?;

        let mut unlinked_edges = BTreeSet::new();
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
                existing_entries,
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
            plan.snapshots
                .insert(edge.id.clone(), edge.properties.clone());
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

fn edge_moved_from_bindings(edge: &crate::library::ItemEdge) -> Vec<String> {
    edge.properties
        .get(facts::MOVED_FROM_BINDINGS_PROPERTY)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn edge_records_moved_from(edge: &crate::library::ItemEdge, prior_binding_edge_id: &str) -> bool {
    edge.properties
        .get(facts::MOVED_FROM_BINDINGS_PROPERTY)
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items
                .iter()
                .any(|item| item.as_str() == Some(prior_binding_edge_id))
        })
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
    unlinked_edges: &BTreeSet<&str>,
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
