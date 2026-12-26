//! Approved authors become public identity Items with role-specific assertions.
use super::*;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, PartialEq, Eq)]
pub struct AuthorBatch {
    pub command_id: String,
    pub authors: Vec<MediaPerson>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct AuthorChange {
    identity: ExternalId,
    role: String,
    source: String,
}

// Weft allocates the edge UUID during commit. Bind each assertion to its
// immutable revision slot so edits cannot transfer ownership between roles.
fn source_key(command: &str, slot: usize) -> String {
    format!("metadata:{command}:{slot}")
}

pub async fn append_author_mutations(
    library: &Library,
    work_id: &str,
    provider: &str,
    authors: &[EnrichmentAuthor],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
) -> Result<(), ConnectError> {
    plan_authors(
        library,
        work_id,
        provider,
        authors,
        temp_prefix,
        mutations,
        None,
    )
    .await
}

impl MetadataRevision<'_> {
    pub async fn append_authors(
        &mut self,
        library: &Library,
        provider: &str,
        authors: &[EnrichmentAuthor],
        temp_prefix: &str,
        mutations: &mut Vec<ItemMutation>,
    ) -> Result<bool, ConnectError> {
        if facts::is_field_locked(&facts::read_locked_fields(self.item), "authors") {
            return Ok(false);
        }
        let before = mutations.len();
        let work_id = self.item.summary.id.clone();
        plan_authors(
            library,
            &work_id,
            provider,
            authors,
            temp_prefix,
            mutations,
            Some(self),
        )
        .await?;
        Ok(mutations.len() > before)
    }
}

async fn plan_authors(
    library: &Library,
    work_id: &str,
    provider: &str,
    authors: &[EnrichmentAuthor],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
    mut revision: Option<&mut MetadataRevision<'_>>,
) -> Result<(), ConnectError> {
    let catalog = library.catalog();
    let source_provider =
        identity::canonical_provider_slug(provider).unwrap_or_else(|_| provider.to_owned());
    let namespace =
        identity::canonical_publication_provider(provider).unwrap_or_else(|_| provider.to_owned());

    let mut credits: BTreeSet<_> = library
        .media()
        .people(work_id)
        .await?
        .into_iter()
        .map(|author| (author.person_id, author.role))
        .collect();
    let mut pending = BTreeMap::new();
    let mut proposed = BTreeSet::new();
    for (idx, author) in authors.iter().enumerate() {
        facts::validate_public_text(&author.display_name, "enrichment author name")?;
        let role = if author.role.trim().is_empty() {
            "author".to_owned()
        } else {
            author.role.trim().to_owned()
        };
        facts::validate_public_text(&role, "enrichment author role")?;
        let ext_val = author
            .external_id
            .clone()
            .unwrap_or_else(|| format!("name:{}", author.display_name.trim().to_ascii_lowercase()));
        facts::validate_public_text(&ext_val, "author external id")?;
        if !proposed.insert((ext_val.clone(), role.clone())) {
            continue;
        }
        let ext_id = ExternalId {
            namespace: namespace.clone(),
            value: ext_val,
        };
        let author_ref = if let Some(existing) = pending.get(&ext_id.value) {
            ItemRef::Temp(String::clone(existing))
        } else {
            let lookup = catalog
                .lookup(
                    Some(PUBLIC_IDENTITY_TYPE.into()),
                    ext_id.clone(),
                    String::new(),
                    2,
                )
                .await?;
            if lookup.entries.len() > 1 || lookup.has_more {
                return Err(ConnectError::failed_precondition(
                    "ambiguous author identity",
                ));
            }
            if let Some(found) = lookup.entries.first() {
                if !credits.insert((found.item.id.clone(), role.clone())) {
                    continue;
                }
                ItemRef::Id(found.item.id.clone())
            } else {
                let temp_id = format!("{temp_prefix}-author-{idx}");
                pending.insert(ext_id.value.clone(), temp_id.clone());
                let mut props = ItemProperties::from([(
                    facts::SOURCE_PROVIDER.into(),
                    Value::String(source_provider.clone()),
                )]);
                if !author.aliases.is_empty() {
                    props.insert(
                        facts::ALIASES_PROPERTY.into(),
                        serde_json::json!(author.aliases),
                    );
                }
                if let Some(url) = &author.source_url {
                    facts::validate_public_url(url, "enrichment author url")?;
                    props.insert(facts::SOURCE_URL.into(), Value::String(url.clone()));
                }
                mutations.push(record_mutation(
                    temp_id.clone(),
                    Record {
                        type_id: PUBLIC_IDENTITY_TYPE.into(),
                        title: author.display_name.clone(),
                        external_id: Some(ext_id.clone()),
                        properties: props,
                    },
                )?);
                ItemRef::Temp(temp_id)
            }
        };
        let source = format!("enrichment:{source_provider}");
        let mut properties = ItemProperties::new();
        if let Some(batch) = revision.as_deref_mut() {
            properties.insert(
                facts::SOURCE_KEY.into(),
                source_key(&batch.command, batch.record.authors.len()).into(),
            );
            batch.record.authors.push(AuthorChange {
                identity: ext_id,
                source: source.clone(),
                role: role.clone(),
            });
        }
        mutations.push(assertion_mutation(
            format!("{temp_prefix}-author-edge-{idx}"),
            AUTHORED_RELATION.into(),
            author_ref,
            ItemRef::Id(work_id.to_owned()),
            Assertion {
                source,
                confirmed: true,
                role: Some(role),
                properties,
            },
        )?);
    }
    Ok(())
}

impl MediaLibrary<'_> {
    /// Include both manually confirmed people and provider identities, without
    /// claiming that equal names from two namespaces identify the same person.
    pub async fn people(&self, work_id: &str) -> Result<Vec<MediaPerson>, ConnectError> {
        let entries = self
            .entries(
                ItemQueryScope::Parents {
                    child: work_id.into(),
                    relation: AUTHORED_RELATION.into(),
                },
                ItemFilter {
                    types: vec![AUTHOR_TYPE.into()],
                    properties: vec![],
                }
                .into(),
            )
            .await?;
        let mut authors = BTreeMap::new();
        for entry in entries {
            if entry.item.alive
                && let Some(edge) = entry.edge
            {
                let role = edge
                    .properties
                    .get(ROLE_PROPERTY)
                    .and_then(Value::as_str)
                    .unwrap_or("author");
                authors.insert(
                    (entry.item.id.clone(), role.to_owned()),
                    MediaPerson {
                        person_id: entry.item.id,
                        name: entry.item.title,
                        role: role.into(),
                    },
                );
            }
        }
        Ok(authors.into_values().collect())
    }

    /// Discover outstanding batches even for author-only enrichment after reopening.
    pub async fn author_commands(&self, work_id: &str) -> Result<Vec<AuthorBatch>, ConnectError> {
        let work = self.0.catalog().get(work_id.into()).await?;
        if facts::is_field_locked(&facts::read_locked_fields(&work), "authors") {
            return Ok(vec![]);
        }
        let mut commands = BTreeSet::new();
        for entry in self
            .entries(
                ItemQueryScope::Parents {
                    child: work_id.into(),
                    relation: AUTHORED_RELATION.into(),
                },
                Default::default(),
            )
            .await?
        {
            if let Some(edge) = entry.edge
                && let Some((command, slot)) = edge
                    .properties
                    .get(facts::SOURCE_KEY)
                    .and_then(Value::as_str)
                    .and_then(|key| key.strip_prefix("metadata:"))
                    .and_then(|key| key.split_once(':'))
                && Uuid::parse_str(command).is_ok()
                && slot.parse::<usize>().is_ok()
            {
                commands.insert(command.to_owned());
            }
        }
        let mut batches = Vec::new();
        for command_id in commands.into_iter().rev() {
            let revision = self.revision(work_id, &command_id).await?;
            let owned = self
                .owned_author_edges(work_id, &command_id, revision.authors)
                .await?;
            if !owned.is_empty() {
                batches.push(AuthorBatch {
                    command_id,
                    authors: owned.into_iter().map(|(_, person)| person).collect(),
                });
            }
        }
        Ok(batches)
    }

    // The preview and undo must use the same ownership checks. Undo always
    // repeats them under its pinned graph version.
    pub(super) async fn owned_author_edges(
        &self,
        work_id: &str,
        command: &str,
        changes: Vec<AuthorChange>,
    ) -> Result<Vec<(String, MediaPerson)>, ConnectError> {
        let mut owned = Vec::new();
        for (slot, change) in changes.into_iter().enumerate() {
            let lookup = self
                .0
                .catalog()
                .lookup(
                    Some(PUBLIC_IDENTITY_TYPE.into()),
                    change.identity,
                    String::new(),
                    2,
                )
                .await?;
            let [person] = lookup.entries.as_slice() else {
                continue;
            };
            if lookup.has_more {
                continue;
            }
            let expected = ItemProperties::from([
                (SOURCE_PROPERTY.into(), change.source.into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
                (ROLE_PROPERTY.into(), change.role.clone().into()),
                (facts::SOURCE_KEY.into(), source_key(command, slot).into()),
            ]);
            let mut matches = self
                .edges(&person.item.id, AUTHORED_RELATION, work_id)
                .await?
                .into_iter()
                .filter_map(|entry| entry.edge)
                .filter(|edge| {
                    edge.name.is_empty() && edge.types.is_empty() && edge.properties == expected
                });
            if let Some(edge) = matches.next()
                && matches.next().is_none()
            {
                owned.push((
                    edge.id,
                    MediaPerson {
                        person_id: person.item.id.clone(),
                        name: person.item.title.clone(),
                        role: change.role,
                    },
                ));
            }
        }
        Ok(owned)
    }

    /// People require separate approval. Title and summary priorities never grant this write.
    pub async fn apply_metadata_authors(
        &self,
        work_id: &str,
        provider: &str,
        authors: &[EnrichmentAuthor],
    ) -> Result<Option<String>, ConnectError> {
        identifier(provider)?;
        if authors.is_empty() {
            return Ok(None);
        }
        let version = self.0.state().await?.applied_version;
        let work = self.0.catalog().get(work_id.into()).await?;
        let mut mutations = vec![];
        let mut revision = MetadataRevision::new(&work);
        if !revision
            .append_authors(self.0, provider, authors, "approved", &mut mutations)
            .await?
        {
            return Ok(None);
        }
        let command = revision.append(&mut mutations);
        Box::pin(self.0.catalog().patch_work_metadata_with_extra_mutations(
            work_id,
            &WorkMetadataPatch::default(),
            mutations,
            Some(version),
            None,
        ))
        .await?;
        Ok(command)
    }
}
