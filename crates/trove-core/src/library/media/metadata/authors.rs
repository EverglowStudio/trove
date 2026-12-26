//! Approved authors become public identity Items with role-specific assertions.
use super::*;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub async fn append_author_mutations(
    library: &Library,
    work_id: &str,
    provider: &str,
    authors: &[EnrichmentAuthor],
    temp_prefix: &str,
    mutations: &mut Vec<ItemMutation>,
) -> Result<(), ConnectError> {
    let catalog = library.catalog();
    let source_provider =
        identity::canonical_provider_slug(provider).unwrap_or_else(|_| provider.to_owned());
    let namespace =
        identity::canonical_publication_provider(provider).unwrap_or_else(|_| provider.to_owned());

    let mut credits: BTreeSet<_> = library
        .media()
        .author_roles(work_id)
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
                        external_id: Some(ext_id),
                        properties: props,
                    },
                )?);
                ItemRef::Temp(temp_id)
            }
        };
        mutations.push(assertion_mutation(
            format!("{temp_prefix}-author-edge-{idx}"),
            AUTHORED_RELATION.into(),
            author_ref,
            ItemRef::Id(work_id.to_owned()),
            Assertion {
                source: format!("enrichment:{source_provider}"),
                confirmed: true,
                role: Some(role),
                properties: ItemProperties::new(),
            },
        )?);
    }
    Ok(())
}

impl MediaLibrary<'_> {
    /// Include both manually confirmed people and provider identities, without
    /// claiming that equal names from two namespaces identify the same person.
    pub async fn author_roles(&self, work_id: &str) -> Result<Vec<MediaPerson>, ConnectError> {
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

    /// People require separate approval. Title and summary priorities never grant this write.
    pub async fn apply_metadata_authors(
        &self,
        work_id: &str,
        provider: &str,
        authors: &[EnrichmentAuthor],
    ) -> Result<bool, ConnectError> {
        identifier(provider)?;
        if authors.is_empty() {
            return Ok(false);
        }
        let version = self.0.state().await?.applied_version;
        let work = self.0.catalog().get(work_id.into()).await?;
        if facts::is_field_locked(&facts::read_locked_fields(&work), "authors") {
            return Ok(false);
        }
        let mut mutations = vec![];
        append_author_mutations(
            self.0,
            work_id,
            provider,
            authors,
            "approved",
            &mut mutations,
        )
        .await?;
        if mutations.is_empty() {
            return Ok(false);
        }
        Ok(
            Box::pin(self.0.catalog().patch_work_metadata_with_extra_mutations(
                work_id,
                &WorkMetadataPatch::default(),
                mutations,
                Some(version),
                None,
            ))
            .await?
            .changed,
        )
    }
}
