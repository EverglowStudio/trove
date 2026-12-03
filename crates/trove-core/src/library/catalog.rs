//! Public people, site identities, works and tags in the shared Item graph.
//!
//! Public identities are authors in their own right. A person can group identities,
//! but catalog operations never read Management accounts or their private credentials.

pub mod facts;
pub mod normalize;
pub mod projection;
mod schema;
pub mod search;
mod subscription;

pub use schema::schema;
pub use subscription::*;

use super::{
    Item, ItemList, ItemMutation, ItemMutationResult, ItemProperties, ItemQueryPage,
    ItemQueryPageRequest, ItemRef, Library,
};
use serde::{Deserialize, Serialize};
use weft_core::{
    ConnectError,
    items::{
        ItemContentKind, ItemFilter, ItemOrderTarget, ItemPredicate, ItemPropertyFilter,
        ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemRelationDirection, ItemRelationFilter,
        ItemRelationMatch, ItemScalar,
    },
};

pub const CATALOG_TYPE: &str = "trove:catalog";
pub const AUTHOR_TYPE: &str = "trove:author";
pub const PERSON_TYPE: &str = "trove:person";
pub const PUBLIC_IDENTITY_TYPE: &str = "trove:public_identity";
pub const WORK_TYPE: &str = "trove:work";
pub const ARTIFACT_TYPE: &str = "file-store:artifact";
pub const TAG_TYPE: &str = "trove:tag";

pub const PERSON_IDENTITY_RELATION: &str = "trove:identity";
pub const AUTHORED_RELATION: &str = "trove:authored";
pub const WORK_FILE_RELATION: &str = "trove:file";
pub const WORK_ARTIFACT_RELATION: &str = "file-store:artifact";
pub const ARTIFACT_FILE_RELATION: &str = "file-store:blob";
pub const WORK_TAG_RELATION: &str = "trove:tagged";
pub const TAG_PARENT_RELATION: &str = "trove:tag_parent";
pub const TAG_ALIAS_RELATION: &str = "trove:tag_alias";

pub const EXTERNAL_ID_PROPERTY: &str = "trove:external_id";
pub const SOURCE_PROPERTY: &str = "trove:source";
pub const CONFIRMED_PROPERTY: &str = "trove:confirmed";
pub const ROLE_PROPERTY: &str = "trove:role";

/// An exact public source identity. Namespace and value are stored as one scalar
/// JSON tuple, so concurrent edits cannot splice two different identity pairs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalId {
    pub namespace: String,
    pub value: String,
}

impl ExternalId {
    /// The canonical scalar stored and indexed under the Catalog external-ID property.
    pub fn key(&self) -> Result<String, ConnectError> {
        nonempty(&self.namespace, 1024, "external ID namespace")?;
        nonempty(&self.value, 2048, "external ID value")?;
        serde_json::to_string(&(&self.namespace, &self.value))
            .map_err(|_| ConnectError::invalid_argument("invalid external identity"))
    }
}

/// Product type IDs are data, independent of the Metadata storage capability.
/// The `trove:management_` prefix is reserved for private Management records.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub type_id: String,
    pub title: String,
    #[serde(default)]
    pub external_id: Option<ExternalId>,
    #[serde(default)]
    pub properties: ItemProperties,
}

/// One source's relationship assertion. Separate sources retain separate edges.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assertion {
    pub source: String,
    pub confirmed: bool,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub properties: ItemProperties,
}

fn nonempty(value: &str, max_bytes: usize, field: &str) -> Result<(), ConnectError> {
    if value.trim().is_empty() || value.len() > max_bytes || value.contains('\0') {
        return Err(ConnectError::invalid_argument(format!("invalid {field}")));
    }
    Ok(())
}

fn reserved(properties: &ItemProperties) -> Result<(), ConnectError> {
    if [
        EXTERNAL_ID_PROPERTY,
        SOURCE_PROPERTY,
        CONFIRMED_PROPERTY,
        ROLE_PROPERTY,
        SUBSCRIPTION_CONFIG_PROPERTY,
    ]
    .iter()
    .any(|key| properties.contains_key(*key))
    {
        return Err(ConnectError::invalid_argument(
            "catalog reserved properties require their typed fields",
        ));
    }
    Ok(())
}

/// Build a bounded batch with temporary references using the normal Library::apply.
/// Retrying the same command and payload returns its original canonical Item IDs.
pub fn record_mutation(temp_id: String, record: Record) -> Result<ItemMutation, ConnectError> {
    nonempty(&record.type_id, 128, "catalog record type")?;
    if record.type_id.starts_with("trove:management_") {
        return Err(ConnectError::invalid_argument(
            "private Management types are not catalog records",
        ));
    }
    if record.type_id == SUBSCRIPTION_TYPE {
        return Err(ConnectError::invalid_argument(
            "subscription records require a typed subscription configuration",
        ));
    }
    reserved(&record.properties)?;
    let mut properties = record.properties;
    if let Some(external) = record.external_id {
        properties.insert(EXTERNAL_ID_PROPERTY.into(), external.key()?.into());
    }
    let mut types = vec![CATALOG_TYPE.into(), record.type_id.clone()];
    if [PERSON_TYPE, PUBLIC_IDENTITY_TYPE].contains(&record.type_id.as_str()) {
        types.push(AUTHOR_TYPE.into());
    }
    Ok(ItemMutation::Create {
        temp_id,
        kind: ItemContentKind::Metadata,
        types,
        title: record.title,
        properties,
        file: None,
    })
}

/// Construct one independent source assertion for a normal shared graph batch.
/// The installed relation definitions validate endpoint business types in storage.
pub fn assertion_mutation(
    temp_id: String,
    relation: String,
    source: ItemRef,
    target: ItemRef,
    assertion: Assertion,
) -> Result<ItemMutation, ConnectError> {
    nonempty(&relation, 128, "catalog relation")?;
    nonempty(&assertion.source, 1024, "assertion source")?;
    reserved(&assertion.properties)?;
    if relation == AUTHORED_RELATION && assertion.role.is_none() {
        return Err(ConnectError::invalid_argument(
            "authored assertions require a role",
        ));
    }
    let mut properties = assertion.properties;
    properties.insert(SOURCE_PROPERTY.into(), assertion.source.into());
    properties.insert(CONFIRMED_PROPERTY.into(), assertion.confirmed.into());
    if let Some(role) = assertion.role {
        nonempty(&role, 128, "assertion role")?;
        properties.insert(ROLE_PROPERTY.into(), role.into());
    }
    Ok(ItemMutation::Link {
        temp_id,
        parent: source,
        child: target,
        relation,
        types: Vec::new(),
        name: String::new(),
        properties,
        order: ItemOrderTarget::End,
    })
}

fn merge_facts(properties: &mut ItemProperties, facts: &facts::Facts) -> Result<(), ConnectError> {
    for (key, value) in facts::fact_properties(facts)? {
        if properties.insert(key, value).is_some() {
            return Err(ConnectError::invalid_argument(
                "duplicate typed fact property",
            ));
        }
    }
    Ok(())
}

/// Add source facts to the same normal Create command and receipt.
pub fn record_with_facts_mutation(
    temp_id: String,
    mut record: Record,
    facts: &facts::Facts,
) -> Result<ItemMutation, ConnectError> {
    if facts.tag.is_some() {
        return Err(ConnectError::invalid_argument(
            "tag assertion facts require an edge",
        ));
    }
    merge_facts(&mut record.properties, facts)?;
    record_mutation(temp_id, record)
}

/// All source, scope, provider, date, role and confirmation facts stay on this
/// assertion. A tag fact's concept must be this edge's canonical target.
pub fn assertion_with_facts_mutation(
    temp_id: String,
    relation: String,
    source: ItemRef,
    target: ItemRef,
    mut assertion: Assertion,
    facts: &facts::Facts,
) -> Result<ItemMutation, ConnectError> {
    if let Some(tag) = &facts.tag
        && target != ItemRef::Id(tag.concept_ref.clone())
    {
        return Err(ConnectError::invalid_argument(
            "tag concept does not match assertion target",
        ));
    }
    merge_facts(&mut assertion.properties, facts)?;
    assertion_mutation(temp_id, relation, source, target, assertion)
}

pub(crate) fn equal(property: &str, value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![property.into()],
        operator: ItemPropertyOperator::Eq,
        value,
    }
}

fn external_id_filter(external_id: &ExternalId) -> Result<ItemFilter, ConnectError> {
    Ok(ItemFilter {
        types: vec![CATALOG_TYPE.into()],
        properties: vec![equal(
            EXTERNAL_ID_PROPERTY,
            ItemScalar::String(external_id.key()?),
        )],
    })
}

/// Borrows the existing Library; it owns no database, worker or transport.
pub struct Catalog<'a> {
    library: &'a Library,
}

impl<'a> Catalog<'a> {
    pub(crate) fn new(library: &'a Library) -> Self {
        Self { library }
    }

    /// Install shared schema Items and their query indexes. The final durable
    /// receipt carries the stable identities installed by the schema command.
    pub async fn initialize(&self) -> Result<ItemMutationResult, ConnectError> {
        let space = self.library.space();
        self.library
            .client
            .item_apply(weft_core::items::schema::SchemaSet::directories().command(space.clone())?)
            .await?;
        self.library
            .client
            .item_apply(schema::subscriptions().command(space.clone())?)
            .await?;
        self.library
            .client
            .item_apply(super::views::date_layout::name_schema().command(space.clone())?)
            .await?;
        self.library
            .saved_views()
            .initialize_historical_flat_aliases()
            .await?;
        self.library
            .saved_views()
            .initialize_historical_import_days()
            .await?;
        let installed = self
            .library
            .client
            .item_apply(schema().command(space)?)
            .await?;
        schema::index_presentation(self.library, installed).await
    }

    pub async fn create(
        &self,
        command_id: String,
        record: Record,
    ) -> Result<ItemMutationResult, ConnectError> {
        self.library
            .apply(
                command_id,
                None,
                vec![record_mutation("record".into(), record)?],
            )
            .await
    }

    pub async fn link(
        &self,
        command_id: String,
        relation: String,
        source: String,
        target: String,
        assertion: Assertion,
    ) -> Result<ItemMutationResult, ConnectError> {
        if relation == WORK_FILE_RELATION {
            let file = self.library.get(target.clone()).await?;
            if file.summary.kind != ItemContentKind::File {
                return Err(ConnectError::invalid_argument(
                    "work file target must have File content",
                ));
            }
        }
        self.library
            .apply(
                command_id,
                None,
                vec![assertion_mutation(
                    "assertion".into(),
                    relation,
                    ItemRef::Id(source),
                    ItemRef::Id(target),
                    assertion,
                )?],
            )
            .await
    }

    pub async fn get(&self, item_id: String) -> Result<Item, ConnectError> {
        let item = self.library.get(item_id).await?;
        if !item.summary.types.iter().any(|value| value == CATALOG_TYPE) {
            return Err(ConnectError::not_found("item is not a catalog record"));
        }
        Ok(item)
    }

    /// Exact identity lookup remains paged; it never silently merges duplicate records.
    pub async fn lookup(
        &self,
        type_id: Option<String>,
        external_id: ExternalId,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        let mut filter = external_id_filter(&external_id)?;
        filter.types.extend(type_id);
        self.library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: filter.into(),
                    order: Vec::new(),
                },
                after,
                limit,
            )
            .await
    }

    /// Query unique works with combined scope, property, relation and ordering conditions.
    /// The work type is intersected with the entire predicate before SQL pagination.
    /// Node scopes return `edge=None`; use Library::query with Children or Parents
    /// to read individual assertions. Restart live keyset pagination after a watch change.
    pub async fn works(
        &self,
        mut query: ItemQuery,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        if !matches!(
            &query.scope,
            ItemQueryScope::All | ItemQueryScope::Roots { .. } | ItemQueryScope::Reachable { .. }
        ) {
            return Err(ConnectError::invalid_argument(
                "work queries require an All, Roots or Reachable scope",
            ));
        }
        query.predicate = ItemPredicate::And {
            predicates: vec![
                query.predicate,
                ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
            ],
        };
        self.library.query(query, after, limit).await
    }

    /// Read current works, selected properties and an exact total from one snapshot.
    pub async fn works_page(
        &self,
        mut request: ItemQueryPageRequest,
    ) -> Result<ItemQueryPage, ConnectError> {
        if !matches!(
            &request.query.scope,
            ItemQueryScope::All | ItemQueryScope::Reachable { .. }
        ) {
            return Err(ConnectError::invalid_argument(
                "work pages require an All or Reachable scope",
            ));
        }
        request.query.predicate = ItemPredicate::And {
            predicates: vec![
                request.query.predicate,
                ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
            ],
        };
        self.library.query_page(request).await
    }

    /// Query unique works by an explicit author, including a public identity without a person.
    /// Role applies to the same evidence edge; parallel source assertions do not repeat a work.
    pub async fn works_by_author(
        &self,
        author_id: String,
        role: Option<String>,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        let role_properties = match role {
            Some(role) => {
                nonempty(&role, 128, "author role")?;
                vec![equal(ROLE_PROPERTY, ItemScalar::String(role))]
            }
            None => Vec::new(),
        };
        self.works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemRelationFilter {
                    relation: AUTHORED_RELATION.into(),
                    direction: ItemRelationDirection::Incoming,
                    targets: vec![author_id],
                    mode: ItemRelationMatch::Any,
                    edge_predicate: ItemFilter {
                        types: Vec::new(),
                        properties: role_properties,
                    }
                    .into(),
                }
                .into(),
                order: Vec::new(),
            },
            after,
            limit,
        )
        .await
    }

    /// Query unique works tagged with this exact tag; aliases and child tags are not expanded.
    pub async fn works_by_tag(
        &self,
        tag_id: String,
        after: String,
        limit: u32,
    ) -> Result<ItemList, ConnectError> {
        self.works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemRelationFilter {
                    relation: WORK_TAG_RELATION.into(),
                    direction: ItemRelationDirection::Outgoing,
                    targets: vec![tag_id],
                    mode: ItemRelationMatch::Any,
                    edge_predicate: Default::default(),
                }
                .into(),
                order: Vec::new(),
            },
            after,
            limit,
        )
        .await
    }
}
