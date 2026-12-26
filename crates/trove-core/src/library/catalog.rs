//! Public people, site identities, works and tags in the shared Item graph.
//!
//! Public identities are authors in their own right. A person can group identities,
//! but catalog operations never read Management accounts or their private credentials.

pub mod batch_budget;
pub mod facts;
pub mod identity;
pub mod import_status;
pub mod normalize;
pub mod person;
pub mod projection;
pub mod schema;
pub mod search;
pub mod sidecar;
mod subscription;
pub mod taxonomy;

pub use batch_budget::{
    ChangeSummaryBatchPacker, ChangeSummaryBudget, ChangeSummaryBudgetLimits,
    DEFAULT_MAX_DISTINCT_IDS, DEFAULT_MAX_ESTIMATED_BYTES, DEFAULT_MAX_PROPERTY_PATHS,
    PackedMutationBatch, pack_mutation_units, pack_mutation_units_with_snapshots,
};
pub use facts::LOCKED_FIELDS_PROPERTY;
pub use person::{CONFIDENCE_PROPERTY, MergePersonsResult, PersonIdentityLink};
pub use schema::{
    MEDIA_SIMILARITY_SCHEMA_ID, MEDIA_SIMILARITY_SCHEMA_V2_ID, MEDIA_SIMILARITY_SCHEMA_V3_ID,
    media_similarity, media_similarity as media_similarity_schema, media_similarity_v2,
    media_similarity_v2 as media_similarity_schema_v2, media_similarity_v3,
    media_similarity_v3 as media_similarity_schema_v3, schema,
};
pub use subscription::*;
pub use taxonomy::{
    ResolvedTagTaxonomy, TagRelationAssertion, TagTaxonomyEdge, TagTaxonomyRelation,
    TaxonomyConflict, resolve_tag_taxonomy,
};

use super::{
    Item, ItemList, ItemMutation, ItemMutationResult, ItemProperties, ItemQueryPage,
    ItemQueryPageRequest, ItemReadVersion, ItemRef, ItemSpaceKey, Library,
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
pub const COLLECTION_TYPE: &str = "trove:collection";
pub const WORK_TYPE: &str = "trove:work";
pub const WORK_BODY_TYPE: &str = "trove:work_body";
pub const ARTIFACT_TYPE: &str = "trove:artifact";
pub const FILE_TYPE: &str = "trove:file";
pub const SOURCE_LOCATION_TYPE: &str = "trove:source_location";
pub const TAG_TYPE: &str = "trove:tag";
pub const SIMILARITY_CLUSTER_TYPE: &str = "trove:similarity_cluster";
pub const SIMILARITY_CLUSTER_NAMESPACE: &str = "trove:sim-cluster";
pub const SIMILARITY_IGNORE_TYPE: &str = "trove:similarity_ignore";
pub const SIMILARITY_IGNORE_NAMESPACE: &str = "trove:sim-ignore";
pub const SIMILARITY_CANONICALIZE_TYPE: &str = "trove:similarity_canonicalize_receipt";
pub const SIMILARITY_CANONICALIZE_NAMESPACE: &str = "trove:sim-canonicalize";

pub const PERSON_IDENTITY_RELATION: &str = "trove:identity";
pub const AUTHORED_RELATION: &str = "trove:authored";
pub const IN_COLLECTION_RELATION: &str = "trove:in_collection";
pub const HAS_BODY_RELATION: &str = "trove:has_body";
pub const WORK_ARTIFACT_RELATION: &str = "trove:has_artifact";
pub const ARTIFACT_FILE_RELATION: &str = "trove:representation";
pub const LOCATED_AT_RELATION: &str = "trove:located_at";
pub const RELATED_WORK_RELATION: &str = "trove:related_work";
pub const RELATED_ARTIFACT_RELATION: &str = "trove:related_artifact";
pub const WORK_TAG_RELATION: &str = "trove:tagged";
pub const TAG_PARENT_RELATION: &str = "trove:tag_parent";
pub const TAG_ALIAS_RELATION: &str = "trove:tag_alias";
pub const SIMILARITY_MEMBER_RELATION: &str = "trove:similarity_member";
/// Retired `Work -> File` shortcut relation. Removed from the catalog schema,
/// never emitted by projection, and rejected by `assertion_mutation` and
/// `Catalog::link`. Retained temporarily as a constant only while downstream
/// crates finish migrating to `File -> Artifact (representation) -> Work (has_artifact)`.
pub const WORK_FILE_RELATION: &str = "trove:file";

pub const EXTERNAL_ID_PROPERTY: &str = "trove:external_id";
pub const SOURCE_PROPERTY: &str = "trove:source";
pub const CONFIRMED_PROPERTY: &str = "trove:confirmed";
pub const ROLE_PROPERTY: &str = "trove:role";
pub const RELATION_KIND_PROPERTY: &str = "trove:relation_kind";

/// Allowed directed `trove:relation_kind` values on `trove:related_work`.
pub const ALLOWED_RELATED_WORK_KINDS: &[&str] = &["reply_to", "quotes", "revision_of", "child_of"];
/// Allowed directed `trove:relation_kind` values on `trove:related_artifact`.
pub const ALLOWED_RELATED_ARTIFACT_KINDS: &[&str] = &[
    "cover_of",
    "thumbnail_of",
    "subtitle_of",
    "extracted_from",
    "proxy_of",
    "download_version_of",
];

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

    /// Parse and canonicalize a previously encoded [`ExternalId::key`].
    pub fn from_key(key: &str) -> Result<Self, ConnectError> {
        let (namespace, value): (String, String) = serde_json::from_str(key)
            .map_err(|_| ConnectError::invalid_argument("invalid external identity key"))?;
        let id = Self { namespace, value };
        if id.key()? != key {
            return Err(ConnectError::invalid_argument(
                "noncanonical external identity key",
            ));
        }
        Ok(id)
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
        projection::WORK_REFERENCES_PROPERTY,
        projection::PENDING_REPLY_PROPERTY,
        projection::PENDING_QUOTE_PROPERTY,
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
    facts::validate_public_text(&record.title, "catalog record title")?;
    facts::validate_public_properties(&record.properties)?;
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

/// Build a `trove:work_body` Text item mutation for long work bodies (> 2 KiB).
pub fn work_body_mutation(
    temp_id: String,
    title: String,
    format: Option<&str>,
) -> Result<ItemMutation, ConnectError> {
    facts::validate_public_text(&title, "work body title")?;
    let mut properties = ItemProperties::new();
    if let Some(format) = format {
        facts::validate_body_format(format)?;
        properties.insert(facts::BODY_FORMAT_PROPERTY.into(), format.into());
    }
    Ok(ItemMutation::Create {
        temp_id,
        kind: ItemContentKind::Text,
        types: vec![CATALOG_TYPE.into(), WORK_BODY_TYPE.into()],
        title,
        properties,
        file: None,
    })
}

/// Build a `trove:source_location` item mutation with indexed parent directory
/// and directory components derived from `rel_path`.
pub fn source_location_mutation(
    temp_id: String,
    root_id: Option<&str>,
    rel_path: &str,
    external_id: Option<ExternalId>,
) -> Result<ItemMutation, ConnectError> {
    let normalized = identity::normalize_source_rel_path(rel_path)?;
    let components: Vec<String> = normalized.rel_path.split('/').map(str::to_owned).collect();
    super::views::validate_components(&components, 256)?;
    let mut properties = ItemProperties::new();
    if let Some(root_id) = root_id {
        let validated = identity::validate_source_root_id(root_id)?;
        properties.insert(facts::SOURCE_ROOT_ID.into(), validated.into());
    }
    properties.insert(facts::SOURCE_REL_PATH.into(), normalized.rel_path.into());
    properties.insert(
        facts::SOURCE_PARENT_DIR.into(),
        normalized.parent_dir.into(),
    );
    properties.insert(
        facts::SOURCE_DIR_COMPONENTS.into(),
        serde_json::json!(normalized.dir_components),
    );
    record_mutation(
        temp_id,
        Record {
            type_id: SOURCE_LOCATION_TYPE.into(),
            title: normalized.leaf,
            external_id,
            properties,
        },
    )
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
    facts::validate_public_text(&assertion.source, "assertion source")?;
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
        facts::validate_public_text(&role, "assertion role")?;
        properties.insert(ROLE_PROPERTY.into(), role.into());
    }
    facts::validate_edge_properties(&relation, &properties)?;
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

/// Low-cardinality telemetry captured during verified Catalog schema initialization.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogInitStats {
    /// Total schema definition query pages scanned across initial and post-apply checks.
    pub definition_pages: u32,
    /// Cross-page version-drift retries encountered while scanning schema definitions.
    pub definition_scan_retries: u32,
    /// Bounded change-summary pages checked when proving only non-definition items changed.
    pub summary_pages: u32,
    /// Whether a post-apply full definition verification pass was required.
    pub reverified: bool,
}

/// Outcome of checking whether schema definitions changed across `(from, expected]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DefinitionsUnchangedOutcome {
    /// Every commit in `(from, expected]` had `definitions_changed == false`.
    Unchanged { pages: u32 },
    /// At least one commit in `(from, expected]` mutated schema definitions.
    DefinitionsChanged { pages: u32 },
    /// Live space version moved past `expected` during the summary check.
    StaleVersion { pages: u32 },
    /// Epochs differed, history was compacted/overflowed, page cap reached, or no local owner.
    Unavailable { pages: u32 },
}

/// Verified result of [`Catalog::initialize_verified`], pairing the durable schema receipt
/// with the exact `ItemReadVersion` at which Catalog v4 compatibility is proven safe to cache.
#[derive(Clone, Debug)]
pub struct VerifiedCatalogInit {
    pub result: ItemMutationResult,
    pub verified_at: ItemReadVersion,
    pub stats: CatalogInitStats,
}

/// Borrows the existing Library; it owns no database, worker or transport.
pub struct Catalog<'a> {
    library: &'a Library,
}

impl<'a> Catalog<'a> {
    pub(crate) fn new(library: &'a Library) -> Self {
        Self { library }
    }

    /// Canonical additive media-similarity schema declarations shared across
    /// `trove-core` and downstream media-analysis crates.
    pub fn media_similarity_schema() -> weft_core::items::schema::SchemaSet {
        schema::media_similarity()
    }

    /// Canonical additive media-similarity v2 schema declarations declaring
    /// indexed integer `trove:sim:cluster_num`.
    pub fn media_similarity_schema_v2() -> weft_core::items::schema::SchemaSet {
        schema::media_similarity_v2()
    }

    /// Canonical additive media-similarity v3 schema declarations declaring
    /// reclaimable-bytes savings bands, ignore markers, and canonicalize receipts.
    pub fn media_similarity_schema_v3() -> weft_core::items::schema::SchemaSet {
        schema::media_similarity_v3()
    }

    /// Install shared schema Items and their query indexes. Fails closed before
    /// emitting any write when an incompatible older Catalog schema already exists.
    /// The durable base schema receipt carries the stable Catalog identities.
    pub async fn initialize(&self) -> Result<ItemMutationResult, ConnectError> {
        let pre = schema::assert_v4_compatible_verified(self.library).await?;
        let (result, _) = self.apply_schema_commands(pre.base_installed).await?;
        Ok(result)
    }

    /// Install shared schema Items and prove the exact `ItemReadVersion` at which
    /// Catalog v4 compatibility holds so callers can safely cache initialization.
    pub async fn initialize_verified(&self) -> Result<VerifiedCatalogInit, ConnectError> {
        const POST_APPLY_SUMMARY_MAX_PAGES: usize = 32;

        let pre = schema::assert_v4_compatible_verified(self.library).await?;
        let mut stats = CatalogInitStats {
            definition_pages: pre.pages_read,
            definition_scan_retries: pre.retries,
            summary_pages: 0,
            reverified: false,
        };
        let (result, any_applied_new) = self.apply_schema_commands(pre.base_installed).await?;
        let after_version = ItemReadVersion::from(&self.library.state().await?);

        let verified_at = if pre.complete
            && !any_applied_new
            && after_version == pre.version
            && !after_version.epoch.is_empty()
        {
            pre.version
        } else if pre.complete
            && !any_applied_new
            && !pre.version.epoch.is_empty()
            && after_version.epoch == pre.version.epoch
            && after_version.change_head > pre.version.change_head
        {
            match self
                .definitions_unchanged_since(
                    &pre.version,
                    &after_version,
                    POST_APPLY_SUMMARY_MAX_PAGES,
                )
                .await?
            {
                DefinitionsUnchangedOutcome::Unchanged { pages } => {
                    stats.summary_pages = pages;
                    after_version
                }
                DefinitionsUnchangedOutcome::DefinitionsChanged { pages }
                | DefinitionsUnchangedOutcome::StaleVersion { pages }
                | DefinitionsUnchangedOutcome::Unavailable { pages } => {
                    stats.summary_pages = pages;
                    let post = schema::assert_v4_complete_verified(self.library).await?;
                    stats.definition_pages = stats.definition_pages.saturating_add(post.pages_read);
                    stats.definition_scan_retries =
                        stats.definition_scan_retries.saturating_add(post.retries);
                    stats.reverified = true;
                    post.version
                }
            }
        } else {
            let post = schema::assert_v4_complete_verified(self.library).await?;
            stats.definition_pages = stats.definition_pages.saturating_add(post.pages_read);
            stats.definition_scan_retries =
                stats.definition_scan_retries.saturating_add(post.retries);
            stats.reverified = true;
            post.version
        };

        if verified_at.epoch.is_empty() {
            return Err(ConnectError::internal(
                "catalog initialization completed with an empty space epoch",
            ));
        }

        Ok(VerifiedCatalogInit {
            result,
            verified_at,
            stats,
        })
    }

    /// Check whether any committed batch in `(from, expected]` mutated schema
    /// definitions using this library's local `Owner` when available.
    pub async fn definitions_unchanged_since(
        &self,
        from: &ItemReadVersion,
        expected: &ItemReadVersion,
        max_pages: usize,
    ) -> Result<DefinitionsUnchangedOutcome, ConnectError> {
        if from == expected {
            return Ok(DefinitionsUnchangedOutcome::Unchanged { pages: 0 });
        }
        let Some(owner) = self.library.local_owner() else {
            return Ok(DefinitionsUnchangedOutcome::Unavailable { pages: 0 });
        };
        let space = self.library.space();
        let from = from.clone();
        let expected = expected.clone();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    Ok(schema::check_definitions_unchanged_in_store(
                        store, &space, &from, &expected, max_pages,
                    )
                    .await)
                })
            })
            .await
    }

    async fn apply_schema_commands(
        &self,
        base_installed: bool,
    ) -> Result<(ItemMutationResult, bool), ConnectError> {
        // An edited definition can match the current schema despite a different
        // original command digest. Check that receipt before adding any groups.
        let mut any_applied_new = false;
        if !base_installed {
            any_applied_new = self.apply_additional_schema_commands().await?;
        }
        let installed = self
            .library
            .client
            .item_apply(schema().command(self.library.space())?)
            .await?;
        if !installed.receipt.durable || !installed.receipt.applied {
            return Err(ConnectError::internal(
                "catalog schema command was not durably applied",
            ));
        }
        if base_installed {
            any_applied_new = self.apply_additional_schema_commands().await?;
        }
        any_applied_new |= !installed.receipt.duplicate;
        Ok((installed, any_applied_new))
    }

    async fn apply_additional_schema_commands(&self) -> Result<bool, ConnectError> {
        let space = self.library.space();
        let mut any_applied_new = false;
        for command in [
            weft_core::items::schema::SchemaSet::directories().command(space.clone())?,
            schema::subscriptions().command(space.clone())?,
            schema::enrichment_properties().command(space.clone())?,
            schema::media_similarity().command(space.clone())?,
            schema::media_similarity_v2().command(space.clone())?,
            schema::media_similarity_v3().command(space.clone())?,
            schema::work_references().command(space)?,
        ] {
            let applied = self.library.client.item_apply(command).await?;
            if !applied.receipt.durable || !applied.receipt.applied {
                return Err(ConnectError::internal(
                    "catalog schema command was not durably applied",
                ));
            }
            any_applied_new |= !applied.receipt.duplicate;
        }
        Ok(any_applied_new)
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
            return Err(ConnectError::invalid_argument(
                "Work -> File relation trove:file is retired; link via trove:has_artifact and trove:representation",
            ));
        } else if relation == ARTIFACT_FILE_RELATION {
            let file = self.library.get(target.clone()).await?;
            if file.summary.kind != ItemContentKind::File
                || !file.summary.types.iter().any(|ty| ty == FILE_TYPE)
            {
                return Err(ConnectError::invalid_argument(
                    "representation target must be a trove:file item with File content",
                ));
            }
        } else if relation == HAS_BODY_RELATION {
            let body = self.library.get(target.clone()).await?;
            if !matches!(
                body.summary.kind,
                ItemContentKind::Text | ItemContentKind::Structured
            ) {
                return Err(ConnectError::invalid_argument(
                    "work body target must have Text or Structured content",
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

    /// Resolve all live File items belonging to a Work by traversing
    /// `Work -> Artifact (trove:has_artifact) -> File (trove:representation)`.
    pub async fn files_for_work(&self, work_id: &str) -> Result<Vec<Item>, ConnectError> {
        let mut artifact_ids = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Children {
                            parent: work_id.to_owned(),
                            relation: WORK_ARTIFACT_RELATION.into(),
                        },
                        predicate: ItemFilter {
                            types: vec![ARTIFACT_TYPE.into()],
                            properties: Vec::new(),
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await?;
            artifact_ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        let mut file_ids = std::collections::BTreeSet::new();
        for artifact_id in artifact_ids {
            let mut rep_after = String::new();
            loop {
                let page = self
                    .library
                    .query(
                        ItemQuery {
                            scope: ItemQueryScope::Children {
                                parent: artifact_id.clone(),
                                relation: ARTIFACT_FILE_RELATION.into(),
                            },
                            predicate: ItemFilter {
                                types: vec![FILE_TYPE.into()],
                                properties: Vec::new(),
                            }
                            .into(),
                            order: Vec::new(),
                        },
                        rep_after,
                        128,
                    )
                    .await?;
                file_ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
                if !page.has_more {
                    break;
                }
                rep_after = page.through;
            }
        }
        let mut files = Vec::with_capacity(file_ids.len());
        for file_id in file_ids {
            files.push(self.library.get(file_id).await?);
        }
        Ok(files)
    }

    /// Resolve all live Work items associated with a File by traversing
    /// `File <- Artifact (trove:representation) <- Work (trove:has_artifact)`.
    pub async fn works_for_file(&self, file_id: &str) -> Result<Vec<Item>, ConnectError> {
        let mut artifact_ids = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::Parents {
                            child: file_id.to_owned(),
                            relation: ARTIFACT_FILE_RELATION.into(),
                        },
                        predicate: ItemFilter {
                            types: vec![ARTIFACT_TYPE.into()],
                            properties: Vec::new(),
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await?;
            artifact_ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        let mut work_ids = std::collections::BTreeSet::new();
        for artifact_id in artifact_ids {
            let mut work_after = String::new();
            loop {
                let page = self
                    .library
                    .query(
                        ItemQuery {
                            scope: ItemQueryScope::Parents {
                                child: artifact_id.clone(),
                                relation: WORK_ARTIFACT_RELATION.into(),
                            },
                            predicate: ItemFilter {
                                types: vec![WORK_TYPE.into()],
                                properties: Vec::new(),
                            }
                            .into(),
                            order: Vec::new(),
                        },
                        work_after,
                        128,
                    )
                    .await?;
                work_ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
                if !page.has_more {
                    break;
                }
                work_after = page.through;
            }
        }
        let mut works = Vec::with_capacity(work_ids.len());
        for work_id in work_ids {
            works.push(self.library.get(work_id).await?);
        }
        Ok(works)
    }
}
