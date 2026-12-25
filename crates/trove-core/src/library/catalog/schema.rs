use super::facts::*;
use super::*;
use std::collections::BTreeMap;
use weft_core::items::{
    ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemSchemaCardinality,
    ItemSchemaValueType, PROPERTY_SCHEMA_TYPE, PageItems, RELATION_SCHEMA_TYPE,
    SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE, schema::SchemaSet,
};

pub const MEDIA_SIMILARITY_SCHEMA_ID: &str = "trove:catalog:media-similarity-schema:v1";
pub const MEDIA_SIMILARITY_SCHEMA_V2_ID: &str = "trove:catalog:media-similarity-schema:v2";
pub const MEDIA_SIMILARITY_SCHEMA_V3_ID: &str = "trove:catalog:media-similarity-schema:v3";

pub use super::facts::{
    MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_BITRATE_BPS, MEDIA_CLARITY_FLAGS,
    MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE, MEDIA_CODEC, MEDIA_EFFECTIVE_RESOLUTION,
    MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_FPS_MILLI, MEDIA_PDQ_HEX, MEDIA_VPDQ_SUMMARY,
    SIM_ALGO_VERSION, SIM_CANONICALIZE_CREATED_AT_MS, SIM_CANONICALIZE_ID,
    SIM_CANONICALIZE_KEEP_FILE, SIM_CANONICALIZE_RECEIPT, SIM_CANONICALIZE_UNDONE,
    SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY, SIM_CLUSTER_NUM,
    SIM_EFFECTIVE_RESOLUTION, SIM_IGNORE_SIGNATURE, SIM_IGNORED_AT_MS, SIM_MATCH_NOTE,
    SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_OVERLAP_MS, SIM_RANK, SIM_RECLAIMABLE_BYTES,
    SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_50MB_200MB, SIM_SAVINGS_200MB_500MB, SIM_SAVINGS_500MB_2GB,
    SIM_SAVINGS_BAND, SIM_SAVINGS_BANDS, SIM_SAVINGS_UNDER_50MB, SIM_SIMILARITY_BPS,
    SIM_SORT_ORDINAL, SIM_TIER, SIM_TIER_CLIP_OVERLAP, SIM_TIER_EDIT_MATCH, SIM_TIER_EXACT,
    SIM_TIER_HIGH_SIMILAR, SIM_TIERS, sim_ignore_signature, sim_savings_band,
};
pub use super::{
    SIMILARITY_CANONICALIZE_NAMESPACE, SIMILARITY_CANONICALIZE_TYPE, SIMILARITY_CLUSTER_NAMESPACE,
    SIMILARITY_CLUSTER_TYPE, SIMILARITY_IGNORE_NAMESPACE, SIMILARITY_IGNORE_TYPE,
    SIMILARITY_MEMBER_RELATION,
};

const RETIRED_CATALOG_RELATIONS: &[&str] = &[WORK_FILE_RELATION, "trove:related_to"];

// An Item's title is user-editable. Only its schema kind and atomic definition
// identify a declaration. Preserve duplicates so conflicts cannot be masked.
type Definitions = BTreeMap<(String, String), Vec<(String, serde_json::Value)>>;

enum ReadDefinitionsOutcome {
    Snapshot {
        definitions: Definitions,
        version: ItemReadVersion,
        pages_read: u32,
        presentation_indexed: bool,
    },
    VersionDrift {
        pages_read: u32,
    },
}

struct VerifiedDefinitions {
    definitions: Definitions,
    version: ItemReadVersion,
    pages_read: u32,
    retries: u32,
    presentation_indexed: bool,
}

/// Exact snapshot version and scan telemetry produced by a verified v4 schema check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SchemaCheckReport {
    pub(super) version: ItemReadVersion,
    pub(super) pages_read: u32,
    pub(super) retries: u32,
    pub(super) complete: bool,
}

async fn definitions(library: &Library) -> Result<Definitions, ConnectError> {
    definitions_with_version(library)
        .await
        .map(|verified| verified.definitions)
}

async fn definitions_with_version(library: &Library) -> Result<VerifiedDefinitions, ConnectError> {
    // A page is a snapshot. Restart once if a write split the declaration set.
    let mut total_pages = 0u32;
    for attempt in 0..2u32 {
        match read_definitions(library).await? {
            ReadDefinitionsOutcome::Snapshot {
                definitions,
                version,
                pages_read,
                presentation_indexed,
            } => {
                total_pages = total_pages.saturating_add(pages_read);
                return Ok(VerifiedDefinitions {
                    definitions,
                    version,
                    pages_read: total_pages,
                    retries: attempt,
                    presentation_indexed,
                });
            }
            ReadDefinitionsOutcome::VersionDrift { pages_read } => {
                total_pages = total_pages.saturating_add(pages_read);
            }
        }
    }
    Err(ConnectError::aborted(
        "catalog changed while reading schema definitions",
    ))
}

async fn read_definitions(library: &Library) -> Result<ReadDefinitionsOutcome, ConnectError> {
    let mut definitions = Definitions::new();
    let mut version = None;
    let mut pages_read = 0u32;
    let mut presentation_indexed = false;
    // Schema kinds are mutually exclusive. Each lookup can use the type index.
    for kind in [TYPE_SCHEMA_TYPE, RELATION_SCHEMA_TYPE, PROPERTY_SCHEMA_TYPE] {
        let mut after = String::new();
        loop {
            pages_read = pages_read.saturating_add(1);
            let page = library
                .query_page(ItemQueryPageRequest {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![kind.into()],
                            properties: Vec::new(),
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    paths: vec![vec![SCHEMA_DEFINITION_PROPERTY.into()]],
                    after: after.clone(),
                    limit: 128,
                })
                .await?;
            if version.as_ref().is_some_and(|v| v != &page.version) {
                return Ok(ReadDefinitionsOutcome::VersionDrift { pages_read });
            }
            version = Some(page.version);
            for (entry, properties) in page.page.entries.into_iter().zip(page.properties) {
                if !entry.item.types.iter().any(|ty| ty == kind) {
                    return Err(ConnectError::internal("missing schema definition kind"));
                }
                let Some(mut value) = properties.values.into_iter().next().and_then(|v| v.value)
                else {
                    return Err(ConnectError::failed_precondition(
                        "missing schema definition",
                    ));
                };
                let name = value
                    .get("name")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| ConnectError::failed_precondition("unnamed schema definition"))?
                    .to_owned();
                // The presentation index is installed by a separate durable command.
                if kind == PROPERTY_SCHEMA_TYPE
                    && name == PRESENTATION_FACTS
                    && value["value_index"] == true
                {
                    presentation_indexed = true;
                    value["value_index"] = false.into();
                }
                definitions
                    .entry((kind.to_owned(), name))
                    .or_default()
                    .push((entry.item.id, value));
            }
            if !page.page.has_more {
                break;
            }
            if page.page.through.is_empty() || page.page.through == after {
                return Err(ConnectError::internal("schema pagination did not advance"));
            }
            after = page.page.through;
        }
    }
    let version =
        version.ok_or_else(|| ConnectError::internal("missing schema definition version"))?;
    Ok(ReadDefinitionsOutcome::Snapshot {
        definitions,
        version,
        pages_read,
        presentation_indexed,
    })
}

/// Each durable command creates all its declarations together. Keep their
/// identities so an interrupted installation can be matched to its manifest.
fn installed_items(
    existing: &Definitions,
    mutations: Vec<ItemMutation>,
    message: &'static str,
) -> Result<BTreeMap<String, String>, ConnectError> {
    let mut items = BTreeMap::new();
    let mut missing = false;
    for mutation in mutations {
        let ItemMutation::Create {
            temp_id,
            types,
            properties,
            ..
        } = mutation
        else {
            continue;
        };
        let expected = &properties[SCHEMA_DEFINITION_PROPERTY];
        let key = (
            types[0].clone(),
            expected["name"]
                .as_str()
                .expect("named schema declaration")
                .to_owned(),
        );
        match existing.get(&key).map(Vec::as_slice) {
            None => missing = true,
            Some([(id, actual)]) if actual == expected => {
                items.insert(temp_id, id.clone());
            }
            _ => return Err(ConnectError::failed_precondition(message)),
        }
    }
    if missing && !items.is_empty() {
        return Err(ConnectError::failed_precondition(message));
    }
    Ok(items)
}

const INCOMPATIBLE_CATALOG: &str =
    "incompatible existing catalog schema detected; rebuild library for current schema v4";
const INCOMPATIBLE_SIMILARITY: &str =
    "incompatible media similarity schema; rebuild library with the complete current declarations";

// All three immutable commands form the current contract. Keep their payloads,
// order and receipt identities identical to Catalog::initialize.
fn similarity_sets() -> [SchemaSet; 3] {
    [
        media_similarity(),
        media_similarity_v2(),
        media_similarity_v3(),
    ]
}

async fn similarity_ready(
    library: &Library,
    existing: &Definitions,
    allow_resume: bool,
) -> Result<bool, ConnectError> {
    let mut commands = Vec::new();
    let mut prefix = 0;
    for set in similarity_sets() {
        let command = set.command(library.space())?;
        let items = installed_items(existing, command.mutations, INCOMPATIBLE_SIMILARITY)?;
        if !items.is_empty() {
            if commands.len() != prefix {
                return Err(ConnectError::failed_precondition(INCOMPATIBLE_SIMILARITY));
            }
            prefix += 1;
        }
        commands.push((command.command_id, items));
    }
    if prefix == 0 || prefix == commands.len() {
        return Ok(prefix != 0);
    }
    if !allow_resume {
        return Err(ConnectError::failed_precondition(INCOMPATIBLE_SIMILARITY));
    }

    // Only an interrupted install needs the journal. Replaying an unknown
    // command ID would create duplicates, so verify the live IDs before writing.
    let state = library.state().await?;
    let mut matched = 0;
    let mut after = 0;
    while after < state.head {
        let page = library
            .client
            .item_page(PageItems {
                space: library.space(),
                epoch: Some(state.epoch.clone()),
                after,
                limit: 128,
            })
            .await?;
        for batch in page.entries {
            let manifest = batch.manifest;
            if !commands.iter().any(|(id, _)| id == &manifest.command_id) {
                continue;
            }
            if matched == prefix
                || commands[matched] != (manifest.command_id, manifest.created_items)
            {
                return Err(ConnectError::failed_precondition(INCOMPATIBLE_SIMILARITY));
            }
            matched += 1;
        }
        if page.through <= after {
            return Err(ConnectError::internal("schema journal did not advance"));
        }
        after = page.through;
    }
    if matched != prefix {
        return Err(ConnectError::failed_precondition(INCOMPATIBLE_SIMILARITY));
    }
    Ok(false)
}

pub(super) async fn assert_v4_compatible(library: &Library) -> Result<(), ConnectError> {
    assert_v4_compatible_verified(library).await.map(|_| ())
}

pub(super) async fn assert_v4_compatible_verified(
    library: &Library,
) -> Result<SchemaCheckReport, ConnectError> {
    check_v4_definitions(library, false).await
}

/// Strict post-install proof requiring every Catalog v4 declaration group
/// (directories, subscriptions, enrichment properties, work references, core
/// schema, media similarity v1/v2/v3, and the presentation index) to be live
/// and intact. Fails closed if any group was deleted while receipts remained.
pub(super) async fn assert_v4_complete_verified(
    library: &Library,
) -> Result<SchemaCheckReport, ConnectError> {
    check_v4_definitions(library, true).await
}

async fn check_v4_definitions(
    library: &Library,
    require_complete: bool,
) -> Result<SchemaCheckReport, ConnectError> {
    let verified = definitions_with_version(library).await?;
    let existing = &verified.definitions;
    if RETIRED_CATALOG_RELATIONS
        .iter()
        .any(|name| existing.contains_key(&(RELATION_SCHEMA_TYPE.into(), (*name).into())))
    {
        return Err(ConnectError::failed_precondition(INCOMPATIBLE_CATALOG));
    }
    let mut complete = true;
    for mutations in [
        SchemaSet::directories().mutations()?,
        subscriptions().mutations()?,
        enrichment_properties().mutations()?,
        work_references().mutations()?,
        schema().mutations()?,
    ] {
        let items = installed_items(existing, mutations, INCOMPATIBLE_CATALOG)?;
        if items.is_empty() {
            if require_complete {
                return Err(ConnectError::failed_precondition(INCOMPATIBLE_CATALOG));
            }
            complete = false;
        }
    }
    let similarity_complete = similarity_ready(library, existing, !require_complete).await?;
    if !similarity_complete {
        if require_complete {
            return Err(ConnectError::failed_precondition(INCOMPATIBLE_SIMILARITY));
        }
        complete = false;
    }
    if !verified.presentation_indexed {
        if require_complete {
            return Err(ConnectError::failed_precondition(INCOMPATIBLE_CATALOG));
        }
        complete = false;
    }
    Ok(SchemaCheckReport {
        version: verified.version,
        pages_read: verified.pages_read,
        retries: verified.retries,
        complete,
    })
}

/// Walk bounded committed change summaries in `(from, expected]` on `store` and
/// verify whether any commit mutated schema definitions. Always fails closed when
/// epochs differ, summaries are unavailable/compacted, or the page bound is reached.
pub async fn check_definitions_unchanged_in_store(
    store: &weft_storage::Store,
    space: &ItemSpaceKey,
    from: &ItemReadVersion,
    expected: &ItemReadVersion,
    max_pages: usize,
) -> DefinitionsUnchangedOutcome {
    if from == expected {
        return DefinitionsUnchangedOutcome::Unchanged { pages: 0 };
    }
    if from.epoch.is_empty()
        || from.epoch != expected.epoch
        || from.change_head > expected.change_head
    {
        return DefinitionsUnchangedOutcome::Unavailable { pages: 0 };
    }
    let mut cursor = from.clone();
    let mut pages = 0u32;
    while cursor != *expected {
        if pages as usize >= max_pages {
            return DefinitionsUnchangedOutcome::Unavailable { pages };
        }
        pages = pages.saturating_add(1);
        match store
            .item_change_summary_window_through_filtered(
                space,
                &cursor,
                expected,
                expected.change_head,
                |_| false,
            )
            .await
        {
            Ok(Some(page)) => {
                if page.summary.definitions_changed {
                    return DefinitionsUnchangedOutcome::DefinitionsChanged { pages };
                }
                if page.through.epoch != expected.epoch
                    || page.through.change_head <= cursor.change_head
                    || page.through.change_head > expected.change_head
                {
                    return DefinitionsUnchangedOutcome::Unavailable { pages };
                }
                cursor = page.through;
            }
            Ok(None) => return DefinitionsUnchangedOutcome::Unavailable { pages },
            Err(weft_storage::items::ItemError::StaleVersion) => {
                return DefinitionsUnchangedOutcome::StaleVersion { pages };
            }
            Err(_) => return DefinitionsUnchangedOutcome::Unavailable { pages },
        }
    }
    DefinitionsUnchangedOutcome::Unchanged { pages }
}

/// Check the complete current similarity contract without mutating the workspace.
pub async fn similarity_schema_installed(library: &Library) -> Result<bool, ConnectError> {
    similarity_ready(library, &definitions(library).await?, false).await
}

/// Install or resume the current contract. A replay receipt alone
/// cannot prove that the original definitions are still live and unchanged.
pub async fn ensure_similarity_schema(library: &Library) -> Result<bool, ConnectError> {
    if similarity_ready(library, &definitions(library).await?, true).await? {
        return Ok(false);
    }
    let mut changed = false;
    for set in similarity_sets() {
        let command = set.command(library.space())?;
        match library.client.item_apply(command).await {
            Ok(result) if result.receipt.applied && result.receipt.durable => {
                changed |= !result.receipt.duplicate;
            }
            Ok(_) => {
                return Err(ConnectError::internal(
                    "media similarity schema was not durably applied",
                ));
            }
            Err(error)
                if matches!(
                    error.code,
                    connectrpc::ErrorCode::Aborted | connectrpc::ErrorCode::AlreadyExists
                ) && similarity_schema_installed(library).await? =>
            {
                return Ok(changed);
            }
            Err(error) => return Err(error),
        }
    }
    if !similarity_schema_installed(library).await? {
        return Err(ConnectError::failed_precondition(INCOMPATIBLE_SIMILARITY));
    }
    Ok(changed)
}

/// The base Catalog seed is a durable command. Install the subscription declarations
/// once alongside it, keeping existing public identities and schema UUIDs addressable.
pub(super) fn subscriptions() -> SchemaSet {
    let mut set = SchemaSet::new("trove:catalog:subscription-schema:v1");
    set.item_type(SUBSCRIPTION_TYPE).property(
        SUBSCRIPTION_CONFIG_PROPERTY,
        ItemSchemaValueType::Object,
        ItemSchemaCardinality::One,
        false,
    );
    set
}

/// Additive enrichment property declarations installed alongside base Catalog v4
/// so existing v4 workspaces upgrade idempotently without mutating the immutable
/// `trove:catalog:schema:v4` seed command.
pub(super) fn enrichment_properties() -> SchemaSet {
    let mut set = SchemaSet::new("trove:catalog:enrichment-schema:v1");
    set.property(
        LOCKED_FIELDS_PROPERTY,
        ItemSchemaValueType::String,
        ItemSchemaCardinality::Many,
        false,
    );
    set
}

/// Only unresolved targets need a reverse index. Keep the v4 seed immutable.
pub(super) fn work_references() -> SchemaSet {
    let mut set = SchemaSet::new("trove:catalog:work-references:v1");
    set.property(
        projection::WORK_REFERENCES_PROPERTY,
        ItemSchemaValueType::Object,
        ItemSchemaCardinality::One,
        false,
    );
    for key in [
        projection::PENDING_REPLY_PROPERTY,
        projection::PENDING_QUOTE_PROPERTY,
    ] {
        set.property(
            key,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        );
    }
    set
}

/// First durable command of the current media similarity contract.
pub fn media_similarity() -> SchemaSet {
    let mut set = SchemaSet::new(MEDIA_SIMILARITY_SCHEMA_ID);
    set.item_type(SIMILARITY_CLUSTER_TYPE);
    set.relation(
        SIMILARITY_MEMBER_RELATION,
        &[SIMILARITY_CLUSTER_TYPE],
        &[FILE_TYPE],
        ItemSchemaCardinality::Many,
    );
    for (name, value_type, indexed) in [
        // Per-file media analysis properties (outside view HYDRATION_PATHS).
        (MEDIA_ANALYZED_HASH, ItemSchemaValueType::String, true),
        (MEDIA_ANALYSIS_VERSION, ItemSchemaValueType::Integer, true),
        (MEDIA_FP_ALGO, ItemSchemaValueType::String, true),
        (MEDIA_FP_DIGEST, ItemSchemaValueType::String, true),
        (MEDIA_PDQ_HEX, ItemSchemaValueType::String, true),
        (MEDIA_VPDQ_SUMMARY, ItemSchemaValueType::Object, false),
        (MEDIA_CLARITY_SCORE, ItemSchemaValueType::Integer, true),
        (MEDIA_CLARITY_GRADE, ItemSchemaValueType::String, true),
        (MEDIA_CLARITY_FLAGS, ItemSchemaValueType::Integer, true),
        (
            MEDIA_EFFECTIVE_RESOLUTION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (MEDIA_CODEC, ItemSchemaValueType::String, true),
        (MEDIA_BITRATE_BPS, ItemSchemaValueType::Integer, true),
        (MEDIA_FPS_MILLI, ItemSchemaValueType::Integer, true),
        // Per-cluster and per-edge similarity properties.
        (SIM_TIER, ItemSchemaValueType::String, true),
        (SIM_MEDIA_KIND, ItemSchemaValueType::String, true),
        (SIM_CLUSTER_KEY, ItemSchemaValueType::String, true),
        (SIM_MEMBER_COUNT, ItemSchemaValueType::Integer, true),
        (SIM_ALGO_VERSION, ItemSchemaValueType::Integer, true),
        (SIM_RANK, ItemSchemaValueType::Integer, true),
        (SIM_SORT_ORDINAL, ItemSchemaValueType::Integer, true),
        (SIM_CLARITY_SCORE, ItemSchemaValueType::Integer, true),
        (SIM_CLARITY_GRADE, ItemSchemaValueType::String, true),
        (SIM_EFFECTIVE_RESOLUTION, ItemSchemaValueType::Integer, true),
        (SIM_SIMILARITY_BPS, ItemSchemaValueType::Integer, true),
        (SIM_OVERLAP_MS, ItemSchemaValueType::Integer, false),
        (SIM_MATCH_NOTE, ItemSchemaValueType::String, false),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, indexed);
    }
    set
}

/// Additive media-similarity v2 schema declarations declaring indexed integer
/// `trove:sim:cluster_num` without mutating immutable `media-similarity-schema:v1`.
pub fn media_similarity_v2() -> SchemaSet {
    let mut set = SchemaSet::new(MEDIA_SIMILARITY_SCHEMA_V2_ID);
    set.property(
        SIM_CLUSTER_NUM,
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    set
}

/// Additive media-similarity v3 schema declarations declaring reclaimable-bytes
/// savings bands, ignore markers, and canonicalize rollback receipts without
/// mutating immutable `v1` or `v2`.
pub fn media_similarity_v3() -> SchemaSet {
    let mut set = SchemaSet::new(MEDIA_SIMILARITY_SCHEMA_V3_ID);
    set.item_type(SIMILARITY_IGNORE_TYPE);
    set.item_type(SIMILARITY_CANONICALIZE_TYPE);
    for (name, value_type, indexed) in [
        (SIM_RECLAIMABLE_BYTES, ItemSchemaValueType::Integer, true),
        (SIM_SAVINGS_BAND, ItemSchemaValueType::String, true),
        (SIM_IGNORE_SIGNATURE, ItemSchemaValueType::String, true),
        (SIM_IGNORED_AT_MS, ItemSchemaValueType::Integer, true),
        (SIM_CANONICALIZE_ID, ItemSchemaValueType::String, true),
        (
            SIM_CANONICALIZE_KEEP_FILE,
            ItemSchemaValueType::String,
            true,
        ),
        (SIM_CANONICALIZE_UNDONE, ItemSchemaValueType::Bool, true),
        (
            SIM_CANONICALIZE_CREATED_AT_MS,
            ItemSchemaValueType::Integer,
            true,
        ),
        (SIM_CANONICALIZE_RECEIPT, ItemSchemaValueType::Object, false),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, indexed);
    }
    set
}

/// The seed command's immutable payload and identities are independent of the
/// current index policy. A normal schema edit projects existing owners through
/// the same storage contract used for later property writes.
pub(super) async fn index_presentation(
    library: &Library,
    installed: ItemMutationResult,
) -> Result<ItemMutationResult, ConnectError> {
    if !installed.receipt.durable || !installed.receipt.applied {
        return Err(ConnectError::internal(
            "catalog schema command was not applied",
        ));
    }
    let temp = schema()
        .mutations()?
        .into_iter()
        .find_map(|mutation| match mutation {
            ItemMutation::Create { temp_id, title, .. } if title == PRESENTATION_FACTS => {
                Some(temp_id)
            }
            _ => None,
        })
        .ok_or_else(|| ConnectError::internal("catalog presentation definition is missing"))?;
    let item = installed
        .created_items
        .get(&temp)
        .cloned()
        .ok_or_else(|| ConnectError::internal("catalog presentation identity is missing"))?;
    let value = serde_json::to_value(ItemPropertyDefinition {
        name: PRESENTATION_FACTS.into(),
        value_type: ItemSchemaValueType::Object,
        cardinality: ItemSchemaCardinality::One,
        ref_types: Vec::new(),
        value_index: true,
    })
    .map_err(|_| ConnectError::invalid_argument("invalid catalog schema"))?;
    let mut result = library
        .apply(
            "trove:catalog:presentation-index:v4".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(item),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(value),
                }],
            }],
        )
        .await?;
    if !result.receipt.durable || !result.receipt.applied {
        return Err(ConnectError::internal(
            "catalog name index command was not applied",
        ));
    }
    result.created_items = installed.created_items;
    result.created_edges = installed.created_edges;
    Ok(result)
}

pub fn schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:catalog:schema:v4");
    for name in [
        CATALOG_TYPE,
        PERSON_TYPE,
        PUBLIC_IDENTITY_TYPE,
        AUTHOR_TYPE,
        COLLECTION_TYPE,
        WORK_TYPE,
        WORK_BODY_TYPE,
        ARTIFACT_TYPE,
        FILE_TYPE,
        SOURCE_LOCATION_TYPE,
        TAG_TYPE,
    ] {
        set.item_type(name);
    }
    for (name, source, target, cardinality) in [
        (
            PERSON_IDENTITY_RELATION,
            &[PERSON_TYPE][..],
            &[PUBLIC_IDENTITY_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            AUTHORED_RELATION,
            &[AUTHOR_TYPE][..],
            &[WORK_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            IN_COLLECTION_RELATION,
            &[COLLECTION_TYPE][..],
            &[WORK_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            HAS_BODY_RELATION,
            &[WORK_TYPE][..],
            &[WORK_BODY_TYPE][..],
            ItemSchemaCardinality::One,
        ),
        (
            WORK_ARTIFACT_RELATION,
            &[WORK_TYPE][..],
            &[ARTIFACT_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            ARTIFACT_FILE_RELATION,
            &[ARTIFACT_TYPE][..],
            &[FILE_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            LOCATED_AT_RELATION,
            &[ARTIFACT_TYPE][..],
            &[SOURCE_LOCATION_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            RELATED_WORK_RELATION,
            &[WORK_TYPE][..],
            &[WORK_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            RELATED_ARTIFACT_RELATION,
            &[ARTIFACT_TYPE][..],
            &[ARTIFACT_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            WORK_TAG_RELATION,
            &[CATALOG_TYPE][..],
            &[TAG_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            TAG_PARENT_RELATION,
            &[TAG_TYPE][..],
            &[TAG_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
        (
            TAG_ALIAS_RELATION,
            &[TAG_TYPE][..],
            &[TAG_TYPE][..],
            ItemSchemaCardinality::Many,
        ),
    ] {
        set.relation(name, source, target, cardinality);
    }
    for (name, value_type) in [
        (EXTERNAL_ID_PROPERTY, ItemSchemaValueType::String),
        (SOURCE_PROPERTY, ItemSchemaValueType::String),
        (CONFIRMED_PROPERTY, ItemSchemaValueType::Bool),
        (ROLE_PROPERTY, ItemSchemaValueType::String),
        (RELATION_KIND_PROPERTY, ItemSchemaValueType::String),
        (TAG_SCOPE_REF, ItemSchemaValueType::Ref),
        (PROVIDER_TAG_REF, ItemSchemaValueType::Ref),
        (PROVIDER_TAG_KEY, ItemSchemaValueType::String),
        (SOURCE_PROVIDER, ItemSchemaValueType::String),
        (SOURCE_KEY, ItemSchemaValueType::String),
        (SOURCE_URL, ItemSchemaValueType::String),
        (SOURCE_HOST, ItemSchemaValueType::String),
        (SOURCE_ROOT_ID, ItemSchemaValueType::String),
        (SOURCE_PARENT_DIR, ItemSchemaValueType::String),
        (SOURCE_REL_PATH, ItemSchemaValueType::String),
        (MEDIA_KIND, ItemSchemaValueType::String),
        (MEDIA_MIME, ItemSchemaValueType::String),
        (MEDIA_ROLE, ItemSchemaValueType::String),
        (DISPLAY_UNIT_REF, ItemSchemaValueType::Ref),
        (PAGE_ORDINAL, ItemSchemaValueType::Integer),
        (WIDTH, ItemSchemaValueType::Integer),
        (HEIGHT, ItemSchemaValueType::Integer),
        (DURATION_MS, ItemSchemaValueType::Integer),
        (RATING100, ItemSchemaValueType::Integer),
        (VARIANT_KEY, ItemSchemaValueType::String),
        (IS_PREFERRED, ItemSchemaValueType::Bool),
        (IS_PAID, ItemSchemaValueType::Bool),
        (VISIBILITY, ItemSchemaValueType::String),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, true);
    }
    for name in [SOURCE_DIR_COMPONENTS, ALIASES_PROPERTY] {
        set.property(
            name,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::Many,
            true,
        );
    }
    set.property(
        MOVED_FROM_BINDINGS_PROPERTY,
        ItemSchemaValueType::String,
        ItemSchemaCardinality::Many,
        false,
    );
    for field in TimeField::ALL {
        for property in [field.property(), field.civil_property()] {
            set.property(
                property,
                ItemSchemaValueType::Integer,
                ItemSchemaCardinality::One,
                true,
            );
        }
    }
    for (name, value_type) in [
        (EXT_PROPERTY, ItemSchemaValueType::Object),
        (SUMMARY_PROPERTY, ItemSchemaValueType::String),
        (BODY_FORMAT_PROPERTY, ItemSchemaValueType::String),
        (USER_NOTE_PROPERTY, ItemSchemaValueType::String),
        (DATE_FACTS, ItemSchemaValueType::Object),
        (PRESENTATION_FACTS, ItemSchemaValueType::Object),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, false);
    }
    set
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[tokio::test]
async fn declaration_scan_keeps_each_kind_and_every_property_page() {
    use weft_core::service::Owner;

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "definition-pages");
    assert!(definitions(&library).await.unwrap().is_empty());
    let mut set = SchemaSet::new("schema:fixture");
    set.item_type("fixture:item").relation(
        "fixture:link",
        &["fixture:item"],
        &["fixture:item"],
        ItemSchemaCardinality::Many,
    );
    for n in 0..129 {
        set.property(
            &format!("fixture:value-{n}"),
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            false,
        );
    }
    let applied = library
        .apply("schema:fixture".into(), None, set.mutations().unwrap())
        .await
        .unwrap();
    let current = definitions(&library).await.unwrap();
    assert_eq!(current.len(), 131);
    let installed =
        installed_items(&current, set.mutations().unwrap(), "unexpected schema").unwrap();
    assert_eq!(installed, applied.created_items);
    let mut duplicate = current;
    let existing = duplicate
        .get_mut(&(PROPERTY_SCHEMA_TYPE.into(), "fixture:value-128".into()))
        .unwrap();
    existing.push(existing[0].clone());
    let err = installed_items(&duplicate, set.mutations().unwrap(), "duplicate").unwrap_err();
    assert_eq!(err.code, weft_core::ErrorCode::FailedPrecondition);
    drop(library);
    owner.close().await.unwrap();
}
