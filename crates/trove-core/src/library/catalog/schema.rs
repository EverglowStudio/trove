use super::facts::*;
use super::*;
use std::collections::BTreeMap;
use weft_core::items::{
    ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemRelationDefinition,
    ItemSchemaCardinality, ItemSchemaValueType, ItemTypeDefinition, PROPERTY_SCHEMA_TYPE,
    RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE, schema::SchemaSet,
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

/// Fail closed before issuing any schema or index mutations when the workspace
/// already contains an older or incompatible base Catalog schema (e.g. schema v3).
pub(super) async fn assert_v4_compatible(library: &Library) -> Result<(), ConnectError> {
    let mut expected_types: BTreeMap<String, ItemTypeDefinition> = BTreeMap::new();
    let mut expected_relations: BTreeMap<String, ItemRelationDefinition> = BTreeMap::new();
    let mut expected_properties: BTreeMap<String, ItemPropertyDefinition> = BTreeMap::new();

    for mutation in schema().mutations()? {
        let ItemMutation::Create {
            types, properties, ..
        } = mutation
        else {
            continue;
        };
        let Some(def) = properties.get(SCHEMA_DEFINITION_PROPERTY) else {
            continue;
        };
        if types.iter().any(|ty| ty == TYPE_SCHEMA_TYPE) {
            let parsed: ItemTypeDefinition = serde_json::from_value(def.clone())
                .map_err(|_| ConnectError::internal("invalid catalog type schema"))?;
            expected_types.insert(parsed.name.clone(), parsed);
        } else if types.iter().any(|ty| ty == RELATION_SCHEMA_TYPE) {
            let parsed: ItemRelationDefinition = serde_json::from_value(def.clone())
                .map_err(|_| ConnectError::internal("invalid catalog relation schema"))?;
            expected_relations.insert(parsed.name.clone(), parsed);
        } else if types.iter().any(|ty| ty == PROPERTY_SCHEMA_TYPE) {
            let mut parsed: ItemPropertyDefinition = serde_json::from_value(def.clone())
                .map_err(|_| ConnectError::internal("invalid catalog property schema"))?;
            if parsed.name == PRESENTATION_FACTS {
                parsed.value_index = false;
            }
            expected_properties.insert(parsed.name.clone(), parsed);
        }
    }

    let existing_type_items = query_all_schema_items(library, TYPE_SCHEMA_TYPE).await?;
    let existing_relation_items = query_all_schema_items(library, RELATION_SCHEMA_TYPE).await?;
    let existing_property_items = query_all_schema_items(library, PROPERTY_SCHEMA_TYPE).await?;

    let mut found_types: BTreeMap<String, ItemTypeDefinition> = BTreeMap::new();
    let mut found_relations: BTreeMap<String, ItemRelationDefinition> = BTreeMap::new();
    let mut found_properties: BTreeMap<String, ItemPropertyDefinition> = BTreeMap::new();
    let mut has_incompatible = false;

    for item in existing_type_items {
        let Some(raw) = item.properties.get(SCHEMA_DEFINITION_PROPERTY) else {
            continue;
        };
        let Ok(parsed) = serde_json::from_value::<ItemTypeDefinition>(raw.clone()) else {
            continue;
        };
        if expected_types.contains_key(&parsed.name)
            && found_types.insert(parsed.name.clone(), parsed).is_some()
        {
            has_incompatible = true;
        }
    }

    for item in existing_relation_items {
        let Some(raw) = item.properties.get(SCHEMA_DEFINITION_PROPERTY) else {
            continue;
        };
        let Ok(parsed) = serde_json::from_value::<ItemRelationDefinition>(raw.clone()) else {
            continue;
        };
        if RETIRED_CATALOG_RELATIONS.contains(&parsed.name.as_str()) {
            has_incompatible = true;
            continue;
        }
        if expected_relations.contains_key(&parsed.name)
            && found_relations
                .insert(parsed.name.clone(), parsed)
                .is_some()
        {
            has_incompatible = true;
        }
    }

    for item in existing_property_items {
        let Some(raw) = item.properties.get(SCHEMA_DEFINITION_PROPERTY) else {
            continue;
        };
        let Ok(mut parsed) = serde_json::from_value::<ItemPropertyDefinition>(raw.clone()) else {
            continue;
        };
        if expected_properties.contains_key(&parsed.name) {
            if parsed.name == PRESENTATION_FACTS {
                parsed.value_index = false;
            }
            if found_properties
                .insert(parsed.name.clone(), parsed)
                .is_some()
            {
                has_incompatible = true;
            }
        }
    }

    if !has_incompatible
        && found_types.is_empty()
        && found_relations.is_empty()
        && found_properties.is_empty()
    {
        return Ok(());
    }

    if has_incompatible
        || found_types != expected_types
        || found_relations != expected_relations
        || found_properties != expected_properties
    {
        return Err(ConnectError::failed_precondition(
            "incompatible existing catalog schema detected; rebuild library for current schema v4",
        ));
    }
    Ok(())
}

async fn query_all_schema_items(
    library: &Library,
    schema_type: &str,
) -> Result<Vec<weft_core::items::Item>, ConnectError> {
    let mut items = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![schema_type.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await?;
        for entry in &page.entries {
            items.push(library.get(entry.item.id.clone()).await?);
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(items)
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

/// Additive media-similarity schema declarations installed alongside base Catalog v4
/// so existing v4 workspaces upgrade idempotently without mutating `trove:catalog:schema:v4`.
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
        (SIM_CANONICALIZE_KEEP_FILE, ItemSchemaValueType::String, true),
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
