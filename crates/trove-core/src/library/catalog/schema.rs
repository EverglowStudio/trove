use super::facts::*;
use super::*;
use weft_core::items::{
    ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemSchemaCardinality,
    ItemSchemaValueType, SCHEMA_DEFINITION_PROPERTY, schema::SchemaSet,
};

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
            "trove:catalog:presentation-index:v1".into(),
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
