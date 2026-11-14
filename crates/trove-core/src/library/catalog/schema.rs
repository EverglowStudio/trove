use super::facts::*;
use super::*;
use weft_core::items::{
    ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemRelationDefinition,
    ItemSchemaCardinality, ItemSchemaValueType, ItemTypeDefinition, PROPERTY_SCHEMA_TYPE,
    RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE,
};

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
    let temp = mutations()?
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

pub fn mutations() -> Result<Vec<ItemMutation>, ConnectError> {
    let mut out = Vec::new();
    for name in [
        CATALOG_TYPE,
        PERSON_TYPE,
        PUBLIC_IDENTITY_TYPE,
        AUTHOR_TYPE,
        WORK_TYPE,
        TAG_TYPE,
    ] {
        definition(
            &mut out,
            TYPE_SCHEMA_TYPE,
            name,
            ItemTypeDefinition { name: name.into() },
        )?;
    }
    for (name, source, target) in [
        (
            PERSON_IDENTITY_RELATION,
            PERSON_TYPE,
            Some(PUBLIC_IDENTITY_TYPE),
        ),
        (AUTHORED_RELATION, AUTHOR_TYPE, Some(WORK_TYPE)),
        (WORK_FILE_RELATION, WORK_TYPE, None),
        (WORK_TAG_RELATION, WORK_TYPE, Some(TAG_TYPE)),
        (TAG_PARENT_RELATION, TAG_TYPE, Some(TAG_TYPE)),
        (TAG_ALIAS_RELATION, TAG_TYPE, Some(TAG_TYPE)),
    ] {
        definition(
            &mut out,
            RELATION_SCHEMA_TYPE,
            name,
            ItemRelationDefinition {
                name: name.into(),
                source_types: vec![source.into()],
                target_types: target.into_iter().map(str::to_owned).collect(),
                cardinality: ItemSchemaCardinality::Many,
            },
        )?;
    }
    for (name, value_type) in [
        (EXTERNAL_ID_PROPERTY, ItemSchemaValueType::String),
        (SOURCE_PROPERTY, ItemSchemaValueType::String),
        (CONFIRMED_PROPERTY, ItemSchemaValueType::Bool),
        (ROLE_PROPERTY, ItemSchemaValueType::String),
        (TAG_SCOPE_REF, ItemSchemaValueType::Ref),
        (PROVIDER_TAG_REF, ItemSchemaValueType::Ref),
        (PROVIDER_TAG_KEY, ItemSchemaValueType::String),
        (SOURCE_PROVIDER, ItemSchemaValueType::String),
        (SOURCE_KEY, ItemSchemaValueType::String),
        (SOURCE_REL_PATH, ItemSchemaValueType::String),
        (MEDIA_KIND, ItemSchemaValueType::String),
        (MEDIA_MIME, ItemSchemaValueType::String),
        (MEDIA_ROLE, ItemSchemaValueType::String),
        (DISPLAY_UNIT_REF, ItemSchemaValueType::Ref),
        (PAGE_ORDINAL, ItemSchemaValueType::Integer),
    ] {
        definition(
            &mut out,
            PROPERTY_SCHEMA_TYPE,
            name,
            ItemPropertyDefinition {
                name: name.into(),
                value_type,
                cardinality: ItemSchemaCardinality::One,
                ref_types: Vec::new(),
                value_index: true,
            },
        )?;
    }
    definition(
        &mut out,
        PROPERTY_SCHEMA_TYPE,
        SOURCE_DIR_COMPONENTS,
        ItemPropertyDefinition {
            name: SOURCE_DIR_COMPONENTS.into(),
            value_type: ItemSchemaValueType::String,
            cardinality: ItemSchemaCardinality::Many,
            ref_types: Vec::new(),
            value_index: true,
        },
    )?;
    for field in TimeField::ALL {
        for property in [field.property(), field.civil_property()] {
            definition(
                &mut out,
                PROPERTY_SCHEMA_TYPE,
                property,
                ItemPropertyDefinition {
                    name: property.into(),
                    value_type: ItemSchemaValueType::Integer,
                    cardinality: ItemSchemaCardinality::One,
                    ref_types: Vec::new(),
                    value_index: true,
                },
            )?;
        }
    }
    for name in [DATE_FACTS, PRESENTATION_FACTS] {
        definition(
            &mut out,
            PROPERTY_SCHEMA_TYPE,
            name,
            ItemPropertyDefinition {
                name: name.into(),
                value_type: ItemSchemaValueType::Object,
                cardinality: ItemSchemaCardinality::One,
                ref_types: Vec::new(),
                value_index: false,
            },
        )?;
    }
    Ok(out)
}

fn definition(
    out: &mut Vec<ItemMutation>,
    type_id: &str,
    name: &str,
    value: impl Serialize,
) -> Result<(), ConnectError> {
    let value = serde_json::to_value(value)
        .map_err(|_| ConnectError::invalid_argument("invalid catalog schema"))?;
    let temp_id = format!("schema-{}", out.len());
    out.push(ItemMutation::Create {
        temp_id: temp_id.clone(),
        kind: ItemContentKind::Metadata,
        types: vec![type_id.into()],
        title: name.into(),
        properties: [(SCHEMA_DEFINITION_PROPERTY.into(), value.clone())].into(),
        file: None,
    });
    out.push(ItemMutation::EditProperties {
        item: ItemRef::Temp(temp_id),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: Vec::new(),
            key: SCHEMA_DEFINITION_PROPERTY.into(),
            value: ItemPropertyValue::Atomic(value),
        }],
    });
    Ok(())
}
