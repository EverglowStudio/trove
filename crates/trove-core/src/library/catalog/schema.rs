use super::*;
use weft_core::items::{
    ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemRelationDefinition,
    ItemSchemaCardinality, ItemSchemaValueType, ItemTypeDefinition, PROPERTY_SCHEMA_TYPE,
    RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE,
};

pub(super) fn mutations() -> Result<Vec<ItemMutation>, ConnectError> {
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
