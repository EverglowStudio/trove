use super::*;
use weft_core::items::{
    ItemPropertyDefinition, ItemSchemaCardinality, ItemSchemaValueType, ItemTypeDefinition,
    PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY, TYPE_SCHEMA_TYPE,
};

/// Feature-owned schema Items; never appended to Catalog's import schema set.
pub fn mutations() -> Result<Vec<ItemMutation>, ConnectError> {
    let mut out = Vec::new();
    definition(
        &mut out,
        TYPE_SCHEMA_TYPE,
        SAVED_VIEW_TYPE,
        ItemTypeDefinition {
            name: SAVED_VIEW_TYPE.into(),
        },
    )?;
    for (name, value_type) in [
        (PROGRAM_PROPERTY, ItemSchemaValueType::Object),
        (ENABLED_PROPERTY, ItemSchemaValueType::Bool),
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
    definition: impl Serialize,
) -> Result<(), ConnectError> {
    let value = serde_json::to_value(definition)
        .map_err(|_| plan::invalid("saved view schema encoding"))?;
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
