//! Schema declarations for unified `trove:view` Metadata Items.

use super::{VIEW_DEFINITION_PROPERTY, VIEW_ENABLED_PROPERTY, VIEW_SCHEMA_ID, VIEW_TYPE};
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};

pub fn view_schema() -> SchemaSet {
    let mut set = SchemaSet::new(VIEW_SCHEMA_ID);
    set.item_type(VIEW_TYPE);
    for (name, value_type) in [
        (VIEW_DEFINITION_PROPERTY, ItemSchemaValueType::Object),
        (VIEW_ENABLED_PROPERTY, ItemSchemaValueType::Bool),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, false);
    }
    set
}
