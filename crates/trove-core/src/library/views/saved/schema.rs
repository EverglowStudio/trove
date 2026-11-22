use super::*;
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};

pub fn schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:saved_view:schema:v1");
    set.item_type(SAVED_VIEW_TYPE);
    for (name, value_type) in [
        (PROGRAM_PROPERTY, ItemSchemaValueType::Object),
        (ENABLED_PROPERTY, ItemSchemaValueType::Bool),
    ] {
        set.property(name, value_type, ItemSchemaCardinality::One, false);
    }
    set
}
