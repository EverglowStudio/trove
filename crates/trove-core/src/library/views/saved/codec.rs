use super::*;
use serde_json::Value;
use weft_core::items::MAX_ITEM_PROPERTIES_BYTES;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Program {
    definition: ViewDefinition,
    matching: CompiledQuery,
}

pub(super) struct EncodedProgram {
    pub title: String,
    pub value: Value,
}

pub(super) fn encode(
    definition: ViewDefinition,
    matching: CompiledQuery,
) -> Result<EncodedProgram, ConnectError> {
    ViewPlan::compiled_hash(&definition, &matching)?;
    let title = definition.identity.id.clone();
    let value = serde_json::to_value(Program {
        definition,
        matching,
    })
    .map_err(|_| plan::invalid("saved view encoding"))?;
    Ok(EncodedProgram { title, value })
}

pub(super) fn properties(program: &EncodedProgram, enabled: bool) -> ItemProperties {
    [
        (PROGRAM_PROPERTY.into(), program.value.clone()),
        (ENABLED_PROPERTY.into(), enabled.into()),
    ]
    .into()
}

/// Match the storage limit against the entire compact JSON property map,
/// including keys, escaping, enabled, and unrelated existing properties.
pub(super) fn check_size(properties: &ItemProperties) -> Result<(), ConnectError> {
    let bytes = serde_json::to_vec(properties)
        .map_err(|_| plan::invalid("saved view property encoding"))?;
    if bytes.len() > MAX_ITEM_PROPERTIES_BYTES {
        return Err(ConnectError::resource_exhausted(
            "saved view properties exceed 16 KiB",
        ));
    }
    Ok(())
}

pub(super) fn decode(item: Item) -> Result<SavedView, ConnectError> {
    check_size(&item.properties)?;
    let value = item
        .properties
        .get(PROGRAM_PROPERTY)
        .ok_or_else(|| plan::invalid("missing saved view program"))?;
    let program: Program = serde_json::from_value(value.clone())
        .map_err(|_| plan::invalid("invalid saved view program"))?;
    // Some shared plan DTOs allow unknown JSON fields. Do not silently discard
    // those fields when reading this exact persisted program contract.
    if serde_json::to_value(&program).map_err(|_| plan::invalid("saved view encoding"))? != *value {
        return Err(plan::invalid("unknown or incomplete saved view program"));
    }
    ViewPlan::compiled_hash(&program.definition, &program.matching)?;
    let enabled = item
        .properties
        .get(ENABLED_PROPERTY)
        .and_then(Value::as_bool)
        .ok_or_else(|| plan::invalid("invalid saved view enabled flag"))?;
    Ok(SavedView {
        item_id: item.summary.id,
        definition: program.definition,
        matching: program.matching,
        enabled,
    })
}
