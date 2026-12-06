use super::*;
use serde_json::Value;
use weft_core::items::MAX_ITEM_PROPERTIES_BYTES;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SavedPresetKind {
    Native,
    DateType,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InlineProgram {
    definition: ViewDefinition,
    matching: CompiledQuery,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PresetProgram {
    preset: SavedPresetKind,
    version: u32,
    providers: Vec<ProviderViewSpec>,
    matching: CompiledQuery,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Program {
    Inline(Box<InlineProgram>),
    Preset(Box<PresetProgram>),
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
    let program = if definition == presets::native_with_providers(&definition.providers) {
        Program::Preset(Box::new(PresetProgram {
            preset: SavedPresetKind::Native,
            version: definition.identity.version,
            providers: definition.providers,
            matching,
        }))
    } else if definition == presets::date_type_with_providers(&definition.providers) {
        Program::Preset(Box::new(PresetProgram {
            preset: SavedPresetKind::DateType,
            version: definition.identity.version,
            providers: definition.providers,
            matching,
        }))
    } else {
        Program::Inline(Box::new(InlineProgram {
            definition,
            matching,
        }))
    };
    let value = serde_json::to_value(program).map_err(|_| plan::invalid("saved view encoding"))?;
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
    let (definition, matching) = match program {
        Program::Inline(inline) => (inline.definition, inline.matching),
        Program::Preset(preset) => {
            presets::validate_provider_specs(&preset.providers)?;
            let (expected_version, definition) = match preset.preset {
                SavedPresetKind::Native => (
                    presets::VIEW_VERSION,
                    presets::native_with_providers(&preset.providers),
                ),
                SavedPresetKind::DateType => (
                    presets::DATE_TYPE_VIEW_VERSION,
                    presets::date_type_with_providers(&preset.providers),
                ),
            };
            if preset.version != expected_version {
                return Err(plan::invalid("unsupported saved view preset version"));
            }
            (definition, preset.matching)
        }
    };
    ViewPlan::compiled_hash(&definition, &matching)?;
    let enabled = item
        .properties
        .get(ENABLED_PROPERTY)
        .and_then(Value::as_bool)
        .ok_or_else(|| plan::invalid("invalid saved view enabled flag"))?;
    Ok(SavedView {
        item_id: item.summary.id,
        definition,
        matching,
        enabled,
    })
}
