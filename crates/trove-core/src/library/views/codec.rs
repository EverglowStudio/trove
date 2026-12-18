//! Strict codec for persisted `trove:view` Metadata Items (zero legacy fallback).
//!
//! Built-in provider-driven mount templates (`Native`, `DateType`) are stored in compact
//! preset form so 25+ provider views stay well under the 16 KiB `MAX_ITEM_PROPERTIES_BYTES`
//! cap while decoding to the exact canonical `ViewMountSpec`.

use super::{
    AppViewQuery, CompiledQuery, MountPresetKind, ProviderViewSpec, VIEW_DEFINITION_PROPERTY,
    VIEW_ENABLED_PROPERTY, ViewActionSpec, ViewDefinition, ViewMountSpec, ViewPlan,
    ViewPresentation, ViewRecord, ViewSource, ViewSpec, plan, presets,
};
use crate::library::{Item, ItemProperties};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use weft_core::{ConnectError, items::MAX_ITEM_PROPERTIES_BYTES};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InlineMountProgram {
    definition: ViewDefinition,
    matching: CompiledQuery,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PresetMountProgram {
    preset: MountPresetKind,
    version: u32,
    providers: Vec<ProviderViewSpec>,
    matching: CompiledQuery,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum EncodedMountProgram {
    Inline(Box<InlineMountProgram>),
    Preset(Box<PresetMountProgram>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EncodedMountSpec {
    program: EncodedMountProgram,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    subroot: Vec<String>,
    #[serde(default)]
    publish: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EncodedViewSpec {
    version: u32,
    name: String,
    source: ViewSource,
    #[serde(default)]
    query: AppViewQuery,
    presentation: ViewPresentation,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    actions: Vec<ViewActionSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mount: Option<EncodedMountSpec>,
}

pub(super) struct EncodedView {
    pub title: String,
    pub value: Value,
}

pub(super) fn encode(spec: &ViewSpec) -> Result<EncodedView, ConnectError> {
    spec.validate()?;
    let mount = spec.mount.as_ref().map(encode_mount).transpose()?;
    let encoded = EncodedViewSpec {
        version: spec.version,
        name: spec.name.clone(),
        source: spec.source.clone(),
        query: spec.query.clone(),
        presentation: spec.presentation.clone(),
        actions: spec.actions.clone(),
        mount,
    };
    let value = serde_json::to_value(encoded)
        .map_err(|_| ConnectError::invalid_argument("view definition encoding failed"))?;
    Ok(EncodedView {
        title: spec.name.clone(),
        value,
    })
}

fn encode_mount(mount: &ViewMountSpec) -> Result<EncodedMountSpec, ConnectError> {
    ViewPlan::compiled_hash(&mount.definition, &mount.matching)?;
    let program = if mount.definition == presets::native_with_providers(&mount.definition.providers)
    {
        EncodedMountProgram::Preset(Box::new(PresetMountProgram {
            preset: MountPresetKind::Native,
            version: mount.definition.identity.version,
            providers: mount.definition.providers.clone(),
            matching: mount.matching.clone(),
        }))
    } else if mount.definition == presets::date_type_with_providers(&mount.definition.providers) {
        EncodedMountProgram::Preset(Box::new(PresetMountProgram {
            preset: MountPresetKind::DateType,
            version: mount.definition.identity.version,
            providers: mount.definition.providers.clone(),
            matching: mount.matching.clone(),
        }))
    } else {
        EncodedMountProgram::Inline(Box::new(InlineMountProgram {
            definition: mount.definition.clone(),
            matching: mount.matching.clone(),
        }))
    };
    Ok(EncodedMountSpec {
        program,
        subroot: mount.subroot.clone(),
        publish: mount.publish,
    })
}

pub(super) fn properties(encoded: &EncodedView, enabled: bool) -> ItemProperties {
    [
        (VIEW_DEFINITION_PROPERTY.into(), encoded.value.clone()),
        (VIEW_ENABLED_PROPERTY.into(), enabled.into()),
    ]
    .into()
}

/// Validate the exact serialized compact JSON byte size of the ENTIRE Item property map,
/// including keys, escaping, enabled flag, and unrelated existing properties (`<= 16 KiB`).
pub fn check_properties_size(properties: &ItemProperties) -> Result<usize, ConnectError> {
    let bytes = serde_json::to_vec(properties)
        .map_err(|_| ConnectError::invalid_argument("view property encoding failed"))?;
    if bytes.len() > MAX_ITEM_PROPERTIES_BYTES {
        return Err(ConnectError::resource_exhausted(format!(
            "view properties exceed 16 KiB budget ({} > {MAX_ITEM_PROPERTIES_BYTES} bytes)",
            bytes.len()
        )));
    }
    Ok(bytes.len())
}

pub(super) fn apply_runtime_providers(
    definition: &ViewDefinition,
    runtime_providers: &[ProviderViewSpec],
) -> Result<ViewDefinition, ConnectError> {
    presets::validate_provider_specs(runtime_providers)?;
    let Some(preset_kind) = plan::detect_preset_kind(definition) else {
        return Ok(definition.clone());
    };
    let mut canonical = runtime_providers.to_vec();
    canonical.sort_by(|a, b| a.id.cmp(&b.id));
    let mut rebuilt = match preset_kind {
        MountPresetKind::Native => presets::native_with_providers(&canonical),
        MountPresetKind::DateType => presets::date_type_with_providers(&canonical),
    };
    rebuilt.identity = definition.identity.clone();
    rebuilt.query = definition.query.clone();
    rebuilt.unit = definition.unit.clone();
    rebuilt.dates = definition.dates.clone();
    rebuilt.minimum_date = definition.minimum_date.clone();
    rebuilt.order = definition.order.clone();
    Ok(rebuilt)
}

pub(super) fn decode(item: Item) -> Result<ViewRecord, ConnectError> {
    decode_with_runtime_providers(item, None)
}

pub(super) fn decode_with_runtime_providers(
    item: Item,
    runtime_providers: Option<&[ProviderViewSpec]>,
) -> Result<ViewRecord, ConnectError> {
    if let Some(providers) = runtime_providers {
        presets::validate_provider_specs(providers)?;
    }
    check_properties_size(&item.properties)?;
    let raw_value = item
        .properties
        .get(VIEW_DEFINITION_PROPERTY)
        .ok_or_else(|| ConnectError::invalid_argument("missing trove:view:definition property"))?;
    let encoded: EncodedViewSpec = serde_json::from_value(raw_value.clone())
        .map_err(|_| ConnectError::invalid_argument("invalid trove:view:definition payload"))?;
    // Shared Weft query DTOs inside `CompiledQuery` allow unknown JSON fields; reject any
    // unknown or missing field in the persisted view contract via exact round-trip equality.
    let canonical = serde_json::to_value(&encoded)
        .map_err(|_| ConnectError::invalid_argument("view definition re-encoding failed"))?;
    if canonical != *raw_value {
        return Err(ConnectError::invalid_argument(
            "unknown or non-canonical fields in trove:view:definition",
        ));
    }
    let mount = encoded
        .mount
        .map(|m| decode_mount(m, runtime_providers))
        .transpose()?;
    let spec = ViewSpec {
        version: encoded.version,
        name: encoded.name,
        source: encoded.source,
        query: encoded.query,
        presentation: encoded.presentation,
        actions: encoded.actions,
        mount,
    };
    spec.validate()?;
    let enabled = item
        .properties
        .get(VIEW_ENABLED_PROPERTY)
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            ConnectError::invalid_argument("missing or invalid trove:view:enabled flag")
        })?;
    Ok(ViewRecord {
        item_id: item.summary.id,
        spec,
        enabled,
    })
}

fn decode_mount(
    encoded: EncodedMountSpec,
    runtime_providers: Option<&[ProviderViewSpec]>,
) -> Result<ViewMountSpec, ConnectError> {
    let (definition, matching) = match encoded.program {
        EncodedMountProgram::Inline(inline) => {
            let definition = if let Some(providers) = runtime_providers {
                apply_runtime_providers(&inline.definition, providers)?
            } else {
                inline.definition
            };
            (definition, inline.matching)
        }
        EncodedMountProgram::Preset(preset) => {
            presets::validate_provider_specs(&preset.providers)?;
            let expected_version = match preset.preset {
                MountPresetKind::Native => presets::VIEW_VERSION,
                MountPresetKind::DateType => presets::DATE_TYPE_VIEW_VERSION,
            };
            if preset.version != expected_version {
                return Err(ConnectError::invalid_argument(
                    "unsupported view mount preset version",
                ));
            }
            let effective_providers = if let Some(providers) = runtime_providers {
                let mut canonical = providers.to_vec();
                canonical.sort_by(|a, b| a.id.cmp(&b.id));
                canonical
            } else {
                preset.providers
            };
            let definition = match preset.preset {
                MountPresetKind::Native => presets::native_with_providers(&effective_providers),
                MountPresetKind::DateType => {
                    presets::date_type_with_providers(&effective_providers)
                }
            };
            (definition, preset.matching)
        }
    };
    ViewPlan::compiled_hash(&definition, &matching)?;
    Ok(ViewMountSpec {
        definition,
        matching,
        subroot: encoded.subroot,
        publish: encoded.publish,
    })
}
