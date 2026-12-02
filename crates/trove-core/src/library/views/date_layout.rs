//! Indexed presentation coordinates for a dated media member.
use super::{executor, plan, readable_names};
use crate::library::{ItemPredicate, ItemProperties, ItemPropertyState};
use serde::{Deserialize, Serialize};
use weft_core::ConnectError;
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};

pub(super) const CREATOR: &str = "trove:date_creator";
pub(super) const ASSET: &str = "trove:date_asset";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateLeaf {
    CreatorFlat,
    CreatorPage,
}

impl DateLeaf {
    pub(super) const ALL: [Self; 2] = [Self::CreatorFlat, Self::CreatorPage];

    pub(super) const fn property(self) -> &'static str {
        match self {
            Self::CreatorFlat => "trove:date_creator_flat",
            Self::CreatorPage => "trove:date_creator_page",
        }
    }
}

pub(super) fn schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_layout:schema:v1");
    for name in [CREATOR, ASSET]
        .into_iter()
        .chain(DateLeaf::ALL.map(|kind| kind.property()))
    {
        set.property(
            name,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        );
    }
    set
}

pub(super) fn present(property: &str) -> ItemPredicate {
    ItemPredicate::PropertyState {
        property: property.into(),
        state: ItemPropertyState::Present,
    }
}

/// Coordinates established by the source for a loose page. The importing
/// transaction puts both grouping keys on the Artifact and the exact leaf
/// names on its eligible binding. A proven provider Work uses its Work layout.
pub fn creator_placement(
    creator: &str,
    asset: &str,
    ordinal: u32,
    extension: &str,
) -> Result<(ItemProperties, ItemProperties), ConnectError> {
    let creator = group_component(creator)?;
    let asset = group_component(asset)?;
    if ordinal == 0
        || extension.is_empty()
        || extension.len() > 16
        || !extension.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(plan::invalid("invalid date creator page"));
    }
    let page = format!("p{ordinal:04}.{}", extension.to_ascii_lowercase());
    let binding = [
        (
            DateLeaf::CreatorFlat.property().into(),
            format!("{asset}{page}").into(),
        ),
        (DateLeaf::CreatorPage.property().into(), page.into()),
    ]
    .into();
    let artifact = [
        (CREATOR.into(), creator.into()),
        (ASSET.into(), asset.into()),
    ]
    .into();
    Ok((artifact, binding))
}

fn group_component(value: &str) -> Result<String, ConnectError> {
    executor::validate_components(&[value.to_owned()], 1)?;
    let encoded = readable_names::component(value)?;
    if !readable_names::decode(&encoded)?.1 {
        return Ok(value.to_owned());
    }
    // Preserve an exact, queryable group value even if escaping expands the
    // UTF-8 prefix. Reserve the hash before choosing the prefix.
    let hash = blake3::hash(value.as_bytes()).to_hex();
    let suffix = format!("~{}", &hash[..8]);
    let mut end = value.floor_char_boundary(readable_names::BASE_BYTES - suffix.len());
    loop {
        let candidate = format!("{}{suffix}", &value[..end]);
        let encoded = readable_names::component(&candidate)?;
        if !readable_names::decode(&encoded)?.1 {
            return Ok(candidate);
        }
        end = value.floor_char_boundary(end - 1);
    }
}
