//! Indexed presentation coordinates for a dated media member.
use super::{executor, plan, readable_names};
use crate::library::{ItemPredicate, ItemProperties, ItemPropertyState};
use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;
use weft_core::ConnectError;
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};

pub(super) const CREATOR: &str = "trove:date_creator";
pub(super) const ASSET: &str = "trove:date_asset";
pub(super) const HISTORICAL_VIDEO_CHANNEL: &str = "trove:date_video_channel";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateLeaf {
    CreatorFlat,
    CreatorPage,
    HistoricalVideo,
}

impl DateLeaf {
    pub(super) const ALL: [Self; 3] = [Self::CreatorFlat, Self::CreatorPage, Self::HistoricalVideo];

    pub(super) const fn property(self) -> &'static str {
        match self {
            Self::CreatorFlat => "trove:date_creator_flat",
            Self::CreatorPage => "trove:date_creator_page",
            Self::HistoricalVideo => "trove:date_video_leaf",
        }
    }
}

pub(super) fn schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_layout:schema:v2");
    for name in [CREATOR, ASSET, HISTORICAL_VIDEO_CHANNEL]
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

/// One exact old view edge with its matching Artifact and File evidence.
/// The caller joins the historical path and the registered output to the
/// same Artifact and blob before supplying a recorded destination.
pub struct HistoricalVideoPath<'a> {
    pub view: &'a str,
    pub rule: &'a str,
    pub day: &'a str,
    pub type_group: &'a str,
    pub source: &'a str,
    pub logical: &'a str,
    /// Registered path under the managed root, including the view component.
    pub registered: Option<&'a str>,
}

pub fn historical_video_placement(
    path: HistoricalVideoPath<'_>,
    provider: &super::ProviderViewSpec,
) -> Result<Option<(ItemProperties, ItemProperties)>, ConnectError> {
    if !provider.date_fold_historical_video
        || provider.id != path.source
        || path.view != "date-type"
        || path.rule != "date_type"
        || path.type_group != "video"
    {
        return Ok(None);
    }
    let logical = path_components(path.logical)?;
    if !logical.starts_with(&[path.day.into(), path.type_group.into()])
        || !chrono::NaiveDate::parse_from_str(path.day, "%Y-%m-%d")
            .is_ok_and(|day| day.to_string() == path.day)
    {
        return Ok(None);
    }
    let channel = match logical.as_slice() {
        [_, _, _] => None,
        [_, _, source, channel, rest @ ..] if source == path.source && !rest.is_empty() => {
            Some(group_component(channel)?)
        }
        _ => return Ok(None),
    };
    let parent_len = if channel.is_some() { 4 } else { 2 };
    let mut leaf = logical
        .last()
        .cloned()
        .ok_or_else(|| plan::invalid("missing historical video name"))?;
    if let Some(registered) = path.registered {
        let registered = path_components(registered)?;
        if registered.len() == parent_len + 2
            && registered[0] == path.view
            && registered[1..=parent_len] == logical[..parent_len]
        {
            leaf.clone_from(&registered[parent_len + 1]);
        } else {
            return Err(plan::invalid(
                "historical video output does not match its folded parent",
            ));
        }
    }
    let key = DateLeaf::HistoricalVideo.property().to_owned();
    let binding = [(key.clone(), leaf.clone().into())].into();
    let mut artifact = ItemProperties::from([(key, leaf.into())]);
    if let Some(channel) = channel {
        artifact.insert(HISTORICAL_VIDEO_CHANNEL.into(), channel.into());
    }
    Ok(Some((artifact, binding)))
}

fn path_components(path: &str) -> Result<Vec<String>, ConnectError> {
    let components = path
        .split('/')
        .map(|part| part.nfc().collect())
        .collect::<Vec<String>>();
    executor::validate_components(&components, 256)?;
    Ok(components)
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
