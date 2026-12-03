//! Indexed presentation coordinates for a dated media member.
use super::{
    executor, file_names,
    names::{NameFacts, NameTemplate, NameToken},
    plan, readable_names,
};
use crate::library::{
    ItemPredicate, ItemProperties, ItemPropertyState,
    catalog::facts::{FactOrigin, TimeValue},
};
use chrono::Datelike;
use serde::{Deserialize, Serialize};
use unicode_normalization::{UnicodeNormalization, is_nfc};
use weft_core::ConnectError;
use weft_core::items::{ItemSchemaCardinality, ItemSchemaValueType, schema::SchemaSet};

pub(crate) const GROUP_TZ: &str = "Asia/Shanghai";
pub const HISTORICAL_IMPORT_DAY: &str = "trove:date:historical_import_day";
pub const HISTORICAL_IMPORT_ORIGIN: &str = "trove:historical_import_origin";
/// Set on a frozen binding without an exact member in the source date view.
pub const HISTORICAL_DATE_EXCLUDED: &str = "trove:date:historical_excluded";
pub(crate) const NAME_CLAIM: &str = "trove:date_name_claim";
pub(crate) const NAME_REQUEST: &str = "trove:date_name_request";
pub(crate) const ASSIGNED_LEAF: &str = "trove:date_assigned_leaf";
pub(crate) const FLAT_ALIAS_CLAIM: &str = "trove:date_flat_alias_claim";
pub(crate) const FLAT_ALIAS_LEAF: &str = "trove:date_flat_alias_leaf";
pub(crate) const FOLDER_CLAIM: &str = "trove:date_work_folder_claim";
pub(crate) const WORK_OWNER: &str = "trove:date_work_owner";
pub(crate) const WORK_FOLDER: &str = "trove:date_work_folder";

pub(super) const CREATOR: &str = "trove:date_creator";
pub(super) const ASSET: &str = "trove:date_asset";
pub(super) const HISTORICAL_VIDEO_CHANNEL: &str = "trove:date_video_channel";
pub(super) const HISTORICAL_OTHER_COLLECTION: &str = "trove:date_other_collection";
pub(super) const HISTORICAL_OTHER_WORK: &str = "trove:date_other_work";

/// The current daily view prefers the archived civil day, then the import
/// instant, then the civil import day. Raw tombstones still carry these facts.
/// An invalid scalar cannot certify where the previous generation placed it.
pub(super) fn retained_import_day(
    properties: &ItemProperties,
) -> Option<Option<super::DateGroupKey>> {
    use crate::library::catalog::facts::TimeField;
    use jiff::{Timestamp, tz::TimeZoneDatabase};

    let import = TimeField::LatestImport;
    let date = if let Some(value) = properties.get(HISTORICAL_IMPORT_DAY) {
        civil_date(value.as_i64()?)?
    } else if let Some(value) = properties.get(import.property()) {
        let time = Timestamp::from_millisecond(value.as_i64()?).ok()?;
        let zone = TimeZoneDatabase::bundled().get(GROUP_TZ).ok()?;
        time.to_zoned(zone).date()
    } else if let Some(value) = properties.get(import.civil_property()) {
        civil_date(value.as_i64()?)?
    } else {
        return Some(None);
    };
    Some(Some(super::DateGroupKey::Day {
        year: date.year(),
        month: date.month().try_into().ok()?,
        day: date.day().try_into().ok()?,
    }))
}

fn civil_date(days: i64) -> Option<jiff::civil::Date> {
    jiff::civil::Date::constant(1970, 1, 1)
        .checked_add(jiff::Span::new().try_days(days).ok()?)
        .ok()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateLeaf {
    CreatorFlat,
    CreatorPage,
    HistoricalVideo,
    FlatFile,
    WorkFile,
}

impl DateLeaf {
    const COORDINATES: [Self; 3] = [Self::CreatorFlat, Self::CreatorPage, Self::HistoricalVideo];
    pub(super) const ALL: [Self; 5] = [
        Self::CreatorFlat,
        Self::CreatorPage,
        Self::HistoricalVideo,
        Self::FlatFile,
        Self::WorkFile,
    ];

    pub(super) fn fallback(self) -> Option<NameTemplate> {
        Some(NameTemplate {
            tokens: match self {
                Self::FlatFile => vec![NameToken::DateSourceLabel, NameToken::OriginalName],
                Self::WorkFile => vec![NameToken::WorkLeaf],
                _ => return None,
            },
            separator: " ".into(),
        })
    }

    pub(super) const fn property(self) -> &'static str {
        match self {
            Self::CreatorFlat => "trove:date_creator_flat",
            Self::CreatorPage => "trove:date_creator_page",
            Self::HistoricalVideo => "trove:date_video_leaf",
            Self::FlatFile | Self::WorkFile => ASSIGNED_LEAF,
        }
    }
}

pub(super) fn schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_layout:schema:v2");
    for name in [CREATOR, ASSET, HISTORICAL_VIDEO_CHANNEL]
        .into_iter()
        .chain(DateLeaf::COORDINATES.map(|kind| kind.property()))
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

pub(super) fn historical_other_schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_layout:historical_other:v1");
    for name in [HISTORICAL_OTHER_COLLECTION, HISTORICAL_OTHER_WORK] {
        set.property(
            name,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        );
    }
    set
}

pub(crate) fn flat_alias_schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_layout:flat_alias:v1");
    for name in [FLAT_ALIAS_CLAIM, FLAT_ALIAS_LEAF] {
        set.property(
            name,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        );
    }
    set
}

pub(crate) fn historical_import_schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_layout:historical_import:v1");
    set.property(
        HISTORICAL_IMPORT_DAY,
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One,
        true,
    );
    set.property(
        HISTORICAL_IMPORT_ORIGIN,
        ItemSchemaValueType::Object,
        ItemSchemaCardinality::One,
        false,
    );
    set
}

/// Preserve an observed date-view day when its original imported-at field
/// no longer produces that day. The import observation keeps its own precision.
pub fn historical_import_properties(
    day: &str,
    origin: FactOrigin,
    raw_import: &TimeValue,
) -> Result<ItemProperties, ConnectError> {
    let date = chrono::NaiveDate::parse_from_str(day, "%Y-%m-%d")
        .ok()
        .filter(|date| date.to_string() == day)
        .ok_or_else(|| plan::invalid("invalid historical import day"))?;
    let civil = crate::library::catalog::normalize::civil_day;
    let day = civil(date.year(), date.month(), date.day()).expect("valid date");
    let current = match raw_import {
        TimeValue::Instant { utc_ms } => {
            use jiff::{Timestamp, tz::TimeZoneDatabase};
            let zoned = Timestamp::from_millisecond(*utc_ms)
                .map_err(|_| plan::invalid("invalid historical import instant"))?
                .to_zoned(
                    TimeZoneDatabase::bundled()
                        .get(GROUP_TZ)
                        .map_err(|_| plan::invalid("date view time zone missing"))?,
                );
            civil(
                i32::from(zoned.year()),
                u32::try_from(zoned.month()).expect("valid month"),
                u32::try_from(zoned.day()).expect("valid day"),
            )
        }
        TimeValue::CivilDate { year, month, day } => civil(*year, *month, *day),
        TimeValue::LocalDateTime { .. } | TimeValue::Unknown { .. } => None,
    };
    if current == Some(day) {
        return Ok(ItemProperties::new());
    }
    let origin = serde_json::to_value(origin).map_err(|_| plan::invalid("invalid date origin"))?;
    Ok([
        (HISTORICAL_IMPORT_DAY.into(), day.into()),
        (HISTORICAL_IMPORT_ORIGIN.into(), origin),
    ]
    .into())
}

pub(crate) fn name_schema() -> SchemaSet {
    let mut set = SchemaSet::new("trove:date_names:schema:v2");
    for name in [
        NAME_CLAIM,
        ASSIGNED_LEAF,
        FOLDER_CLAIM,
        WORK_OWNER,
        WORK_FOLDER,
    ] {
        set.property(
            name,
            ItemSchemaValueType::String,
            ItemSchemaCardinality::One,
            true,
        );
    }
    set
}

pub(crate) fn desired_name(
    layout: DateLeaf,
    facts: &NameFacts,
    provider: Option<&super::ProviderViewSpec>,
) -> Result<String, ConnectError> {
    let template = layout
        .fallback()
        .ok_or_else(|| plan::invalid("missing date name template"))?;
    let providers = provider.map(std::slice::from_ref).unwrap_or_default();
    let raw = template
        .render_with(facts, providers)?
        .nfc()
        .collect::<String>();
    match exact_index_name(&raw) {
        Some(key) => Ok(key),
        None => file_names::render_with(&template, facts, providers),
    }
}

pub(super) fn work_template() -> NameTemplate {
    NameTemplate {
        tokens: vec![
            NameToken::ProviderCode,
            NameToken::DatePublication,
            NameToken::DateCreator,
            NameToken::Title,
        ],
        separator: " ".into(),
    }
}

pub(crate) fn desired_work_folder(
    facts: &NameFacts,
    spec: &super::ProviderViewSpec,
) -> Result<String, ConnectError> {
    group_component(&work_template().render_with(facts, std::slice::from_ref(spec))?)
}

pub(crate) fn work_folder_candidate(
    base: &str,
    work_key: &str,
    by_hash: bool,
    attempt: u32,
) -> Result<String, ConnectError> {
    if attempt == 0 {
        return Ok(base.into());
    }
    let hash = blake3::hash(work_key.as_bytes()).to_hex();
    let short = &hash[..8];
    let id = work_key
        .rsplit([':', '/'])
        .find(|part| !part.is_empty())
        .unwrap_or(work_key);
    let id = &id[..id.floor_char_boundary(72)];
    let suffix = match (by_hash, attempt) {
        (true, 1) => format!("__{short}"),
        (true, _) => format!("__{short}-{}", attempt - 1),
        (false, 1) => format!(" [{id}]"),
        (false, _) => format!(" [{id}-{short}-{}]", attempt - 1),
    };
    // Shrink at a source scalar, then test the real encoded byte count.
    let ends = std::iter::once(base.len()).chain(base.char_indices().rev().map(|(end, _)| end));
    for end in ends {
        let candidate = format!("{}{suffix}", &base[..end]);
        if !readable_names::decode(&readable_names::component(&candidate)?)?.1 {
            return Ok(candidate);
        }
    }
    Err(executor::name_capacity())
}

pub(crate) fn work_owner(day: &str, provider: &str, work_key: &str) -> String {
    blake3::hash(format!("{day}\0{provider}\0{work_key}").as_bytes())
        .to_hex()
        .to_string()
}

pub(crate) fn folder_assignment(
    day: &str,
    owner: String,
    folder: String,
) -> Result<ItemProperties, ConnectError> {
    let claim = name_claim(
        &format!("{day}/other"),
        &readable_names::component(&folder)?,
    );
    Ok([
        (WORK_FOLDER.into(), folder.into()),
        (WORK_OWNER.into(), owner.into()),
        (FOLDER_CLAIM.into(), claim.into()),
    ]
    .into())
}

pub(crate) fn work_scope(day: &str, folder: &str) -> Result<String, ConnectError> {
    Ok(format!(
        "{day}/other/{}",
        readable_names::component(folder)?
    ))
}

pub fn historical_work_name(
    day: &str,
    provider: &str,
    work_key: &str,
    folder: &str,
    leaf: &str,
) -> Result<(ItemProperties, ItemProperties), ConnectError> {
    let folder = group_component(folder)?;
    let scope = work_scope(day, &folder)?;
    let leaf = indexed_leaf(leaf)?;
    let mut artifact = folder_assignment(day, work_owner(day, provider, work_key), folder)?;
    artifact.insert(NAME_CLAIM.into(), name_claim(&scope, &leaf).into());
    Ok((artifact, assigned_leaf(leaf)))
}

pub(crate) fn ordinary_candidate(
    base: &str,
    salt: &str,
    attempt: u32,
) -> Result<String, ConnectError> {
    if attempt == 0 {
        return Ok(base.into());
    }
    let hash = blake3::hash(salt.as_bytes()).to_hex();
    let suffix = if attempt == 1 {
        format!("__{}", &hash[..8])
    } else {
        format!("__{}-{}", &hash[..8], attempt - 1)
    };
    suffixed_file_name(base, &suffix)
}

pub(crate) fn attachment_candidate(base: &str, asset: &str) -> Result<String, ConnectError> {
    let asset = asset
        .rsplit([':', '/'])
        .find(|part| !part.is_empty())
        .unwrap_or(asset);
    let asset = &asset[..asset.floor_char_boundary(72)];
    let suffix = readable_names::component(&format!("__{asset}"))?;
    suffixed_file_name(base, &suffix)
}

fn suffixed_file_name(base: &str, suffix: &str) -> Result<String, ConnectError> {
    if base.len() > readable_names::BASE_BYTES {
        let base = readable_names::unescape(base)?;
        let suffix = readable_names::unescape(suffix)?;
        let (stem, ext) = readable_names::split_extension(&base);
        let budget = 255usize
            .checked_sub(suffix.len() + ext.len())
            .ok_or_else(executor::name_capacity)?;
        return indexed_leaf(&format!(
            "{}{suffix}{ext}",
            &stem[..stem.floor_char_boundary(budget)]
        ));
    }
    let (stem, ext) = readable_names::split_extension(base);
    let budget = readable_names::BASE_BYTES
        .checked_sub(suffix.len() + ext.len())
        .ok_or_else(executor::name_capacity)?;
    let mut end = stem.floor_char_boundary(budget);
    // Truncate on a whole source scalar even when the component contains an
    // escaped run of one or more percent-encoded UTF-8 scalars.
    while readable_names::unescape(&stem[..end]).is_err() {
        end = stem.floor_char_boundary(end - 1);
    }
    Ok(format!("{}{suffix}{ext}", &stem[..end]))
}

pub(crate) fn name_claim(parent: &str, leaf: &str) -> String {
    blake3::hash(format!("{parent}\0{leaf}").as_bytes())
        .to_hex()
        .to_string()
}

/// Keep both registered names for one historical flat media binding.
pub fn historical_flat_alias(
    day: &str,
    kind: &str,
    first: &str,
    second: &str,
) -> Result<(ItemProperties, ItemProperties), ConnectError> {
    let (mut artifact, mut binding) = historical_flat_name(day, kind, first)?;
    let alias = indexed_leaf(second)?;
    if binding
        .get(ASSIGNED_LEAF)
        .and_then(serde_json::Value::as_str)
        == Some(alias.as_str())
    {
        return Err(plan::invalid("historical aliases encode to the same name"));
    }
    let claim = name_claim(&format!("{day}/{kind}"), &alias);
    artifact.insert(FLAT_ALIAS_CLAIM.into(), claim.into());
    binding.insert(FLAT_ALIAS_LEAF.into(), alias.into());
    Ok((artifact, binding))
}

pub fn historical_flat_name(
    day: &str,
    kind: &str,
    leaf: &str,
) -> Result<(ItemProperties, ItemProperties), ConnectError> {
    let leaf = indexed_leaf(leaf)?;
    let claim = name_claim(&format!("{day}/{kind}"), &leaf);
    Ok((
        [(NAME_CLAIM.into(), claim.into())].into(),
        assigned_leaf(leaf),
    ))
}

/// Preserve a source-owned attachment path under its original collection and
/// optional work. A managed output supplies the visible components when one
/// exists. The importer verifies the file binding for either position.
pub fn historical_other_coordinates(
    day: &str,
    source: &str,
    logical: &str,
    registered: Option<&str>,
) -> Result<Option<(ItemProperties, ItemProperties)>, ConnectError> {
    let logical = path_components(logical)?;
    if !matches!(logical.len(), 5 | 6)
        || logical[0] != day
        || logical[1] != "other"
        || logical[2] != source
    {
        return Ok(None);
    }
    let registered = registered.map(path_components).transpose()?;
    let path = match registered.as_deref() {
        None => logical.as_slice(),
        Some(path)
            if path.len() == logical.len() + 1
                && path[0] == "date-type"
                && path[1..4] == logical[..3] =>
        {
            &path[1..]
        }
        Some(_) => {
            return Err(plan::invalid(
                "historical attachment output has a different source",
            ));
        }
    };
    let collection = group_component(&path[3])?;
    let mut parent = format!(
        "{day}/other/{}/{}",
        readable_names::component(source)?,
        readable_names::component(&collection)?,
    );
    let mut artifact =
        ItemProperties::from([(HISTORICAL_OTHER_COLLECTION.into(), collection.into())]);
    let leaf = match &path[4..] {
        [leaf] => leaf,
        [work, leaf] => {
            let work = group_component(work)?;
            parent.push('/');
            parent.push_str(&readable_names::component(&work)?);
            artifact.insert(HISTORICAL_OTHER_WORK.into(), work.into());
            leaf
        }
        _ => {
            return Err(plan::invalid("invalid historical attachment depth"));
        }
    };
    let leaf = indexed_leaf(leaf)?;
    artifact.insert(NAME_CLAIM.into(), name_claim(&parent, &leaf).into());
    Ok(Some((artifact, assigned_leaf(leaf))))
}

pub(crate) fn assigned_leaf(leaf: String) -> ItemProperties {
    [(ASSIGNED_LEAF.into(), leaf.into())].into()
}

/// Return the filesystem spelling of a reversible date name key.
pub(crate) fn display_name(key: &str) -> String {
    if !key.contains('%') && is_nfc(key) {
        return key.into();
    }
    let decoded = readable_names::unescape(key)
        .unwrap_or_else(|_| key.to_owned())
        .nfc()
        .collect::<String>();
    if decoded.is_empty()
        || matches!(decoded.as_str(), "." | "..")
        || decoded.starts_with(".weft-publish-")
        || decoded.contains(['/', '\0'])
    {
        key.into()
    } else {
        decoded
    }
}

pub(crate) fn historical_video_display_name(properties: &ItemProperties) -> Option<String> {
    let leaf = properties
        .get(DateLeaf::HistoricalVideo.property())?
        .as_str()?;
    indexed_leaf(leaf).ok().map(|key| display_name(&key))
}

pub(super) fn exact_index_name(leaf: &str) -> Option<String> {
    if leaf.is_empty()
        || leaf.len() > 255
        || matches!(leaf, "." | "..")
        || leaf.starts_with(".weft-publish-")
        || leaf.contains(['/', '\0'])
    {
        return None;
    }
    // A valid NFC component can expand past the generic display budget when
    // encoded for graph lookup. Only the native spelling consumes FSKit bytes.
    Some(readable_names::encode(leaf, usize::MAX, false, false))
}

pub(super) fn indexed_leaf(leaf: &str) -> Result<String, ConnectError> {
    let leaf = leaf.nfc().collect::<String>();
    match exact_index_name(&leaf) {
        Some(key) => Ok(key),
        None => file_names::component(&leaf),
    }
}

pub(super) fn present(property: &str) -> ItemPredicate {
    ItemPredicate::PropertyState {
        property: property.into(),
        state: ItemPropertyState::Present,
    }
}

/// Flat imports have a name claim without a generated name request, a work
/// folder, or a registered collection. The leaf itself belongs to the binding.
pub(super) fn historical_flat() -> ItemPredicate {
    let mut predicates = vec![present(NAME_CLAIM)];
    predicates.extend(
        [NAME_REQUEST, WORK_FOLDER, HISTORICAL_OTHER_COLLECTION]
            .into_iter()
            .map(|property| ItemPredicate::PropertyState {
                property: property.into(),
                state: ItemPropertyState::Missing,
            }),
    );
    ItemPredicate::And { predicates }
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
    if ordinal == 0
        || extension.is_empty()
        || extension.len() > 16
        || !extension.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(plan::invalid("invalid date creator page"));
    }
    let page = format!("p{ordinal:04}.{}", extension.to_ascii_lowercase());
    creator_coordinates(creator, asset, format!("{asset}{page}"), page)
}

fn creator_coordinates(
    creator: &str,
    asset: &str,
    flat: String,
    page: String,
) -> Result<(ItemProperties, ItemProperties), ConnectError> {
    let creator = group_component(creator)?;
    let asset = group_component(asset)?;
    let binding = [
        (DateLeaf::CreatorFlat.property().into(), flat.into()),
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
    if !provider.date_fold_historical_video || provider.id != path.source {
        return Ok(None);
    }
    historical_video_coordinates(path)
}

/// Recover the path's coordinates independently of the consuming definition.
/// Prefer the registered output when it carries a matching source prefix.
pub fn historical_video_coordinates(
    path: HistoricalVideoPath<'_>,
) -> Result<Option<(ItemProperties, ItemProperties)>, ConnectError> {
    if path.view != "date-type" || path.rule != "date_type" || path.type_group != "video" {
        return Ok(None);
    }
    let logical = path_components(path.logical)?;
    if !logical.starts_with(&[path.day.into(), path.type_group.into()])
        || !chrono::NaiveDate::parse_from_str(path.day, "%Y-%m-%d")
            .is_ok_and(|day| day.to_string() == path.day)
    {
        return Ok(None);
    }
    let registered = path.registered.map(path_components).transpose()?;
    if let Some([view, day, kind, source, collection, asset, leaf]) = registered.as_deref()
        && logical.len() == 6
        && view == path.view
        && [day, kind, source] == [&logical[0], &logical[1], &logical[2]]
        && source == path.source
    {
        // The original publisher may shorten collection item names. Retain
        // the recorded spelling and use the logical edge only for identity.
        let (mut artifact, binding) = video_leaf(leaf.clone());
        artifact.insert(HISTORICAL_VIDEO_CHANNEL.into(), collection.clone().into());
        artifact.insert(ASSET.into(), asset.clone().into());
        return Ok(Some((artifact, binding)));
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
    if let Some(registered) = registered {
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
    let (mut artifact, binding) = video_leaf(leaf);
    if let Some(channel) = channel {
        artifact.insert(HISTORICAL_VIDEO_CHANNEL.into(), channel.into());
    }
    Ok(Some((artifact, binding)))
}

fn video_leaf(leaf: String) -> (ItemProperties, ItemProperties) {
    let key = DateLeaf::HistoricalVideo.property().to_owned();
    let binding = [(key.clone(), leaf.clone().into())].into();
    ([(key, leaf.into())].into(), binding)
}

/// The legacy adaptive edge names both the author group and the layout that
/// produced its leaf. Preserve the assigned name and derive the other layout
/// from the recorded asset and page coordinates for the next threshold change.
pub fn historical_creator_coordinates(
    logical: &str,
    group: &str,
    layout: &str,
    registered: Option<&str>,
) -> Result<Option<(ItemProperties, ItemProperties)>, ConnectError> {
    let logical = path_components(logical)?;
    let group = path_components(group)?;
    let [_, _, creator] = group.as_slice() else {
        return Ok(None);
    };
    let Some(tail) = logical.strip_prefix(group.as_slice()) else {
        return Ok(None);
    };
    let leaf = if let Some(registered) = registered {
        let destination = path_components(registered)?;
        if destination.len() != logical.len() + 1
            || destination[0] != "date-type"
            || destination[1..logical.len()] != logical[..logical.len() - 1]
        {
            return Err(plan::invalid(
                "historical creator output has a different parent",
            ));
        }
        destination.last().cloned()
    } else {
        logical.last().cloned()
    };
    let Some(leaf) = leaf else { return Ok(None) };
    let (asset, page, flat) = match (layout, tail) {
        ("small", [logical_name]) => {
            let Some((asset, page)) = split_creator_page(logical_name) else {
                return Ok(None);
            };
            (asset, page.to_owned(), leaf)
        }
        ("large", [asset, file]) => {
            let Some(("", page)) = split_creator_page(file) else {
                return Ok(None);
            };
            (asset.as_str(), leaf, format!("{asset}{page}"))
        }
        _ => return Ok(None),
    };
    creator_coordinates(creator, asset, flat, page).map(Some)
}

fn split_creator_page(leaf: &str) -> Option<(&str, &str)> {
    let (stem, ext) = readable_names::split_extension(leaf);
    let (base, _) = stem
        .rsplit_once("__")
        .filter(|(_, suffix)| {
            let (hash, attempt) = suffix.split_once('-').unwrap_or((suffix, "1"));
            hash.len() == 8
                && hash.bytes().all(|b| b.is_ascii_hexdigit())
                && attempt.bytes().all(|b| b.is_ascii_digit())
        })
        .unwrap_or((stem, ""));
    let (asset, ordinal) = base.rsplit_once('p')?;
    if ext.is_empty()
        || ordinal.len() < 4
        || !ordinal.bytes().all(|b| b.is_ascii_digit())
        || ordinal.parse::<u32>().ok()? == 0
    {
        return None;
    }
    Some((asset, &leaf[asset.len()..]))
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
    let value = value.nfc().collect::<String>();
    executor::validate_components(std::slice::from_ref(&value), 1)?;
    let encoded = readable_names::component(&value)?;
    if !readable_names::decode(&encoded)?.1 {
        return Ok(value);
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
