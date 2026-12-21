//! Product rules use the same finite executor as caller-supplied definitions.
use super::*;
use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator,
    ItemQueryOrder, ItemQueryScope, ItemRelationDirection, ItemScalar, ItemSortDirection,
    catalog::{
        ARTIFACT_FILE_RELATION, AUTHORED_RELATION, IN_COLLECTION_RELATION, LOCATED_AT_RELATION,
        ROLE_PROPERTY, SubscriptionConfig, SubscriptionInitialWindow,
        SubscriptionInitialWindowKind, SubscriptionKind, SubscriptionVideoQuality,
        WORK_ARTIFACT_RELATION, WORK_TYPE, facts::*,
    },
};
use names::{NameTemplate, NameToken};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use weft_core::items::DateSourceOwner;

pub const NATIVE_VIEW: &str = "trove:native";
pub const DATE_TYPE_VIEW: &str = "trove:date_type";
pub const RATED_VIEW: &str = "trove:rated";
pub const RATED_QUERY: &str = "trove:rated:works";
pub const SIMILAR_MEDIA_VIEW: &str = "trove:similar_media";
pub const SIMILAR_MEDIA_QUERY: &str = "trove:similar_media:clusters";
pub const VIEW_VERSION: u32 = 1;
// This versions the saved preset inputs. The compiled digest includes the
// layout tree, so layout-only changes recompile existing saved presets.
pub const DATE_TYPE_VIEW_VERSION: u32 = 9;
pub const SIMILAR_MEDIA_VIEW_VERSION: u32 = 3;
pub const ARTIFACT_RELATION: &str = WORK_ARTIFACT_RELATION;
pub const FILE_RELATION: &str = ARTIFACT_FILE_RELATION;
pub const MAX_MANIFEST_PROVIDERS: usize = 64;
pub const MAX_MANIFEST_DIAGNOSTIC_RULES: usize = 64;
pub const MAX_MANIFEST_SUBSCRIPTION_TARGETS: usize = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeViewLayout {
    CreatorWorks,
    CreatorMediaHybrid,
    CreatorFlat,
    ChannelDateFlat,
    YearFlat,
    SourceTree,
    #[default]
    FlatWorks,
}

fn flat_works(layout: &NativeViewLayout) -> bool {
    *layout == NativeViewLayout::FlatWorks
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DateSourceLabel {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Separator between the short code and the source name. When absent the
    /// code is the whole label. An empty string joins the two directly.
    pub separator: Option<String>,
    pub max_chars: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderViewSpec {
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short_code: Option<String>,
    #[serde(default, skip_serializing_if = "flat_works")]
    pub layout: NativeViewLayout,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_role: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub group_as_work_in_date_type: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub date_keep_videos_flat: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_source_label: Option<DateSourceLabel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_creator_split_at: Option<u32>,
}

impl ProviderViewSpec {
    pub fn effective_label(&self) -> &str {
        if self.label.is_empty() {
            &self.id
        } else {
            &self.label
        }
    }

    pub fn effective_creator_role(&self) -> &str {
        self.creator_role
            .as_deref()
            .filter(|role| !role.is_empty())
            .unwrap_or("creator")
    }

    pub fn validate(&self) -> Result<(), weft_core::ConnectError> {
        validate_identifier(&self.id, 64, "invalid provider view id")?;
        if self.id == "other" || self.id == "local" {
            return Err(plan::invalid("reserved provider view id"));
        }
        let label = self.effective_label();
        if label.is_empty()
            || label.len() > 64
            || label.contains(['/', '\0'])
            || label == "."
            || label == ".."
            || label.chars().any(char::is_control)
        {
            return Err(plan::invalid("invalid provider view label"));
        }
        if let Some(code) = &self.short_code {
            validate_identifier(code, 16, "invalid provider view short_code")?;
        }
        if let Some(role) = &self.creator_role {
            validate_identifier(role, 32, "invalid provider view creator_role")?;
        }
        if self
            .date_creator_split_at
            .is_some_and(|split| !(1..=100_000).contains(&split))
        {
            return Err(plan::invalid(
                "invalid provider date creator split threshold",
            ));
        }
        if let Some(label) = &self.date_source_label
            && (!(1..=80).contains(&label.max_chars)
                || label.separator.as_ref().is_some_and(|separator| {
                    separator.len() > 8
                        || separator.contains(['/', '\\'])
                        || separator.chars().any(char::is_control)
                }))
        {
            return Err(plan::invalid("invalid date view source label"));
        }
        if let Some(code) = self
            .date_source_label
            .as_ref()
            .and_then(|label| label.code.as_deref())
        {
            validate_identifier(code, 16, "invalid date view source code")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderDiagnosticRule {
    pub code: String,
    #[serde(default)]
    pub message_exact: Option<String>,
    #[serde(default)]
    pub message_prefix: Option<String>,
    pub label: String,
    #[serde(default)]
    pub http_status: Option<String>,
}

impl ProviderDiagnosticRule {
    pub fn validate(&self) -> Result<(), weft_core::ConnectError> {
        if !matches!(
            self.code.as_str(),
            "canceled"
                | "unknown"
                | "invalid_argument"
                | "deadline_exceeded"
                | "not_found"
                | "already_exists"
                | "permission_denied"
                | "resource_exhausted"
                | "failed_precondition"
                | "aborted"
                | "out_of_range"
                | "unimplemented"
                | "internal"
                | "unavailable"
                | "data_loss"
                | "unauthenticated"
        ) {
            return Err(plan::invalid("invalid provider diagnostic code"));
        }
        match (&self.message_exact, &self.message_prefix) {
            (Some(exact), None) if !exact.is_empty() && exact.len() <= 256 => {}
            (None, Some(prefix)) if !prefix.is_empty() && prefix.len() <= 256 => {}
            _ => return Err(plan::invalid("invalid provider diagnostic message matcher")),
        }
        if self.label.is_empty()
            || self.label.len() > 128
            || !self.label.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._/-".contains(&byte)
            })
        {
            return Err(plan::invalid("invalid provider diagnostic label"));
        }
        if let Some(status) = &self.http_status
            && !matches!(status.as_str(), "5xx" | "any")
        {
            return Err(plan::invalid("invalid provider diagnostic http_status"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionTargetCapabilities {
    pub kind: SubscriptionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub initial_windows: Vec<SubscriptionInitialWindowKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_initial_window: Option<SubscriptionInitialWindowKind>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub video_qualities: Vec<SubscriptionVideoQuality>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub filter_rebind: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub author_username: bool,
    /// Can replay all explicit holes against a fully enumerated, uncommitted scan.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retry_scan: bool,
    /// Can scan older history in bounded batches with a resumable cursor.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub continuous_history: bool,
    /// Needs the trusted subscription root on every call of an automatic history job.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history_target: bool,
    /// Disables automatic periodic polling; runs only on explicit manual triggers or queued backfill windows.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub manual_only: bool,
}

impl SubscriptionTargetCapabilities {
    pub fn validate(&self) -> Result<(), weft_core::ConnectError> {
        if self.history_target && !self.continuous_history {
            return Err(plan::invalid("history target requires continuous history"));
        }
        if self.manual_only && self.continuous_history {
            return Err(plan::invalid(
                "manual-only target cannot enable automatic continuous history",
            ));
        }
        if let Some(prefix) = &self.target_prefix
            && (prefix.is_empty()
                || prefix.len() > 128
                || prefix.contains('\0')
                || prefix.chars().any(char::is_control))
        {
            return Err(plan::invalid("invalid provider subscription target prefix"));
        }
        let mut windows = BTreeSet::new();
        for &window in &self.initial_windows {
            if !windows.insert(window) {
                return Err(plan::invalid(
                    "duplicate provider subscription initial window capability",
                ));
            }
        }
        if let Some(default) = self.default_initial_window
            && (default == SubscriptionInitialWindowKind::Since || !windows.contains(&default))
        {
            return Err(plan::invalid(
                "invalid provider subscription default initial window",
            ));
        }
        let mut qualities = BTreeSet::new();
        for &quality in &self.video_qualities {
            if !qualities.insert(quality) {
                return Err(plan::invalid(
                    "duplicate provider subscription video quality capability",
                ));
            }
        }
        Ok(())
    }

    pub fn supports_initial_window(&self, window: &SubscriptionInitialWindow) -> bool {
        self.initial_windows.contains(&window.kind())
    }

    pub fn effective_default_initial_window(&self) -> Option<SubscriptionInitialWindow> {
        let kind = self.default_initial_window.or_else(|| {
            self.initial_windows
                .contains(&SubscriptionInitialWindowKind::CurrentMonth)
                .then_some(SubscriptionInitialWindowKind::CurrentMonth)
        })?;
        match kind {
            SubscriptionInitialWindowKind::CurrentMonth => {
                Some(SubscriptionInitialWindow::CurrentMonth)
            }
            SubscriptionInitialWindowKind::CurrentYear => {
                Some(SubscriptionInitialWindow::CurrentYear)
            }
            SubscriptionInitialWindowKind::All => Some(SubscriptionInitialWindow::All),
            SubscriptionInitialWindowKind::HeadOnly => Some(SubscriptionInitialWindow::HeadOnly),
            SubscriptionInitialWindowKind::Since => None,
        }
    }

    pub fn supports_video_quality(&self, quality: SubscriptionVideoQuality) -> bool {
        self.video_qualities.contains(&quality)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderSubscriptionCapabilities {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<SubscriptionTargetCapabilities>,
}

impl ProviderSubscriptionCapabilities {
    pub fn validate(&self) -> Result<(), weft_core::ConnectError> {
        if self.targets.len() > MAX_MANIFEST_SUBSCRIPTION_TARGETS {
            return Err(plan::invalid(
                "provider subscription capability target budget exceeded",
            ));
        }
        let mut seen = BTreeSet::new();
        for target in &self.targets {
            target.validate()?;
            if !seen.insert((target.kind, target.target_prefix.as_deref())) {
                return Err(plan::invalid(
                    "duplicate provider subscription target capability rule",
                ));
            }
        }
        Ok(())
    }

    /// Select the most specific target capability rule matching `(kind, target)`.
    pub fn for_target(
        &self,
        kind: SubscriptionKind,
        target: &str,
    ) -> Option<&SubscriptionTargetCapabilities> {
        self.targets
            .iter()
            .filter(|rule| {
                rule.kind == kind
                    && rule
                        .target_prefix
                        .as_deref()
                        .is_none_or(|prefix| target.starts_with(prefix))
            })
            .max_by_key(|rule| rule.target_prefix.as_deref().map_or(0, str::len))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderManifestMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<ProviderViewSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<ProviderDiagnosticRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscriptions: Option<ProviderSubscriptionCapabilities>,
    /// Opt in to account-free, read-only discovery counters.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub discovery_stats: bool,
    /// Supports isolated, account-authorized upgrades of a published file.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub quality_upgrade: bool,
    /// Supports the views-only v2 policy for upgrades and allowance checks.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub quality_views_only_v2: bool,
}

impl ProviderManifestMetadata {
    pub fn parse(bytes: &[u8]) -> Result<Self, weft_core::ConnectError> {
        if bytes.is_empty() {
            return Ok(Self::default());
        }
        let parsed: Self = serde_json::from_slice(bytes)
            .map_err(|_| plan::invalid("invalid plugin manifest metadata json"))?;
        parsed.validate()?;
        Ok(parsed)
    }

    pub fn validate(&self) -> Result<(), weft_core::ConnectError> {
        if let Some(view) = &self.view {
            view.validate()?;
        }
        if self.diagnostics.len() > MAX_MANIFEST_DIAGNOSTIC_RULES {
            return Err(plan::invalid("provider diagnostic rule budget exceeded"));
        }
        for rule in &self.diagnostics {
            rule.validate()?;
        }
        if let Some(subscriptions) = &self.subscriptions {
            subscriptions.validate()?;
        }
        Ok(())
    }

    pub fn subscription_capabilities(
        &self,
        kind: SubscriptionKind,
        target: &str,
    ) -> Option<&SubscriptionTargetCapabilities> {
        self.subscriptions
            .as_ref()
            .and_then(|caps| caps.for_target(kind, target))
    }

    pub fn validate_subscription_config(
        &self,
        kind: SubscriptionKind,
        target: &str,
        config: &SubscriptionConfig,
    ) -> Result<(), weft_core::ConnectError> {
        let caps = self.subscription_capabilities(kind, target);
        if let Some(window) = &config.initial_window {
            window.validate()?;
            if !caps.is_some_and(|rule| rule.supports_initial_window(window)) {
                return Err(plan::invalid(
                    "provider target does not support requested initial_window",
                ));
            }
        }
        if let Some(quality) = config.filters.video_quality
            && !caps.is_some_and(|rule| rule.supports_video_quality(quality))
        {
            return Err(plan::invalid(
                "provider target does not support requested video_quality",
            ));
        }
        if caps.is_some_and(|rule| rule.manual_only) && !config.manual_only {
            return Err(plan::invalid(
                "provider target requires manual_only subscription configuration",
            ));
        }
        Ok(())
    }
}

#[test]
fn discovery_stats_requires_opt_in_and_preserves_existing_manifest_bytes() {
    let original = br#"{"subscriptions":{}}"#;
    let mut metadata = ProviderManifestMetadata::parse(original).unwrap();
    assert!(!metadata.discovery_stats);
    assert_eq!(serde_json::to_vec(&metadata).unwrap(), original);
    metadata.discovery_stats = true;
    let enabled = br#"{"subscriptions":{},"discovery_stats":true}"#;
    assert_eq!(serde_json::to_vec(&metadata).unwrap(), enabled);
    assert_eq!(ProviderManifestMetadata::parse(enabled).unwrap(), metadata);
    assert!(ProviderManifestMetadata::parse(br#"{"discovery_stats":1}"#).is_err());
}

pub(crate) fn validate_provider_specs(
    providers: &[ProviderViewSpec],
) -> Result<(), weft_core::ConnectError> {
    if providers.len() > MAX_MANIFEST_PROVIDERS {
        return Err(plan::invalid("provider view registry budget exceeded"));
    }
    let mut ids = BTreeSet::new();
    for spec in providers {
        spec.validate()?;
        if !ids.insert(spec.id.as_str()) {
            return Err(plan::invalid("duplicate provider view id"));
        }
    }
    Ok(())
}

pub(crate) fn creator_role_for<'a>(
    provider: Option<&str>,
    providers: &'a [ProviderViewSpec],
) -> &'a str {
    let Some(provider) = provider else {
        return "creator";
    };
    providers
        .iter()
        .find(|spec| spec.id == provider)
        .map(ProviderViewSpec::effective_creator_role)
        .unwrap_or("creator")
}

fn validate_identifier(
    value: &str,
    max_len: usize,
    message: &'static str,
) -> Result<(), weft_core::ConnectError> {
    if value.is_empty()
        || value.len() > max_len
        || !value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
    {
        return Err(plan::invalid(message));
    }
    Ok(())
}

pub fn registry() -> Result<QueryRegistry, weft_core::ConnectError> {
    QueryRegistry::new(vec![
        QuerySpec {
            identity: QueryRef {
                id: "trove:visible_works".into(),
                version: 1,
            },
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::from(ItemFilter {
                types: vec![WORK_TYPE.into()],
                properties: Vec::new(),
            })
            .into(),
            result_unit: ResultUnit::Work,
        },
        date_type_query(date_type_query_ref(), ItemPredicate::default())?,
        similar_media_query(),
    ])
}

pub fn builtins() -> Vec<ViewDefinition> {
    builtins_with_providers(&[])
}

pub fn builtins_with_providers(providers: &[ProviderViewSpec]) -> Vec<ViewDefinition> {
    vec![
        native_with_providers(providers),
        date_type_with_providers(providers),
        similar_media(),
    ]
}

pub fn field(field: TimeField, source: DateSourceSelector) -> DateField {
    DateField {
        name: serde_json::to_value(field)
            .expect("field enum")
            .as_str()
            .expect("field spelling")
            .into(),
        instant_path: Some(vec![field.property().into()]),
        civil_path: Some(vec![field.civil_property().into()]),
        source,
    }
}

fn provider_dates(provider: &str) -> weft_core::items::ItemGroupConstraint {
    weft_core::items::ItemGroupConstraint {
        selector: weft_core::items::ItemGroupSelector::Property {
            source: artifact_dates(),
            path: vec![SOURCE_PROVIDER.into()],
        },
        key: weft_core::items::ItemGroupKey::Scalar {
            value: ItemScalar::String(provider.into()),
        },
    }
}

pub fn artifact_dates() -> DateSourceSelector {
    DateSourceSelector::Related {
        steps: vec![step(
            ARTIFACT_RELATION,
            ItemRelationDirection::Outgoing,
            ItemEdgePredicate::default(),
        )],
        owner: DateSourceOwner::Target,
    }
}

pub fn default_dates() -> DatePolicy {
    DatePolicy {
        fields: vec![
            field(TimeField::FirstImport, artifact_dates()),
            field(TimeField::FilesystemBirth, artifact_dates()),
            field(TimeField::FilesystemMtime, artifact_dates()),
            field(TimeField::Published, DateSourceSelector::Unit),
            field(TimeField::ContentCreated, DateSourceSelector::Unit),
        ],
        reduce: DateSourceReduce::Earliest,
        // Captured configuration, never resolved from the host's current TZ.
        group_tz: DateTimeZone::Named {
            name: date_layout::GROUP_TZ.into(),
        },
    }
}

pub fn native_dates() -> DatePolicy {
    DatePolicy {
        fields: vec![
            field(TimeField::Published, DateSourceSelector::Unit),
            field(TimeField::ContentCreated, DateSourceSelector::Unit),
            field(TimeField::FirstImport, artifact_dates()),
            field(TimeField::FilesystemBirth, artifact_dates()),
            field(TimeField::FilesystemMtime, artifact_dates()),
        ],
        reduce: DateSourceReduce::Earliest,
        group_tz: DateTimeZone::Named {
            name: date_layout::GROUP_TZ.into(),
        },
    }
}

pub fn representations() -> RepresentationPolicy {
    RepresentationPolicy {
        roles: vec![
            MediaRole::Primary,
            MediaRole::Cover,
            MediaRole::Attachment,
            MediaRole::Ugoira,
        ],
        artifacts: ARTIFACT_RELATION.into(),
        files: FILE_RELATION.into(),
        order: vec![ItemQueryOrder::Time {
            path: vec![PAGE_ORDINAL.into()],
            direction: ItemSortDirection::Asc,
        }],
        artifact_predicate: None,
    }
}

pub fn primary_representations() -> RepresentationPolicy {
    RepresentationPolicy {
        roles: vec![MediaRole::Primary, MediaRole::Attachment, MediaRole::Ugoira],
        ..representations()
    }
}

fn content_media_role_predicate() -> ItemPredicate {
    plan::predicate_or(vec![
        property(MEDIA_ROLE, "primary"),
        property(MEDIA_ROLE, "attachment"),
        property(MEDIA_ROLE, "ugoira"),
    ])
}

fn content_video_artifact_predicate() -> ItemPredicate {
    plan::predicate_and(
        property(MEDIA_KIND, "video"),
        content_media_role_predicate(),
    )
}

pub fn primary_video_representations() -> RepresentationPolicy {
    RepresentationPolicy {
        roles: vec![MediaRole::Primary, MediaRole::Attachment, MediaRole::Ugoira],
        artifact_predicate: Some(content_video_artifact_predicate()),
        ..representations()
    }
}

pub fn non_video_representations() -> RepresentationPolicy {
    RepresentationPolicy {
        roles: vec![
            MediaRole::Primary,
            MediaRole::Cover,
            MediaRole::Attachment,
            MediaRole::Ugoira,
        ],
        artifact_predicate: Some(ItemPredicate::Not {
            predicate: Box::new(content_video_artifact_predicate()),
        }),
        ..representations()
    }
}

pub fn location_tree_spec() -> LocationTreeSpec {
    LocationTreeSpec {
        location: vec![
            step(
                ARTIFACT_RELATION,
                ItemRelationDirection::Outgoing,
                ItemEdgePredicate::default(),
            ),
            step(
                LOCATED_AT_RELATION,
                ItemRelationDirection::Outgoing,
                ItemEdgePredicate::default(),
            ),
        ],
        file_relation: FILE_RELATION.into(),
        roles: vec![
            MediaRole::Primary,
            MediaRole::Cover,
            MediaRole::Attachment,
            MediaRole::Ugoira,
        ],
        root_id_path: vec![SOURCE_ROOT_ID.into()],
        parent_dir_path: vec![SOURCE_PARENT_DIR.into()],
        rel_path: vec![SOURCE_REL_PATH.into()],
        max_depth: 256,
    }
}

fn source_tree_node(prefix: &str) -> Node {
    let has_location = ItemPredicate::Exists {
        relation: ARTIFACT_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(ItemPredicate::Exists {
            relation: LOCATED_AT_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: Box::new(ItemPredicate::default()),
        }),
    };
    let unlocated_artifact = ItemPredicate::Not {
        predicate: Box::new(ItemPredicate::Exists {
            relation: LOCATED_AT_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: Box::new(ItemPredicate::default()),
        }),
    };
    let has_unlocated = ItemPredicate::Exists {
        relation: ARTIFACT_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(unlocated_artifact.clone()),
    };
    let unlocated_or_empty = plan::predicate_or(vec![
        has_unlocated,
        ItemPredicate::Not {
            predicate: Box::new(has_location.clone()),
        },
    ]);
    let unlocated_policy = RepresentationPolicy {
        artifact_predicate: Some(unlocated_artifact),
        ..representations()
    };
    node(
        &format!("{prefix}:source_tree"),
        Operation::Branch {
            directories: false,
            branches: vec![
                Branch {
                    id: "locations".into(),
                    label: "locations".into(),
                    predicate: has_location,
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next: node(
                        &format!("{prefix}:locations"),
                        Operation::LocationTree {
                            tree: location_tree_spec(),
                            name: template(vec![NameToken::OriginalName]),
                        },
                    ),
                },
                Branch {
                    id: "works".into(),
                    label: "works".into(),
                    predicate: unlocated_or_empty,
                    date_sources: Vec::new(),
                    independent: true,
                    omit_if_empty: false,
                    next: work_members_with_policy(
                        &format!("{prefix}:works"),
                        false,
                        unlocated_policy,
                    ),
                },
            ],
        },
    )
}

fn has_non_video_artifact_predicate() -> ItemPredicate {
    // Catches any work with non-video content media (`primary`, `attachment`, or
    // `ugoira`), excluding auxiliary artifacts (`cover`, `thumbnail`, `subtitle`,
    // `preview`, `metadata`, `appledouble`, `sidecar`).
    ItemPredicate::Exists {
        relation: ARTIFACT_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(plan::predicate_and(
            ItemPredicate::Not {
                predicate: Box::new(property(MEDIA_KIND, "video")),
            },
            content_media_role_predicate(),
        )),
    }
}

fn has_video_artifact_predicate() -> ItemPredicate {
    // Catches any work with content video media (`primary`, `attachment`, or
    // `ugoira`); cover-only video works stay in the fallback arm.
    ItemPredicate::Exists {
        relation: ARTIFACT_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(content_video_artifact_predicate()),
    }
}

fn creator_media_hybrid_node(provider: &str, role: &str) -> Node {
    let has_non_video = has_non_video_artifact_predicate();
    let has_video = has_video_artifact_predicate();
    node(
        &format!("{provider}:creator"),
        Operation::OptionalLevel {
            key: creator_group(role),
            next: Box::new(node(
                &format!("{provider}:hybrid"),
                Operation::Branch {
                    directories: false,
                    branches: vec![
                        Branch {
                            id: "flat-video".into(),
                            label: "flat-video".into(),
                            predicate: has_video.clone(),
                            date_sources: Vec::new(),
                            independent: true,
                            omit_if_empty: false,
                            next: node(
                                &format!("{provider}:videos"),
                                Operation::ExpandWork {
                                    policy: primary_video_representations(),
                                    name: template(vec![
                                        NameToken::Publication,
                                        NameToken::WorkFileLeaf,
                                    ]),
                                },
                            ),
                        },
                        Branch {
                            id: "other-root".into(),
                            label: "other-root".into(),
                            predicate: plan::predicate_or(vec![
                                has_non_video,
                                ItemPredicate::Not {
                                    predicate: Box::new(has_video),
                                },
                            ]),
                            date_sources: Vec::new(),
                            independent: true,
                            omit_if_empty: false,
                            next: node(
                                &format!("{provider}:other_dir"),
                                Operation::Branch {
                                    directories: true,
                                    branches: vec![Branch {
                                        id: "other".into(),
                                        label: "other".into(),
                                        predicate: ItemPredicate::default(),
                                        date_sources: Vec::new(),
                                        independent: false,
                                        omit_if_empty: true,
                                        next: work_members_with_policy(
                                            &format!("{provider}:works"),
                                            false,
                                            non_video_representations(),
                                        ),
                                    }],
                                },
                            ),
                        },
                    ],
                },
            )),
        },
    )
}

fn channel_date_flat_node(provider: &str, role: &str) -> Node {
    let day_files = |id_prefix: &str| {
        node(
            &format!("{id_prefix}:days"),
            Operation::Group {
                key: Grouping::Calendar {
                    granularity: DateGranularity::Day,
                },
                direction: ItemSortDirection::Desc,
                next: Box::new(node(
                    &format!("{id_prefix}:files"),
                    Operation::ExpandWork {
                        policy: primary_representations(),
                        name: template(vec![NameToken::WorkFileLeaf]),
                    },
                )),
            },
        )
    };
    let has_collection = ItemPredicate::Exists {
        relation: IN_COLLECTION_RELATION.into(),
        direction: ItemRelationDirection::Incoming,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: Box::new(ItemPredicate::default()),
    };
    node(
        &format!("{provider}:channel_branch"),
        Operation::Branch {
            directories: false,
            branches: vec![
                Branch {
                    id: "collections".into(),
                    label: "collections".into(),
                    predicate: has_collection,
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next: node(
                        &format!("{provider}:collections"),
                        Operation::Group {
                            key: collection_group(),
                            direction: ItemSortDirection::Asc,
                            next: Box::new(day_files(&format!("{provider}:collection"))),
                        },
                    ),
                },
                Branch {
                    id: "creators".into(),
                    label: "creators".into(),
                    predicate: ItemPredicate::default(),
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next: node(
                        &format!("{provider}:creators"),
                        Operation::OptionalLevel {
                            key: creator_group(role),
                            next: Box::new(day_files(&format!("{provider}:creator"))),
                        },
                    ),
                },
            ],
        },
    )
}

pub fn native() -> ViewDefinition {
    native_with_providers(&[])
}

pub fn native_with_providers(providers: &[ProviderViewSpec]) -> ViewDefinition {
    let mut canonical = providers.to_vec();
    canonical.sort_by(|a, b| a.id.cmp(&b.id));
    let mut branches = Vec::new();
    let mut registered_predicates = Vec::new();
    for spec in &canonical {
        let provider = spec.id.as_str();
        let label = spec.effective_label().to_owned();
        let role = spec.effective_creator_role();
        let next = match spec.layout {
            NativeViewLayout::CreatorWorks => node(
                &format!("{provider}:creator"),
                Operation::OptionalLevel {
                    key: creator_group(role),
                    next: Box::new(work_members(&format!("{provider}:works"), false)),
                },
            ),
            NativeViewLayout::CreatorMediaHybrid => creator_media_hybrid_node(provider, role),
            NativeViewLayout::CreatorFlat => node(
                &format!("{provider}:creator"),
                Operation::OptionalLevel {
                    key: creator_group(role),
                    next: Box::new(node(
                        &format!("{provider}:files"),
                        Operation::ExpandWork {
                            policy: primary_representations(),
                            name: template(vec![NameToken::Publication, NameToken::WorkFileLeaf]),
                        },
                    )),
                },
            ),
            NativeViewLayout::ChannelDateFlat => channel_date_flat_node(provider, role),
            NativeViewLayout::YearFlat => node(
                &format!("{provider}:years"),
                Operation::Group {
                    key: Grouping::Calendar {
                        granularity: DateGranularity::Year,
                    },
                    direction: ItemSortDirection::Desc,
                    next: Box::new(node(
                        &format!("{provider}:files"),
                        Operation::ExpandWork {
                            policy: primary_representations(),
                            name: template(vec![NameToken::Publication, NameToken::WorkFileLeaf]),
                        },
                    )),
                },
            ),
            NativeViewLayout::SourceTree => source_tree_node(provider),
            NativeViewLayout::FlatWorks => work_members(&format!("{provider}:works"), false),
        };
        let predicate = property(SOURCE_PROVIDER, provider);
        registered_predicates.push(predicate.clone());
        branches.push(Branch {
            id: provider.into(),
            label,
            predicate,
            date_sources: vec![provider_dates(provider)],
            // `trove:source_provider` is single-valued and provider IDs are
            // strictly unique, so sibling provider branches are disjoint.
            independent: true,
            omit_if_empty: false,
            next,
        });
    }
    // Built-in `local` branch uses SourceTree over `trove:source_location`.
    let local_predicate = property(SOURCE_PROVIDER, "local");
    registered_predicates.push(local_predicate.clone());
    branches.push(Branch {
        id: "local".into(),
        label: "local".into(),
        predicate: local_predicate,
        date_sources: vec![provider_dates("local")],
        independent: true,
        omit_if_empty: false,
        next: source_tree_node("local"),
    });

    // Registered providers + `local` are fixed directories; any unknown
    // `trove:source_provider` auto-groups into its own top-level directory
    // instead of dumping into an `other` catch-all.
    let mut view = definition(
        NATIVE_VIEW,
        canonical,
        node(
            "native:root",
            Operation::Branch {
                directories: false,
                branches: vec![
                    Branch {
                        id: "registered".into(),
                        label: "registered".into(),
                        predicate: ItemPredicate::default(),
                        date_sources: Vec::new(),
                        independent: true,
                        omit_if_empty: false,
                        next: node(
                            "native:providers",
                            Operation::Branch {
                                branches,
                                directories: true,
                            },
                        ),
                    },
                    Branch {
                        id: "unregistered".into(),
                        label: "unregistered".into(),
                        predicate: ItemPredicate::Not {
                            predicate: Box::new(plan::predicate_or(registered_predicates)),
                        },
                        date_sources: Vec::new(),
                        independent: true,
                        omit_if_empty: false,
                        next: node(
                            "native:unknown_providers",
                            Operation::Group {
                                key: Grouping::Property {
                                    source: DateSourceSelector::Unit,
                                    path: vec![SOURCE_PROVIDER.into()],
                                },
                                direction: ItemSortDirection::Asc,
                                next: Box::new(work_members("native:unknown:works", false)),
                            },
                        ),
                    },
                ],
            },
        ),
    );
    view.dates = native_dates();
    view
}

pub fn date_type() -> ViewDefinition {
    date_type_with_providers(&[])
}

pub fn rated_query() -> QuerySpec {
    QuerySpec {
        identity: QueryRef {
            id: RATED_QUERY.into(),
            version: 1,
        },
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: vec![ItemPropertyFilter {
                path: vec![RATING100.into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(0),
            }],
        })
        .into(),
        result_unit: ResultUnit::Work,
    }
}

fn rated_work_folder_node(id: &str) -> Node {
    node(
        id,
        Operation::Members {
            name: template(vec![NameToken::Title]),
            open: MemberOpen::Directory {
                next: Box::new(node(
                    &format!("{id}:files"),
                    Operation::ExpandWork {
                        policy: representations(),
                        name: template(vec![NameToken::WorkLeaf]),
                    },
                )),
            },
        },
    )
}

fn rated_hybrid_node() -> Node {
    // Keep the root node ID as `"rated:files"` so replacing an existing
    // `trove:rated` view in place preserves the encoded root
    // `DirectoryKey` for live generation swap.
    node(
        "rated:files",
        Operation::Branch {
            directories: false,
            branches: vec![
                Branch {
                    id: "works".into(),
                    label: "works".into(),
                    predicate: has_non_video_artifact_predicate(),
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next: rated_work_folder_node("rated:works"),
                },
                Branch {
                    id: "flat-video".into(),
                    label: "flat-video".into(),
                    predicate: has_video_artifact_predicate(),
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next: node(
                        "rated:videos",
                        Operation::ExpandWork {
                            policy: primary_video_representations(),
                            name: template(vec![NameToken::WorkFileLeaf]),
                        },
                    ),
                },
                Branch {
                    id: "other-works".into(),
                    label: "other-works".into(),
                    predicate: ItemPredicate::default(),
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next: rated_work_folder_node("rated:other_works"),
                },
            ],
        },
    )
}

/// Canonical `rated` hybrid view: non-video / image / gallery works open as
/// clean NFC work folders with `[WorkLeaf]` pages inside, while pure video
/// works render flat as `<title>.<ext>` directly under the view root.
pub fn rated() -> ViewDefinition {
    ViewDefinition {
        identity: ViewRef {
            id: RATED_VIEW.into(),
            version: VIEW_VERSION,
        },
        query: QueryRef {
            id: RATED_QUERY.into(),
            version: 1,
        },
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![field(TimeField::Published, DateSourceSelector::Unit)],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: rated_hybrid_node(),
    }
}

pub fn rated_program() -> Result<(ViewDefinition, CompiledQuery), weft_core::ConnectError> {
    let definition = rated();
    let registry = QueryRegistry::new(vec![rated_query()])?;
    let matching = registry.compile(&definition.query)?;
    Ok((definition, matching))
}

pub fn similar_media_query_ref() -> QueryRef {
    QueryRef {
        id: SIMILAR_MEDIA_QUERY.into(),
        version: 1,
    }
}

pub fn similar_media_query() -> QuerySpec {
    QuerySpec {
        identity: similar_media_query_ref(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![SIMILARITY_CLUSTER_TYPE.into()],
            properties: vec![ItemPropertyFilter {
                path: vec![SIM_MEMBER_COUNT.into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(2),
            }],
        })
        .into(),
        result_unit: ResultUnit::Cluster,
    }
}

/// Built-in `trove:similar_media` view partitioned into 4 fixed mutually-exclusive
/// similarity tier directories (`01-exact`..`04-edit-match`), subdivided into
/// 5 descending reclaimable-savings band folders (`01-2GB+`..`05-under-50MB`,
/// omitted when empty), listing sharpness-ranked cluster members ordered by
/// `trove:sim:sort_ordinal`.
pub fn similar_media() -> ViewDefinition {
    let branches = SIM_TIERS
        .into_iter()
        .map(|tier| {
            let band_branches = SIM_SAVINGS_BANDS
                .into_iter()
                .map(|band| Branch {
                    id: band.into(),
                    label: band.into(),
                    predicate: property(SIM_SAVINGS_BAND, band),
                    date_sources: Vec::new(),
                    independent: true,
                    omit_if_empty: true,
                    next: node(
                        &format!("similar_media:{tier}:{band}:members"),
                        Operation::ClusterMembers {
                            relation: SIMILARITY_MEMBER_RELATION.into(),
                            order_path: vec![SIM_SORT_ORDINAL.into()],
                        },
                    ),
                })
                .collect();
            Branch {
                id: tier.into(),
                label: tier.into(),
                predicate: property(SIM_TIER, tier),
                date_sources: Vec::new(),
                independent: true,
                omit_if_empty: false,
                next: node(
                    &format!("similar_media:{tier}:bands"),
                    Operation::Branch {
                        branches: band_branches,
                        directories: true,
                    },
                ),
            }
        })
        .collect();
    ViewDefinition {
        identity: ViewRef {
            id: SIMILAR_MEDIA_VIEW.into(),
            version: SIMILAR_MEDIA_VIEW_VERSION,
        },
        query: similar_media_query_ref(),
        unit: DateUnitSelector::Identity,
        dates: DatePolicy {
            fields: vec![field(TimeField::RecordModified, DateSourceSelector::Unit)],
            reduce: DateSourceReduce::Earliest,
            group_tz: DateTimeZone::Named { name: "UTC".into() },
        },
        minimum_date: None,
        order: Vec::new(),
        providers: Vec::new(),
        tree: node(
            "similar_media:tiers",
            Operation::Branch {
                branches,
                directories: true,
            },
        ),
    }
}

pub fn similar_media_program() -> Result<(ViewDefinition, CompiledQuery), weft_core::ConnectError> {
    let definition = similar_media();
    let registry = QueryRegistry::new(vec![similar_media_query()])?;
    let matching = registry.compile(&definition.query)?;
    Ok((definition, matching))
}

fn date_type_query_ref() -> QueryRef {
    QueryRef {
        id: "trove:visible_date_members".into(),
        version: 4,
    }
}

/// An optional caller predicate selects the Works eligible for this saved view.
/// The result consists of all dated media members with an eligible binding
/// (no historical date cutoff).
pub fn date_type_query(
    identity: QueryRef,
    works: ItemPredicate,
) -> Result<QuerySpec, weft_core::ConnectError> {
    Ok(QuerySpec {
        identity,
        scope: ItemQueryScope::All,
        predicate: date_type_predicate(date_type_work(works))?.into(),
        result_unit: ResultUnit::Artifact,
    })
}

pub(super) fn date_type_predicate(
    work: DateRelationStep,
) -> Result<ItemPredicate, weft_core::ConnectError> {
    let (binding, _) = read::direct_binding_step(&BindingPolicy::DateType)?;
    let exists = |step: DateRelationStep| ItemPredicate::Exists {
        relation: step.relation,
        direction: step.direction,
        edge_predicate: step.edge_predicate,
        target_predicate: Box::new(step.target_predicate),
    };
    Ok(plan::predicate_and(exists(work), exists(binding)))
}

pub(super) fn date_type_work(predicate: ItemPredicate) -> DateRelationStep {
    let mut step = step(
        ARTIFACT_RELATION,
        ItemRelationDirection::Incoming,
        ItemEdgePredicate::default(),
    );
    step.target_predicate = plan::predicate_and(
        ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        }
        .into(),
        predicate,
    );
    step
}

fn date_type_files(id: &str, name: NameTemplate) -> Node {
    node(
        id,
        Operation::Representations {
            policy: BindingPolicy::DateType,
            name,
        },
    )
}

fn date_type_flat_files(id: &str, name: NameTemplate) -> Node {
    let policy = primary_representations();
    node(
        id,
        Operation::Representations {
            policy: BindingPolicy::Roles {
                relation: FILE_RELATION.into(),
                roles: policy.roles,
                order: policy.order,
            },
            name,
        },
    )
}

fn date_creator_branches(providers: &[ProviderViewSpec]) -> Vec<Branch> {
    providers
        .iter()
        .filter_map(|spec| {
            let threshold = spec.date_creator_split_at?;
            let id = format!("date_type:other:{}:creator", spec.id);
            let role = spec.effective_creator_role();
            let creator_step = step(
                AUTHORED_RELATION,
                ItemRelationDirection::Incoming,
                ItemFilter {
                    types: Vec::new(),
                    properties: vec![eq(ROLE_PROPERTY, role)],
                }
                .into(),
            );
            let work_step = date_type_work(ItemPredicate::default());
            // `date_type_predicate` already guarantees a live `trove:work` parent;
            // keeping `target_predicate` flat avoids exceeding Weft's depth-8 budget
            // when downstream branches negate this arm.
            let has_creator = ItemPredicate::Exists {
                relation: work_step.relation.clone(),
                direction: work_step.direction,
                edge_predicate: work_step.edge_predicate.clone(),
                target_predicate: Box::new(ItemPredicate::Exists {
                    relation: creator_step.relation.clone(),
                    direction: creator_step.direction,
                    edge_predicate: creator_step.edge_predicate.clone(),
                    target_predicate: Box::new(ItemPredicate::default()),
                }),
            };
            let tree = node(
                &id,
                Operation::Group {
                    key: Grouping::Relation {
                        steps: vec![work_step.clone(), creator_step],
                    },
                    direction: ItemSortDirection::Asc,
                    next: Box::new(node(
                        &format!("{id}:adapt"),
                        Operation::Adaptive {
                            threshold,
                            count_unit: ResultUnit::Artifact,
                            flat: Box::new(date_type_flat_files(
                                &format!("{id}:flat"),
                                date_layout::flat_template(),
                            )),
                            split: Box::new(node(
                                &format!("{id}:works"),
                                Operation::Group {
                                    key: Grouping::NamedRelation {
                                        steps: vec![work_step],
                                        name: date_layout::work_template(),
                                    },
                                    direction: ItemSortDirection::Asc,
                                    next: Box::new(date_type_files(
                                        &format!("{id}:work:files"),
                                        template(vec![NameToken::WorkLeaf]),
                                    )),
                                },
                            )),
                        },
                    )),
                },
            );
            Some(Branch {
                id: format!("creator-{}", spec.id),
                label: spec.effective_label().into(),
                predicate: plan::predicate_and(property(SOURCE_PROVIDER, &spec.id), has_creator),
                date_sources: Vec::new(),
                // Sibling creator branches match distinct single-valued
                // `trove:source_provider` IDs; downstream `work`/`files`
                // branches keep `independent: false` to exclude all of them.
                independent: true,
                omit_if_empty: false,
                next: tree,
            })
        })
        .collect()
}

pub fn date_type_with_providers(providers: &[ProviderViewSpec]) -> ViewDefinition {
    let mut canonical = providers.to_vec();
    canonical.sort_by(|a, b| a.id.cmp(&b.id));
    let work_predicates = canonical
        .iter()
        .filter(|spec| spec.group_as_work_in_date_type)
        .map(|spec| property(SOURCE_PROVIDER, &spec.id))
        .collect::<Vec<_>>();
    let mut other_branches = date_creator_branches(&canonical);
    if !work_predicates.is_empty() {
        other_branches.push(Branch {
            id: "work".into(),
            date_sources: Vec::new(),
            independent: false,
            omit_if_empty: false,
            label: "works".into(),
            predicate: plan::predicate_or(work_predicates),
            next: node(
                "date_type:works",
                Operation::Group {
                    key: Grouping::NamedRelation {
                        steps: vec![date_type_work(ItemPredicate::default())],
                        name: date_layout::work_template(),
                    },
                    direction: ItemSortDirection::Asc,
                    next: Box::new(date_type_files(
                        "date_type:work:files",
                        template(vec![NameToken::WorkLeaf]),
                    )),
                },
            ),
        });
    }
    other_branches.push(Branch {
        id: "files".into(),
        label: "files".into(),
        predicate: ItemPredicate::default(),
        date_sources: Vec::new(),
        independent: false,
        omit_if_empty: false,
        next: date_type_flat_files("date_type:other:files", date_layout::flat_template()),
    });

    // The transparent split lists the fixed directory before the day's video
    // bindings. Only non-video members participate in provider grouping.
    let video = property(MEDIA_KIND, "video");
    let other = node(
        "date_type:other:dir",
        Operation::Branch {
            directories: true,
            branches: vec![Branch {
                id: "other".into(),
                label: "other".into(),
                predicate: ItemPredicate::default(),
                date_sources: Vec::new(),
                independent: false,
                omit_if_empty: false,
                next: node(
                    "date_type:other:policy",
                    Operation::Branch {
                        directories: false,
                        branches: other_branches,
                    },
                ),
            }],
        },
    );

    // Keep full ProviderViewSpec (including `layout`) so dynamic `{code}.{scope}`
    // scope selection knows each provider's declared layout semantics.
    let mut view = definition(
        DATE_TYPE_VIEW,
        canonical,
        node(
            "date_type:days",
            Operation::Group {
                key: Grouping::Calendar {
                    granularity: DateGranularity::Day,
                },
                direction: ItemSortDirection::Desc,
                next: Box::new(node(
                    "date_type:types",
                    Operation::Branch {
                        directories: false,
                        branches: vec![
                            Branch {
                                id: "non-video".into(),
                                label: "other".into(),
                                predicate: ItemPredicate::Not {
                                    predicate: Box::new(video.clone()),
                                },
                                date_sources: Vec::new(),
                                independent: false,
                                omit_if_empty: false,
                                next: other,
                            },
                            Branch {
                                id: "video".into(),
                                label: "video".into(),
                                predicate: video,
                                date_sources: Vec::new(),
                                independent: true,
                                omit_if_empty: false,
                                next: date_type_flat_files(
                                    "date_type:video:files",
                                    date_layout::flat_template(),
                                ),
                            },
                        ],
                    },
                )),
            },
        ),
    );
    view.identity.version = DATE_TYPE_VIEW_VERSION;
    view.query = date_type_query_ref();
    view.dates.fields = vec![
        field(TimeField::LatestImport, DateSourceSelector::Unit),
        field(TimeField::FirstImport, DateSourceSelector::Unit),
    ];
    view
}

fn definition(id: &str, providers: Vec<ProviderViewSpec>, tree: Node) -> ViewDefinition {
    ViewDefinition {
        identity: ViewRef {
            id: id.into(),
            version: VIEW_VERSION,
        },
        query: QueryRef {
            id: "trove:visible_works".into(),
            version: 1,
        },
        unit: DateUnitSelector::Identity,
        dates: default_dates(),
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers,
        tree,
    }
}

fn work_members(id: &str, code_creator: bool) -> Node {
    work_members_with_policy(id, code_creator, representations())
}

fn work_members_with_policy(id: &str, code_creator: bool, policy: RepresentationPolicy) -> Node {
    let tokens = if code_creator {
        vec![
            NameToken::ProviderCode,
            NameToken::Publication,
            NameToken::Creator,
            NameToken::Title,
        ]
    } else {
        vec![NameToken::Publication, NameToken::Title]
    };
    node(
        id,
        Operation::Members {
            name: template(tokens),
            open: MemberOpen::Directory {
                next: Box::new(node(
                    &format!("{id}:files"),
                    Operation::ExpandWork {
                        policy,
                        name: template(vec![NameToken::WorkLeaf]),
                    },
                )),
            },
        },
    )
}

pub fn collection_group() -> Grouping {
    Grouping::Relation {
        steps: vec![step(
            IN_COLLECTION_RELATION,
            ItemRelationDirection::Incoming,
            ItemEdgePredicate::default(),
        )],
    }
}

pub fn creator_group(role: &str) -> Grouping {
    Grouping::Relation {
        steps: vec![step(
            AUTHORED_RELATION,
            ItemRelationDirection::Incoming,
            ItemFilter {
                types: Vec::new(),
                properties: vec![eq(ROLE_PROPERTY, role)],
            }
            .into(),
        )],
    }
}

pub fn step(
    relation: &str,
    direction: ItemRelationDirection,
    edge_predicate: ItemEdgePredicate,
) -> DateRelationStep {
    DateRelationStep {
        relation: relation.into(),
        direction,
        edge_predicate,
        target_predicate: ItemPredicate::default(),
    }
}
pub fn property(path: &str, value: &str) -> ItemPredicate {
    ItemFilter {
        types: Vec::new(),
        properties: vec![eq(path, value)],
    }
    .into()
}
fn eq(path: &str, value: &str) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![path.into()],
        operator: ItemPropertyOperator::Eq,
        value: ItemScalar::String(value.into()),
    }
}
fn node(id: &str, operation: Operation) -> Node {
    Node {
        id: id.into(),
        operation,
    }
}
fn template(tokens: Vec<NameToken>) -> NameTemplate {
    NameTemplate {
        tokens,
        separator: " ".into(),
    }
}

/// Optional persisted directory-mount `trove:view` Item UUIDs referenced by the
/// built-in directory app views (`native`, `imported-file`, `stash`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppBuiltinMountRefs {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_view_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub imported_file_view_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stash_view_id: Option<String>,
}

/// One built-in app view preset with its stable slug, default sidebar pinning state,
/// and validated `ViewSpec`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppBuiltinViewPreset {
    pub id: String,
    pub pin_state: SidebarPinState,
    pub spec: ViewSpec,
}

/// Built-in app view presets for the unified workspace:
/// - Icon-only pinned: `subscriptions`, `recent_imports` (replaces `date-type` in app,
///   merges by Work, hides `_objects`), `rated`.
/// - Normal pinned: `native`, `imported_file` (subroot `["imported-files"]`, Column layout),
///   `stash` (subroot `["Stash %2F", "data"]`), `similar` (4-level hierarchy with persisted
///   random seed on `["similarity", "savingsBand"]`).
pub fn app_builtin_views_with_refs(
    refs: &AppBuiltinMountRefs,
    similar_seed: String,
) -> Vec<AppBuiltinViewPreset> {
    let dir_presentation = |layout: ViewLayout| ViewPresentation {
        layout,
        fields: vec![
            ViewFieldDisplay::new("dir.name", FieldFormat::Text),
            ViewFieldDisplay::new("dir.kind", FieldFormat::Badge),
            ViewFieldDisplay::new("dir.mtime", FieldFormat::Date),
            ViewFieldDisplay::new("dir.fileSize", FieldFormat::Number),
        ],
        inspector: vec![
            "dir.path".into(),
            "dir.mime".into(),
            "dir.workTitle".into(),
            "dir.rating100".into(),
        ],
    };
    let dir_actions = || {
        vec![
            ViewActionSpec::new("item.open", ActionScope::Row),
            ViewActionSpec::new("item.preview", ActionScope::Row),
            ViewActionSpec::new("work.rate", ActionScope::Row).with_input("stars"),
        ]
    };

    vec![
        AppBuiltinViewPreset {
            id: "subscriptions".into(),
            pin_state: SidebarPinState::IconOnly,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "Subscriptions".into(),
                source: ViewSource::Subscriptions,
                query: AppViewQuery {
                    predicate: None,
                    groups: vec!["subscription.provider".into()],
                    orders: vec![
                        ScopedOrder::field(
                            std::iter::empty::<&str>(),
                            "subscription.provider",
                            OrderDirection::Asc,
                        ),
                        ScopedOrder::field(
                            ["subscription.provider"],
                            "subscription.name",
                            OrderDirection::Asc,
                        ),
                    ],
                    group_tz: None,
                },
                presentation: ViewPresentation {
                    layout: ViewLayout::List,
                    fields: vec![
                        ViewFieldDisplay::new("subscription.name", FieldFormat::Text),
                        ViewFieldDisplay::new("subscription.enabled", FieldFormat::Toggle),
                        ViewFieldDisplay::new("subscription.interval", FieldFormat::Duration),
                        ViewFieldDisplay::new("schedule.nextRun", FieldFormat::Date),
                        ViewFieldDisplay::new("run.progress", FieldFormat::Progress),
                        ViewFieldDisplay::new("route.effective", FieldFormat::Badge),
                        ViewFieldDisplay::new("history.lastImported", FieldFormat::Number),
                    ],
                    inspector: vec![
                        "subscription.provider".into(),
                        "schedule.blockedReason".into(),
                        "route.configured".into(),
                        "history.lastRunAt".into(),
                        "history.lastStatus".into(),
                    ],
                },
                actions: vec![
                    ViewActionSpec::new("subscription.add", ActionScope::Group),
                    ViewActionSpec::new("subscription.syncPaid", ActionScope::Group),
                    ViewActionSpec::new("subscription.runNow", ActionScope::Row),
                ],
                mount: None,
            },
        },
        AppBuiltinViewPreset {
            id: "recent_imports".into(),
            pin_state: SidebarPinState::IconOnly,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "Recent Imports".into(),
                source: ViewSource::Works,
                query: AppViewQuery {
                    predicate: None,
                    groups: vec!["work.importDay".into()],
                    orders: vec![
                        ScopedOrder::field(
                            std::iter::empty::<&str>(),
                            "work.importDay",
                            OrderDirection::Desc,
                        ),
                        ScopedOrder::field(
                            ["work.importDay"],
                            "work.latestImport",
                            OrderDirection::Desc,
                        ),
                        ScopedOrder::field(["work.importDay"], "work.id", OrderDirection::Asc),
                    ],
                    group_tz: Some(date_layout::GROUP_TZ.into()),
                },
                presentation: ViewPresentation {
                    layout: ViewLayout::List,
                    fields: vec![
                        ViewFieldDisplay::new("work.title", FieldFormat::Text),
                        ViewFieldDisplay::new("work.mediaCount", FieldFormat::Number),
                        ViewFieldDisplay::new("work.rating100", FieldFormat::Rating),
                        ViewFieldDisplay::new("work.latestImport", FieldFormat::Date),
                    ],
                    inspector: vec![
                        "work.source".into(),
                        "work.latestImport".into(),
                        "work.members".into(),
                    ],
                },
                actions: vec![
                    ViewActionSpec::new("work.rate", ActionScope::Row).with_input("stars"),
                    ViewActionSpec::new("work.clearRating", ActionScope::Row),
                ],
                mount: None,
            },
        },
        AppBuiltinViewPreset {
            id: "rated".into(),
            pin_state: SidebarPinState::IconOnly,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "Rated".into(),
                source: ViewSource::Works,
                query: AppViewQuery {
                    predicate: Some(AppPredicate::present("work.rating100")),
                    groups: Vec::new(),
                    orders: vec![ScopedOrder::field(
                        std::iter::empty::<&str>(),
                        "work.title",
                        OrderDirection::Asc,
                    )],
                    group_tz: Some(date_layout::GROUP_TZ.into()),
                },
                presentation: ViewPresentation {
                    layout: ViewLayout::List,
                    fields: vec![
                        ViewFieldDisplay::new("work.title", FieldFormat::Text),
                        ViewFieldDisplay::new("work.rating100", FieldFormat::Rating),
                        ViewFieldDisplay::new("work.mediaCount", FieldFormat::Number),
                        ViewFieldDisplay::new("work.latestImport", FieldFormat::Date),
                    ],
                    inspector: vec![
                        "work.source".into(),
                        "work.latestImport".into(),
                        "work.members".into(),
                    ],
                },
                actions: vec![
                    ViewActionSpec::new("work.rate", ActionScope::Row).with_input("stars"),
                    ViewActionSpec::new("work.clearRating", ActionScope::Row),
                ],
                mount: None,
            },
        },
        AppBuiltinViewPreset {
            id: "native".into(),
            pin_state: SidebarPinState::Normal,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "native".into(),
                source: ViewSource::Directory {
                    view_id: refs.native_view_id.clone(),
                    subroot: Vec::new(),
                },
                query: AppViewQuery::default(),
                presentation: dir_presentation(ViewLayout::Column),
                actions: dir_actions(),
                mount: None,
            },
        },
        AppBuiltinViewPreset {
            id: "imported_file".into(),
            pin_state: SidebarPinState::Normal,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "imported-file".into(),
                source: ViewSource::Directory {
                    view_id: refs.imported_file_view_id.clone(),
                    subroot: vec!["imported-files".into()],
                },
                query: AppViewQuery::default(),
                presentation: dir_presentation(ViewLayout::Column),
                actions: dir_actions(),
                mount: None,
            },
        },
        AppBuiltinViewPreset {
            id: "stash".into(),
            pin_state: SidebarPinState::Normal,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "stash".into(),
                source: ViewSource::Directory {
                    view_id: refs.stash_view_id.clone(),
                    subroot: vec!["Stash %2F".into(), "data".into()],
                },
                query: AppViewQuery::default(),
                presentation: dir_presentation(ViewLayout::Column),
                actions: dir_actions(),
                mount: None,
            },
        },
        AppBuiltinViewPreset {
            id: "similar".into(),
            pin_state: SidebarPinState::Normal,
            spec: ViewSpec {
                version: VIEW_SPEC_VERSION,
                name: "similar".into(),
                source: ViewSource::Similar,
                query: AppViewQuery {
                    predicate: None,
                    groups: vec!["similarity".into(), "savingsBand".into(), "cluster".into()],
                    orders: vec![
                        ScopedOrder::field(
                            std::iter::empty::<&str>(),
                            "tierOrder",
                            OrderDirection::Asc,
                        ),
                        ScopedOrder::field(["similarity"], "savingsBandOrder", OrderDirection::Asc),
                        ScopedOrder::random(["similarity", "savingsBand"], similar_seed),
                        ScopedOrder::field(
                            ["similarity", "savingsBand", "cluster"],
                            "clarityRank",
                            OrderDirection::Asc,
                        ),
                    ],
                    group_tz: Some(date_layout::GROUP_TZ.into()),
                },
                presentation: ViewPresentation {
                    layout: ViewLayout::List,
                    fields: vec![
                        ViewFieldDisplay::new("file.title", FieldFormat::Text),
                        ViewFieldDisplay::new("clarityRank", FieldFormat::Number),
                        ViewFieldDisplay::new("clarityScore", FieldFormat::Number),
                        ViewFieldDisplay::new("clarityGrade", FieldFormat::Badge),
                        ViewFieldDisplay::new("effectiveResolution", FieldFormat::Number),
                        ViewFieldDisplay::new("fileSize", FieldFormat::Number),
                        ViewFieldDisplay::new("reclaimableBytes", FieldFormat::Number),
                    ],
                    inspector: vec![
                        "clusterKey".into(),
                        "algoVersion".into(),
                        "work.title".into(),
                        "work.rating100".into(),
                    ],
                },
                actions: vec![
                    ViewActionSpec::new("item.open", ActionScope::Row),
                    ViewActionSpec::new("work.rate", ActionScope::Row).with_input("stars"),
                    ViewActionSpec::new("view.rerandomize", ActionScope::Group),
                ],
                mount: None,
            },
        },
    ]
}

/// Built-in app view presets with a freshly generated persisted random seed for `similar`.
pub fn app_builtin_views() -> Vec<AppBuiltinViewPreset> {
    app_builtin_views_with_refs(
        &AppBuiltinMountRefs::default(),
        engine::generate_random_seed(),
    )
}

#[test]
fn app_builtin_views_all_validate_and_hide_objects() {
    let presets = app_builtin_views();
    assert_eq!(presets.len(), 7);
    assert!(
        !presets
            .iter()
            .any(|p| p.id == "_objects" || p.spec.name == "_objects")
    );
    for preset in &presets {
        preset
            .spec
            .validate()
            .unwrap_or_else(|e| panic!("preset `{}` failed validation: {e}", preset.id));
        assert!(preset.spec.mount.is_none());
    }
    let imported = presets.iter().find(|p| p.id == "imported_file").unwrap();
    assert_eq!(imported.spec.presentation.layout, ViewLayout::Column);
    assert_eq!(
        imported.spec.source,
        ViewSource::Directory {
            view_id: None,
            subroot: vec!["imported-files".into()],
        }
    );
    let stash = presets.iter().find(|p| p.id == "stash").unwrap();
    assert_eq!(
        stash.spec.source,
        ViewSource::Directory {
            view_id: None,
            subroot: vec!["Stash %2F".into(), "data".into()],
        }
    );
}
