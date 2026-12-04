//! Product rules use the same finite executor as caller-supplied definitions.
use super::*;
use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator,
    ItemQueryOrder, ItemQueryScope, ItemRelationDirection, ItemScalar, ItemSortDirection,
    catalog::{
        AUTHORED_RELATION, ROLE_PROPERTY, SubscriptionConfig, SubscriptionInitialWindow,
        SubscriptionInitialWindowKind, SubscriptionKind, SubscriptionVideoQuality, WORK_TYPE,
        facts::*,
    },
};
use names::{NameTemplate, NameToken};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use weft_core::items::DateSourceOwner;

pub const NATIVE_VIEW: &str = "trove:native";
pub const DATE_TYPE_VIEW: &str = "trove:date_type";
pub const VIEW_VERSION: u32 = 1;
const DATE_TYPE_VIEW_VERSION: u32 = 8;
pub const ARTIFACT_RELATION: &str = "file-store:artifact";
pub const FILE_RELATION: &str = "file-store:blob";
pub const MAX_MANIFEST_PROVIDERS: usize = 64;
pub const MAX_MANIFEST_DIAGNOSTIC_RULES: usize = 64;
pub const MAX_MANIFEST_SUBSCRIPTION_TARGETS: usize = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeViewLayout {
    CreatorWorks,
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub date_work_folder_hash_suffix: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_source_label: Option<DateSourceLabel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub date_creator_split_at: Option<u32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub date_fold_historical_video: bool,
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
}

impl SubscriptionTargetCapabilities {
    pub fn validate(&self) -> Result<(), weft_core::ConnectError> {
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
        if let Some(default) = self.default_initial_window {
            if default == SubscriptionInitialWindowKind::Since || !windows.contains(&default) {
                return Err(plan::invalid(
                    "invalid provider subscription default initial window",
                ));
            }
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
        Ok(())
    }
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
    ])
}

pub fn builtins() -> Vec<ViewDefinition> {
    builtins_with_providers(&[])
}

pub fn builtins_with_providers(providers: &[ProviderViewSpec]) -> Vec<ViewDefinition> {
    vec![
        native_with_providers(providers),
        date_type_with_providers(providers),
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

pub fn representations() -> RepresentationPolicy {
    RepresentationPolicy {
        roles: vec![MediaRole::Primary, MediaRole::Attachment, MediaRole::Ugoira],
        artifacts: ARTIFACT_RELATION.into(),
        files: FILE_RELATION.into(),
        order: vec![ItemQueryOrder::Time {
            path: vec![PAGE_ORDINAL.into()],
            direction: ItemSortDirection::Asc,
        }],
    }
}

pub fn native() -> ViewDefinition {
    native_with_providers(&[])
}

pub fn native_with_providers(providers: &[ProviderViewSpec]) -> ViewDefinition {
    let mut branches = Vec::new();
    for spec in providers {
        let provider = spec.id.as_str();
        let label = spec.effective_label().to_owned();
        let next = match spec.layout {
            NativeViewLayout::CreatorWorks => node(
                &format!("{provider}:creator"),
                Operation::OptionalLevel {
                    key: creator_group(spec.effective_creator_role()),
                    next: Box::new(work_members(&format!("{provider}:works"), false)),
                },
            ),
            NativeViewLayout::SourceTree => {
                let source = SourceTree {
                    source: vec![
                        step(
                            ARTIFACT_RELATION,
                            ItemRelationDirection::Outgoing,
                            ItemEdgePredicate::default(),
                        ),
                        step(
                            "file-store:source_artifact",
                            ItemRelationDirection::Incoming,
                            ItemEdgePredicate::default(),
                        ),
                    ],
                    namespace_relation: "file-store:source_view".into(),
                    path_relation: "file-store:source_path".into(),
                    file_relation: "file-store:path_blob".into(),
                    path: vec![SOURCE_REL_PATH.into()],
                    component_path: vec![SOURCE_DIR_COMPONENTS.into()],
                    max_depth: 256,
                };
                node(
                    &format!("{provider}:sources"),
                    Operation::PreserveSourceTree {
                        source,
                        name: template(vec![NameToken::OriginalName]),
                    },
                )
            }
            NativeViewLayout::FlatWorks => work_members(&format!("{provider}:works"), false),
        };
        branches.push(Branch {
            id: provider.into(),
            label,
            predicate: property(SOURCE_PROVIDER, provider),
            date_sources: vec![provider_dates(provider)],
            next,
        });
    }
    let other_predicate = if providers.is_empty() {
        ItemPredicate::default()
    } else {
        ItemPredicate::Not {
            predicate: Box::new(ItemPredicate::Or {
                predicates: providers
                    .iter()
                    .map(|spec| property(SOURCE_PROVIDER, &spec.id))
                    .collect(),
            }),
        }
    };
    // Registered provider branches are disjoint by construction.
    branches.push(Branch {
        id: "other".into(),
        label: "other".into(),
        date_sources: Vec::new(),
        predicate: other_predicate,
        next: work_members("native:other:works", false),
    });
    definition(
        NATIVE_VIEW,
        providers.to_vec(),
        node(
            "native:providers",
            Operation::Branch {
                branches,
                directories: true,
            },
        ),
    )
}

pub fn date_type() -> ViewDefinition {
    date_type_with_providers(&[])
}

fn date_type_query_ref() -> QueryRef {
    QueryRef {
        id: "trove:visible_date_members".into(),
        version: 3,
    }
}

/// An optional caller predicate selects the Works eligible for this saved view.
/// The result still consists of dated media members, each with its own binding.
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
    Ok(plan::predicate_and(
        plan::predicate_and(exists(work), exists(binding)),
        date_type_minimum(),
    ))
}

fn date_type_minimum() -> ItemPredicate {
    let cutoff = crate::library::catalog::normalize::civil_day(2026, 6, 1).expect("date cutoff");
    let imported = TimeField::LatestImport;
    let at_least = |property: &str, value| {
        ItemFilter {
            types: Vec::new(),
            properties: vec![ItemPropertyFilter {
                path: vec![property.into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(value),
            }],
        }
        .into()
    };
    let missing = |property: &str| ItemPredicate::Not {
        predicate: Box::new(date_layout::present(property)),
    };
    // Match the browse field's precedence before grouping. The Shanghai
    // boundary is midnight UTC+08:00 on the supported cut-off date.
    let minimum_ms = cutoff * 86_400_000 - 8 * 3_600_000;
    plan::predicate_or(vec![
        at_least(date_layout::HISTORICAL_IMPORT_DAY, cutoff),
        plan::predicate_and(
            missing(date_layout::HISTORICAL_IMPORT_DAY),
            plan::predicate_or(vec![
                at_least(imported.property(), minimum_ms),
                plan::predicate_and(
                    missing(imported.property()),
                    at_least(imported.civil_property(), cutoff),
                ),
            ]),
        ),
    ])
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

fn date_type_files(id: &str, tokens: Vec<NameToken>) -> Node {
    node(
        id,
        Operation::Representations {
            policy: BindingPolicy::DateType,
            name: template(tokens),
        },
    )
}

fn scalar_group(id: &str, property: &str, next: Node) -> Node {
    node(
        id,
        Operation::Group {
            key: Grouping::Property {
                source: DateSourceSelector::Unit,
                path: vec![property.into()],
            },
            direction: ItemSortDirection::Asc,
            next: Box::new(next),
        },
    )
}

fn date_creator_branches(providers: &[ProviderViewSpec], type_group: &str) -> Vec<Branch> {
    providers
        .iter()
        .filter_map(|spec| {
            let threshold = spec.date_creator_split_at?;
            let id = format!("date_type:{type_group}:{}:creator", spec.id);
            let files = |leaf, layout| {
                date_type_files(
                    &format!("{id}:{leaf}"),
                    vec![NameToken::DateLeaf { layout }],
                )
            };
            let node = scalar_group(
                &id,
                date_layout::CREATOR,
                node(
                    &format!("{id}:adapt"),
                    Operation::Adaptive {
                        threshold,
                        count_unit: ResultUnit::Artifact,
                        flat: Box::new(files("flat", date_layout::DateLeaf::CreatorFlat)),
                        split: Box::new(scalar_group(
                            &format!("{id}:assets"),
                            date_layout::ASSET,
                            files("split", date_layout::DateLeaf::CreatorPage),
                        )),
                    },
                ),
            );
            Some(Branch {
                id: format!("creator-{}", spec.id),
                label: spec.effective_label().into(),
                predicate: plan::predicate_and(
                    property(SOURCE_PROVIDER, &spec.id),
                    date_layout::present(date_layout::CREATOR),
                ),
                date_sources: Vec::new(),
                next: node,
            })
        })
        .collect()
}

fn flat_files(type_group: &str, id: &str, predicate: ItemPredicate) -> Branch {
    Branch {
        id: id.into(),
        label: id.into(),
        predicate,
        date_sources: Vec::new(),
        next: date_type_files(
            &format!("date_type:{type_group}:{id}"),
            vec![NameToken::DateLeaf {
                layout: date_layout::DateLeaf::FlatFile,
            }],
        ),
    }
}

fn historical_video_branches(providers: &[ProviderViewSpec]) -> Vec<Branch> {
    let sources = providers
        .iter()
        .filter(|spec| spec.date_fold_historical_video)
        .map(|spec| property(SOURCE_PROVIDER, &spec.id))
        .collect::<Vec<_>>();
    let leaf_present = date_layout::present(date_layout::DateLeaf::HistoricalVideo.property());
    let leaf = |id| {
        date_type_files(
            id,
            vec![NameToken::DateLeaf {
                layout: date_layout::DateLeaf::HistoricalVideo,
            }],
        )
    };
    let mut branches = vec![Branch {
        id: "historical-folded".into(),
        label: "historical-folded".into(),
        predicate: plan::predicate_and(
            leaf_present.clone(),
            date_layout::present(date_layout::HISTORICAL_VIDEO_CHANNEL),
        ),
        date_sources: Vec::new(),
        next: scalar_group(
            "date_type:video:historical:source",
            SOURCE_PROVIDER,
            scalar_group(
                "date_type:video:historical:channel",
                date_layout::HISTORICAL_VIDEO_CHANNEL,
                node(
                    "date_type:video:historical:item",
                    Operation::OptionalLevel {
                        key: Grouping::Property {
                            source: DateSourceSelector::Unit,
                            path: vec![date_layout::ASSET.into()],
                        },
                        next: Box::new(leaf("date_type:video:historical:channel:files")),
                    },
                ),
            ),
        ),
    }];
    if !sources.is_empty() {
        branches.push(Branch {
            id: "historical-flat".into(),
            label: "historical-flat".into(),
            predicate: plan::predicate_and(leaf_present, plan::predicate_or(sources)),
            date_sources: Vec::new(),
            next: leaf("date_type:video:historical:flat:files"),
        });
    }
    branches
}

fn historical_other_branch() -> Branch {
    Branch {
        id: "historical-other".into(),
        label: "historical-other".into(),
        predicate: date_layout::present(date_layout::HISTORICAL_OTHER_COLLECTION),
        date_sources: Vec::new(),
        next: scalar_group(
            "date_type:other:historical:source",
            SOURCE_PROVIDER,
            scalar_group(
                "date_type:other:historical:collection",
                date_layout::HISTORICAL_OTHER_COLLECTION,
                node(
                    "date_type:other:historical:work",
                    Operation::OptionalLevel {
                        key: Grouping::Property {
                            source: DateSourceSelector::Unit,
                            path: vec![date_layout::HISTORICAL_OTHER_WORK.into()],
                        },
                        next: Box::new(date_type_files(
                            "date_type:other:historical:files",
                            vec![NameToken::DateLeaf {
                                layout: date_layout::DateLeaf::FlatFile,
                            }],
                        )),
                    },
                ),
            ),
        ),
    }
}

pub fn date_type_with_providers(providers: &[ProviderViewSpec]) -> ViewDefinition {
    let grouped_videos = providers
        .iter()
        .filter(|spec| spec.group_as_work_in_date_type && !spec.date_keep_videos_flat)
        .map(|spec| property(SOURCE_PROVIDER, &spec.id))
        .collect::<Vec<_>>();
    let mut video_policies = Vec::new();
    if !grouped_videos.is_empty() {
        video_policies.push(ItemPredicate::Not {
            predicate: Box::new(plan::predicate_or(grouped_videos)),
        });
        video_policies.push(date_layout::historical_flat());
        video_policies.push(plan::predicate_and(
            date_layout::present(date_layout::DateLeaf::HistoricalVideo.property()),
            date_layout::present(date_layout::HISTORICAL_VIDEO_CHANNEL),
        ));
    }
    let adaptive_video = providers
        .iter()
        .filter(|spec| {
            spec.group_as_work_in_date_type
                && !spec.date_keep_videos_flat
                && spec.date_creator_split_at.is_some()
        })
        .map(|spec| property(SOURCE_PROVIDER, &spec.id))
        .collect::<Vec<_>>();
    if !adaptive_video.is_empty() {
        video_policies.push(plan::predicate_and(
            plan::predicate_or(adaptive_video),
            date_layout::present(date_layout::CREATOR),
        ));
    }
    let video = if video_policies.is_empty() {
        property(MEDIA_KIND, "video")
    } else {
        plan::predicate_and(
            property(MEDIA_KIND, "video"),
            plan::predicate_or(video_policies),
        )
    };
    let work = plan::predicate_or(
        providers
            .iter()
            .filter(|spec| spec.group_as_work_in_date_type)
            .map(|spec| {
                let mut predicate = property(SOURCE_PROVIDER, &spec.id);
                if spec.date_keep_videos_flat {
                    predicate = plan::predicate_and(
                        predicate,
                        ItemPredicate::Not {
                            predicate: Box::new(property(MEDIA_KIND, "video")),
                        },
                    );
                }
                if spec.date_creator_split_at.is_some() {
                    predicate = plan::predicate_and(
                        predicate,
                        ItemPredicate::Not {
                            predicate: Box::new(date_layout::present(date_layout::CREATOR)),
                        },
                    );
                }
                predicate
            })
            .collect(),
    );
    let mut other_branches = vec![historical_other_branch()];
    let groups_works = providers.iter().any(|spec| spec.group_as_work_in_date_type);
    if groups_works {
        other_branches.push(flat_files(
            "other",
            "historical-flat",
            date_layout::historical_flat(),
        ));
    }
    other_branches.extend(date_creator_branches(providers, "other"));
    if groups_works {
        other_branches.push(Branch {
            id: "work".into(),
            date_sources: Vec::new(),
            label: "works".into(),
            predicate: work,
            next: node(
                "date_type:work_layouts",
                Operation::Branch {
                    directories: false,
                    branches: vec![
                        Branch {
                            id: "assigned".into(),
                            date_sources: Vec::new(),
                            label: "assigned".into(),
                            predicate: date_layout::present(date_layout::WORK_FOLDER),
                            next: scalar_group(
                                "date_type:assigned_works",
                                date_layout::WORK_FOLDER,
                                date_type_files(
                                    "date_type:assigned_work:files",
                                    vec![NameToken::DateLeaf {
                                        layout: date_layout::DateLeaf::WorkFile,
                                    }],
                                ),
                            ),
                        },
                        Branch {
                            id: "by-work".into(),
                            date_sources: Vec::new(),
                            label: "by-work".into(),
                            predicate: ItemPredicate::default(),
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
                                        vec![NameToken::WorkLeaf],
                                    )),
                                },
                            ),
                        },
                    ],
                },
            ),
        });
    }
    other_branches.push(flat_files("other", "files", ItemPredicate::default()));
    let mut video_branches = historical_video_branches(providers);
    video_branches.extend(date_creator_branches(providers, "video"));
    video_branches.push(flat_files("video", "files", ItemPredicate::default()));
    let video_files = node(
        "date_type:video:policy",
        Operation::Branch {
            branches: video_branches,
            directories: false,
        },
    );
    // Retain the settings used to render names and reconstruct the daily tree.
    // Only the creator branch uses a provider's label in the date layout.
    let date_specs = providers
        .iter()
        .cloned()
        .map(|mut spec| {
            spec.layout = NativeViewLayout::FlatWorks;
            if spec.date_creator_split_at.is_none() {
                spec.label.clear();
            }
            spec
        })
        .collect();
    let mut view = definition(
        DATE_TYPE_VIEW,
        date_specs,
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
                        directories: true,
                        branches: vec![
                            Branch {
                                id: "video".into(),
                                date_sources: Vec::new(),
                                label: "video".into(),
                                predicate: video,
                                next: video_files,
                            },
                            Branch {
                                id: "other".into(),
                                date_sources: Vec::new(),
                                label: "other".into(),
                                predicate: ItemPredicate::default(),
                                next: node(
                                    "date_type:other:policy",
                                    Operation::Branch {
                                        directories: false,
                                        branches: other_branches,
                                    },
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
        DateField {
            name: "historical_import_day".into(),
            source: DateSourceSelector::Unit,
            instant_path: None,
            civil_path: Some(vec![date_layout::HISTORICAL_IMPORT_DAY.into()]),
        },
        field(TimeField::LatestImport, DateSourceSelector::Unit),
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
                        policy: representations(),
                        name: template(vec![NameToken::WorkLeaf]),
                    },
                )),
            },
        },
    )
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
