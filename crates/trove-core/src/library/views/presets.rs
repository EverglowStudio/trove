//! Product rules use the same finite executor as caller-supplied definitions.
use super::*;
use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator,
    ItemQueryOrder, ItemQueryScope, ItemRelationDirection, ItemScalar, ItemSortDirection,
    catalog::{AUTHORED_RELATION, ROLE_PROPERTY, WORK_TYPE, facts::*},
};
use names::{NameTemplate, NameToken};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use weft_core::items::DateSourceOwner;

pub const NATIVE_VIEW: &str = "trove:native";
pub const DATE_TYPE_VIEW: &str = "trove:date_type";
pub const VIEW_VERSION: u32 = 1;
pub const ARTIFACT_RELATION: &str = "file-store:artifact";
pub const FILE_RELATION: &str = "file-store:blob";
pub const MAX_MANIFEST_PROVIDERS: usize = 64;
pub const MAX_MANIFEST_DIAGNOSTIC_RULES: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeViewLayout {
    CreatorWorks,
    SourceTree,
    FlatWorks,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderViewSpec {
    pub id: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub short_code: Option<String>,
    pub layout: NativeViewLayout,
    #[serde(default)]
    pub creator_role: Option<String>,
    #[serde(default)]
    pub group_as_work_in_date_type: bool,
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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderManifestMetadata {
    #[serde(default)]
    pub view: Option<ProviderViewSpec>,
    #[serde(default)]
    pub diagnostics: Vec<ProviderDiagnosticRule>,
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
    QueryRegistry::new(vec![QuerySpec {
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
    }])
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
            name: "Asia/Shanghai".into(),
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

pub fn date_type_with_providers(providers: &[ProviderViewSpec]) -> ViewDefinition {
    let work_predicates: Vec<ItemPredicate> = providers
        .iter()
        .filter(|spec| spec.group_as_work_in_date_type)
        .map(|spec| property(SOURCE_PROVIDER, &spec.id))
        .collect();
    let (video, other_branches) = if work_predicates.is_empty() {
        let video = property(MEDIA_KIND, "video");
        let other_branches = vec![Branch {
            id: "generic".into(),
            date_sources: Vec::new(),
            label: "files".into(),
            predicate: ItemPredicate::default(),
            next: work_members("date_type:other:flat", true),
        }];
        (video, other_branches)
    } else {
        let provider_work = ItemPredicate::Or {
            predicates: work_predicates,
        };
        let video = plan::predicate_and(
            ItemPredicate::Not {
                predicate: Box::new(provider_work.clone()),
            },
            property(MEDIA_KIND, "video"),
        );
        let other_branches = vec![
            Branch {
                id: "provider_work".into(),
                date_sources: Vec::new(),
                label: "works".into(),
                predicate: provider_work.clone(),
                next: work_members("date_type:provider:works", true),
            },
            Branch {
                id: "generic".into(),
                date_sources: Vec::new(),
                label: "files".into(),
                predicate: ItemPredicate::Not {
                    predicate: Box::new(provider_work),
                },
                next: work_members("date_type:other:flat", true),
            },
        ];
        (video, other_branches)
    };
    let other = ItemPredicate::Not {
        predicate: Box::new(video.clone()),
    };
    let mut view = definition(
        DATE_TYPE_VIEW,
        providers.to_vec(),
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
                                next: node(
                                    "date_type:video:flat",
                                    Operation::ExpandWork {
                                        policy: representations(),
                                        // A binding has no unique Source association. Its own
                                        // original name and complete identity are sufficient.
                                        name: template(vec![NameToken::OriginalName]),
                                    },
                                ),
                            },
                            Branch {
                                id: "other".into(),
                                date_sources: Vec::new(),
                                label: "other".into(),
                                predicate: other,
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
    view.minimum_date = Some(MinimumDate {
        field: field(TimeField::FirstImport, artifact_dates()),
        day: DateGroupKey::Day {
            year: 2026,
            month: 6,
            day: 1,
        },
        reduce: DateSourceReduce::Earliest,
    });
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
