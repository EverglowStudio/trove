//! Reversible file labels and bounded candidates over their proven fact owner.
use super::presets::ProviderViewSpec;
use super::{date_layout, names::*, readable_names as labels};
use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator,
    ItemScalar, catalog::facts::*,
};
use std::collections::{BTreeMap, BTreeSet};
use unicode_normalization::is_nfc;
use weft_core::ConnectError;

#[derive(Clone, Copy)]
pub(super) enum Context {
    Member,
    Binding,
    Source,
}

#[derive(Clone, Default)]
pub(super) struct Candidate {
    /// Additional predicate targeting the selected unit (e.g. Work title for `WorkFileLeaf`).
    pub unit: ItemPredicate,
    pub owner: ItemPredicate,
    pub file: ItemPredicate,
    /// An actual source-relative path leaf, not presentation metadata.
    pub leaf: Option<(String, bool)>,
}

#[cfg(test)]
pub(super) fn render(template: &NameTemplate, facts: &NameFacts) -> Result<String, ConnectError> {
    render_with(template, facts, &[])
}

pub(super) fn render_with(
    template: &NameTemplate,
    facts: &NameFacts,
    providers: &[ProviderViewSpec],
) -> Result<String, ConnectError> {
    if date_layout::is_date_flat_template(template) {
        return date_layout::render_date_flat(facts, providers);
    }
    let raw = template.render_with(facts, providers)?;
    let base = component(&raw)?;
    if !base.contains(labels::ELLIPSIS) || template.tokens.len() == 1 {
        return Ok(base);
    }
    // Preserve every populated token in its declared order. A long metadata
    // token cannot consume the title/original/hash needed for cold lookup.
    let mut parts = Vec::new();
    for token in &template.tokens {
        let value = NameTemplate {
            tokens: vec![token.clone()],
            separator: String::new(),
        }
        .render_with(facts, providers)?;
        if !value.is_empty() {
            parts.push(value);
        }
    }
    if parts.len() <= 1 {
        return Ok(base);
    }
    let non_ascii = !is_nfc(&raw);
    let separator = labels::encode(&template.separator, labels::BASE_BYTES, non_ascii, false);
    let budget = labels::BASE_BYTES
        .checked_sub(separator.len() * (parts.len() - 1))
        .ok_or_else(super::executor::name_capacity)?;
    let encoded: Vec<_> = parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            labels::encode(
                part,
                labels::BASE_BYTES + 1,
                non_ascii,
                index == 0 && raw.starts_with(".weft-publish-"),
            )
        })
        .collect();
    let mut limits = vec![0; parts.len()];
    for _ in 0..budget {
        let Some(index) = (0..parts.len())
            .filter(|index| limits[*index] < encoded[*index].len())
            .min_by_key(|index| limits[*index])
        else {
            break;
        };
        limits[index] += 1;
    }
    parts
        .iter()
        .enumerate()
        .map(|(index, part)| {
            let (stem, extension) = if index + 1 == parts.len() {
                labels::split_extension(part)
            } else {
                (part.as_str(), "")
            };
            let extension = encoded_extension(extension, non_ascii)?;
            let limit = limits[index]
                .checked_sub(extension.len())
                .filter(|limit| {
                    *limit >= 15 || encoded[index].len().saturating_sub(extension.len()) <= *limit
                })
                .ok_or_else(super::executor::name_capacity)?;
            let stem = labels::encode(
                stem,
                limit.max(labels::ELLIPSIS.len_utf8()),
                non_ascii,
                index == 0 && raw.starts_with(".weft-publish-"),
            );
            Ok(format!("{stem}{extension}"))
        })
        .collect::<Result<Vec<_>, ConnectError>>()
        .map(|parts| parts.join(&separator))
}

pub(super) fn component(raw: &str) -> Result<String, ConnectError> {
    let (stem, extension) = labels::split_extension(raw);
    if extension.is_empty() {
        return labels::component(raw);
    }
    let extension = encoded_extension(extension, !is_nfc(raw))?;
    Ok(format!(
        "{}{extension}",
        labels::encode(
            stem,
            labels::BASE_BYTES - extension.len(),
            !is_nfc(raw),
            raw.starts_with(".weft-publish-"),
        )
    ))
}

fn encoded_extension(extension: &str, non_ascii: bool) -> Result<String, ConnectError> {
    let encoded = labels::encode(extension, labels::BASE_BYTES, non_ascii, false);
    // Keep enough stem for at least one encoded Unicode scalar and ellipsis.
    if encoded.contains(labels::ELLIPSIS) || encoded.len() > labels::BASE_BYTES - 15 {
        return Err(super::executor::name_capacity());
    }
    Ok(encoded)
}

/// Pick a queryable token, preserving the complete template for final matching.
/// A constant-only template has one real name bucket. An inversion exceeding
/// the candidate budget fails explicitly rather than reading the directory.
#[cfg(test)]
pub(super) fn candidates(
    base: &str,
    template: &NameTemplate,
    context: Context,
) -> Result<Vec<Candidate>, ConnectError> {
    candidates_with(base, template, context, &[])
}

pub(super) fn candidates_with(
    base: &str,
    template: &NameTemplate,
    context: Context,
    providers: &[ProviderViewSpec],
) -> Result<Vec<Candidate>, ConnectError> {
    labels::parse(base)?;
    let anchor = [
        NameToken::FileHash,
        NameToken::WorkLeaf,
        NameToken::WorkFileLeaf,
        NameToken::OriginalName,
        NameToken::Title,
        NameToken::ProviderCode,
        NameToken::Creator,
    ]
    .into_iter()
    .filter(|token| {
        !matches!(token, NameToken::Title | NameToken::Creator)
            || matches!(context, Context::Member)
    })
    .find_map(|token| {
        template
            .tokens
            .iter()
            .position(|candidate| *candidate == token)
            .map(|index| (index, token))
    });
    let Some((index, token)) = anchor else {
        // A two-digit publication year alone has thousands of possible source
        // years and offsets. It cannot be expanded into a bounded indexed set.
        // Other supported templates retain Publication in their full rendering
        // and use their title/original/hash/provider token as the query anchor.
        if template.tokens.contains(&NameToken::Publication) {
            return Err(super::executor::name_capacity());
        }
        return Ok(
            if render_with(template, &NameFacts::default(), providers)? == base {
                vec![Candidate::default()]
            } else {
                Vec::new()
            },
        );
    };
    let mut result = Vec::new();
    for (value, prefix) in fragments(base, template, index)? {
        if value.contains('\0')
            && (matches!(context, Context::Source)
                || matches!(
                    token,
                    NameToken::Title | NameToken::Creator | NameToken::WorkFileLeaf
                ))
        {
            continue;
        }
        match token {
            NameToken::FileHash => {
                if !value.is_empty()
                    && value.len() <= 64
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
                    && (prefix || value.len() == 64)
                {
                    result.push(Candidate {
                        file: ItemPredicate::FileHash { value, prefix },
                        ..Candidate::default()
                    });
                }
            }
            NameToken::Title => {
                result.push(Candidate {
                    file: ItemPredicate::Title {
                        value: value.clone(),
                        prefix,
                    },
                    ..Candidate::default()
                });
                if value == "untitled" && !prefix {
                    result.push(Candidate {
                        file: ItemPredicate::Title {
                            value: String::new(),
                            prefix: false,
                        },
                        ..Candidate::default()
                    });
                }
            }
            NameToken::WorkFileLeaf => {
                let mut unit_titles = Vec::new();
                if prefix {
                    unit_titles.push(ItemPredicate::Title {
                        value: value.clone(),
                        prefix: true,
                    });
                } else {
                    unit_titles.push(ItemPredicate::Title {
                        value: value.clone(),
                        prefix: false,
                    });
                    unit_titles.push(ItemPredicate::Title {
                        value: format!("{value} "),
                        prefix: true,
                    });
                    if let Some((stem, _)) = date_layout::split_ascii_extension(&value) {
                        unit_titles.push(ItemPredicate::Title {
                            value: stem.to_owned(),
                            prefix: false,
                        });
                        // Case-insensitive extension stripping (e.g. `Clip.MP4` -> `Clip.mp4`)
                        // and trimmed trailing whitespace before extension or end.
                        unit_titles.push(ItemPredicate::Title {
                            value: format!("{stem}."),
                            prefix: true,
                        });
                        unit_titles.push(ItemPredicate::Title {
                            value: format!("{stem} "),
                            prefix: true,
                        });
                        unit_titles.push(ItemPredicate::Title {
                            value: format!("{stem}\t"),
                            prefix: true,
                        });
                    }
                }
                // Trimmed leading whitespace on work titles (including whitespace-only
                // titles falling back to original_name); final renderer verifies exact match.
                for ws in [" ", "\t", "\n", "\r"] {
                    unit_titles.push(ItemPredicate::Title {
                        value: ws.into(),
                        prefix: true,
                    });
                }
                result.push(Candidate {
                    unit: super::plan::predicate_or(unit_titles),
                    ..Candidate::default()
                });
                let empty_title = ItemPredicate::Title {
                    value: String::new(),
                    prefix: false,
                };
                result.push(Candidate {
                    unit: empty_title.clone(),
                    owner: string_predicate(
                        vec![PRESENTATION_FACTS.into(), "original_name".into()],
                        value.clone(),
                        prefix,
                    )?,
                    ..Candidate::default()
                });
                if !prefix && let Some((stem, _)) = date_layout::split_ascii_extension(&value) {
                    result.push(Candidate {
                        unit: empty_title.clone(),
                        owner: string_predicate(
                            vec![PRESENTATION_FACTS.into(), "original_name".into()],
                            stem.to_owned(),
                            false,
                        )?,
                        ..Candidate::default()
                    });
                    result.push(Candidate {
                        unit: empty_title.clone(),
                        owner: string_predicate(
                            vec![PRESENTATION_FACTS.into(), "original_name".into()],
                            format!("{stem}."),
                            true,
                        )?,
                        ..Candidate::default()
                    });
                }
                if (!prefix && value == "unknown-file")
                    || (prefix && "unknown-file".starts_with(&value))
                {
                    result.push(Candidate {
                        unit: empty_title.clone(),
                        owner: ItemPredicate::Not {
                            predicate: Box::new(string_predicate(
                                vec![PRESENTATION_FACTS.into(), "original_name".into()],
                                String::new(),
                                true,
                            )?),
                        },
                        ..Candidate::default()
                    });
                    result.push(Candidate {
                        unit: empty_title,
                        owner: string_predicate(
                            vec![PRESENTATION_FACTS.into(), "original_name".into()],
                            String::new(),
                            false,
                        )?,
                        ..Candidate::default()
                    });
                }
            }
            NameToken::OriginalName | NameToken::WorkLeaf => {
                if matches!(token, NameToken::WorkLeaf) {
                    if (!prefix && value == "ugoira.zip")
                        || (prefix && "ugoira.zip".starts_with(&value))
                    {
                        result.push(Candidate {
                            owner: property(MEDIA_ROLE, ItemScalar::String("ugoira".into())),
                            ..Candidate::default()
                        });
                    }
                    if (!prefix && (value == "cover" || value.starts_with("cover.")))
                        || (prefix && ("cover".starts_with(&value) || value.starts_with("cover.")))
                    {
                        result.push(Candidate {
                            owner: property(MEDIA_ROLE, ItemScalar::String("cover".into())),
                            ..Candidate::default()
                        });
                    }
                    for ordinal in ordinal_predicates(&value, prefix) {
                        result.push(Candidate {
                            owner: super::plan::predicate_and(
                                ordinal,
                                ItemPredicate::Not {
                                    predicate: Box::new(ItemPredicate::Or {
                                        predicates: vec![
                                            property(
                                                MEDIA_ROLE,
                                                ItemScalar::String("ugoira".into()),
                                            ),
                                            property(
                                                MEDIA_ROLE,
                                                ItemScalar::String("cover".into()),
                                            ),
                                            property(
                                                MEDIA_ROLE,
                                                ItemScalar::String("attachment".into()),
                                            ),
                                        ],
                                    }),
                                },
                            ),
                            ..Candidate::default()
                        });
                    }
                }
                let fallback = if matches!(token, NameToken::WorkLeaf)
                    && !prefix
                    && value.rsplit_once('.').is_some_and(|(_, extension)| {
                        !extension.is_empty()
                            && extension.len() <= 16
                            && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
                    }) {
                    ItemPredicate::Or {
                        predicates: vec![
                            property(MEDIA_ROLE, ItemScalar::String("attachment".into())),
                            ItemPredicate::Not {
                                predicate: Box::new(
                                    ItemFilter {
                                        types: Vec::new(),
                                        properties: vec![ItemPropertyFilter {
                                            path: vec![PAGE_ORDINAL.into()],
                                            operator: ItemPropertyOperator::Gt,
                                            value: ItemScalar::Integer(0),
                                        }],
                                    }
                                    .into(),
                                ),
                            },
                        ],
                    }
                } else {
                    ItemPredicate::default()
                };
                if matches!(context, Context::Source) {
                    result.push(Candidate {
                        owner: fallback,
                        leaf: Some((value, prefix)),
                        ..Candidate::default()
                    });
                } else {
                    // The existing PRESENTATION_FACTS schema must admit value
                    // indexing. Storage checks that formal definition in the
                    // same read point; there is no unindexed scan fallback.
                    result.push(Candidate {
                        owner: super::plan::predicate_and(
                            fallback.clone(),
                            string_predicate(
                                vec![PRESENTATION_FACTS.into(), "original_name".into()],
                                value.clone(),
                                prefix,
                            )?,
                        ),
                        ..Candidate::default()
                    });
                    if matches!(token, NameToken::WorkLeaf)
                        && !prefix
                        && let Some((stem, _)) = date_layout::split_ascii_extension(&value)
                    {
                        result.push(Candidate {
                            owner: super::plan::predicate_and(
                                fallback.clone(),
                                string_predicate(
                                    vec![PRESENTATION_FACTS.into(), "original_name".into()],
                                    stem.to_owned(),
                                    false,
                                )?,
                            ),
                            ..Candidate::default()
                        });
                        result.push(Candidate {
                            owner: super::plan::predicate_and(
                                fallback,
                                string_predicate(
                                    vec![PRESENTATION_FACTS.into(), "original_name".into()],
                                    format!("{stem}."),
                                    true,
                                )?,
                            ),
                            ..Candidate::default()
                        });
                    }
                    if (!prefix && value == "unknown-file")
                        || (prefix && "unknown-file".starts_with(&value))
                    {
                        // Absence and empty values both render the explicit fallback.
                        result.push(Candidate {
                            owner: ItemPredicate::Not {
                                predicate: Box::new(string_predicate(
                                    vec![PRESENTATION_FACTS.into(), "original_name".into()],
                                    String::new(),
                                    true,
                                )?),
                            },
                            ..Candidate::default()
                        });
                        result.push(Candidate {
                            owner: string_predicate(
                                vec![PRESENTATION_FACTS.into(), "original_name".into()],
                                String::new(),
                                false,
                            )?,
                            ..Candidate::default()
                        });
                    }
                }
            }
            NameToken::ProviderCode => {
                let mut known_providers: Vec<&str> = vec!["local"];
                for spec in providers {
                    known_providers.push(spec.id.as_str());
                }
                for provider in known_providers.into_iter().filter(|provider| {
                    let rendered = provider_code_with(Some(provider), providers);
                    if prefix {
                        rendered.starts_with(&value)
                    } else {
                        rendered == value
                    }
                }) {
                    result.push(Candidate {
                        owner: property(SOURCE_PROVIDER, ItemScalar::String(provider.into())),
                        ..Candidate::default()
                    });
                }
                result.push(Candidate {
                    owner: string_predicate(vec![SOURCE_PROVIDER.into()], value.clone(), prefix)?,
                    ..Candidate::default()
                });
                if (!prefix && value == "unknown-source")
                    || (prefix && "unknown-source".starts_with(&value))
                {
                    result.push(Candidate {
                        owner: ItemPredicate::PropertyState {
                            property: SOURCE_PROVIDER.into(),
                            state: crate::library::ItemPropertyState::Missing,
                        },
                        ..Candidate::default()
                    });
                }
            }
            NameToken::Creator => {
                let mut custom_roles: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
                let mut custom_providers: Vec<&str> = Vec::new();
                for spec in providers {
                    let role = spec.effective_creator_role();
                    if role != "creator" {
                        custom_roles.entry(role).or_default().push(spec.id.as_str());
                        custom_providers.push(spec.id.as_str());
                    }
                }
                let build_role_predicate = |role: &str| {
                    let super::Grouping::Relation { steps } = super::presets::creator_group(role)
                    else {
                        unreachable!()
                    };
                    let mut predicate = ItemPredicate::Title {
                        value: value.clone(),
                        prefix,
                    };
                    let mut presence = ItemPredicate::default();
                    for step in steps.iter().rev() {
                        presence = ItemPredicate::Exists {
                            relation: step.relation.clone(),
                            direction: step.direction,
                            edge_predicate: step.edge_predicate.clone(),
                            target_predicate: Box::new(super::plan::predicate_and(
                                step.target_predicate.clone(),
                                presence,
                            )),
                        };
                        predicate = ItemPredicate::Exists {
                            relation: step.relation.clone(),
                            direction: step.direction,
                            edge_predicate: step.edge_predicate.clone(),
                            target_predicate: Box::new(super::plan::predicate_and(
                                step.target_predicate.clone(),
                                predicate,
                            )),
                        };
                    }
                    if value.is_empty() && !prefix {
                        predicate = ItemPredicate::Or {
                            predicates: vec![
                                predicate,
                                ItemPredicate::Not {
                                    predicate: Box::new(presence),
                                },
                            ],
                        };
                    }
                    predicate
                };
                for (role, role_providers) in &custom_roles {
                    let provider = ItemPredicate::Or {
                        predicates: role_providers
                            .iter()
                            .map(|id| property(SOURCE_PROVIDER, ItemScalar::String((*id).into())))
                            .collect(),
                    };
                    result.push(Candidate {
                        file: super::plan::predicate_and(provider, build_role_predicate(role)),
                        ..Candidate::default()
                    });
                }
                let default_predicate = build_role_predicate("creator");
                if custom_providers.is_empty() {
                    result.push(Candidate {
                        file: default_predicate,
                        ..Candidate::default()
                    });
                } else {
                    let other_provider = ItemPredicate::Not {
                        predicate: Box::new(ItemPredicate::Or {
                            predicates: custom_providers
                                .iter()
                                .map(|id| {
                                    property(SOURCE_PROVIDER, ItemScalar::String((*id).into()))
                                })
                                .collect(),
                        }),
                    };
                    result.push(Candidate {
                        file: super::plan::predicate_and(other_provider, default_predicate),
                        ..Candidate::default()
                    });
                }
            }
            _ => unreachable!("selected a supported token above"),
        }
    }
    if result.len() > 256 {
        return Err(super::executor::name_capacity());
    }
    Ok(result)
}

fn fragments(
    base: &str,
    template: &NameTemplate,
    index: usize,
) -> Result<BTreeSet<(String, bool)>, ConnectError> {
    let mut starts = BTreeSet::from([0]);
    let mut ends = BTreeSet::from([base.len()]);
    if template.tokens.len() > 1 {
        for non_ascii in [!is_nfc(&template.separator), true] {
            let separator =
                labels::encode(&template.separator, labels::BASE_BYTES, non_ascii, false);
            for (offset, _) in base.char_indices() {
                if let Some(rest) = base[offset..].strip_prefix(&separator) {
                    if index > 0 {
                        starts.insert(base.len() - rest.len());
                    }
                    if index + 1 < template.tokens.len() {
                        ends.insert(offset);
                    }
                }
            }
        }
    }
    let mut result = BTreeSet::new();
    for start in starts {
        for end in ends.iter().copied().filter(|end| *end >= start) {
            let fragment = &base[start..end];
            let (fragment, prefix) = fragment
                .split_once(labels::ELLIPSIS)
                .map_or((fragment, false), |(prefix, _)| (prefix, true));
            if let Ok(value) = if fragment == "%_" {
                Ok(String::new())
            } else {
                labels::unescape(fragment)
            } && !(prefix && value.is_empty())
            {
                result.insert((value, prefix));
                if result.len() > 256 {
                    return Err(super::executor::name_capacity());
                }
            }
        }
    }
    Ok(result)
}

fn ordinal_predicates(value: &str, prefix: bool) -> Vec<ItemPredicate> {
    let ordinal = value.split('.').next().unwrap_or_default();
    if ordinal.is_empty() || !ordinal.bytes().all(|byte| byte.is_ascii_digit()) {
        return Vec::new();
    }
    if !prefix || value.contains('.') {
        return ordinal
            .parse::<i64>()
            .ok()
            .filter(|number| *number > 0 && format!("{number:04}") == ordinal)
            .map(|number| vec![property(PAGE_ORDINAL, ItemScalar::Integer(number))])
            .unwrap_or_default();
    }
    let Ok(number) = ordinal.parse::<i128>() else {
        return Vec::new();
    };
    let mut predicates = Vec::new();
    for width in 4..=19 {
        if ordinal.len() > width || (width > 4 && ordinal.starts_with('0')) {
            continue;
        }
        let scale = 10_i128.pow((width - ordinal.len()) as u32);
        let minimum = if width == 4 {
            1
        } else {
            10_i128.pow(width as u32 - 1)
        };
        let low = (number * scale).max(minimum);
        let high = ((number + 1) * scale - 1).min(i128::from(i64::MAX));
        if low > high {
            continue;
        }
        let properties = [
            (ItemPropertyOperator::Gte, low),
            (ItemPropertyOperator::Lte, high),
        ]
        .into_iter()
        .map(|(operator, number)| ItemPropertyFilter {
            path: vec![PAGE_ORDINAL.into()],
            operator,
            value: ItemScalar::Integer(number as i64),
        })
        .collect();
        predicates.push(
            ItemFilter {
                types: Vec::new(),
                properties,
            }
            .into(),
        );
    }
    predicates
}

fn property(path: &str, value: ItemScalar) -> ItemPredicate {
    ItemFilter {
        types: Vec::new(),
        properties: vec![ItemPropertyFilter {
            path: vec![path.into()],
            operator: ItemPropertyOperator::Eq,
            value,
        }],
    }
    .into()
}

pub(super) fn string_predicate(
    path: Vec<String>,
    value: String,
    prefix: bool,
) -> Result<ItemPredicate, ConnectError> {
    let mut properties = vec![ItemPropertyFilter {
        path: path.clone(),
        operator: if prefix {
            ItemPropertyOperator::Gte
        } else {
            ItemPropertyOperator::Eq
        },
        value: ItemScalar::String(value.clone()),
    }];
    if prefix {
        // Literal UTF-8 prefix interval; no LIKE wildcards or normalization.
        let mut upper = value.clone();
        while let Some(ch) = upper.pop() {
            let next = u32::from(ch) + 1;
            if let Some(next) = char::from_u32(if next == 0xD800 { 0xE000 } else { next }) {
                upper.push(next);
                properties.push(ItemPropertyFilter {
                    path,
                    operator: ItemPropertyOperator::Lt,
                    value: ItemScalar::String(upper),
                });
                break;
            }
        }
    }
    Ok(ItemFilter {
        types: Vec::new(),
        properties,
    }
    .into())
}

pub(super) fn edge_predicate(predicate: ItemPredicate) -> Result<ItemEdgePredicate, ConnectError> {
    Ok(match predicate {
        ItemPredicate::And { predicates } => ItemEdgePredicate::And {
            predicates: predicates
                .into_iter()
                .map(edge_predicate)
                .collect::<Result<_, _>>()?,
        },
        ItemPredicate::Or { predicates } => ItemEdgePredicate::Or {
            predicates: predicates
                .into_iter()
                .map(edge_predicate)
                .collect::<Result<_, _>>()?,
        },
        ItemPredicate::Not { predicate } => ItemEdgePredicate::Not {
            predicate: Box::new(edge_predicate(*predicate)?),
        },
        ItemPredicate::Filter { filter } => ItemEdgePredicate::Filter { filter },
        ItemPredicate::PropertyState { property, state } => {
            ItemEdgePredicate::PropertyState { property, state }
        }
        _ => {
            return Err(super::plan::invalid(
                "file naming condition has no edge owner",
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template(tokens: Vec<NameToken>, separator: &str) -> NameTemplate {
        NameTemplate {
            tokens,
            separator: separator.into(),
        }
    }

    #[test]
    fn extensions_ordinals_and_literal_suffixes_are_disjoint() {
        for (raw, expected) in [
            ("clip.mp4", "clip.mp4"),
            ("clip (2).mp4", "clip %282%29.mp4"),
            ("clip~anchor-binding.mp4", "clip%7Eanchor-binding.mp4"),
            ("100%/clip.mp4", "100%25%2Fclip.mp4"),
            (".weft-publish-clip.mp4", "%2Eweft-publish-clip.mp4"),
        ] {
            let base = component(raw).unwrap();
            assert_eq!(base, expected);
            assert_eq!(labels::parse(&base).unwrap(), (base.clone(), 0));
            let numbered = labels::numbered(&base, 1).unwrap();
            assert!(numbered.ends_with(" (2).mp4"));
            assert_eq!(labels::parse(&numbered).unwrap(), (base, 1));
        }
        assert!(labels::parse("clip.mp4 (2)").is_err());
        assert!(labels::parse("clip~0123456789abcdef0123456789abcdef").is_err());
        for raw in ["clip.", ".hidden", "clip.扩展名", "clip.(ext)"] {
            let base = component(raw).unwrap();
            let allocated = labels::numbered(&base, 1).unwrap();
            assert_eq!(labels::parse(&allocated).unwrap(), (base, 1));
        }
    }

    #[test]
    fn long_nfd_preserves_extension_and_queryable_raw_prefix() {
        let original = format!("{}.mp4", "Cafe\u{301}🦋".repeat(60));
        let facts = NameFacts {
            presentation: PresentationFacts {
                original_name: Some(original.clone()),
                ..PresentationFacts::default()
            },
            ..NameFacts::default()
        };
        let template = template(vec![NameToken::OriginalName], "");
        let base = render(&template, &facts).unwrap();
        assert!(base.starts_with("Cafe%CC%81%F0%9F%A6%8B"));
        assert!(base.ends_with("….mp4"));
        assert!(base.len() <= labels::BASE_BYTES);
        let numbered = labels::numbered(&base, 127).unwrap();
        assert!(numbered.ends_with(" (128).mp4"));
        assert!(numbered.len() <= 255);
        assert_eq!(labels::parse(&numbered).unwrap(), (base.clone(), 127));
        let fragments = fragments(&base, &template, 0).unwrap();
        assert_eq!(fragments.len(), 1);
        let (raw, prefix) = fragments.into_iter().next().unwrap();
        assert!(prefix);
        assert!(!raw.is_empty());
        assert!(original.starts_with(&raw));
        let unicode_extension = component(&format!("{}.e\u{301}", "long".repeat(100))).unwrap();
        assert!(unicode_extension.ends_with("….e%CC%81"));
        assert!(
            labels::numbered(&unicode_extension, 1)
                .unwrap()
                .ends_with(" (2).e%CC%81")
        );
    }

    #[test]
    fn reserved_extensions_are_escaped_and_oversized_extensions_fail_before_subtraction() {
        for (raw, expected) in [
            ("a.(2)", "a.%282%29"),
            ("a.%x/~b", "a.%25x%2F%7Eb"),
            ("a.e\u{301}%/\0~", "a.e%CC%81%25%2F%00%7E"),
        ] {
            let base = component(raw).unwrap();
            assert_eq!(base, expected);
            assert_eq!(labels::decode(&base).unwrap(), (raw.into(), false));
            let numbered = labels::numbered(&base, 1).unwrap();
            assert_eq!(labels::parse(&numbered).unwrap(), (base, 1));
        }
        for extension in ["x".repeat(248), "%".repeat(100), "e\u{301}".repeat(100)] {
            let error = component(&format!("a.{extension}")).unwrap_err();
            assert_eq!(error.code, weft_core::ErrorCode::ResourceExhausted);
        }
    }

    #[test]
    fn full_templates_keep_tokens_separator_and_indexed_anchor() {
        let template = template(
            vec![
                NameToken::Literal {
                    value: "source".into(),
                },
                NameToken::Creator,
                NameToken::OriginalName,
                NameToken::FileHash,
            ],
            " - ",
        );
        let facts = NameFacts {
            creator: Some("person".into()),
            presentation: PresentationFacts {
                original_name: Some("clip (2).mp4".into()),
                ..PresentationFacts::default()
            },
            file_hash: Some("ab".repeat(32)),
            ..NameFacts::default()
        };
        let base = render(&template, &facts).unwrap();
        assert_eq!(
            base,
            format!("source - person - clip %282%29.mp4 - {}", "ab".repeat(32))
        );
        assert!(candidates(&base, &template, Context::Binding).unwrap().iter().any(|candidate| {
            matches!(&candidate.file, ItemPredicate::FileHash { value, prefix: false } if value == &"ab".repeat(32))
        }));
        let long = NameFacts {
            creator: Some("界%".repeat(100)),
            ..facts
        };
        let base = render(&template, &long).unwrap();
        assert!(base.starts_with("source - "));
        assert!(base.contains(" - clip %282%29.mp4 - "));
        assert!(base.ends_with(&"ab".repeat(32)));
        assert!(base.len() <= labels::BASE_BYTES);
        assert!(candidates(&base, &template, Context::Binding).unwrap().iter().any(|candidate| {
            matches!(&candidate.file, ItemPredicate::FileHash { value, prefix: false } if value == &"ab".repeat(32))
        }));
    }

    #[test]
    fn original_name_and_work_leaf_target_binding_facts() {
        fn includes(predicate: &ItemPredicate, expected: &ItemPredicate) -> bool {
            predicate == expected
                || match predicate {
                    ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
                        predicates
                            .iter()
                            .any(|predicate| includes(predicate, expected))
                    }
                    _ => false,
                }
        }
        let template = template(vec![NameToken::WorkLeaf], "");
        let candidates = candidates("0002.jpg", &template, Context::Binding).unwrap();
        assert!(candidates.iter().any(|candidate| includes(
            &candidate.owner,
            &property(PAGE_ORDINAL, ItemScalar::Integer(2))
        )));
        assert!(
            candidates
                .iter()
                .all(|candidate| candidate.file == ItemPredicate::default())
        );
        let original = string_predicate(
            vec![PRESENTATION_FACTS.into(), "original_name".into()],
            "0002.jpg".into(),
            false,
        )
        .unwrap();
        assert!(
            candidates
                .iter()
                .any(|candidate| includes(&candidate.owner, &original))
        );
    }
}
