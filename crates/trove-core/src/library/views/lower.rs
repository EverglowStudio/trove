//! Lower selected source witnesses into date owner paths before reduction.
//! Work-owned publication fields retain their owner; they are never copied onto
//! an Artifact or evaluated through a convenient unrelated source.
use super::*;
use crate::library::{
    ItemEdgePredicate, ItemFilter, ItemPredicate, ItemPropertyFilter, ItemPropertyOperator,
    ItemPropertyState,
};
use weft_core::{
    ConnectError,
    items::{DateSourceOwner, ItemGroupConstraint, ItemGroupKey, ItemGroupSelector},
};

pub(super) fn date_fields(
    fields: &[DateField],
    groups: &[ItemGroupConstraint],
) -> Result<Vec<DateField>, ConnectError> {
    let mut fields = fields.to_vec();
    for field in &mut fields {
        for group in groups {
            restrict_source(&mut field.source, group)?;
        }
    }
    Ok(fields)
}

fn item_property(path: &[String], key: &ItemGroupKey) -> Result<ItemPredicate, ConnectError> {
    Ok(match key {
        ItemGroupKey::Scalar { value } => ItemFilter {
            types: Vec::new(),
            properties: vec![ItemPropertyFilter {
                path: path.to_vec(),
                operator: ItemPropertyOperator::Eq,
                value: value.clone(),
            }],
        }
        .into(),
        ItemGroupKey::Missing if path.len() == 1 => ItemPredicate::PropertyState {
            property: path[0].clone(),
            state: ItemPropertyState::Missing,
        },
        _ => {
            return Err(plan::invalid(
                "date source requires an exact scalar key or top-level missing key",
            ));
        }
    })
}
fn edge_property(path: &[String], key: &ItemGroupKey) -> Result<ItemEdgePredicate, ConnectError> {
    Ok(match item_property(path, key)? {
        ItemPredicate::Filter { filter } => filter.into(),
        ItemPredicate::PropertyState { property, state } => {
            ItemEdgePredicate::PropertyState { property, state }
        }
        _ => return Err(plan::invalid("invalid edge source key")),
    })
}
fn edge_and(left: ItemEdgePredicate, right: ItemEdgePredicate) -> ItemEdgePredicate {
    let mut predicates = Vec::new();
    for value in [left, right] {
        match value {
            ItemEdgePredicate::And {
                predicates: children,
            } => predicates.extend(children),
            other => predicates.push(other),
        }
    }
    ItemEdgePredicate::And { predicates }
}
fn path_predicate(steps: &[DateRelationStep], target: ItemPredicate) -> ItemPredicate {
    steps
        .iter()
        .rev()
        .fold(target, |target, step| ItemPredicate::Exists {
            relation: step.relation.clone(),
            direction: step.direction,
            edge_predicate: step.edge_predicate.clone(),
            target_predicate: Box::new(plan::predicate_and(step.target_predicate.clone(), target)),
        })
}

/// Equal path prefixes refer to the same SQL witness, not two independent
/// EXISTS predicates. The caller explicitly chooses the group owner/path.
fn restrict_source(
    source: &mut DateSourceSelector,
    group: &ItemGroupConstraint,
) -> Result<(), ConnectError> {
    let DateSourceSelector::Related { steps: dates, .. } = source else {
        return Ok(());
    };
    let (mut groups, target, absent_target) = match &group.selector {
        ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            ..
        } => return Ok(()),
        ItemGroupSelector::Property {
            source: DateSourceSelector::Related { steps, owner },
            path,
        } => {
            let mut steps = steps.clone();
            let target = match owner {
                DateSourceOwner::Target => item_property(path, &group.key)?,
                DateSourceOwner::Edge => {
                    let last = steps
                        .last_mut()
                        .ok_or_else(|| plan::invalid("empty source path"))?;
                    last.edge_predicate = edge_and(
                        last.edge_predicate.clone(),
                        edge_property(path, &group.key)?,
                    );
                    ItemPredicate::default()
                }
            };
            (steps, target, false)
        }
        ItemGroupSelector::Target { steps } => {
            let (target, missing) = match &group.key {
                ItemGroupKey::Target { id } => (
                    ItemPredicate::Ids {
                        ids: vec![id.clone()],
                    },
                    false,
                ),
                ItemGroupKey::Missing => (ItemPredicate::default(), true),
                _ => return Err(plan::invalid("invalid source target key")),
            };
            (steps.clone(), target, missing)
        }
        ItemGroupSelector::Property { .. } => {
            return Err(plan::invalid(
                "assertion owner requires a composite selection",
            ));
        }
    };
    let common = dates
        .iter()
        .zip(&groups)
        .take_while(|(a, b)| a.relation == b.relation && a.direction == b.direction)
        .count();
    if common == 0 {
        return Ok(());
    }
    for (date, group) in dates.iter_mut().zip(&groups).take(common) {
        date.edge_predicate = edge_and(date.edge_predicate.clone(), group.edge_predicate.clone());
        date.target_predicate = plan::predicate_and(
            date.target_predicate.clone(),
            group.target_predicate.clone(),
        );
    }
    let tail = groups.split_off(common);
    let predicate = if absent_target && tail.is_empty() {
        // This selected date owner cannot simultaneously have no such target.
        ItemPredicate::Or {
            predicates: Vec::new(),
        }
    } else {
        let predicate = path_predicate(&tail, target);
        if absent_target {
            ItemPredicate::Not {
                predicate: Box::new(predicate),
            }
        } else {
            predicate
        }
    };
    let anchor = &mut dates[common - 1].target_predicate;
    *anchor = plan::predicate_and(anchor.clone(), predicate);
    Ok(())
}

pub(super) fn group_predicate(group: &ItemGroupConstraint) -> Result<ItemPredicate, ConnectError> {
    match &group.selector {
        ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path,
        } => item_property(path, &group.key),
        ItemGroupSelector::Property {
            source: DateSourceSelector::Related { steps, owner },
            path,
        } => {
            let mut steps = steps.clone();
            let (target, missing) = match owner {
                DateSourceOwner::Target => {
                    // Missing is NOT EXISTS(value), which also admits no source.
                    if matches!(group.key, ItemGroupKey::Missing) && path.len() == 1 {
                        (
                            ItemPredicate::PropertyState {
                                property: path[0].clone(),
                                state: ItemPropertyState::Present,
                            },
                            true,
                        )
                    } else {
                        (item_property(path, &group.key)?, false)
                    }
                }
                DateSourceOwner::Edge => {
                    let edge = if matches!(group.key, ItemGroupKey::Missing) && path.len() == 1 {
                        ItemEdgePredicate::PropertyState {
                            property: path[0].clone(),
                            state: ItemPropertyState::Present,
                        }
                    } else {
                        edge_property(path, &group.key)?
                    };
                    let last = steps
                        .last_mut()
                        .ok_or_else(|| plan::invalid("empty source path"))?;
                    last.edge_predicate = edge_and(last.edge_predicate.clone(), edge);
                    (
                        ItemPredicate::default(),
                        matches!(group.key, ItemGroupKey::Missing),
                    )
                }
            };
            let predicate = path_predicate(&steps, target);
            Ok(if missing {
                ItemPredicate::Not {
                    predicate: Box::new(predicate),
                }
            } else {
                predicate
            })
        }
        ItemGroupSelector::Target { steps } => {
            let predicate = match &group.key {
                ItemGroupKey::Target { id } => path_predicate(
                    steps,
                    ItemPredicate::Ids {
                        ids: vec![id.clone()],
                    },
                ),
                ItemGroupKey::Missing => ItemPredicate::Not {
                    predicate: Box::new(path_predicate(steps, ItemPredicate::default())),
                },
                _ => return Err(plan::invalid("invalid target key")),
            };
            Ok(predicate)
        }
        ItemGroupSelector::Property { .. } => Err(plan::invalid(
            "assertion owner requires a composite selection",
        )),
    }
}
