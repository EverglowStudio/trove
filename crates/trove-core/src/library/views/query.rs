//! Matching definitions have no layout, ordering, or page state.
use super::{DateRelationStep, ResultUnit};
use crate::library::{
    ItemEdgePredicate, ItemPredicate, ItemQuery, ItemQueryScope, ItemRelationDirection,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::ConnectError;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRef {
    pub id: String,
    pub version: u32,
}

/// Only references add syntax to the shared predicate. Leaf evaluation and SQL
/// admission remain owned by Weft, including empty Boolean and same-edge rules.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "query definitions own the public occurrence selector and both relation steps"
)]
pub enum Match {
    /// Source Items are explicit anchors. The path and file relations
    /// must be real graph facts; no Artifact/blob-to-Source FK is inferred.
    Occurrence {
        sources: ItemQuery,
        path: DateRelationStep,
        file: DateRelationStep,
    },
    /// A direct representation matches Artifact anchors and one exact outgoing
    /// binding. Conditions on that binding remain on the returned assertion.
    Representation {
        artifacts: QueryRef,
        binding: DateRelationStep,
    },
    Predicate {
        predicate: ItemPredicate,
    },
    Ref {
        query: QueryRef,
    },
    And {
        predicates: Vec<Self>,
    },
    Or {
        predicates: Vec<Self>,
    },
    Not {
        predicate: Box<Self>,
    },
    Exists {
        relation: String,
        direction: ItemRelationDirection,
        edge_predicate: ItemEdgePredicate,
        target_unit: ResultUnit,
        target: Box<Self>,
    },
}

impl From<ItemPredicate> for Match {
    fn from(predicate: ItemPredicate) -> Self {
        Self::Predicate { predicate }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuerySpec {
    pub identity: QueryRef,
    pub scope: ItemQueryScope,
    pub predicate: Match,
    pub result_unit: ResultUnit,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompiledQuery {
    pub query: ItemQuery,
    pub binding: Option<DateRelationStep>,
    pub occurrence: Option<OccurrenceMatch>,
    pub result_unit: ResultUnit,
    pub references: Vec<QueryRef>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OccurrenceMatch {
    pub path: DateRelationStep,
    pub file: DateRelationStep,
}

impl CompiledQuery {
    pub(crate) fn validate(&self) -> Result<(), ConnectError> {
        if !self.query.order.is_empty() || self.references.len() > 128 {
            return Err(invalid("invalid compiled matching plan"));
        }
        let mut budget = Budget::default();
        budget.predicate(&self.query.predicate, 1)?;
        if let Some(binding) = &self.binding {
            budget.relation()?;
            budget.edge(&binding.edge_predicate, 2)?;
            budget.predicate(&binding.target_predicate, 2)?;
        }
        if let Some(occurrence) = &self.occurrence {
            if self.binding.is_some() || self.result_unit != ResultUnit::Occurrence {
                return Err(invalid("invalid occurrence anchor plan"));
            }
            for step in [&occurrence.path, &occurrence.file] {
                if step.direction != ItemRelationDirection::Outgoing || step.relation.is_empty() {
                    return Err(invalid(
                        "occurrence relations must be explicit outgoing facts",
                    ));
                }
                budget.relation()?;
                budget.edge(&step.edge_predicate, 2)?;
                budget.predicate(&step.target_predicate, 2)?;
            }
        }
        Ok(())
    }
}

/// A bounded, immutable Rust registry. It is not a persistent query catalog.
#[derive(Clone, Debug, Default)]
pub struct QueryRegistry {
    specs: BTreeMap<QueryRef, QuerySpec>,
}

impl QueryRegistry {
    pub fn new(specs: Vec<QuerySpec>) -> Result<Self, ConnectError> {
        if specs.len() > 128 {
            return Err(invalid("query registry exceeds 128 definitions"));
        }
        let mut registry = Self::default();
        for spec in specs {
            if spec.identity.id.is_empty()
                || spec.identity.id.len() > 128
                || spec.identity.id.contains('\0')
                || spec.identity.version == 0
            {
                return Err(invalid("invalid query identity/version"));
            }
            // Charge the original syntax, even if normalization could remove it.
            let mut budget = Budget::default();
            budget.raw(&spec.predicate, 1)?;
            if serde_json::to_vec(&spec)
                .map_err(|_| invalid("query encoding"))?
                .len()
                > 4 * 1024 * 1024
            {
                return Err(invalid("query exceeds 4 MiB"));
            }
            if registry.specs.insert(spec.identity.clone(), spec).is_some() {
                return Err(invalid("duplicate immutable query version"));
            }
        }
        Ok(registry)
    }

    pub fn compile(&self, query: &QueryRef) -> Result<CompiledQuery, ConnectError> {
        let spec = self.spec(query)?;
        if spec.result_unit == ResultUnit::Occurrence {
            return self.compile_occurrence(query, &mut BTreeSet::new(), 1);
        }
        if spec.result_unit == ResultUnit::Representation {
            return self.compile_representation(query, &mut BTreeSet::new(), 1);
        }
        let mut stack = BTreeSet::from([query.clone()]);
        let mut references = BTreeSet::from([query.clone()]);
        let mut budget = Budget::default();
        let predicate = self.expand(
            &spec.predicate,
            spec.result_unit,
            1,
            &mut stack,
            &mut references,
            &mut budget,
        )?;
        // Also charge the actual expanded shared AST, including inserted Scope.
        Budget::default().predicate(&predicate, 1)?;
        let query = ItemQuery {
            scope: spec.scope.clone(),
            predicate,
            order: Vec::new(),
        };
        if serde_json::to_vec(&query)
            .map_err(|_| invalid("query encoding"))?
            .len()
            > 4 * 1024 * 1024
        {
            return Err(invalid("expanded query exceeds 4 MiB"));
        }
        Ok(CompiledQuery {
            query,
            binding: None,
            occurrence: None,
            result_unit: spec.result_unit,
            references: references.into_iter().collect(),
        })
    }

    fn compile_occurrence(
        &self,
        query: &QueryRef,
        stack: &mut BTreeSet<QueryRef>,
        depth: usize,
    ) -> Result<CompiledQuery, ConnectError> {
        if depth > 8 || !stack.insert(query.clone()) {
            return Err(invalid("cyclic or too deep occurrence reference"));
        }
        let spec = self.spec(query)?;
        if spec.result_unit != ResultUnit::Occurrence {
            return Err(invalid("occurrence reference has incompatible unit"));
        }
        let mut compiled = match &spec.predicate {
            Match::Occurrence {
                sources,
                path,
                file,
            } => {
                if !sources.order.is_empty() {
                    return Err(invalid("occurrence source query must not order"));
                }
                CompiledQuery {
                    query: sources.clone(),
                    binding: None,
                    occurrence: Some(OccurrenceMatch {
                        path: path.clone(),
                        file: file.clone(),
                    }),
                    result_unit: ResultUnit::Occurrence,
                    references: Vec::new(),
                }
            }
            Match::Ref { query } => self.compile_occurrence(query, stack, depth + 1)?,
            _ => {
                return Err(invalid(
                    "occurrence matching requires explicit source/path/file facts",
                ));
            }
        };
        compiled.query.predicate = ItemPredicate::And {
            predicates: vec![
                ItemPredicate::Scope {
                    scope: compiled.query.scope,
                },
                compiled.query.predicate,
            ],
        };
        compiled.query.scope = spec.scope.clone();
        compiled.references.push(query.clone());
        compiled.references.sort();
        compiled.references.dedup();
        compiled.validate()?;
        if serde_json::to_vec(&compiled)
            .map_err(|_| invalid("occurrence encoding"))?
            .len()
            > 4 * 1024 * 1024
        {
            return Err(invalid("occurrence query exceeds budget"));
        }
        stack.remove(query);
        Ok(compiled)
    }

    fn compile_representation(
        &self,
        query: &QueryRef,
        stack: &mut BTreeSet<QueryRef>,
        depth: usize,
    ) -> Result<CompiledQuery, ConnectError> {
        if depth > 8 || !stack.insert(query.clone()) {
            return Err(invalid("cyclic or too deep representation reference"));
        }
        let spec = self.spec(query)?;
        if spec.result_unit != ResultUnit::Representation {
            return Err(invalid("representation reference has incompatible unit"));
        }
        let mut compiled = match &spec.predicate {
            Match::Representation { artifacts, binding } => {
                if self.spec(artifacts)?.result_unit != ResultUnit::Artifact
                    || binding.direction != ItemRelationDirection::Outgoing
                    || binding.relation.is_empty()
                {
                    return Err(invalid(
                        "representation requires Artifact anchors and an outgoing binding",
                    ));
                }
                let mut compiled = self.compile(artifacts)?;
                compiled.binding = Some(binding.clone());
                compiled.result_unit = ResultUnit::Representation;
                compiled
            }
            Match::Ref { query } => self.compile_representation(query, stack, depth + 1)?,
            _ => {
                return Err(invalid(
                    "representation matching requires explicit Artifact and binding predicates",
                ));
            }
        };
        compiled.query.predicate = ItemPredicate::And {
            predicates: vec![
                ItemPredicate::Scope {
                    scope: compiled.query.scope,
                },
                compiled.query.predicate,
            ],
        };
        compiled.query.scope = spec.scope.clone();
        compiled.references.push(query.clone());
        compiled.references.sort();
        compiled.references.dedup();
        let mut budget = Budget::default();
        budget.predicate(&compiled.query.predicate, depth)?;
        if let Some(binding) = &compiled.binding {
            budget.relation()?;
            budget.edge(&binding.edge_predicate, depth + 1)?;
            budget.predicate(&binding.target_predicate, depth + 1)?;
        }
        if compiled.references.len() > 128
            || serde_json::to_vec(&compiled)
                .map_err(|_| invalid("compiled query encoding"))?
                .len()
                > 4 * 1024 * 1024
        {
            return Err(invalid("expanded representation query exceeds budget"));
        }
        stack.remove(query);
        Ok(compiled)
    }

    fn spec(&self, query: &QueryRef) -> Result<&QuerySpec, ConnectError> {
        self.specs
            .get(query)
            .ok_or_else(|| invalid("missing query identity/version"))
    }

    fn expand(
        &self,
        expression: &Match,
        unit: ResultUnit,
        depth: usize,
        stack: &mut BTreeSet<QueryRef>,
        references: &mut BTreeSet<QueryRef>,
        budget: &mut Budget,
    ) -> Result<ItemPredicate, ConnectError> {
        if !matches!(expression, Match::Predicate { .. }) {
            budget.node(depth)?;
        }
        Ok(match expression {
            Match::Representation { .. } | Match::Occurrence { .. } => {
                return Err(invalid("composite match is not an Item predicate"));
            }
            Match::Predicate { predicate } => {
                budget.predicate(predicate, depth)?;
                predicate.clone()
            }
            Match::Ref { query } => {
                let spec = self.spec(query)?;
                if spec.result_unit != unit {
                    return Err(invalid("query reference has incompatible result unit"));
                }
                if !stack.insert(query.clone()) {
                    return Err(invalid("cyclic query reference"));
                }
                references.insert(query.clone());
                let predicate =
                    self.expand(&spec.predicate, unit, depth + 1, stack, references, budget)?;
                stack.remove(query);
                ItemPredicate::And {
                    predicates: vec![
                        ItemPredicate::Scope {
                            scope: spec.scope.clone(),
                        },
                        predicate,
                    ],
                }
            }
            Match::And { predicates } | Match::Or { predicates } => {
                let children = predicates
                    .iter()
                    .map(|p| self.expand(p, unit, depth + 1, stack, references, budget))
                    .collect::<Result<Vec<_>, _>>()?;
                if matches!(expression, Match::And { .. }) {
                    ItemPredicate::And {
                        predicates: children,
                    }
                } else {
                    ItemPredicate::Or {
                        predicates: children,
                    }
                }
            }
            Match::Not { predicate } => ItemPredicate::Not {
                predicate: Box::new(self.expand(
                    predicate,
                    unit,
                    depth + 1,
                    stack,
                    references,
                    budget,
                )?),
            },
            Match::Exists {
                relation,
                direction,
                edge_predicate,
                target_unit,
                target,
            } => {
                budget.relation()?;
                budget.edge(edge_predicate, depth + 1)?;
                ItemPredicate::Exists {
                    relation: relation.clone(),
                    direction: *direction,
                    edge_predicate: edge_predicate.clone(),
                    target_predicate: Box::new(self.expand(
                        target,
                        *target_unit,
                        depth + 1,
                        stack,
                        references,
                        budget,
                    )?),
                }
            }
        })
    }
}

#[derive(Default)]
struct Budget {
    nodes: usize,
    relations: usize,
    scalars: usize,
    ids: usize,
}
impl Budget {
    fn node(&mut self, depth: usize) -> Result<(), ConnectError> {
        self.nodes += 1;
        if depth > 8 || self.nodes > 256 {
            return Err(invalid("query depth/node budget exceeded"));
        }
        Ok(())
    }
    fn relation(&mut self) -> Result<(), ConnectError> {
        self.relations += 1;
        if self.relations > 16 {
            return Err(invalid("query relation budget exceeded"));
        }
        Ok(())
    }
    fn filter(&mut self, filter: &crate::library::ItemFilter) -> Result<(), ConnectError> {
        self.scalars += filter.types.len() + filter.properties.len();
        if self.scalars > 128 {
            return Err(invalid("query scalar/type budget exceeded"));
        }
        Ok(())
    }
    fn ids(&mut self, count: usize) -> Result<(), ConnectError> {
        self.ids += count;
        if self.ids > 128 {
            return Err(invalid("query raw target budget exceeded"));
        }
        Ok(())
    }
    fn edge(&mut self, p: &ItemEdgePredicate, depth: usize) -> Result<(), ConnectError> {
        self.node(depth)?;
        match p {
            ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => {
                for p in predicates {
                    self.edge(p, depth + 1)?;
                }
            }
            ItemEdgePredicate::Not { predicate } => self.edge(predicate, depth + 1)?,
            ItemEdgePredicate::Filter { filter } => self.filter(filter)?,
            ItemEdgePredicate::PropertyState { .. } => {
                self.scalars += 1;
            }
        }
        if self.scalars > 128 {
            return Err(invalid("query scalar/type budget exceeded"));
        }
        Ok(())
    }
    fn predicate(&mut self, p: &ItemPredicate, depth: usize) -> Result<(), ConnectError> {
        self.node(depth)?;
        match p {
            ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
                for p in predicates {
                    self.predicate(p, depth + 1)?;
                }
            }
            ItemPredicate::Not { predicate } => self.predicate(predicate, depth + 1)?,
            ItemPredicate::Filter { filter } => self.filter(filter)?,
            ItemPredicate::Ids { ids } => self.ids(ids.len())?,
            ItemPredicate::Title { .. }
            | ItemPredicate::FileHash { .. }
            | ItemPredicate::PathLeaf { .. }
            | ItemPredicate::PropertyState { .. } => {
                self.scalars += 1;
            }
            ItemPredicate::Scope { .. } => {}
            ItemPredicate::ScopeEdge { predicate } => self.edge(predicate, depth + 1)?,
            ItemPredicate::Relation { filter } => {
                self.relation()?;
                self.ids(filter.targets.len())?;
                self.edge(&filter.edge_predicate, depth + 1)?;
            }
            ItemPredicate::Exists {
                edge_predicate,
                target_predicate,
                ..
            } => {
                self.relation()?;
                self.edge(edge_predicate, depth + 1)?;
                self.predicate(target_predicate, depth + 1)?;
            }
        }
        if self.scalars > 128 {
            return Err(invalid("query scalar/type budget exceeded"));
        }
        Ok(())
    }
    fn raw(&mut self, p: &Match, depth: usize) -> Result<(), ConnectError> {
        if !matches!(p, Match::Predicate { .. }) {
            self.node(depth)?;
        }
        match p {
            Match::Occurrence {
                sources,
                path,
                file,
            } => {
                self.predicate(&sources.predicate, depth + 1)?;
                for step in [path, file] {
                    self.relation()?;
                    self.edge(&step.edge_predicate, depth + 1)?;
                    self.predicate(&step.target_predicate, depth + 1)?;
                }
            }
            Match::Representation { binding, .. } => {
                self.relation()?;
                self.edge(&binding.edge_predicate, depth + 1)?;
                self.predicate(&binding.target_predicate, depth + 1)?;
            }
            Match::Predicate { predicate } => self.predicate(predicate, depth)?,
            Match::Ref { .. } => {}
            Match::And { predicates } | Match::Or { predicates } => {
                for p in predicates {
                    self.raw(p, depth + 1)?;
                }
            }
            Match::Not { predicate } => self.raw(predicate, depth + 1)?,
            Match::Exists {
                edge_predicate,
                target,
                ..
            } => {
                self.relation()?;
                self.edge(edge_predicate, depth + 1)?;
                self.raw(target, depth + 1)?;
            }
        }
        Ok(())
    }
}

fn invalid(message: &'static str) -> ConnectError {
    ConnectError::invalid_argument(message)
}
