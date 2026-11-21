//! Public calls, with independent raw-source expectations outside their timers.
use crate::{
    Failure, Result, digest,
    oracle::{Occurrence, Oracle},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};
use trove_core::library::views::read::ViewRead;
use trove_core::library::{ItemPredicate, Library, views::*};
use weft_core::{client::Client, items::*, service::Owner};

const PAGE: u32 = 64;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct Position {
    namespace: String,
    components: Vec<String>,
}

// Bytewise component order, then kind and full assertion identity. In-memory
// expectations use raw source rows, never a tested page or a target SQL query.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct Child {
    component: String,
    kind: u8,
    namespace: String,
    source: String,
    path: String,
    binding: String,
    file: String,
}

fn child(component: String, kind: u8, namespace: String) -> Child {
    Child {
        component,
        kind,
        namespace,
        source: String::new(),
        path: String::new(),
        binding: String::new(),
        file: String::new(),
    }
}

fn tree(rows: &[&Occurrence]) -> Result<(Vec<Child>, BTreeMap<Position, Vec<Child>>)> {
    let mut namespaces = BTreeSet::new();
    let mut directories: BTreeMap<Position, BTreeSet<Child>> = BTreeMap::new();
    for row in rows {
        if row.components.is_empty() || row.components.len() > 256 {
            return Err(Failure("oracle_path_depth"));
        }
        namespaces.insert(child(row.namespace_title.clone(), 0, row.namespace.clone()));
        for depth in 0..row.components.len() {
            let parent = Position {
                namespace: row.namespace.clone(),
                components: row.components[..depth].to_vec(),
            };
            let leaf = depth + 1 == row.components.len();
            let mut entry = child(
                row.components[depth].clone(),
                if leaf { 2 } else { 1 },
                row.namespace.clone(),
            );
            if leaf {
                entry.source = row.source.clone();
                entry.path = row.path.clone();
                entry.binding = row.binding.clone();
                entry.file = row.file.clone();
            }
            directories.entry(parent).or_default().insert(entry);
        }
    }
    Ok((
        namespaces.into_iter().collect(),
        directories
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().collect()))
            .collect(),
    ))
}

fn directory(plan: &ViewPlan, branch: &Branch, position: Option<&Position>) -> DirectoryKey {
    let mut groups = vec![GroupBinding {
        node: plan.root.node.clone(),
        value: GroupValue::Branch {
            id: branch.id.clone(),
        },
    }];
    if let Some(position) = position {
        groups.push(GroupBinding {
            node: branch.next.id.clone(),
            value: GroupValue::SourcePath {
                namespace: position.namespace.clone(),
                components: position.components.clone(),
            },
        });
    }
    DirectoryKey {
        library: plan.root.library.clone(),
        view: plan.root.view.clone(),
        node: branch.next.id.clone(),
        groups,
    }
}

fn expected_identity(parent: &DirectoryKey, row: &Child) -> Result<EntryIdentity> {
    let mut key = parent.clone();
    let mut components = match key.groups.last().map(|g| &g.value) {
        Some(GroupValue::SourcePath { components, .. }) => components.clone(),
        _ => Vec::new(),
    };
    if row.kind != 0 {
        components.push(row.component.clone());
    }
    if row.kind == 2 {
        return Ok(EntryIdentity::SourceOccurrence {
            namespace: row.namespace.clone(),
            source: row.source.clone(),
            components,
            path: row.path.clone(),
            binding: row.binding.clone(),
            file: row.file.clone(),
        });
    }
    if key
        .groups
        .last()
        .is_some_and(|g| matches!(g.value, GroupValue::SourcePath { .. }))
    {
        key.groups.pop();
    }
    key.groups.push(GroupBinding {
        node: key.node.clone(),
        value: GroupValue::SourcePath {
            namespace: row.namespace.clone(),
            components,
        },
    });
    Ok(EntryIdentity::Directory { key })
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct NamedChild {
    row: Child,
    name: String,
}

fn base_name(row: &Child) -> Result<String> {
    // Presentation helpers are not the query oracle. The complete identity and
    // raw title/path used here come exclusively from the source/journal oracle.
    match row.kind {
        0 | 1 => names::directory_component(&row.component),
        2 => names::file_component(&row.component),
        _ => return Err(Failure("oracle_kind")),
    }
    .map_err(|_| Failure("oracle_name"))
}

fn numbered_name(base: &str, index: usize) -> String {
    if index == 0 {
        return base.to_owned();
    }
    // The public ordinal precedes the last nonempty extension for both files
    // and directories; literal parentheses were escaped by the base helper.
    match base.rsplit_once('.') {
        Some((stem, extension)) if !stem.is_empty() && !extension.is_empty() => {
            format!("{stem} ({}).{extension}", index + 1)
        }
        _ => format!("{base} ({})", index + 1),
    }
}

fn expected_children(parent: &DirectoryKey, rows: &[Child]) -> Result<Vec<NamedChild>> {
    // Allocate from the oracle's complete parent before taking page windows.
    // Public labels may collide across kinds and after escaping/truncation;
    // their rank is the byte order of the complete serialized EntryIdentity.
    let mut buckets: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    let mut named = Vec::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let base = base_name(row)?;
        let identity = serde_json::to_string(&expected_identity(parent, row)?)
            .map_err(|_| Failure("oracle_identity_encoding"))?;
        let bucket = buckets.entry(base.clone()).or_default();
        if bucket.insert(identity, index).is_some() {
            return Err(Failure("oracle_duplicate_identity"));
        }
        if bucket.len() > 128 {
            return Err(Failure("oracle_name_bucket_capacity"));
        }
        named.push(NamedChild {
            row: row.clone(),
            name: base,
        });
    }
    for (base, bucket) in buckets {
        for (ordinal, index) in bucket.into_values().enumerate() {
            named[index].name = numbered_name(&base, ordinal);
        }
    }
    Ok(named)
}

fn check_view_entry(
    parent: &DirectoryKey,
    actual: &ViewEntry,
    expected: &NamedChild,
) -> Result<()> {
    if actual.identity != expected_identity(parent, &expected.row)? || actual.name != expected.name
    {
        return Err(Failure("view_oracle_identity"));
    }
    match (&actual.target, &actual.identity) {
        (ViewTarget::Directory { key: a }, EntryIdentity::Directory { key: b }) if a == b => {}
        (ViewTarget::File { item }, EntryIdentity::SourceOccurrence { file, .. })
            if item.id == *file
                && item.alive
                && item.kind == ItemContentKind::File
                && item.file.is_some() => {}
        _ => return Err(Failure("view_oracle_target")),
    }
    Ok(())
}

fn check_page_shape(
    actual: usize,
    total: usize,
    has_more: bool,
    through: &str,
    limit: u32,
) -> Result<()> {
    if actual > limit as usize
        || actual > total
        || (total > 0 && actual == 0)
        || has_more != (actual < total)
        || (has_more && through.is_empty())
    {
        return Err(Failure("oracle_page_shape"));
    }
    Ok(())
}

fn check_view(
    page: &ViewPage,
    request: &ViewPageRequest,
    expected: &[NamedChild],
    version: &ItemReadVersion,
) -> Result<()> {
    if page.directory != request.directory
        || page.generation.epoch != version.epoch
        || page.generation.change_head != version.change_head
        || request.generation.as_ref() != Some(&page.generation)
        || !page.read_only
    {
        return Err(Failure("view_version"));
    }
    check_page_shape(
        page.entries.len(),
        expected.len(),
        page.has_more,
        &page.through,
        request.limit,
    )?;
    for (actual, expected) in page.entries.iter().zip(expected) {
        check_view_entry(&request.directory, actual, expected)?;
    }
    Ok(())
}

fn source_child(actual: &ItemSourceChild, request: &ItemSourceChildrenRequest) -> Result<Child> {
    Ok(match actual {
        ItemSourceChild::Namespace { item } => {
            if !item.alive {
                return Err(Failure("source_namespace_dead"));
            }
            child(item.title.clone(), 0, item.id.clone())
        }
        ItemSourceChild::Directory { position } => {
            let parent = request.position.as_ref().ok_or(Failure("source_parent"))?;
            if position.namespace_id != parent.namespace_id
                || position.components.len() != parent.components.len() + 1
                || !position.components.starts_with(&parent.components)
            {
                return Err(Failure("source_parent"));
            }
            child(
                position
                    .components
                    .last()
                    .ok_or(Failure("source_component"))?
                    .clone(),
                1,
                position.namespace_id.clone(),
            )
        }
        ItemSourceChild::File {
            identity,
            component,
            item,
            edge,
        } => {
            if !item.alive
                || item.kind != ItemContentKind::File
                || item.file.is_none()
                || !edge.alive
                || !edge.visible
                || item.id != edge.child
                || identity.path_id != edge.parent
                || identity.edge_id != edge.id
                || edge.relation != request.file_relation
            {
                return Err(Failure("source_file_witness"));
            }
            Child {
                component: component.clone(),
                kind: 2,
                namespace: identity.namespace_id.clone(),
                source: identity.source_id.clone(),
                path: identity.path_id.clone(),
                binding: identity.edge_id.clone(),
                file: item.id.clone(),
            }
        }
    })
}

fn check_source(
    page: &ItemSourceChildrenPage,
    request: &ItemSourceChildrenRequest,
    expected: &[Child],
) -> Result<()> {
    if page.version != request.expected {
        return Err(Failure("source_version"));
    }
    check_page_shape(
        page.entries.len(),
        expected.len(),
        page.has_more,
        &page.through,
        request.limit,
    )?;
    let actual = page
        .entries
        .iter()
        .map(|entry| source_child(entry, request))
        .collect::<Result<Vec<_>>>()?;
    if actual != expected[..actual.len()] {
        return Err(Failure("source_oracle_identity"));
    }
    Ok(())
}

fn source_request(
    plan: &ViewPlan,
    branches: &[Branch],
    index: usize,
    position: Option<&Position>,
    expected: &ItemReadVersion,
) -> Result<ItemSourceChildrenRequest> {
    let branch = &branches[index];
    let Operation::PreserveSourceTree { source, .. } = &branch.next.operation else {
        return Err(Failure("source_preset"));
    };
    // Native source branches have no date filter or projected unit. Fail on a
    // changed preset instead of inventing a second view compiler.
    if plan.definition.unit != DateUnitSelector::Identity
        || plan.definition.minimum_date.is_some()
        || plan.matching.binding.is_some()
        || plan.matching.occurrence.is_some()
    {
        return Err(Failure("source_preset_changed"));
    }
    let groups = position
        .map(|p| ItemGroupConstraint {
            selector: ItemGroupSelector::Target {
                steps: source.namespace_steps(),
            },
            key: ItemGroupKey::Target {
                id: p.namespace.clone(),
            },
        })
        .into_iter()
        .collect();
    let unit_predicate = ItemPredicate::And {
        predicates: vec![
            ItemPredicate::default(),
            branch.predicate.clone(),
            ItemPredicate::Not {
                predicate: Box::new(ItemPredicate::Or {
                    predicates: branches[..index]
                        .iter()
                        .map(|b| b.predicate.clone())
                        .collect(),
                }),
            },
        ],
    };
    Ok(ItemSourceChildrenRequest {
        scope: ItemSelectionScope {
            selection: ItemSelection::Query {
                query: plan.matching.query.clone(),
            },
            groups,
            unit_predicate,
            generation: serde_json::to_string(&plan.generation)
                .map_err(|_| Failure("generation_encoding"))?,
        },
        source_steps: source.source.clone(),
        namespace_relation: source.namespace_relation.clone(),
        path_relation: source.path_relation.clone(),
        file_relation: source.file_relation.clone(),
        path: source.path.clone(),
        position: position.map(|p| ItemSourcePathPosition {
            namespace_id: p.namespace.clone(),
            components: p.components.clone(),
        }),
        identity: None,
        after: String::new(),
        limit: PAGE,
        expected: expected.clone(),
    })
}

#[derive(Serialize)]
enum Call {
    Open,
    ViewPage {
        request: ViewPageRequest,
        expected: Vec<NamedChild>,
    },
    Lookup {
        request: ViewLookupRequest,
        expected: Option<NamedChild>,
    },
    Source {
        request: ItemSourceChildrenRequest,
        expected: Vec<Child>,
    },
}

struct Case {
    call: Call,
    summary: Value,
    times: Vec<u64>,
    warmup_failures: u32,
    failures: u32,
    truncated_samples: u32,
    error: Option<&'static str>,
}

/// Only the example caller owns the token. All direct SourceChildren requests
/// use the same read point as Views and its hydration.
pub enum SourceRead {
    Current(Client),
    Retained {
        owner: Arc<Owner>,
        input: RetainedItemInput,
    },
}

impl SourceRead {
    async fn children(&self, request: SourceChildren) -> Result<ItemSourceChildrenPage> {
        match self {
            Self::Current(client) => client
                .item_source_children(request)
                .await
                .map_err(|_| Failure("source_children")),
            Self::Retained { owner, input } => {
                if request.space != input.space || request.request.expected != input.version {
                    return Err(Failure("retained_source_binding"));
                }
                let point = ItemReadPoint::Retained(input.clone());
                owner
                    .storage(move |store| {
                        Box::pin(async move {
                            store
                                .item_source_children_at(&request.space, &point, &request.request)
                                .await
                                .map_err(|_| {
                                    weft_core::ConnectError::failed_precondition(
                                        "retained source children failed",
                                    )
                                })
                        })
                    })
                    .await
                    .map_err(|_| Failure("retained_source_children"))
            }
        }
    }
}

/// Canonical JSON: recursively byte-sorted object keys, unchanged array order,
/// UTF-8 JSON scalar encoding, and no insignificant whitespace. Keep this
/// separate from the original import fingerprint/scope digest contract.
pub fn canonical_digest(value: &impl Serialize) -> Result<String> {
    use sha2::{Digest, Sha256};
    fn write(value: &Value, out: &mut Vec<u8>) -> Result<()> {
        match value {
            Value::Array(values) => {
                out.push(b'[');
                for (index, value) in values.iter().enumerate() {
                    if index != 0 {
                        out.push(b',');
                    }
                    write(value, out)?;
                }
                out.push(b']');
            }
            Value::Object(values) => {
                out.push(b'{');
                let sorted = values.iter().collect::<BTreeMap<_, _>>();
                for (index, (key, value)) in sorted.into_iter().enumerate() {
                    if index != 0 {
                        out.push(b',');
                    }
                    serde_json::to_writer(&mut *out, key).map_err(|_| Failure("encoding"))?;
                    out.push(b':');
                    write(value, out)?;
                }
                out.push(b'}');
            }
            _ => serde_json::to_writer(out, value).map_err(|_| Failure("encoding"))?,
        }
        Ok(())
    }
    let value = serde_json::to_value(value).map_err(|_| Failure("encoding"))?;
    let mut bytes = Vec::new();
    write(&value, &mut bytes)?;
    Ok(crate::source::hex(&Sha256::digest(bytes)))
}

/// Cursor bytes bind the actual read point. Compare the same request shape
/// and page position across Current/Retained without asserting equal tokens.
pub fn semantic_request_digest(value: &impl Serialize) -> Result<String> {
    let mut value = serde_json::to_value(value).map_err(|_| Failure("encoding"))?;
    if let Some(after) = value.get_mut("after") {
        *after = json!(if after.as_str().is_some_and(str::is_empty) {
            "first"
        } else {
            "continuation"
        });
    }
    canonical_digest(&value)
}

fn entries_summary<T: Serialize>(entries: &[T], has_more: bool, through: &str) -> Result<Value> {
    Ok(json!({"count":entries.len(), "has_more":has_more,
        "through_sha256":canonical_digest(&through)?, "full_entries_sha256":canonical_digest(&entries)?,
        "digest_scope":"complete_ordered_DTO_array", "independent_full_DTO_expected":"unknown"}))
}

impl Case {
    fn new(
        call: Call,
        family: &str,
        operation: &str,
        provider: &str,
        depth: usize,
        inputs: usize,
    ) -> Self {
        Self {
            call,
            summary: json!({"family":family,"operation":operation,"provider":provider,"depth":depth,"expected_children":inputs}),
            times: Vec::new(),
            warmup_failures: 0,
            failures: 0,
            truncated_samples: 0,
            error: None,
        }
    }

    async fn invoke<R: ViewRead>(
        &self,
        views: &Views<'_, R>,
        client: &SourceRead,
        plan: &ViewPlan,
        expected: &ItemReadVersion,
    ) -> Result<(u64, bool, Value)> {
        let mut truncated = false;
        let summary;
        let elapsed = match &self.call {
            Call::Open => {
                let start = Instant::now();
                let actual = views.open(&plan.definition.identity).await;
                let elapsed = start.elapsed();
                let actual = actual.map_err(|_| Failure("view_open"))?;
                if actual.generation != plan.generation || actual.root != plan.root {
                    return Err(Failure("view_open_version"));
                }
                summary = json!({"plan_sha256":canonical_digest(&actual)?});
                elapsed
            }
            Call::ViewPage {
                request,
                expected: rows,
            } => {
                let request = request.clone();
                let verify = request.clone();
                let start = Instant::now();
                let actual = views.page(request).await;
                let elapsed = start.elapsed();
                let actual = actual.map_err(|_| Failure("view_page"))?;
                truncated = actual.has_more && actual.entries.len() < verify.limit as usize;
                check_view(&actual, &verify, rows, expected)?;
                summary = entries_summary(&actual.entries, actual.has_more, &actual.through)?;
                elapsed
            }
            Call::Lookup {
                request,
                expected: row,
            } => {
                let request = request.clone();
                let verify = request.clone();
                let start = Instant::now();
                let actual = views.lookup(request).await;
                let elapsed = start.elapsed();
                let actual = actual.map_err(|_| Failure("view_lookup"))?;
                if actual.generation != plan.generation {
                    return Err(Failure("view_lookup_version"));
                }
                match (actual.entry.as_ref(), row) {
                    (None, None) => {}
                    (Some(actual), Some(row)) => check_view_entry(&verify.directory, actual, row)?,
                    _ => return Err(Failure("view_lookup_oracle")),
                }
                summary =
                    entries_summary(&actual.entry.into_iter().collect::<Vec<_>>(), false, "")?;
                elapsed
            }
            Call::Source {
                request,
                expected: rows,
            } => {
                let request = request.clone();
                let verify = request.clone();
                let call = SourceChildren {
                    space: plan.root.library.clone(),
                    request,
                };
                let start = Instant::now();
                let actual = client.children(call).await;
                let elapsed = start.elapsed();
                let actual = actual.map_err(|_| Failure("source_children"))?;
                truncated = actual.has_more && actual.entries.len() < verify.limit as usize;
                check_source(&actual, &verify, rows)?;
                summary = entries_summary(&actual.entries, actual.has_more, &actual.through)?;
                elapsed
            }
        };
        Ok((
            u64::try_from(elapsed.as_nanos()).map_err(|_| Failure("timer_capacity"))?,
            truncated,
            summary,
        ))
    }

    fn finish(mut self, samples: u32) -> Value {
        self.summary["status"] = json!(if self.failures == 0 && self.warmup_failures == 0 {
            "passed"
        } else {
            "failed"
        });
        self.summary["samples"] = json!(self.times.len());
        self.summary["requested_samples"] = json!(samples);
        self.summary["failures"] = json!(self.failures);
        self.summary["truncated_samples"] = json!(self.truncated_samples);
        self.summary["warmup_failures"] = json!(self.warmup_failures);
        self.summary["error"] = json!(self.error);
        self.summary["elapsed_ns"] = json!(self.times);
        self.times.sort_unstable();
        let quantiles = if samples == 100 && self.times.len() == 100 && self.warmup_failures == 0 {
            json!({"p50_ns":self.times[49],"p95_ns":self.times[94],"p99_ns":self.times[98]})
        } else {
            Value::Null
        };
        if self.summary["depth"]
            .as_u64()
            .is_some_and(|depth| depth <= 1)
            && self.summary["operation"] != "open"
        {
            self.summary["engineering_p95_budget_ns"] = json!(1_000_000_000_u64);
            self.summary["engineering_budget_met"] = quantiles["p95_ns"]
                .as_u64()
                .map(|p95| json!(p95 < 1_000_000_000))
                .unwrap_or(Value::Null);
        }
        self.summary["quantiles"] = quantiles;
        self.summary
    }
}

fn not_applicable(report: &mut Value, provider: &str, operation: &str, reason: &str, count: usize) {
    if let Some(cases) = report["cases"].as_array_mut() {
        cases.push(json!({"provider":provider,"operation":operation,"status":"not_applicable","reason":reason,"actual_input_count":count}));
    }
}

async fn plan_for(
    reader: &SourceRead,
    space: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    report: &mut Value,
) -> Result<String> {
    // Exactly this production request (including real after/identity), outside
    // the timing loop. Keep diagnostic text private; only its digest/count leaves here.
    let SourceRead::Current(client) = reader else {
        // No public retained explain exists. Never substitute a Current read.
        return Ok("unknown_retained_explain".into());
    };
    let rows = client
        .item_source_children_explain(ExplainSourceChildren {
            space: space.clone(),
            request: request.clone(),
        })
        .await
        .map_err(|_| Failure("source_explain"))?;
    let hash = digest(&rows)?;
    if rows
        .iter()
        .any(|row| !row.is_ascii() || row.contains(['\'', '"', '`', '/', '\\', '\n', '\r', '\0']))
    {
        return Err(Failure("plan_private_shape"));
    }
    let plans = report["source_plans"]
        .as_object_mut()
        .ok_or(Failure("report_shape"))?;
    if !plans.contains_key(&hash) {
        if plans.len() >= 64 || rows.iter().map(String::len).sum::<usize>() > 65536 {
            return Err(Failure("plan_report_capacity"));
        }
        plans.insert(hash.clone(), json!({"sha256":hash, "row_count":rows.len()}));
    }
    Ok(hash)
}

async fn add_parent<R: ViewRead>(
    views: &Views<'_, R>,
    client: &SourceRead,
    plan: &ViewPlan,
    branches: &[Branch],
    index: usize,
    position: Option<&Position>,
    rows: Vec<Child>,
    expected: &ItemReadVersion,
    cases: &mut Vec<Case>,
    report: &mut Value,
) -> Result<()> {
    let branch = &branches[index];
    let parent = directory(plan, branch, position);
    let named = expected_children(&parent, &rows)?;
    let depth = position.map_or(0, |p| p.components.len());
    let request = ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory: parent.clone(),
        generation: Some(plan.generation.clone()),
        after: String::new(),
        limit: PAGE,
    };
    let first = views
        .page(request.clone())
        .await
        .map_err(|_| Failure("view_prepare_first"))?;
    check_view(&first, &request, &named, expected)?;
    let first_count = first.entries.len();
    cases.push(Case::new(
        Call::ViewPage {
            request: request.clone(),
            expected: named.clone(),
        },
        "views",
        "first_page",
        &branch.id,
        depth,
        rows.len(),
    ));
    if first.has_more {
        cases.push(Case::new(
            Call::ViewPage {
                request: ViewPageRequest {
                    after: first.through,
                    ..request
                },
                expected: named[first_count..].to_vec(),
            },
            "views",
            "continuation",
            &branch.id,
            depth,
            rows.len() - first_count,
        ));
    } else {
        not_applicable(
            report,
            &branch.id,
            "views_continuation",
            "directory_fits_first_page",
            rows.len(),
        );
    }
    if let Some(row) = named.first() {
        let request = ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: parent.clone(),
            generation: plan.generation.clone(),
            name: row.name.clone(),
        };
        cases.push(Case::new(
            Call::Lookup {
                request,
                expected: Some(row.clone()),
            },
            "views",
            "lookup_hit",
            &branch.id,
            depth,
            rows.len(),
        ));
    }
    let source_request = source_request(plan, branches, index, position, expected)?;
    let first = client
        .children(SourceChildren {
            space: plan.root.library.clone(),
            request: source_request.clone(),
        })
        .await
        .map_err(|_| Failure("source_prepare_first"))?;
    check_source(&first, &source_request, &rows)?;
    let first_count = first.entries.len();
    let mut case = Case::new(
        Call::Source {
            request: source_request.clone(),
            expected: rows.clone(),
        },
        "source_children",
        "first_page",
        &branch.id,
        depth,
        rows.len(),
    );
    case.summary["exact_plan"] =
        json!(plan_for(client, &plan.root.library, &source_request, report).await?);
    cases.push(case);
    if first.has_more {
        let request = ItemSourceChildrenRequest {
            after: first.through,
            ..source_request.clone()
        };
        let mut case = Case::new(
            Call::Source {
                request: request.clone(),
                expected: rows[first_count..].to_vec(),
            },
            "source_children",
            "continuation",
            &branch.id,
            depth,
            rows.len() - first_count,
        );
        case.summary["exact_plan"] =
            json!(plan_for(client, &plan.root.library, &request, report).await?);
        cases.push(case);
    } else {
        not_applicable(
            report,
            &branch.id,
            "source_continuation",
            "directory_fits_first_page",
            rows.len(),
        );
    }
    if position.is_some() {
        let Operation::PreserveSourceTree { source, .. } = &branch.next.operation else {
            return Err(Failure("source_preset"));
        };
        let mut miss = None;
        for n in 0_u32.. {
            let component = format!("metadata-view-probe-missing-{n}");
            let base =
                names::directory_component(&component).map_err(|_| Failure("oracle_name"))?;
            if rows.iter().all(|r| r.component != component) && named.iter().all(|r| r.name != base)
            {
                miss = Some(component);
                break;
            }
        }
        let miss = miss.ok_or(Failure("miss_component"))?;
        let hit = rows.iter().find(|r| r.kind == 1);
        for (operation, component) in [
            ("directory_hash_hit", hit.map(|r| r.component.clone())),
            ("directory_hash_miss", Some(miss)),
        ] {
            let Some(component) = component else {
                not_applicable(
                    report,
                    &branch.id,
                    operation,
                    "no_directory_child",
                    rows.len(),
                );
                continue;
            };
            let hash = blake3::hash(component.as_bytes()).to_hex().to_string();
            let matched = rows
                .iter()
                .filter(|r| {
                    r.kind == 1 && blake3::hash(r.component.as_bytes()).to_hex().to_string() == hash
                })
                .cloned()
                .collect::<Vec<_>>();
            if operation == "directory_hash_miss" && !matched.is_empty() {
                return Err(Failure("oracle_hash_collision"));
            }
            let request = ItemSourceChildrenRequest {
                identity: Some(ItemSourceChildIdentity::DirectoryHash {
                    value_hash: hash,
                    component_path: source.component_path.clone(),
                }),
                limit: 128,
                after: String::new(),
                ..source_request.clone()
            };
            let mut case = Case::new(
                Call::Source {
                    request: request.clone(),
                    expected: matched,
                },
                "source_children",
                operation,
                &branch.id,
                depth,
                rows.len(),
            );
            case.summary["exact_plan"] =
                json!(plan_for(client, &plan.root.library, &request, report).await?);
            cases.push(case);
            let row = named
                .iter()
                .find(|r| r.row.kind == 1 && r.row.component == component)
                .cloned();
            let name = match &row {
                Some(row) => row.name.clone(),
                None => {
                    names::directory_component(&component).map_err(|_| Failure("oracle_name"))?
                }
            };
            cases.push(Case::new(
                Call::Lookup {
                    request: ViewLookupRequest {
                        view: plan.definition.identity.clone(),
                        directory: parent.clone(),
                        generation: plan.generation.clone(),
                        name,
                    },
                    expected: row,
                },
                "views",
                operation,
                &branch.id,
                depth,
                rows.len(),
            ));
        }
    }
    Ok(())
}

pub fn provider_specs(oracle: &Oracle) -> Vec<ProviderViewSpec> {
    oracle
        .occurrences
        .iter()
        .map(|row| row.provider.as_str())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|provider| ProviderViewSpec {
            id: provider.to_owned(),
            label: provider.to_owned(),
            short_code: None,
            layout: NativeViewLayout::SourceTree,
            creator_role: None,
            group_as_work_in_date_type: false,
        })
        .collect()
}

pub async fn run(
    library: &Library,
    owner: Arc<Owner>,
    expected: &ItemReadVersion,
    oracle: &Oracle,
    samples: u32,
    warmup: u32,
    report: &mut Value,
) -> Result<()> {
    let specs = provider_specs(oracle);
    let views = library
        .views_with_providers(&specs)
        .map_err(|_| Failure("views"))?;
    report["view_lifetime"] = json!({"reader":"opened", "generation":"immutable_input", "retained_release":"not_acquired"});
    let client = SourceRead::Current(Client::direct(owner));
    report["readpoint"] =
        json!({"kind":"current", "retained_pin":"not_acquired", "lease":"not_acquired"});
    let result = run_with(&views, &client, expected, oracle, samples, warmup, report).await;
    report["view_lifetime"] = json!({"reader":"dropped_at_run_return", "generation":"immutable_input_checked_each_call", "retained_release":"not_acquired"});
    result
}

/// Run the original deterministic native scenarios with an explicit public
/// reader. Expectations are still fixed raw-source/journal membership.
pub async fn run_with<R: ViewRead>(
    views: &Views<'_, R>,
    client: &SourceRead,
    expected: &ItemReadVersion,
    oracle: &Oracle,
    samples: u32,
    warmup: u32,
    report: &mut Value,
) -> Result<()> {
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: presets::VIEW_VERSION,
        })
        .await
        .map_err(|_| Failure("view_open"))?;
    if plan.generation.epoch != expected.epoch
        || plan.generation.change_head != expected.change_head
    {
        return Err(Failure("view_open_version"));
    }
    report["generation"] = json!(plan.generation);
    report["interaction_scope"] = json!(
        "native source-tree providers; first and one real continuation per selected directory; full enumeration and other presets unknown"
    );
    report["operation_families"] = json!([
        "views/open",
        "views/first_page",
        "views/continuation",
        "views/lookup_hit",
        "views/directory_hash_hit",
        "views/directory_hash_miss",
        "views/foreign_namespace_lookup_hit",
        "views/foreign_namespace_lookup_miss",
        "source_children/first_page",
        "source_children/continuation",
        "source_children/directory_hash_hit",
        "source_children/directory_hash_miss"
    ]);
    report["source_plans"] = json!({});
    report["distribution"] = json!([]);
    let Operation::Branch { branches, .. } = &plan.definition.tree.operation else {
        return Err(Failure("native_preset"));
    };
    let mut cases = vec![Case::new(
        Call::Open,
        "views",
        "open",
        "native",
        0,
        oracle.occurrences.len(),
    )];
    let providers: Vec<String> = oracle
        .occurrences
        .iter()
        .map(|row| row.provider.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    for provider in &providers {
        let provider = provider.as_str();
        let rows = oracle
            .occurrences
            .iter()
            .filter(|row| row.provider == provider)
            .collect::<Vec<_>>();
        let (namespaces, mut directories) = tree(&rows)?;
        let deepest = directories
            .keys()
            .max_by_key(|p| p.components.len())
            .cloned();
        let widest = directories
            .iter()
            .max_by_key(|(_, rows)| rows.len())
            .map(|(p, _)| p.clone());
        let max_depth = deepest.as_ref().map_or(0, |p| p.components.len());
        let max_children = directories.values().map(Vec::len).max().unwrap_or(0);
        report["distribution"].as_array_mut().ok_or(Failure("report_shape"))?.push(json!({"provider":provider,"occurrences":rows.len(),"namespaces":namespaces.len(),"directories":directories.len(),"max_directory_depth":max_depth,"max_children":max_children}));
        if rows.is_empty() {
            not_applicable(
                report,
                provider,
                "source_tree",
                "no_live_proven_source_occurrences",
                0,
            );
            continue;
        }
        let index = branches
            .iter()
            .position(|b| b.id == provider)
            .ok_or(Failure("native_branch"))?;
        add_parent(
            views,
            client,
            &plan,
            branches,
            index,
            None,
            namespaces.clone(),
            expected,
            &mut cases,
            report,
        )
        .await?;
        if let Some(first) = rows.first() {
            if let Some(other) = namespaces.iter().find(|ns| ns.namespace != first.namespace) {
                let parent = Position {
                    namespace: other.namespace.clone(),
                    components: Vec::new(),
                };
                let origin = Position {
                    namespace: first.namespace.clone(),
                    components: first.components[..first.components.len() - 1].to_vec(),
                };
                let origin_rows = expected_children(
                    &directory(&plan, &branches[index], Some(&origin)),
                    directories
                        .get(&origin)
                        .ok_or(Failure("oracle_directory"))?,
                )?;
                let name = origin_rows
                    .iter()
                    .find(|child| {
                        child.row.kind == 2
                            && child.row.source == first.source
                            && child.row.path == first.path
                            && child.row.binding == first.binding
                            && child.row.file == first.file
                    })
                    .ok_or(Failure("oracle_foreign_occurrence"))?
                    .name
                    .clone();
                let target = directory(&plan, &branches[index], Some(&parent));
                let other_rows = expected_children(
                    &target,
                    directories
                        .get(&parent)
                        .ok_or(Failure("oracle_directory"))?,
                )?;
                // Identity absence does not prove a public-label miss. Inspect
                // every immediate child of the other namespace; a same-label
                // child must resolve to that namespace's independently proven
                // identity instead of being asserted absent.
                let matched = other_rows.into_iter().find(|child| child.name == name);
                let operation = if matched.is_some() {
                    "foreign_namespace_lookup_hit"
                } else {
                    "foreign_namespace_lookup_miss"
                };
                cases.push(Case::new(
                    Call::Lookup {
                        request: ViewLookupRequest {
                            view: plan.definition.identity.clone(),
                            directory: target,
                            generation: plan.generation.clone(),
                            name,
                        },
                        expected: matched,
                    },
                    "views",
                    operation,
                    provider,
                    0,
                    rows.len(),
                ));
            }
        }
        let mut selected = BTreeSet::new();
        for ns in namespaces.iter().take(2) {
            selected.insert(Position {
                namespace: ns.namespace.clone(),
                components: Vec::new(),
            });
        }
        if let Some(deepest) = deepest {
            for depth in 0..=deepest.components.len() {
                selected.insert(Position {
                    namespace: deepest.namespace.clone(),
                    components: deepest.components[..depth].to_vec(),
                });
            }
        }
        if let Some(widest) = widest {
            selected.insert(widest);
        }
        if max_depth < 2 {
            not_applicable(
                report,
                provider,
                "deep_source",
                "maximum_directory_depth_below_two",
                max_depth,
            );
        }
        if max_children <= PAGE as usize && namespaces.len() <= PAGE as usize {
            not_applicable(
                report,
                provider,
                "real_continuation",
                "all_source_directories_fit_64_rows",
                max_children,
            );
        }
        if namespaces.len() < 2 {
            not_applicable(
                report,
                provider,
                "multiple_namespaces",
                "fewer_than_two_live_namespaces",
                namespaces.len(),
            );
        }
        // Check every ancestor of an existing deepest path, plus actual widest
        // directory and first two namespace roots. Never create deeper fixtures.
        for position in selected {
            let children = directories
                .remove(&position)
                .ok_or(Failure("oracle_directory"))?;
            add_parent(
                views,
                client,
                &plan,
                branches,
                index,
                Some(&position),
                children,
                expected,
                &mut cases,
                report,
            )
            .await?;
        }
    }
    for case in &mut cases {
        let (request, rows) = match &case.call {
            Call::Open => (
                serde_json::to_value(&plan.definition.identity),
                serde_json::to_value(()),
            ),
            Call::ViewPage { request, expected } => (
                serde_json::to_value(request),
                serde_json::to_value(expected),
            ),
            Call::Lookup { request, expected } => (
                serde_json::to_value(request),
                serde_json::to_value(expected),
            ),
            Call::Source { request, expected } => (
                serde_json::to_value(request),
                serde_json::to_value(expected),
            ),
        };
        let request = request.map_err(|_| Failure("request_encoding"))?;
        case.summary["request_sha256"] = json!(canonical_digest(&request)?);
        case.summary["semantic_request_sha256"] = json!(semantic_request_digest(&request)?);
        case.summary["oracle_sha256"] = json!(canonical_digest(
            &rows.map_err(|_| Failure("oracle_encoding"))?
        )?);
        case.summary["oracle_scope"] =
            json!("independent_source_journal_membership_order_name_and_identity");
        // Record actual selected UUIDs and component hashes without raw names or
        // provider path text. The exact request and complete oracle remain bound
        // by their canonical digests above.
        let (directory, source) = match &case.call {
            Call::ViewPage { request, .. } => (Some(&request.directory), None),
            Call::Lookup { request, .. } => (Some(&request.directory), None),
            Call::Source { request, .. } => (None, Some(request)),
            Call::Open => (None, None),
        };
        if let Some(directory) = directory {
            let position = directory
                .groups
                .iter()
                .find_map(|group| match &group.value {
                    GroupValue::SourcePath {
                        namespace,
                        components,
                    } => Some((namespace, components)),
                    _ => None,
                });
            case.summary["selected"] = match position {
                Some((namespace, components)) => json!({"namespace":namespace,
                    "components_sha256":canonical_digest(components)?, "depth":components.len()}),
                None => json!({"namespace_root":true}),
            };
        }
        if let Some(request) = source {
            case.summary["selected"] = match &request.position {
                Some(position) => json!({"namespace":position.namespace_id,
                    "components_sha256":canonical_digest(&position.components)?, "depth":position.components.len()}),
                None => json!({"namespace_root":true}),
            };
            case.summary["source_identity"] =
                serde_json::to_value(&request.identity).map_err(|_| Failure("request_encoding"))?;
        }
    }
    report["case_inputs_sha256"] = json!(canonical_digest(
        &cases
            .iter()
            .map(|c| (
                &c.summary["family"],
                &c.summary["operation"],
                &c.summary["provider"],
                &c.summary["semantic_request_sha256"],
                &c.summary["oracle_sha256"]
            ))
            .collect::<Vec<_>>()
    )?);
    // Rotate the fixed case sequence each round; no source/plan/oracle work is
    // inside an invocation's public-call timer.
    for round in 0..warmup + samples {
        for offset in 0..cases.len() {
            let index = (offset + round as usize) % cases.len();
            let result = cases[index].invoke(views, client, &plan, expected).await;
            match result {
                Ok((ns, truncated, summary)) if round >= warmup => {
                    if cases[index]
                        .summary
                        .get("observed")
                        .is_some_and(|before| *before != summary)
                    {
                        cases[index].error = Some("entry_summary_changed");
                        cases[index].failures += 1;
                        continue;
                    }
                    cases[index].summary["observed"] = summary;
                    cases[index].times.push(ns);
                    cases[index].truncated_samples += u32::from(truncated);
                }
                Ok(_) => {}
                Err(error) => {
                    cases[index].error = Some(error.0);
                    if round < warmup {
                        cases[index].warmup_failures += 1;
                    } else {
                        cases[index].failures += 1;
                    }
                }
            }
        }
    }
    let ok = cases
        .iter()
        .all(|c| c.failures == 0 && c.warmup_failures == 0);
    report["cases"]
        .as_array_mut()
        .ok_or(Failure("report_shape"))?
        .extend(cases.into_iter().map(|case| case.finish(samples)));
    if ok {
        Ok(())
    } else {
        Err(Failure("interaction_cases_failed"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source_parent(namespace: &str) -> DirectoryKey {
        DirectoryKey {
            library: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "oracle".into(),
            },
            view: "native".into(),
            node: "source".into(),
            groups: vec![GroupBinding {
                node: "source".into(),
                value: GroupValue::SourcePath {
                    namespace: namespace.into(),
                    components: Vec::new(),
                },
            }],
        }
    }

    #[test]
    fn labels_use_complete_parent_buckets_before_any_page_window() {
        let parent = source_parent("n1");
        let rows = (0..128)
            .map(|index| {
                let mut row = child(
                    format!("{}{:03}.jpg", "x".repeat(260), index),
                    2,
                    "n1".into(),
                );
                // Raw component order and identity rank deliberately disagree; all
                // labels truncate to one base, including rows beyond the window.
                row.source = format!("source-{:03}", 128 - index);
                row.path = format!("path-{index}");
                row.binding = format!("binding-{index}");
                row.file = format!("file-{index}");
                row
            })
            .collect::<Vec<_>>();
        let base = base_name(&rows[0]).unwrap();
        assert!(rows.iter().all(|row| base_name(row).unwrap() == base));
        let named = expected_children(&parent, &rows).unwrap();
        assert_eq!(named[0].name, numbered_name(&base, 127));
        assert_eq!(named[64].name, numbered_name(&base, 63));
        assert_eq!(named[127].name, base);
        let first_window = &named[..PAGE as usize];
        assert_eq!(first_window[0].name, numbered_name(&base, 127));
        assert_ne!(
            expected_children(&parent, &rows[..PAGE as usize]).unwrap()[0].name,
            first_window[0].name
        );
        let mut overflow = rows;
        let mut extra = overflow[0].clone();
        extra.source = "another-source".into();
        overflow.push(extra);
        assert!(matches!(
            expected_children(&parent, &overflow),
            Err(Failure("oracle_name_bucket_capacity"))
        ));
    }

    #[test]
    fn same_public_label_in_another_namespace_requires_its_own_identity() {
        let mut file = child("same.jpg".into(), 2, "n1".into());
        file.source = "source-a".into();
        file.path = "path-a".into();
        file.binding = "binding-a".into();
        file.file = "file-a".into();
        let first = expected_children(&source_parent("n1"), &[file.clone()]).unwrap();
        let mut other = file;
        other.namespace = "n2".into();
        other.source = "source-b".into();
        let second = expected_children(&source_parent("n2"), &[other.clone()]).unwrap();
        let hit = second.iter().find(|row| row.name == first[0].name).unwrap();
        assert_ne!(
            expected_identity(&source_parent("n1"), &first[0].row).unwrap(),
            expected_identity(&source_parent("n2"), &hit.row).unwrap()
        );
        // A directory and a file are also in one public label bucket.
        let mixed = expected_children(
            &source_parent("n2"),
            &[other, child("same.jpg".into(), 1, "n2".into())],
        )
        .unwrap();
        assert_eq!(mixed[0].name, "same (2).jpg");
        assert_eq!(mixed[1].name, "same.jpg");
    }

    #[test]
    fn actual_byte_order_preserves_duplicate_sources_and_namespaces() {
        let make = |source: &str, namespace: &str| Occurrence {
            provider: "source-a".into(),
            namespace: namespace.into(),
            namespace_title: "same".into(),
            source: source.into(),
            path: "p".into(),
            binding: "e".into(),
            file: "f".into(),
            work: "w".into(),
            artifact: "a".into(),
            components: vec!["nested".into(), "leaf".into()],
        };
        let a = make("s1", "n1");
        let b = make("s2", "n1");
        let c = make("s3", "n2");
        let (namespaces, dirs) = tree(&[&a, &b, &c]).unwrap();
        assert_eq!(namespaces.len(), 2);
        assert_eq!(
            dirs[&Position {
                namespace: "n1".into(),
                components: vec![]
            }]
                .len(),
            1
        );
        assert_eq!(
            dirs[&Position {
                namespace: "n1".into(),
                components: vec!["nested".into()]
            }]
                .len(),
            2
        );
        assert_eq!(
            dirs[&Position {
                namespace: "n2".into(),
                components: vec!["nested".into()]
            }]
                .len(),
            1
        );
    }
    #[test]
    fn singleton_has_no_percentiles() {
        let mut case = Case::new(Call::Open, "views", "open", "native", 0, 0);
        case.times.push(10);
        assert!(case.finish(1)["quantiles"].is_null());
        assert!(check_page_shape(0, 1, true, "cursor", 64).is_err());
        assert!(check_page_shape(1, 2, false, "", 64).is_err());
    }
}
