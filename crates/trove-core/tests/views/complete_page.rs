use super::*;
use read::*;
use std::{cell::Cell, collections::BTreeMap};
use weft_core::{
    ConnectError,
    items::{DateCount, DateMember, DateMemberPage, ItemReadVersion},
};

fn id(number: u8) -> String {
    format!("00000000-0000-0000-0000-{number:012}")
}

#[derive(Default)]
struct MemberSpy {
    listings: Cell<usize>,
    candidates: Cell<usize>,
    binding_listings: Cell<usize>,
    binding_candidates: Cell<usize>,
    overfull_binding_queries: Cell<usize>,
    extra_binding_pairs: u8,
    directory_members: Option<Vec<ItemSummary>>,
}

fn summary(n: u8, title: &str, kind: ItemContentKind) -> ItemSummary {
    ItemSummary {
        id: id(n),
        kind,
        types: vec![WORK_TYPE.into()],
        title: title.into(),
        alive: true,
        file: (kind == ItemContentKind::File).then(|| ItemFile {
            hash: "ab".repeat(32),
            size: 1,
            media_type: "video/mp4".into(),
        }),
    }
}

fn window<T>(rows: Vec<T>, after: &str, limit: u32) -> (Vec<T>, String, bool) {
    assert!((1..=128).contains(&limit));
    let start = if after.is_empty() {
        0
    } else {
        after.parse::<usize>().unwrap()
    };
    assert!(start <= rows.len());
    let end = (start + limit as usize).min(rows.len());
    let more = end < rows.len();
    (
        rows.into_iter().skip(start).take(limit as usize).collect(),
        if more { end.to_string() } else { String::new() },
        more,
    )
}

// Branch enumeration selects IDs; only a name candidate request adds Title.
// Inspect the request itself, independent of its limit, order, or result size.
fn selects_title(predicate: &ItemPredicate) -> bool {
    match predicate {
        ItemPredicate::Title { .. } => true,
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            predicates.iter().any(selects_title)
        }
        ItemPredicate::Not { predicate } => selects_title(predicate),
        _ => false,
    }
}

fn includes(predicate: &ItemPredicate, item: &ItemSummary) -> bool {
    match predicate {
        ItemPredicate::And { predicates } => predicates.iter().all(|p| includes(p, item)),
        ItemPredicate::Or { predicates } => predicates.iter().any(|p| includes(p, item)),
        ItemPredicate::Not { predicate } => !includes(predicate, item),
        ItemPredicate::Ids { ids } => ids.contains(&item.id),
        ItemPredicate::Title { value, prefix } => {
            if *prefix {
                item.title.starts_with(value)
            } else {
                &item.title == value
            }
        }
        ItemPredicate::Filter { filter } => {
            assert!(filter.properties.is_empty());
            filter.types.iter().all(|ty| item.types.contains(ty))
        }
        other => panic!("unexpected member predicate: {other:?}"),
    }
}

fn includes_original(predicate: &ItemPredicate, original: &str) -> bool {
    match predicate {
        ItemPredicate::And { predicates } => {
            predicates.iter().all(|p| includes_original(p, original))
        }
        ItemPredicate::Or { predicates } => {
            predicates.iter().any(|p| includes_original(p, original))
        }
        ItemPredicate::Filter { filter } => {
            assert!(filter.types.is_empty());
            filter.properties.iter().all(|p| {
                assert!(matches!(p.path.as_slice(), [field, key]
                    if field == PRESENTATION_FACTS && key == "original_name"));
                assert_eq!(p.operator, ItemPropertyOperator::Eq);
                matches!(&p.value, ItemScalar::String(value) if value == original)
            })
        }
        other => panic!("unexpected original-name predicate: {other:?}"),
    }
}

macro_rules! unused_reads {
    ($($name:ident($($arg:ty),*) -> $out:ty;)*) => {$(
        async fn $name(&self, $(_: $arg),*) -> Result<$out, ConnectError> {
            panic!(concat!("unexpected ViewRead::", stringify!($name)))
        }
    )*};
}

impl ViewRead for MemberSpy {
    async fn state(&self) -> Result<ViewReadState, ConnectError> {
        Ok(ViewReadState {
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "complete-page".into(),
            },
            version: ItemReadVersion {
                epoch: id(9),
                change_head: 1,
            },
        })
    }

    async fn members(
        &self,
        selection: Selection,
        _order: Vec<ItemQueryOrder>,
        after: String,
        limit: u32,
    ) -> Result<DateMemberPage, ConnectError> {
        let counter = if selects_title(&selection.query.predicate)
            || selects_title(&selection.unit_predicate)
        {
            &self.candidates
        } else {
            &self.listings
        };
        counter.set(counter.get() + 1);
        // Already in the view's title order, with IDs breaking title ties.
        use ItemContentKind::{File, Metadata};
        let members = self.directory_members.clone().unwrap_or_else(|| {
            [
                (1, "clip.mp4", File),
                (2, "clip.mp4", File),
                (3, "clip.mp4", File),
                (10, "clip.mp4", Metadata),
                (4, "solo.mp4", File),
                (11, "solo.mp4", Metadata),
                (12, "video", Metadata),
            ]
            .into_iter()
            .map(|(n, title, kind)| summary(n, title, kind))
            .collect()
        });
        let rows: Vec<_> = members
            .into_iter()
            .filter(|item| {
                includes(&selection.query.predicate, item)
                    && includes(&selection.unit_predicate, item)
            })
            .map(|item| DateMember {
                item,
                field_used: None,
                family: None,
            })
            .collect();
        let (entries, through, has_more) = window(rows, &after, limit);
        Ok(DateMemberPage {
            entries,
            through,
            has_more,
        })
    }

    async fn properties(
        &self,
        owners: Vec<PropertyOwner>,
        _: &ViewGeneration,
    ) -> Result<Vec<PropertyRow>, ConnectError> {
        Ok(owners
            .into_iter()
            .map(|owner| PropertyRow {
                owner,
                properties: ItemProperties::new(),
            })
            .collect())
    }

    async fn bindings(
        &self,
        selection: Selection,
        policy: BindingPolicy,
        filter: Option<FileNamePredicate>,
        after: String,
        limit: u32,
    ) -> Result<RepresentationPage, ConnectError> {
        let BindingPolicy::Roles {
            relation, roles, ..
        } = policy
        else {
            panic!("expected explicit binding roles")
        };
        assert_eq!(relation, ARTIFACT_FILE_RELATION);
        assert!(roles.contains(&MediaRole::Primary));
        let work = summary(12, "video", ItemContentKind::Metadata);
        let file = summary(8, "canonical bytes", ItemContentKind::File);
        let counter = if let Some(filter) = &filter {
            assert!(
                !includes_original(&filter.owner, "unrequested.mp4"),
                "expected a constrained binding query"
            );
            &self.binding_candidates
        } else {
            &self.binding_listings
        };
        counter.set(counter.get() + 1);
        let mut rows = Vec::new();
        if includes(&selection.query.predicate, &work) && includes(&selection.unit_predicate, &work)
        {
            let total = 2 * (1 + self.extra_binding_pairs);
            for n in 0..total {
                let original = if n % 2 == 0 { "clip.mp4" } else { "solo.mp4" };
                if filter.as_ref().is_some_and(|f| {
                    !includes_original(&f.owner, original) || !includes(&f.file, &file)
                }) {
                    continue;
                }
                // In the overflow fixture the first two displayed bindings have
                // the largest identities. Truncating the union would give them
                // rank 65 instead of 66, even though both occur on page one.
                let edge = if n < 2 { total - 2 + n } else { n - 2 };
                rows.push(RepresentationRow {
                    anchor: work.id.clone(),
                    work: work.id.clone(),
                    artifact: work.id.clone(),
                    binding: id(20 + edge),
                    file: file.clone(),
                    field_used: None,
                    family: None,
                    properties: [
                        (DISPLAY_UNIT_REF.into(), serde_json::json!(work.id)),
                        (
                            PRESENTATION_FACTS.into(),
                            serde_json::to_value(PresentationFacts {
                                original_name: Some(original.into()),
                                ..Default::default()
                            })
                            .unwrap(),
                        ),
                        (PAGE_ORDINAL.into(), serde_json::json!(n + 1)),
                    ]
                    .into(),
                });
            }
        }
        let (entries, through, has_more) = window(rows, &after, limit);
        if filter.is_some() && has_more {
            self.overfull_binding_queries
                .set(self.overfull_binding_queries.get() + 1);
        }
        Ok(RepresentationPage {
            entries,
            through,
            has_more,
        })
    }

    async fn creator_names(
        &self,
        _: &Selection,
        owners: &[(String, String)],
    ) -> Result<BTreeMap<String, Option<String>>, ConnectError> {
        assert!(self.directory_members.is_some());
        Ok(owners.iter().map(|(id, _)| (id.clone(), None)).collect())
    }

    unused_reads! {
        count(Selection, u32) -> DateCount;
        groups(Selection, Grouping, Option<DateGroupKey>, ItemSortDirection, String, u32) -> GroupPage;
        occurrences(Selection, Vec<ItemQueryOrder>, Option<FileNamePredicate>, String, u32) -> OccurrencePage;
        representations(Selection, RepresentationPolicy, Option<FileNamePredicate>, String, u32) -> RepresentationPage;
        source_tree(Selection, SourceTree, Option<SourceTreePosition>, Option<SourceTreeIdentity>, String, u32) -> SourceTreePage;
        group_name_candidates(Selection, Grouping, String) -> Vec<GroupRow>;
        namespace_name_candidates(Selection, SourceTree, String) -> Vec<SourceTreeRow>;
    }
}

#[tokio::test]
async fn materialized_members_rank_actual_labels_across_pages_without_candidate_reads() {
    for (count, single_suffix_match) in [(128u8, true), (150, false)] {
        let mut members = Vec::new();
        if single_suffix_match {
            members.push(summary(200, "Alpha Z", ItemContentKind::Metadata));
        }
        // Opposite identity order deliberately puts the largest ordinal on page one.
        members.extend(
            (1..=count)
                .rev()
                .map(|n| summary(n, "Z", ItemContentKind::Metadata)),
        );
        let spy = MemberSpy {
            directory_members: Some(members),
            ..Default::default()
        };
        let (registry, mut definition) = adaptive_view(800, ResultUnit::Work);
        let Operation::Adaptive { flat, .. } = definition.tree.operation else {
            unreachable!()
        };
        definition.tree = *flat;
        let Operation::Members { name, .. } = &mut definition.tree.operation else {
            unreachable!()
        };
        let prefix = if single_suffix_match {
            name.tokens = vec![NameToken::Creator, NameToken::Title];
            ""
        } else {
            name.tokens = vec![
                NameToken::ProviderCode,
                NameToken::Publication,
                NameToken::Creator,
                NameToken::Title,
            ];
            "unknown-source unknown-date "
        };
        let views = Views::new(&spy, registry, vec![definition]).unwrap();
        let plan = views.open(&views.definitions()[0].identity).await.unwrap();
        let entries = boxed_fixture(|| {
            views.materialize_directory(
                &plan.definition.identity,
                &plan.root,
                &plan.generation,
                150,
            )
        })
        .await
        .unwrap();
        assert_eq!(spy.listings.get(), 2);
        assert_eq!(spy.candidates.get(), 0);
        assert_eq!(
            entries.len(),
            usize::from(count) + usize::from(single_suffix_match)
        );
        if single_suffix_match {
            assert_eq!(entries[0].name, "Alpha Z");
        }
        for (entry, ordinal) in entries
            .iter()
            .skip(usize::from(single_suffix_match))
            .zip((1..=count).rev())
        {
            let suffix = if ordinal == 1 {
                String::new()
            } else {
                format!(" ({ordinal})")
            };
            assert_eq!(entry.name, format!("{prefix}Z{suffix}"));
            assert_eq!(
                directory(entry).groups.last().unwrap().value,
                GroupValue::Item { id: id(ordinal) }
            );
        }
        assert_eq!(
            boxed_fixture(|| views.materialize_directory(
                &plan.definition.identity,
                &plan.root,
                &plan.generation,
                128
            ))
            .await
            .unwrap_err()
            .code,
            weft_core::ErrorCode::ResourceExhausted
        );
    }
}

#[tokio::test]
async fn only_complete_first_page_numbers_flat_branch_members_without_candidate_reads() {
    let (registry, mut definition) = adaptive_view(800, ResultUnit::Work);
    let branch = |label: &str, selected: [u8; 2]| Branch {
        id: label.into(),
        label: label.into(),
        date_sources: vec![],
        independent: false,
        predicate: ItemPredicate::Ids {
            ids: selected.into_iter().map(id).collect(),
        },
        next: Node {
            id: format!("{label}:members"),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::Title],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    };
    definition.tree = Node {
        id: "flat-branch".into(),
        operation: Operation::Branch {
            directories: false,
            branches: vec![branch("first", [2, 4]), branch("second", [1, 3])],
        },
    };
    // Display order follows the two branches. The three duplicate ranks follow
    // item identity (1, 2, 3), including siblings on the other side of a cursor.
    let mut cold = Vec::new();
    for (n, name) in [
        (2, "clip (2).mp4"),
        (4, "solo.mp4"),
        (1, "clip.mp4"),
        (3, "clip (3).mp4"),
    ] {
        let spy = MemberSpy::default();
        let views = Views::new(&spy, registry.clone(), vec![definition.clone()]).unwrap();
        let plan = views.open(&definition.identity).await.unwrap();
        let entry = boxed_fixture(|| {
            views.lookup(ViewLookupRequest {
                view: definition.identity.clone(),
                directory: plan.root,
                generation: plan.generation,
                name: name.into(),
            })
        })
        .await
        .unwrap()
        .entry
        .unwrap();
        assert_eq!(entry.name, name);
        assert_eq!(
            entry.identity,
            EntryIdentity::Item {
                unit: ResultUnit::Work,
                id: id(n)
            }
        );
        assert!(spy.candidates.get() > 0);
        assert_eq!(
            spy.listings.get(),
            0,
            "cold lookup must not list the directory"
        );
        cold.push(entry);
    }
    for limit in [1, 2, 4] {
        let spy = MemberSpy::default();
        let views = Views::new(&spy, registry.clone(), vec![definition.clone()]).unwrap();
        let plan = views.open(&definition.identity).await.unwrap();
        let mut after = String::new();
        let mut offset = 0;
        for expected in cold.chunks(limit as usize) {
            let first = after.is_empty();
            let page = boxed_fixture(|| {
                views.page(ViewPageRequest {
                    view: definition.identity.clone(),
                    directory: plan.root.clone(),
                    generation: Some(plan.generation.clone()),
                    after: after.clone(),
                    limit,
                })
            })
            .await
            .unwrap();
            assert_eq!(page.entries.as_slice(), expected);
            offset += expected.len();
            assert_eq!(page.has_more, offset < cold.len());
            let listings = spy.listings.replace(0);
            let candidates = spy.candidates.replace(0);
            if first && !page.has_more {
                assert_eq!(listings, 2, "one listing per contributing Members branch");
                assert_eq!(
                    candidates, 0,
                    "a complete first page already contains every sibling"
                );
            } else {
                assert!(listings > 0);
                assert!(
                    candidates > 0,
                    "limit {limit}, offset {offset}: partial and terminal continuation pages need full name buckets"
                );
            }
            if page.has_more {
                assert_ne!(page.through, after);
            } else {
                assert!(page.through.is_empty());
            }
            after = page.through;
        }
    }
}

// Same layout as the saved rated view: direct Work -> File bindings for videos,
// and title-named gallery directories. IDs isolate those two fixture selections.
fn rated_views(spy: &MemberSpy) -> Views<'_, MemberSpy> {
    let (_, mut view) = adaptive_view(800, ResultUnit::Artifact);
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: view.query.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::Ids {
            ids: [10, 11, 12].map(id).to_vec(),
        }
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let template = |token| NameTemplate {
        tokens: vec![token],
        separator: " ".into(),
    };
    let files = |key: &str, token| Node {
        id: key.into(),
        operation: Operation::Representations {
            policy: BindingPolicy::Roles {
                relation: ARTIFACT_FILE_RELATION.into(),
                roles: vec![MediaRole::Primary],
                order: vec![ItemQueryOrder::Time {
                    path: vec![PAGE_ORDINAL.into()],
                    direction: ItemSortDirection::Asc,
                }],
            },
            name: template(token),
        },
    };
    let videos = ItemPredicate::Ids { ids: vec![id(12)] };
    view.tree = Node {
        id: "rated:layout".into(),
        operation: Operation::Branch {
            directories: false,
            branches: vec![
                Branch {
                    id: "video".into(),
                    label: "video".into(),
                    predicate: videos.clone(),
                    date_sources: vec![],
                    independent: false,
                    next: files("rated:videos", NameToken::OriginalName),
                },
                Branch {
                    id: "gallery".into(),
                    label: "gallery".into(),
                    predicate: ItemPredicate::Not {
                        predicate: Box::new(videos),
                    },
                    date_sources: vec![],
                    independent: false,
                    next: Node {
                        id: "rated:galleries".into(),
                        operation: Operation::Members {
                            name: template(NameToken::Title),
                            open: MemberOpen::Directory {
                                next: Box::new(files("rated:pages", NameToken::WorkLeaf)),
                            },
                        },
                    },
                },
            ],
        },
    };
    Views::new(spy, registry, vec![view]).unwrap()
}

async fn rated_page(
    views: &Views<'_, MemberSpy>,
    plan: &ViewPlan,
    after: String,
    limit: u32,
) -> Result<ViewPage, ConnectError> {
    boxed_fixture(|| {
        views.page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: plan.root.clone(),
            generation: Some(plan.generation.clone()),
            after,
            limit,
        })
    })
    .await
}

async fn rated_lookup(views: &Views<'_, MemberSpy>, plan: &ViewPlan, name: &str) -> ViewEntry {
    boxed_fixture(|| {
        views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: name.into(),
        })
    })
    .await
    .unwrap()
    .entry
    .unwrap()
}

#[tokio::test]
async fn paged_rated_files_and_galleries_batch_two_distinct_names_per_branch() {
    let mut cold = Vec::new();
    for (name, number, file) in [
        ("clip (2).mp4", 20, true),
        ("solo (2).mp4", 21, true),
        ("clip.mp4", 10, false),
        ("solo.mp4", 11, false),
    ] {
        let spy = MemberSpy::default();
        let views = rated_views(&spy);
        let plan = views.open(&views.definitions()[0].identity).await.unwrap();
        let entry = rated_lookup(&views, &plan, name).await;
        assert_eq!(entry.name, name);
        if file {
            assert_eq!(
                entry.identity,
                EntryIdentity::Representation {
                    work: id(12),
                    artifact: id(12),
                    binding: id(number),
                    file: id(8),
                    alias: None,
                }
            );
            assert!(matches!(&entry.target, ViewTarget::File { item } if item.id == id(8)));
        } else {
            let key = directory(&entry);
            assert_eq!(
                entry.identity,
                EntryIdentity::Directory { key: key.clone() }
            );
            assert_eq!(
                key.groups.last().unwrap().value,
                GroupValue::Item { id: id(number) }
            );
        }
        assert_eq!(spy.listings.get() + spy.binding_listings.get(), 0);
        assert!(spy.candidates.get() > 0 && spy.binding_candidates.get() > 0);
        cold.push(entry);
    }
    for limit in [1, 2, 4] {
        let spy = MemberSpy::default();
        let views = rated_views(&spy);
        let plan = views.open(&views.definitions()[0].identity).await.unwrap();
        let mut after = String::new();
        for (index, expected) in cold.chunks(limit as usize).enumerate() {
            let page = rated_page(&views, &plan, after, limit).await.unwrap();
            assert_eq!(page.entries.as_slice(), expected);
            assert_eq!(page.has_more, (index + 1) * (limit as usize) < cold.len());
            // At size two, per-name resolution would issue two member and two
            // binding reads on *each* page. Both bases fit one query per branch.
            let probes_per_branch = usize::from(limit != 4);
            assert_eq!(
                spy.candidates.replace(0),
                probes_per_branch,
                "member probes at limit {limit}, page {index}"
            );
            assert_eq!(
                spy.binding_candidates.replace(0),
                probes_per_branch,
                "binding probes at limit {limit}, page {index}"
            );
            after = page.through;
        }
    }
}

#[tokio::test]
async fn rated_batch_overflow_retries_each_name_without_truncating_or_rejecting_valid_buckets() {
    // The first page renders two different bases. Their combined 130 matching
    // bindings exceed the 128-candidate query budget, but each base has only
    // 65 binding identities (plus one gallery) and must remain resolvable.
    let spy = MemberSpy {
        extra_binding_pairs: 64,
        ..Default::default()
    };
    let views = rated_views(&spy);
    let plan = views.open(&views.definitions()[0].identity).await.unwrap();
    let clip = rated_lookup(&views, &plan, "clip (66).mp4").await;
    let solo = rated_lookup(&views, &plan, "solo (66).mp4").await;
    assert!(
        matches!(&clip.identity, EntryIdentity::Representation { binding, .. } if binding == &id(148))
    );
    assert!(
        matches!(&solo.identity, EntryIdentity::Representation { binding, .. } if binding == &id(149))
    );
    assert_eq!(spy.overfull_binding_queries.get(), 0);
    spy.binding_candidates.set(0);
    let page = rated_page(&views, &plan, String::new(), 2).await.unwrap();
    assert!(page.has_more);
    assert_eq!(page.entries, vec![clip, solo]);
    assert!(
        spy.overfull_binding_queries.get() > 0,
        "expected a real nonterminal candidate page"
    );
    assert!(
        spy.binding_candidates.get() >= 3,
        "union query plus recovery for both bases"
    );
}
