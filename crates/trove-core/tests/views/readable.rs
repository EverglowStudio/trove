use super::*;
use std::collections::BTreeMap;

fn member_view(tokens: Vec<NameToken>) -> (QueryRegistry, ViewDefinition) {
    let (registry, mut definition) = adaptive_view(800, ResultUnit::Work);
    let Operation::Adaptive { flat, .. } = definition.tree.operation else {
        unreachable!()
    };
    definition.identity.id = "test:readable".into();
    definition.tree = *flat;
    let Operation::Members { name, .. } = &mut definition.tree.operation else {
        unreachable!()
    };
    *name = NameTemplate {
        tokens,
        separator: " ".into(),
    };
    (registry, definition)
}

fn file_member_view(
    predicate: ItemPredicate,
    tokens: Vec<NameToken>,
) -> (QueryRegistry, ViewDefinition) {
    let (_, mut definition) = member_view(vec![NameToken::Title]);
    definition.tree.operation = Operation::Members {
        name: NameTemplate {
            tokens,
            separator: " ".into(),
        },
        open: MemberOpen::File,
    };
    let registry = QueryRegistry::new(vec![QuerySpec {
        identity: definition.query.clone(),
        scope: ItemQueryScope::All,
        predicate: predicate.into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    (registry, definition)
}

fn item_directory_id(entry: &ViewEntry) -> &str {
    let ViewTarget::Directory { key } = &entry.target else {
        panic!("expected directory");
    };
    let GroupValue::Item { id } = &key.groups.last().unwrap().value else {
        panic!("expected canonical Item binding");
    };
    id
}

fn member_item_id(entry: &ViewEntry) -> &str {
    match &entry.identity {
        EntryIdentity::Item { id, .. } => id,
        _ => item_directory_id(entry),
    }
}

pub(super) async fn lookup(
    views: &Views<'_, Library>,
    plan: &ViewPlan,
    parent: DirectoryKey,
    name: &str,
) -> ViewEntry {
    boxed_fixture(|| {
        views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: parent,
            generation: plan.generation.clone(),
            name: name.into(),
        })
    })
    .await
    .unwrap()
    .entry
    .unwrap()
}

pub(super) async fn entries(
    views: &Views<'_, Library>,
    plan: &ViewPlan,
    parent: DirectoryKey,
    limit: u32,
) -> BTreeMap<String, ViewEntry> {
    let mut after = String::new();
    let mut result = BTreeMap::new();
    for _ in 0..=128 {
        let next = page(views, plan, parent.clone(), after.clone(), limit).await;
        assert!(next.entries.len() <= limit as usize);
        for entry in next.entries {
            assert!(result.insert(entry.name.clone(), entry).is_none());
        }
        if !next.has_more {
            return result;
        }
        assert_ne!(next.through, after);
        after = next.through;
    }
    panic!("fixture pagination did not terminate");
}

#[test]
fn readable_components_preserve_nfc_and_escape_raw_bytes_without_splitting_atoms() {
    for (raw, expected) in [
        ("Stash /", "Stash %2F"),
        ("Café 🦋", "Café 🦋"),
        ("Cafe\u{301}🦋", "Cafe%CC%81%F0%9F%A6%8B"),
        ("%~()/\0…", "%25%7E%28%29%2F%00%E2%80%A6"),
        ("literal (2)", "literal %282%29"),
    ] {
        assert_eq!(directory_component(raw).unwrap(), expected);
    }
    for (raw, expected) in [
        ("a".repeat(245), "a".repeat(245)),
        ("a".repeat(246), format!("{}…", "a".repeat(242))),
        ("🦋".repeat(100), format!("{}…", "🦋".repeat(60))),
        ("%".repeat(100), format!("{}…", "%25".repeat(80))),
        (
            "e\u{301}".repeat(100),
            format!("{}e…", "e%CC%81".repeat(34)),
        ),
        (
            format!("{}//", "a".repeat(241)),
            format!("{}…", "a".repeat(241)),
        ),
    ] {
        let name = directory_component(&raw).unwrap();
        assert_eq!(name, expected);
        assert!(name.len() <= 245);
    }
}

#[tokio::test]
async fn member_duplicates_resolve_cold_across_page_sizes_orders_and_owner_reopen() {
    boxed_fixture(member_duplicates_fixture).await;
}

#[test]
fn file_components_preserve_extensions_and_escape_literal_suffixes() {
    for (raw, expected) in [
        ("clip.mp4", "clip.mp4"),
        ("clip (2).mp4", "clip %282%29.mp4"),
        ("clip~%.mp4", "clip%7E%25.mp4"),
        ("clip %282%29.mp4", "clip %25282%2529.mp4"),
        ("Café 🦋.mp4", "Café 🦋.mp4"),
        ("Cafe\u{301}.mp4", "Cafe%CC%81.mp4"),
        ("clip.图像", "clip.图像"),
        ("clip.e\u{301}", "clip.e%CC%81"),
        ("clip.%~()", "clip.%25%7E%28%29"),
    ] {
        assert_eq!(file_component(raw).unwrap(), expected);
    }
    assert_eq!(
        file_component(&format!("{}.mp4", "x".repeat(300))).unwrap(),
        format!("{}….mp4", "x".repeat(238))
    );
    let nfd = file_component(&format!("{}.mp4", "e\u{301}".repeat(100))).unwrap();
    assert_eq!(nfd, format!("{}….mp4", "e%CC%81".repeat(34)));
    assert!(nfd.len() <= 245);
    for (extension, encoded) in [
        ("abcdefghijklmnopq", ".abcdefghijklmnopq"),
        ("图像", ".图像"),
        ("e\u{301}", ".e%CC%81"),
        ("%~()", ".%25%7E%28%29"),
    ] {
        assert_eq!(
            file_component(&format!("{}.{extension}", "x".repeat(300))).unwrap(),
            format!("{}…{encoded}", "x".repeat(245 - encoded.len() - 3))
        );
    }
}

async fn member_duplicates_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("members.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "members");
    boxed_fixture(|| initialize(&library)).await;
    let created = library
        .apply(
            "duplicates".into(),
            None,
            vec![
                item("Same", ItemProperties::new(), vec![WORK_TYPE.into()], "a"),
                item("Same", ItemProperties::new(), vec![WORK_TYPE.into()], "b"),
            ],
        )
        .await
        .unwrap()
        .created_items;
    let mut ids = [created["a"].clone(), created["b"].clone()];
    ids.sort();
    // Force custom display order to be the reverse of canonical identity order.
    library
        .apply(
            "display-order".into(),
            None,
            ids.iter()
                .enumerate()
                .map(|(i, id)| ItemMutation::SetProperty {
                    item: ItemRef::Id(id.clone()),
                    key: PAGE_ORDINAL.into(),
                    value: Some(serde_json::json!(2 - i)),
                })
                .collect(),
        )
        .await
        .unwrap();
    let (registry, definition) = member_view(vec![NameToken::Title]);
    let mut expected = None;
    for order in [
        definition.order.clone(),
        vec![ItemQueryOrder::Shuffle { seed: u64::MAX }],
        vec![ItemQueryOrder::Time {
            path: vec![PAGE_ORDINAL.into()],
            direction: ItemSortDirection::Asc,
        }],
    ] {
        let mut ordered = definition.clone();
        ordered.order = order;
        let views = Views::new(&library, registry.clone(), vec![ordered]).unwrap();
        let plan = views.open(&definition.identity).await.unwrap();
        // Both names are looked up before any page in this reader.
        let mut cold = BTreeMap::new();
        for (name, id) in ["Same", "Same (2)"].into_iter().zip(&ids) {
            let entry = lookup(&views, &plan, plan.root.clone(), name).await;
            assert_eq!(entry.name, name);
            assert_eq!(item_directory_id(&entry), id);
            cold.insert(name.to_owned(), entry);
        }
        for limit in [128, 1] {
            assert_eq!(entries(&views, &plan, plan.root.clone(), limit).await, cold);
        }
        if let Some(expected) = &expected {
            assert_eq!(&cold, expected);
        } else {
            expected = Some(cold);
        }
    }
    let expected = expected.unwrap();
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(reopened.clone()), "members");
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    for (name, entry) in &expected {
        assert_eq!(&lookup(&views, &plan, plan.root.clone(), name).await, entry);
    }
    assert_eq!(entries(&views, &plan, plan.root.clone(), 1).await, expected);
    drop(views);
    drop(library);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn compound_member_names_preserve_metadata_spaces_and_raw_title_encoding() {
    boxed_fixture(compound_member_names_fixture).await;
}

async fn compound_member_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("compound.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "compound");
    boxed_fixture(|| initialize(&library)).await;
    let titles = [
        (
            "spaces",
            "A title containing spaces",
            "pv 2026 A title containing spaces",
        ),
        ("slash", "Stash /", "pv 2026 Stash"),
        ("nfc", "Café", "pv 2026 Café"),
        ("nfd", "Cafe\u{301}", "pv 2026 Café"),
        ("special", "%~()/…", "pv 2026 %~() …"),
        ("ordinal", "Same (2)", "pv 2026 Same (2)"),
    ];
    let ids = library
        .apply(
            "titles".into(),
            None,
            titles
                .iter()
                .map(|(key, title, _)| {
                    item(title, ItemProperties::new(), vec![WORK_TYPE.into()], key)
                })
                .collect(),
        )
        .await
        .unwrap()
        .created_items;
    let (registry, definition) = member_view(vec![
        NameToken::Literal {
            value: "pv 2026".into(),
        },
        NameToken::Title,
    ]);
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let mut cafe_ids = [ids["nfc"].clone(), ids["nfd"].clone()];
    cafe_ids.sort();
    let expected = [
        ("pv 2026 A title containing spaces", ids["spaces"].as_str()),
        ("pv 2026 Stash", ids["slash"].as_str()),
        ("pv 2026 Café", cafe_ids[0].as_str()),
        ("pv 2026 Café (2)", cafe_ids[1].as_str()),
        ("pv 2026 %~() …", ids["special"].as_str()),
        ("pv 2026 Same (2)", ids["ordinal"].as_str()),
    ];
    let mut cold = BTreeMap::new();
    for (name, id) in expected {
        let entry = lookup(&views, &plan, plan.root.clone(), name).await;
        assert_eq!(entry.name, name);
        assert_eq!(item_directory_id(&entry), id);
        cold.insert(name.to_owned(), entry);
    }
    // Looking up by NFD spelling resolves the NFC canonical entry cleanly.
    let nfd_hit = lookup(&views, &plan, plan.root.clone(), "pv 2026 Cafe\u{301}").await;
    assert_eq!(nfd_hit, cold["pv 2026 Café"]);
    assert_eq!(entries(&views, &plan, plan.root.clone(), 1).await, cold);
    assert_eq!(entries(&views, &plan, plan.root.clone(), 128).await, cold);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn long_compound_member_names_bound_metadata_and_retain_a_title_prefix() {
    boxed_fixture(long_compound_member_names_fixture).await;
}

async fn long_compound_member_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", temp.path().join("long.db").display()))
        .await
        .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "long");
    boxed_fixture(|| initialize(&library)).await;
    let title = "🦋/".repeat(80);
    let id = library
        .apply(
            "long-title".into(),
            None,
            vec![item(
                &title,
                ItemProperties::new(),
                vec![WORK_TYPE.into()],
                "work",
            )],
        )
        .await
        .unwrap()
        .created_items["work"]
        .clone();
    for (metadata, expected) in [
        (
            "pv 2026".to_owned(),
            format!("pv 2026 {}🦋…", "🦋 ".repeat(46)),
        ),
        (
            "m".repeat(120),
            format!("{}… {}🦋…", "m".repeat(93), "🦋 ".repeat(28)),
        ),
    ] {
        let (registry, definition) = member_view(vec![
            NameToken::Literal { value: metadata },
            NameToken::Title,
        ]);
        let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
        let plan = views.open(&definition.identity).await.unwrap();
        assert!(expected.len() <= 245);
        let cold = lookup(&views, &plan, plan.root.clone(), &expected).await;
        assert_eq!(cold.name, expected);
        assert_eq!(item_directory_id(&cold), id);
        assert_eq!(
            page(&views, &plan, plan.root.clone(), String::new(), 128)
                .await
                .entries,
            vec![cold]
        );
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn member_name_bucket_accepts_128_and_rejects_129_candidates_explicitly() {
    boxed_fixture(|| member_capacity_fixture(false)).await;
}

#[tokio::test]
async fn file_name_bucket_accepts_128_and_rejects_129_candidates_before_paging() {
    boxed_fixture(|| member_capacity_fixture(true)).await;
}

async fn member_capacity_fixture(file_members: bool) {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("capacity.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "capacity");
    boxed_fixture(|| initialize(&library)).await;
    let title = if file_members {
        format!("{}.mp4", "x".repeat(241))
    } else {
        "x".repeat(245)
    };
    let record = |temp: &str| {
        if file_members {
            let mut file = composite::file();
            let ItemMutation::Create {
                temp_id,
                title: file_title,
                ..
            } = &mut file
            else {
                unreachable!()
            };
            *temp_id = temp.into();
            *file_title = title.clone();
            file
        } else {
            item(&title, ItemProperties::new(), vec![WORK_TYPE.into()], temp)
        }
    };
    let created = library
        .apply(
            "at-capacity".into(),
            None,
            (0..128).map(|i| record(&format!("w{i}"))).collect(),
        )
        .await
        .unwrap()
        .created_items;
    let mut ids: Vec<_> = created.into_values().collect();
    ids.sort();
    let (registry, definition) = if file_members {
        file_member_view(
            ItemPredicate::Title {
                value: title.clone(),
                prefix: false,
            },
            vec![NameToken::Title],
        )
    } else {
        member_view(vec![NameToken::Title])
    };
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let name_at = |index| {
        if index == 0 {
            title.clone()
        } else if file_members {
            format!("{} ({}).mp4", "x".repeat(241), index + 1)
        } else {
            format!("{title} ({})", index + 1)
        }
    };
    let last_name = name_at(127);
    assert_eq!(last_name.len(), 251);
    let last = lookup(&views, &plan, plan.root.clone(), &last_name).await;
    assert_eq!(member_item_id(&last), ids.last().unwrap());
    let all = entries(&views, &plan, plan.root.clone(), 128).await;
    assert_eq!(all.len(), 128);
    for (i, id) in ids.iter().enumerate() {
        let name = name_at(i);
        assert_eq!(member_item_id(&all[&name]), id);
        assert!(name.len() <= 251);
    }
    let extra = library
        .apply("over-capacity".into(), None, vec![record("extra")])
        .await
        .unwrap()
        .created_items["extra"]
        .clone();
    ids.push(extra);
    ids.sort();
    let plan = views.open(&definition.identity).await.unwrap();
    let name_129 = name_at(128);
    assert!(name_129.len() <= 255);
    let hit_129 = lookup(&views, &plan, plan.root.clone(), &name_129).await;
    assert_eq!(member_item_id(&hit_129), ids.last().unwrap());
    let all_129 = entries(&views, &plan, plan.root.clone(), 128).await;
    assert_eq!(all_129.len(), 129);
    assert_eq!(all_129[&name_129], hit_129);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn native_creator_groups_allocate_duplicate_titles_by_canonical_identity() {
    boxed_fixture(creator_groups_fixture).await;
}

async fn creator_groups_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("creators.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "creators");
    boxed_fixture(|| initialize(&library)).await;
    let mut records = Vec::new();
    for key in ["a", "b"] {
        records.push(item(
            "Same",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            key,
        ));
        records.push(item(
            key,
            fact_properties(&Facts {
                source: Some(source(key)),
                ..Default::default()
            })
            .unwrap(),
            vec![WORK_TYPE.into()],
            &format!("work-{key}"),
        ));
    }
    let ids = library
        .apply("creators".into(), None, records)
        .await
        .unwrap()
        .created_items;
    library
        .apply(
            "authored".into(),
            None,
            ["a", "b"]
                .into_iter()
                .map(|key| {
                    link(
                        key,
                        &ids[key],
                        &ids[&format!("work-{key}")],
                        AUTHORED_RELATION,
                        [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
                    )
                })
                .collect(),
        )
        .await
        .unwrap();
    let views = library.views_with_providers(&test_providers()).unwrap();
    let plan = views.open(&presets::native().identity).await.unwrap();
    let alpha = directory(&lookup(&views, &plan, plan.root.clone(), "alpha").await);
    let mut canonical = [ids["a"].clone(), ids["b"].clone()];
    canonical.sort();
    let mut cold = BTreeMap::new();
    for (name, id) in ["Same", "Same (2)"].into_iter().zip(&canonical) {
        let entry = lookup(&views, &plan, alpha.clone(), name).await;
        assert_eq!(entry.name, name);
        assert_eq!(item_directory_id(&entry), id);
        cold.insert(name.to_owned(), entry);
    }
    assert_eq!(entries(&views, &plan, alpha.clone(), 1).await, cold);
    assert_eq!(entries(&views, &plan, alpha, 128).await, cold);
    for entry in cold.values() {
        let works = page(&views, &plan, directory(entry), String::new(), 128).await;
        assert_eq!(works.entries.len(), 1);
        let key = if item_directory_id(entry) == ids["a"] {
            "work-a"
        } else {
            "work-b"
        };
        assert_eq!(item_directory_id(&works.entries[0]), ids[key]);
    }
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn optional_creator_and_ungrouped_member_share_one_readable_name_bucket() {
    boxed_fixture(optional_creator_collision_fixture).await;
}

async fn optional_creator_collision_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("optional.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "optional");
    boxed_fixture(|| initialize(&library)).await;
    let ids = library
        .apply(
            "optional-records".into(),
            None,
            vec![
                item(
                    "Same",
                    ItemProperties::new(),
                    vec![AUTHOR_TYPE.into()],
                    "creator",
                ),
                item(
                    "Grouped",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "grouped",
                ),
                item(
                    "Same",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "ungrouped",
                ),
            ],
        )
        .await
        .unwrap()
        .created_items;
    library
        .apply(
            "optional-authored".into(),
            None,
            vec![link(
                "authored",
                &ids["creator"],
                &ids["grouped"],
                AUTHORED_RELATION,
                [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
            )],
        )
        .await
        .unwrap();
    let (registry, mut definition) = member_view(vec![NameToken::Title]);
    definition.tree = Node {
        id: "optional-creator".into(),
        operation: Operation::OptionalLevel {
            key: presets::creator_group("creator"),
            next: Box::new(definition.tree),
        },
    };
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let mut cold = BTreeMap::new();
    for name in ["Same", "Same (2)"] {
        let entry = lookup(&views, &plan, plan.root.clone(), name).await;
        assert_eq!(entry.name, name);
        cold.insert(name.to_owned(), entry);
    }
    assert_eq!(
        cold.values()
            .map(item_directory_id)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([ids["creator"].as_str(), ids["ungrouped"].as_str()])
    );
    assert!(
        serde_json::to_string(&cold["Same"].identity).unwrap()
            < serde_json::to_string(&cold["Same (2)"].identity).unwrap()
    );
    assert_eq!(entries(&views, &plan, plan.root.clone(), 1).await, cold);
    assert_eq!(entries(&views, &plan, plan.root.clone(), 128).await, cold);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn transparent_branch_and_optional_levels_share_file_and_directory_name_buckets() {
    boxed_fixture(mixed_file_directory_fixture).await;
}

async fn mixed_file_directory_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("mixed.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "mixed");
    boxed_fixture(|| initialize(&library)).await;
    let ids = library
        .apply(
            "mixed-records".into(),
            None,
            vec![
                item(
                    "Same.mp4",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "member",
                ),
                item(
                    "Same.mp4",
                    ItemProperties::new(),
                    vec![AUTHOR_TYPE.into()],
                    "creator",
                ),
                item(
                    "Grouped",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "grouped",
                ),
                item(
                    "Ungrouped",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "ungrouped",
                ),
                item(
                    "artifact",
                    ItemProperties::new(),
                    vec![ARTIFACT_TYPE.into()],
                    "artifact",
                ),
                composite::file(),
            ],
        )
        .await
        .unwrap()
        .created_items;
    let mut links = vec![
        link(
            "authored",
            &ids["creator"],
            &ids["grouped"],
            AUTHORED_RELATION,
            [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
        ),
        link(
            "artifact",
            &ids["ungrouped"],
            &ids["artifact"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
    ];
    for key in ["first", "second"] {
        links.push(link(
            key,
            &ids["artifact"],
            &ids["file"],
            presets::FILE_RELATION,
            fact_properties(&Facts {
                media: Some(MediaFacts {
                    kind: MediaKind::Video,
                    mime: Some("video/mp4".into()),
                    role: MediaRole::Primary,
                    display_unit_ref: Some(ids["ungrouped"].clone()),
                    page_ordinal: None,
                }),
                presentation: Some(PresentationFacts {
                    original_name: Some("Same.mp4".into()),
                    artifact_ref: Some(ids["artifact"].clone()),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap(),
        ));
    }
    let edges = library
        .apply("mixed-links".into(), None, links)
        .await
        .unwrap()
        .created_edges;
    let (registry, definition) = member_view(vec![NameToken::Title]);
    let files = Node {
        id: "mixed-files".into(),
        operation: Operation::ExpandWork {
            policy: presets::representations(),
            name: NameTemplate {
                tokens: vec![NameToken::OriginalName],
                separator: " ".into(),
            },
        },
    };
    let optional = Node {
        id: "mixed-optional".into(),
        operation: Operation::OptionalLevel {
            key: presets::creator_group("creator"),
            next: Box::new(files.clone()),
        },
    };
    let member_branch = Branch {
        id: "member".into(),
        label: "member".into(),
        predicate: ItemPredicate::Ids {
            ids: vec![ids["member"].clone()],
        },
        date_sources: Vec::new(),
        independent: false,
        omit_if_empty: false,
        next: definition.tree.clone(),
    };
    let branch = |next, selected: Vec<String>| Node {
        id: "mixed-branch".into(),
        operation: Operation::Branch {
            directories: false,
            branches: vec![
                // File-producing branch comes first; allocation must still use
                // canonical identity order across the whole visible directory.
                Branch {
                    id: "files".into(),
                    label: "files".into(),
                    predicate: ItemPredicate::Ids { ids: selected },
                    date_sources: Vec::new(),
                    independent: false,
                    omit_if_empty: false,
                    next,
                },
                member_branch.clone(),
            ],
        },
    };
    for (tree, expected_directories) in [
        (
            branch(files, vec![ids["ungrouped"].clone()]),
            vec![ids["member"].clone()],
        ),
        (optional.clone(), vec![ids["creator"].clone()]),
        (
            branch(
                optional,
                vec![ids["grouped"].clone(), ids["ungrouped"].clone()],
            ),
            vec![ids["member"].clone(), ids["creator"].clone()],
        ),
    ] {
        let mut selected = definition.clone();
        selected.tree = tree;
        let views = Views::new(&library, registry.clone(), vec![selected.clone()]).unwrap();
        let plan = views.open(&selected.identity).await.unwrap();
        let mut cold = BTreeMap::new();
        let mut identities = Vec::new();
        let mut directories = BTreeSet::new();
        let mut bindings = BTreeSet::new();
        for index in 0..expected_directories.len() + 2 {
            let name = if index == 0 {
                "Same.mp4".into()
            } else if index < expected_directories.len() {
                format!("Same.mp4 ({})", index + 1)
            } else {
                format!("Same ({}).mp4", index + 1)
            };
            let entry = lookup(&views, &plan, plan.root.clone(), &name).await;
            assert_eq!(entry.name, name);
            identities.push(serde_json::to_string(&entry.identity).unwrap());
            match &entry.identity {
                EntryIdentity::Directory { .. } => {
                    assert!(directories.insert(item_directory_id(&entry).to_owned()));
                }
                EntryIdentity::Representation {
                    work,
                    artifact,
                    binding,
                    file,
                    ..
                } => {
                    assert_eq!(work, &ids["ungrouped"]);
                    assert_eq!(artifact, &ids["artifact"]);
                    assert_eq!(file, &ids["file"]);
                    assert!(matches!(entry.target, ViewTarget::File { .. }));
                    assert!(bindings.insert(binding.clone()));
                }
                _ => panic!("expected a directory or independent file binding"),
            }
            cold.insert(name, entry);
        }
        assert!(identities.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(matches!(
            cold["Same.mp4"].target,
            ViewTarget::Directory { .. }
        ));
        assert_eq!(directories, expected_directories.into_iter().collect());
        assert_eq!(
            bindings,
            BTreeSet::from([edges["first"].clone(), edges["second"].clone()])
        );
        for limit in [1, 2] {
            let first = page(&views, &plan, plan.root.clone(), String::new(), limit).await;
            assert!(first.has_more);
            assert_eq!(entries(&views, &plan, plan.root.clone(), limit).await, cold);
        }
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn file_hash_token_names_members_with_empty_titles_without_identity_suffix() {
    boxed_fixture(file_hash_fixture).await;
}

async fn file_hash_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", temp.path().join("hash.db").display()))
        .await
        .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "hash");
    boxed_fixture(|| initialize(&library)).await;
    let mut file = composite::file();
    let ItemMutation::Create { title, .. } = &mut file else {
        unreachable!()
    };
    title.clear();
    let id = library
        .apply("empty-title-file".into(), None, vec![file])
        .await
        .unwrap()
        .created_items["file"]
        .clone();
    let (registry, definition) = file_member_view(
        ItemPredicate::Ids {
            ids: vec![id.clone()],
        },
        vec![NameToken::FileHash],
    );
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let hash = "c1".repeat(32);
    let cold = lookup(&views, &plan, plan.root.clone(), &hash).await;
    assert_eq!(cold.name, hash);
    let ViewTarget::File { item } = &cold.target else {
        panic!("expected canonical File")
    };
    assert!(item.title.is_empty());
    assert_eq!(item.file.as_ref().unwrap().hash, hash);
    assert_eq!(
        cold.identity,
        EntryIdentity::Item {
            unit: ResultUnit::Work,
            id: id.clone()
        }
    );
    for limit in [1, 2] {
        assert_eq!(
            page(&views, &plan, plan.root.clone(), String::new(), limit)
                .await
                .entries,
            vec![cold.clone()]
        );
    }
    assert!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: format!("{hash}~{}", id.replace('-', "")),
        }))
        .await
        .unwrap()
        .entry
        .is_none()
    );
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn file_members_allocate_before_extensions_and_resolve_escaped_and_nfd_names_cold() {
    boxed_fixture(file_member_names_fixture).await;
}

async fn file_member_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("file-names.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "file-names");
    boxed_fixture(|| initialize(&library)).await;
    let nfd = "e\u{301}".repeat(100);
    let records = [
        ("a", "clip.mp4".into()),
        ("b", "clip.mp4".into()),
        ("c", "clip.mp4".into()),
        ("literal", "clip (2).mp4".into()),
        ("percent", "clip %282%29.mp4".into()),
        ("escaped", "clip~%.mp4".into()),
        ("nfd-a", format!("{nfd}a.mp4")),
        ("nfd-b", format!("{nfd}b.mp4")),
    ]
    .into_iter()
    .map(|(key, raw)| {
        let mut file = composite::file();
        let ItemMutation::Create { temp_id, title, .. } = &mut file else {
            unreachable!()
        };
        *temp_id = key.into();
        *title = raw;
        file
    })
    .collect();
    let ids = library
        .apply("file-names".into(), None, records)
        .await
        .unwrap()
        .created_items;
    let (registry, definition) = file_member_view(
        ItemPredicate::Ids {
            ids: ids.values().cloned().collect(),
        },
        vec![NameToken::Title],
    );
    let mut duplicates = ["a", "b", "c"].map(|key| ids[key].clone());
    duplicates.sort();
    // Literal `clip (2).mp4` claims its spelling first, so the colliding
    // `clip.mp4` siblings allocate `clip.mp4`, `clip (3).mp4`, `clip (4).mp4`.
    let mut expected = ["clip.mp4", "clip (3).mp4", "clip (4).mp4"]
        .into_iter()
        .map(str::to_owned)
        .zip(duplicates)
        .collect::<BTreeMap<_, _>>();
    for (key, name) in [
        ("literal", "clip (2).mp4"),
        ("percent", "clip %282%29.mp4"),
        ("escaped", "clip~%.mp4"),
    ] {
        expected.insert(name.into(), ids[key].clone());
    }
    // NFD costs three bytes per é. Shortening removes the distinguishing
    // character, so both file identities now share one collision bucket.
    let nfc_prefix = "é".repeat(79);
    let mut shortened = ["nfd-a", "nfd-b"].map(|key| ids[key].clone());
    shortened.sort();
    let [first, second] = shortened;
    expected.insert(format!("{nfc_prefix}….mp4"), first);
    expected.insert(format!("{nfc_prefix}… (2).mp4"), second);

    let views = Views::new(&library, registry.clone(), vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let mut cold = BTreeMap::new();
    for (name, id) in &expected {
        let entry = lookup(&views, &plan, plan.root.clone(), name).await;
        assert_eq!(&entry.name, name);
        assert!(entry.name.len() <= 255);
        if name.starts_with('é') {
            let decomposed = name.replace('é', "e\u{301}");
            assert!(decomposed.len() <= 255);
            assert_eq!(
                lookup(&views, &plan, plan.root.clone(), &decomposed).await,
                entry
            );
        }
        assert_eq!(
            entry.identity,
            EntryIdentity::Item {
                unit: ResultUnit::Work,
                id: id.clone(),
            }
        );
        let ViewTarget::File { item } = &entry.target else {
            panic!("expected canonical File")
        };
        assert_eq!(item.file.as_ref().unwrap().hash, "c1".repeat(32));
        cold.insert(name.clone(), entry);
    }
    for limit in [1, 2, 128] {
        assert_eq!(entries(&views, &plan, plan.root.clone(), limit).await, cold);
    }
    for name in ["clip.mp4 (2)", "clip (02).mp4", "clip (5).mp4"] {
        assert!(
            boxed_fixture(|| views.lookup(ViewLookupRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: plan.generation.clone(),
                name: name.into(),
            }))
            .await
            .unwrap()
            .entry
            .is_none()
        );
    }
    // An undated file rendered with `[Publication]` omits the missing date and
    // falls back cleanly to `unknown-file`.
    let (r, d) = file_member_view(
        ItemPredicate::Ids {
            ids: vec![ids["a"].clone()],
        },
        vec![NameToken::Publication],
    );
    let one = Views::new(&library, r, vec![d.clone()]).unwrap();
    let p = one.open(&d.identity).await.unwrap();
    let pub_page = boxed_fixture(|| {
        one.page(ViewPageRequest {
            view: d.identity.clone(),
            directory: p.root.clone(),
            generation: Some(p.generation.clone()),
            after: String::new(),
            limit: 1,
        })
    })
    .await
    .unwrap();
    assert_eq!(pub_page.entries.len(), 1);
    assert_eq!(pub_page.entries[0].name, "unknown-file");
    let pub_hit = boxed_fixture(|| {
        one.lookup(ViewLookupRequest {
            view: d.identity,
            directory: p.root,
            generation: p.generation,
            name: "unknown-file".into(),
        })
    })
    .await
    .unwrap()
    .entry;
    assert_eq!(pub_hit.as_ref(), Some(&pub_page.entries[0]));
    drop(one);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(reopened.clone()), "file-names");
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    for (name, entry) in &cold {
        assert_eq!(&lookup(&views, &plan, plan.root.clone(), name).await, entry);
    }
    for limit in [1, 2] {
        assert_eq!(entries(&views, &plan, plan.root.clone(), limit).await, cold);
    }
    drop(views);
    drop(library);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn directory_templates_reject_missing_repeated_or_nonterminal_title_tokens() {
    boxed_fixture(directory_template_validation_fixture).await;
}

async fn directory_template_validation_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("templates.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "templates");
    boxed_fixture(|| initialize(&library)).await;
    for tokens in [
        vec![NameToken::Literal {
            value: "fixed".into(),
        }],
        vec![NameToken::OriginalName],
        vec![
            NameToken::Title,
            NameToken::Literal {
                value: "suffix".into(),
            },
        ],
        vec![NameToken::Title, NameToken::Title],
    ] {
        let (registry, definition) = member_view(tokens);
        let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
        assert_eq!(
            views.open(&definition.identity).await.unwrap_err().code,
            weft_core::ErrorCode::InvalidArgument
        );
    }
    let (registry, mut definition) = member_view(vec![
        NameToken::Literal {
            value: "pv 2026".into(),
        },
        NameToken::Title,
    ]);
    let Operation::Members { name, .. } = &mut definition.tree.operation else {
        unreachable!()
    };
    name.separator.clear();
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    assert_eq!(
        views.open(&definition.identity).await.unwrap_err().code,
        weft_core::ErrorCode::InvalidArgument
    );
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn scalar_property_groups_report_capacity_instead_of_truncating_long_values() {
    boxed_fixture(scalar_capacity_fixture).await;
}

async fn scalar_capacity_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("scalar.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "scalar");
    boxed_fixture(|| initialize(&library)).await;
    library
        .apply(
            "long-scalar".into(),
            None,
            vec![item(
                "work",
                [(SOURCE_KEY.into(), serde_json::json!("s".repeat(249)))].into(),
                vec![WORK_TYPE.into()],
                "work",
            )],
        )
        .await
        .unwrap();
    let (registry, mut definition) = member_view(vec![NameToken::Title]);
    definition.tree = Node {
        id: "scalar".into(),
        operation: Operation::Group {
            key: Grouping::Property {
                source: DateSourceSelector::Unit,
                path: vec![SOURCE_KEY.into()],
            },
            direction: ItemSortDirection::Asc,
            next: Box::new(definition.tree),
        },
    };
    let views = Views::new(&library, registry, vec![definition.clone()]).unwrap();
    let plan = views.open(&definition.identity).await.unwrap();
    let result = boxed_fixture(|| {
        views.page(ViewPageRequest {
            view: definition.identity.clone(),
            directory: plan.root.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 1,
        })
    })
    .await
    .unwrap();
    assert_eq!(result.entries.len(), 1);
    let truncated = format!("{}…", "s".repeat(242));
    assert_eq!(result.entries[0].name, truncated);
    assert_eq!(result.entries[0].name.len(), 245);
    let hit = lookup(&views, &plan, plan.root.clone(), &truncated).await;
    assert_eq!(hit, result.entries[0]);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
