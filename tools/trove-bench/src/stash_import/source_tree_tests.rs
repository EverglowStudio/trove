use super::*;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, Assertion,
        FILE_TYPE, LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, WORK_ARTIFACT_RELATION,
        facts::{
            Facts, MediaFacts, MediaKind, MediaRole, PresentationFacts, SOURCE_PARENT_DIR,
            SOURCE_ROOT_ID, fact_properties,
        },
    },
    views::{CREATED_VIEW, ViewSpec},
};
use weft_core::{
    items::{ItemPropertyDefinition, ItemSchemaValueType, PROPERTY_SCHEMA_TYPE},
    service::Owner,
};

fn typed_item(temp: &str, types: &[&str], properties: ItemProperties) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|value| (*value).into()).collect(),
        title: temp.into(),
        properties,
        file: None,
    }
}

async fn seed(library: &Library) -> BTreeMap<String, String> {
    library.catalog().initialize().await.unwrap();
    let mut records = vec![typed_item(
        "snapshot-schema",
        &[PROPERTY_SCHEMA_TYPE],
        [(
            SCHEMA_DEFINITION_PROPERTY.into(),
            serde_json::to_value(ItemPropertyDefinition {
                name: metadata::SNAPSHOT.into(),
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One,
                ref_types: Vec::new(),
                value_index: true,
            })
            .unwrap(),
        )]
        .into(),
    )];
    for (work, snapshot) in [
        ("work-a", "snapshot-a"),
        ("work-a2", "snapshot-a"),
        ("work-b", "snapshot-b"),
    ] {
        records.push(typed_item(
            work,
            &[WORK_TYPE],
            [(metadata::SNAPSHOT.into(), json!(snapshot))].into(),
        ));
    }
    records.push(item(
        "metadata",
        "not a File or Work",
        ItemProperties::new(),
    ));
    // These are real File Items with synthetic hashes. No CAS is populated and
    // no assertion in this module claims that their bytes are readable.
    for (name, hash, media_type) in [
        ("file-a", "a1", "image/jpeg"),
        ("file-b", "b2", "image/jpeg"),
        ("archive", "c3", "application/zip"),
    ] {
        records.push(ItemMutation::Create {
            temp_id: name.into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: format!("canonical-{name}"),
            properties: ItemProperties::new(),
            file: Some(ItemFile {
                hash: hash.repeat(32),
                size: 1,
                media_type: media_type.into(),
            }),
        });
    }
    let receipt = library
        .apply("fixture".into(), None, records)
        .await
        .unwrap();
    metadata::check_receipt(&receipt).unwrap();
    receipt.created_items.into_iter().collect()
}

async fn query_ids(library: &Library, query: ItemQuery) -> BTreeSet<String> {
    let mut result = BTreeSet::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(query.clone(), after.clone(), 1)
            .await
            .unwrap();
        assert!(page.entries.len() <= 1);
        for entry in page.entries {
            assert!(result.insert(entry.item.id), "duplicate Item/assertion");
        }
        if !page.has_more {
            return result;
        }
        assert!(!page.through.is_empty());
        assert_ne!(page.through, after);
        after = page.through;
    }
}

async fn work_sources(library: &Library, work: &str) -> BTreeSet<String> {
    query_ids(
        library,
        ItemQuery {
            scope: ItemQueryScope::Children {
                parent: work.into(),
                relation: WORK_SOURCE.into(),
            },
            predicate: ItemPredicate::default(),
            order: Vec::new(),
        },
    )
    .await
}

async fn save(library: &Library, snapshot: &str) -> String {
    let views = library.view_store();
    metadata::check_receipt(&views.initialize().await.unwrap()).unwrap();
    let (definition, matching) = program(snapshot, snapshot).unwrap();
    let command = format!("save:{snapshot}");
    let spec = ViewSpec::for_mount(
        "source-tree",
        definition.clone(),
        matching.clone(),
        Vec::new(),
        true,
    );
    let first = views
        .create(command.clone(), None, spec.clone(), true)
        .await
        .unwrap();
    let repeated = views.create(command, None, spec, true).await.unwrap();
    metadata::check_receipt(&first).unwrap();
    metadata::check_receipt(&repeated).unwrap();
    assert!(repeated.receipt.duplicate);
    assert_eq!(first.created_items, repeated.created_items);
    let id = first.created_items[CREATED_VIEW].clone();
    let stored = views.get(id.clone()).await.unwrap();
    let mount = stored.spec.mount.as_ref().expect("source-tree mount spec");
    assert_eq!(mount.definition, definition);
    assert_eq!(mount.matching, matching);
    assert!(mount.publish);
    assert!(stored.enabled);
    id
}

// Read every namespace and path level with a one-entry page.
// Verify complete names through lookup rather than treating a page count as
// proof that the source graph is reachable.
async fn walk(library: &Library, id: &str) -> Vec<(DirectoryKey, ViewEntry)> {
    let views = library.view_store();
    let plan = views.open_mount(id.into()).await.unwrap();
    let mut pending = vec![plan.root.clone()];
    let mut visited = BTreeSet::new();
    let mut rows = Vec::new();
    while let Some(directory) = pending.pop() {
        assert!(visited.insert(serde_json::to_string(&directory).unwrap()));
        let mut names = BTreeSet::new();
        let mut cursors = BTreeSet::new();
        let mut after = String::new();
        loop {
            assert!(cursors.insert(after.clone()), "repeated page cursor");
            let page = views
                .page_mount(
                    id.into(),
                    ViewPageRequest {
                        view: plan.definition.identity.clone(),
                        directory: directory.clone(),
                        generation: Some(plan.generation.clone()),
                        after,
                        limit: 1,
                    },
                )
                .await
                .unwrap();
            assert_eq!(page.directory, directory);
            assert_eq!(page.generation, plan.generation);
            assert!(page.read_only);
            assert!(page.entries.len() <= 1);
            for entry in page.entries {
                assert!(names.insert(entry.name.clone()), "colliding source names");
                let lookup = ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: directory.clone(),
                    generation: plan.generation.clone(),
                    name: entry.name.clone(),
                };
                assert_eq!(
                    views
                        .lookup_mount(id.into(), lookup.clone())
                        .await
                        .unwrap()
                        .entry,
                    Some(entry.clone())
                );
                assert!(
                    views
                        .lookup_mount(
                            id.into(),
                            ViewLookupRequest {
                                name: format!("wrong-{}", entry.name),
                                ..lookup
                            },
                        )
                        .await
                        .unwrap()
                        .entry
                        .is_none()
                );
                if let ViewTarget::Directory { key } = &entry.target {
                    pending.push(key.clone());
                } else {
                    assert!(matches!(
                        &entry.identity,
                        EntryIdentity::SourceOccurrence { .. }
                            | EntryIdentity::LocationOccurrence { .. }
                    ));
                }
                rows.push((directory.clone(), entry));
            }
            if !page.has_more {
                break;
            }
            assert!(!page.through.is_empty());
            after = page.through;
        }
    }
    rows
}

fn leaves(rows: &[(DirectoryKey, ViewEntry)]) -> Vec<&ViewEntry> {
    rows.iter()
        .filter_map(|(_, entry)| matches!(&entry.target, ViewTarget::File { .. }).then_some(entry))
        .collect()
}

async fn one_child(library: &Library, parent: &str, relation: &str) -> ItemEntry {
    let mut page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: parent.into(),
                    relation: relation.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert!(!page.has_more);
    page.entries.remove(0)
}

// Build the fixture's file-label buckets from the source graph, independently
// of view pages and lookup. Its duplicate leaves share a complete parent path;
// namespace and serialized occurrence identity determine their ordinal.
async fn expected_occurrences(
    library: &Library,
    sources: &BTreeSet<String>,
) -> BTreeMap<String, (EntryIdentity, String)> {
    let mut expected = BTreeMap::new();
    let mut buckets: BTreeMap<(String, Vec<String>, String), BTreeMap<String, String>> =
        BTreeMap::new();
    for source in sources {
        let item = library.get(source.clone()).await.unwrap();
        let components = item.properties[SOURCE_REL_PATH]
            .as_str()
            .unwrap()
            .split('/')
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let namespace = one_child(library, source, SOURCE_VIEW).await.item.id;
        let path = one_child(library, source, SOURCE_PATH).await.item.id;
        let file = one_child(library, &path, PATH_FILE).await;
        let base = file_component(components.last().unwrap()).unwrap();
        let identity = EntryIdentity::SourceOccurrence {
            namespace: namespace.clone(),
            source: source.clone(),
            components: components.clone(),
            path,
            binding: file.edge.unwrap().id,
            file: file.item.id,
        };
        let bucket = buckets
            .entry((
                namespace,
                components[..components.len() - 1].to_vec(),
                base.clone(),
            ))
            .or_default();
        assert!(
            bucket
                .insert(serde_json::to_string(&identity).unwrap(), source.clone())
                .is_none()
        );
        expected.insert(source.clone(), (identity, base));
    }
    for ((_, _, base), bucket) in buckets {
        assert!(bucket.len() <= 128);
        for (index, source) in bucket.into_values().enumerate() {
            if index > 0 {
                let name = match base.rsplit_once('.') {
                    Some((stem, extension)) if !stem.is_empty() && !extension.is_empty() => {
                        format!("{stem} ({}).{extension}", index + 1)
                    }
                    _ => format!("{base} ({})", index + 1),
                };
                expected.get_mut(&source).unwrap().1 = name;
            }
        }
    }
    expected
}

#[tokio::test]
async fn stash_occurrences_preserve_coordinates_share_sources_and_survive_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("sources.sqlite").display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "source-tree");
    let ids = seed(&library).await;
    let records = [
        (101, "/data/alpha/same.jpg", "file-a"),
        // Full paths distinguish the same Stash ID and basename.
        (101, "/data/beta/same.jpg", "file-b"),
        // A distinct Stash ID at the same path remains its own occurrence.
        (102, "/data/alpha/same.jpg", "file-b"),
        (201, "/data/comic.zip/001.jpg", "file-a"),
        (202, "/data/comic.zip/002.jpg", "file-a"),
        (101, "data/alpha/same.jpg", "file-a"),
    ];
    for (source_id, path, file) in records {
        record_file(
            &library,
            "snapshot-a",
            &ids["work-a"],
            source_id,
            path,
            &ids[file],
        )
        .await
        .unwrap();
    }
    record_file(
        &library,
        "snapshot-b",
        &ids["work-b"],
        101,
        records[0].1,
        &ids["file-b"],
    )
    .await
    .unwrap();
    // The caller keeps the archive as a canonical File but records only its
    // declared image members in the source tree, never the ZIP original.
    library
        .apply(
            "archive-binding".into(),
            None,
            vec![
                typed_item("archive-artifact", &[ARTIFACT_TYPE], ItemProperties::new()),
                link(
                    "work-archive-artifact",
                    ItemRef::Id(ids["work-a"].clone()),
                    ItemRef::Temp("archive-artifact".into()),
                    WORK_ARTIFACT_RELATION,
                ),
                link(
                    "archive-representation",
                    ItemRef::Temp("archive-artifact".into()),
                    ItemRef::Id(ids["archive"].clone()),
                    ARTIFACT_FILE_RELATION,
                ),
            ],
        )
        .await
        .unwrap();
    let a_sources = work_sources(&library, &ids["work-a"]).await;
    let b_sources = work_sources(&library, &ids["work-b"]).await;
    assert_eq!(a_sources.len(), 6);
    assert_eq!(b_sources.len(), 1);
    assert!(a_sources.is_disjoint(&b_sources));
    let expected = expected_occurrences(&library, &a_sources).await;
    let view_a = save(&library, "snapshot-a").await;
    let view_b = save(&library, "snapshot-b").await;
    let before = walk(&library, &view_a).await;
    assert_eq!(leaves(&before).len(), 6);

    for (source_id, path, file) in records {
        record_file(
            &library,
            "snapshot-a",
            &ids["work-a"],
            source_id,
            path,
            &ids[file],
        )
        .await
        .unwrap();
    }
    for _ in 0..2 {
        record_file(
            &library,
            "snapshot-a",
            &ids["work-a2"],
            101,
            records[0].1,
            &ids["file-a"],
        )
        .await
        .unwrap();
    }
    let shared = work_sources(&library, &ids["work-a2"]).await;
    assert_eq!(shared.len(), 1);
    assert!(shared.is_subset(&a_sources));
    assert_eq!(work_sources(&library, &ids["work-a"]).await, a_sources);
    assert_eq!(walk(&library, &view_a).await, before);

    let mut actual = BTreeSet::new();
    let mut namespaces = BTreeMap::new();
    let mut zip_pages = BTreeSet::new();
    for entry in leaves(&before) {
        let EntryIdentity::SourceOccurrence {
            namespace,
            source,
            components,
            file,
            ..
        } = &entry.identity
        else {
            panic!("expected a source occurrence");
        };
        assert!(a_sources.contains(source));
        let source_item = library.get(source.clone()).await.unwrap();
        assert_eq!(source_item.summary.kind, ItemContentKind::Metadata);
        assert!(source_item.summary.types.is_empty());
        assert_eq!(
            source_item.properties[metadata::SNAPSHOT],
            json!("snapshot-a")
        );
        assert_eq!(source_item.properties[SOURCE_PROVIDER], json!("stash"));
        let (source_id, declared): (i64, String) =
            serde_json::from_str(source_item.properties[SOURCE_KEY].as_str().unwrap()).unwrap();
        let relative = declared.strip_prefix('/').unwrap_or(&declared);
        assert_eq!(components.join("/"), relative);
        assert_eq!(source_item.properties[SOURCE_REL_PATH], json!(relative));
        let dirs: Vec<_> = components[..components.len() - 1].to_vec();
        assert_eq!(source_item.properties[SOURCE_DIR_COMPONENTS], json!(dirs));
        assert_eq!(entry.identity, expected[source].0);
        assert_eq!(entry.name, expected[source].1);
        let root = if declared.starts_with('/') {
            "/"
        } else {
            "relative"
        };
        let namespace_item = library.get(namespace.clone()).await.unwrap();
        assert_eq!(namespace_item.summary.title, format!("Stash {root}"));
        assert_eq!(namespace_item.properties[SOURCE_KEY], json!(root));
        assert_eq!(
            namespace_item.properties[metadata::SNAPSHOT],
            json!("snapshot-a")
        );
        if let Some(previous) = namespaces.insert(root, namespace.clone()) {
            assert_eq!(previous, *namespace);
        }
        let ViewTarget::File { item } = &entry.target else {
            unreachable!()
        };
        assert_eq!(&item.id, file);
        assert_eq!(item.kind, ItemContentKind::File);
        assert!(item.file.is_some());
        assert_ne!(file, &ids["archive"]);
        if components[1] == "comic.zip" {
            assert_eq!(file, &ids["file-a"]);
            zip_pages.insert(components[2].clone());
        }
        assert!(actual.insert((source_id, declared, file.clone())));
    }
    assert_eq!(
        actual,
        records
            .into_iter()
            .map(|(id, path, file)| (id, path.into(), ids[file].clone()))
            .collect()
    );
    assert_eq!(
        zip_pages,
        BTreeSet::from(["001.jpg".into(), "002.jpg".into()])
    );
    assert_eq!(namespaces.len(), 2);
    assert_ne!(namespaces["/"], namespaces["relative"]);
    assert!(before.iter().any(|(_, entry)| matches!(&entry.target,
        ViewTarget::Directory { key } if key.groups.iter().any(|group| matches!(&group.value,
            GroupValue::SourcePath { components, .. } if components == &vec!["data".to_string(), "comic.zip".to_string()])))));
    let other = walk(&library, &view_b).await;
    assert_eq!(leaves(&other).len(), 1);
    assert!(
        matches!(&leaves(&other)[0].identity, EntryIdentity::SourceOccurrence { source, namespace, file, .. }
        if b_sources.contains(source) && namespace != &namespaces["/"] && file == &ids["file-b"])
    );

    // Even a cross-snapshot assertion cannot borrow another Source's path.
    library
        .apply(
            "cross-snapshot-source".into(),
            None,
            vec![link(
                "source",
                ItemRef::Id(ids["work-a"].clone()),
                ItemRef::Id(b_sources.iter().next().unwrap().clone()),
                WORK_SOURCE,
            )],
        )
        .await
        .unwrap();
    assert_eq!(walk(&library, &view_a).await, before);

    drop(library);
    owner.close().await.unwrap();
    drop(owner);
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "source-tree");
    assert_eq!(save(&library, "snapshot-a").await, view_a);
    record_file(
        &library,
        "snapshot-a",
        &ids["work-a2"],
        101,
        records[0].1,
        &ids["file-a"],
    )
    .await
    .unwrap();
    assert_eq!(work_sources(&library, &ids["work-a2"]).await, shared);
    assert_eq!(walk(&library, &view_a).await, before);
    assert_eq!(walk(&library, &view_b).await, other);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn rejected_coordinates_and_file_replays_leave_the_graph_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("reject.sqlite").display()
    ))
    .await
    .unwrap();
    let library = Library::local(owner.clone(), "source-tree");
    let ids = seed(&library).await;
    let large_snapshot = "s".repeat(1025);
    let large_path = format!("{}/page.jpg", "d".repeat(MAX_ITEM_PROPERTIES_BYTES));
    let nil = uuid::Uuid::nil().to_string();
    let compact = ids["work-a"].replace('-', "");
    let invalid = [
        (
            "",
            &ids["work-a"],
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_identity",
        ),
        (
            large_snapshot.as_str(),
            &ids["work-a"],
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_identity",
        ),
        (
            "bad\0snapshot",
            &ids["work-a"],
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_identity",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            0,
            "file.jpg",
            &ids["file-a"],
            "source_tree_identity",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            -1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_identity",
        ),
        (
            "snapshot-a",
            &compact,
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_identity",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            1,
            "file.jpg",
            &compact,
            "source_tree_identity",
        ),
        (
            "snapshot-a",
            &nil,
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_work",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            1,
            "file.jpg",
            &nil,
            "source_tree_file",
        ),
        (
            "snapshot-a",
            &ids["work-b"],
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_work",
        ),
        (
            "snapshot-a",
            &ids["metadata"],
            1,
            "file.jpg",
            &ids["file-a"],
            "source_tree_work",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            1,
            "file.jpg",
            &ids["metadata"],
            "source_tree_file",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            1,
            "//data/file.jpg",
            &ids["file-a"],
            "source_tree_path",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            1,
            "data/../file.jpg",
            &ids["file-a"],
            "source_tree_path",
        ),
        (
            "snapshot-a",
            &ids["work-a"],
            1,
            large_path.as_str(),
            &ids["file-a"],
            "source_tree_properties",
        ),
    ];
    // Invalid calls must not even install the source-tree schema.
    let pristine = library.state().await.unwrap();
    for (snapshot, work, source_id, path, file, failure) in invalid {
        assert_eq!(
            record_file(&library, snapshot, work, source_id, path, file).await,
            Err(Failure(failure))
        );
        assert_eq!(library.state().await.unwrap(), pristine);
    }
    initialize(&library).await.unwrap();
    let saved = save(&library, "snapshot-a").await;
    let empty = walk(&library, &saved).await;
    assert!(
        empty.is_empty(),
        "empty source trees have no wrapper branches"
    );
    assert!(leaves(&empty).is_empty());
    record_file(
        &library,
        "snapshot-a",
        &ids["work-a"],
        1,
        "/file.jpg",
        &ids["file-a"],
    )
    .await
    .unwrap();
    let before = walk(&library, &saved).await;
    let sources = work_sources(&library, &ids["work-a"]).await;
    let state = library.state().await.unwrap();
    assert_eq!(
        record_file(
            &library,
            "snapshot-a",
            &ids["work-a"],
            1,
            "/file.jpg",
            &ids["file-b"]
        )
        .await,
        Err(Failure("source_tree_record"))
    );
    assert_eq!(library.state().await.unwrap(), state);
    assert_eq!(work_sources(&library, &ids["work-a"]).await, sources);
    assert_eq!(walk(&library, &saved).await, before);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn saved_program_reads_native_and_stash_leaves_without_creator_groups() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("mixed.sqlite").display()
    ))
    .await
    .unwrap();
    let library = Library::local(owner.clone(), "source-tree");
    let ids = seed(&library).await;
    let mut records = vec![typed_item("creator", &[AUTHOR_TYPE], ItemProperties::new())];
    for provider in ["source-a", "source-b"] {
        let rel_path = format!("{provider}/original/same.jpg");
        let parent_dir = format!("{provider}/original");
        records.push(typed_item(
            &format!("{provider}-work"),
            &[WORK_TYPE],
            [(SOURCE_PROVIDER.into(), json!(provider))].into(),
        ));
        records.push(typed_item(
            &format!("{provider}-artifact"),
            &[ARTIFACT_TYPE],
            [(SOURCE_PROVIDER.into(), json!(provider))].into(),
        ));
        records.push(typed_item(
            &format!("{provider}-location"),
            &[SOURCE_LOCATION_TYPE],
            [
                (SOURCE_PROVIDER.into(), json!(provider)),
                (SOURCE_ROOT_ID.into(), json!(provider)),
                (SOURCE_PARENT_DIR.into(), json!(parent_dir)),
                (SOURCE_REL_PATH.into(), json!(rel_path)),
                (SOURCE_DIR_COMPONENTS.into(), json!([provider, "original"])),
            ]
            .into(),
        ));
    }
    let native = library
        .apply("native-records".into(), None, records)
        .await
        .unwrap()
        .created_items;
    let mut links = Vec::new();
    let rep_props = fact_properties(&Facts {
        media: Some(MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: None,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some("same.jpg".into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    for provider in ["source-a", "source-b"] {
        links.push(link(
            &format!("{provider}-has-artifact"),
            ItemRef::Id(native[&format!("{provider}-work")].clone()),
            ItemRef::Id(native[&format!("{provider}-artifact")].clone()),
            WORK_ARTIFACT_RELATION,
        ));
        links.push(link(
            &format!("{provider}-located-at"),
            ItemRef::Id(native[&format!("{provider}-artifact")].clone()),
            ItemRef::Id(native[&format!("{provider}-location")].clone()),
            LOCATED_AT_RELATION,
        ));
        links.push(ItemMutation::Link {
            temp_id: format!("{provider}-file"),
            parent: ItemRef::Id(native[&format!("{provider}-artifact")].clone()),
            child: ItemRef::Id(ids["file-a"].clone()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: "same.jpg".into(),
            order: ItemOrderTarget::End,
            properties: rep_props.clone(),
        });
        library
            .catalog()
            .link(
                format!("creator:{provider}"),
                AUTHORED_RELATION.into(),
                native["creator"].clone(),
                native[&format!("{provider}-work")].clone(),
                Assertion {
                    source: "fixture".into(),
                    confirmed: true,
                    role: Some("creator".into()),
                    properties: ItemProperties::new(),
                },
            )
            .await
            .unwrap();
    }
    library
        .apply("native-links".into(), None, links)
        .await
        .unwrap();
    record_file(
        &library,
        "snapshot-a",
        &ids["work-a"],
        1,
        "/original/same.jpg",
        &ids["file-b"],
    )
    .await
    .unwrap();
    let (stash_definition, stash_matching) = program("mixed-stash", "snapshot-a").unwrap();
    assert_eq!(stash_matching.result_unit, ResultUnit::Artifact);
    assert_eq!(
        query_ids(&library, stash_matching.query.clone()).await,
        [ids["work-a"].clone(), ids["work-a2"].clone()].into()
    );
    let (file_definition, file_matching) = location_program("mixed-files", "snapshot-a").unwrap();
    assert_eq!(file_matching.result_unit, ResultUnit::Work);
    assert!(matches!(
        &file_definition.tree.operation,
        Operation::LocationTree { .. }
    ));
    let views = library.view_store();
    views.initialize().await.unwrap();
    let mut rows = Vec::new();
    for (key, definition, matching) in [
        ("stash-tree", stash_definition, stash_matching),
        ("file-tree", file_definition, file_matching),
    ] {
        let spec = ViewSpec::for_mount(key, definition, matching, Vec::new(), true);
        let receipt = views
            .create(key.into(), None, spec, true)
            .await
            .unwrap();
        rows.extend(walk(&library, &receipt.created_items[CREATED_VIEW]).await);
    }
    let files = leaves(&rows);
    assert_eq!(
        files.len(),
        3,
        "separate programs retain every proven source leaf"
    );
    let mut actual = BTreeSet::new();
    for entry in files {
        match &entry.identity {
            EntryIdentity::SourceOccurrence {
                source,
                file,
                components,
                ..
            } => {
                assert_eq!(
                    components,
                    &vec!["original".to_string(), "same.jpg".to_string()]
                );
                let source_item = library.get(source.clone()).await.unwrap();
                let provider = source_item.properties[SOURCE_PROVIDER].as_str().unwrap();
                assert_eq!(provider, "stash");
                assert_eq!(file, &ids["file-b"]);
                assert!(actual.insert(provider.to_owned()));
            }
            EntryIdentity::LocationOccurrence {
                work,
                artifact,
                location,
                file,
                root_id,
                components,
                ..
            } => {
                let provider = root_id.as_deref().unwrap();
                assert_eq!(work, &native[&format!("{provider}-work")]);
                assert_eq!(artifact, &native[&format!("{provider}-artifact")]);
                assert_eq!(location, &native[&format!("{provider}-location")]);
                assert_eq!(file, &ids["file-a"]);
                assert_eq!(
                    components,
                    &vec![
                        provider.to_string(),
                        "original".to_string(),
                        "same.jpg".to_string(),
                    ]
                );
                assert!(actual.insert(provider.to_owned()));
            }
            other => panic!("unexpected entry identity: {other:?}"),
        }
    }
    assert_eq!(
        actual,
        ["source-a".into(), "source-b".into(), "stash".into()].into()
    );
    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn coordinates_preserve_raw_components_and_reject_invalid_boundaries() {
    for (declared, root, relative) in [
        ("/data/comic.zip/001.jpg", "/", "data/comic.zip/001.jpg"),
        (
            "data/comic.zip/001.jpg",
            "relative",
            "data/comic.zip/001.jpg",
        ),
        ("/leaf.jpg", "/", "leaf.jpg"),
        ("leaf.jpg", "relative", "leaf.jpg"),
        ("/ Cafe\u{301} /a\\b.jpg", "/", " Cafe\u{301} /a\\b.jpg"),
    ] {
        assert_eq!(coordinate(declared), Ok((root, relative)));
    }
    for invalid in [
        "",
        "/",
        "//leaf.jpg",
        ".",
        "..",
        "/.",
        "/..",
        "a/",
        "a//b",
        "a/./b",
        "a/../b",
        "a/\0b",
    ] {
        assert_eq!(
            coordinate(invalid),
            Err(Failure("source_tree_path")),
            "{invalid:?}"
        );
    }
    let deepest = vec!["a"; 256].join("/");
    assert_eq!(coordinate(&deepest), Ok(("relative", deepest.as_str())));
    assert_eq!(
        coordinate(&format!("a/{deepest}")),
        Err(Failure("source_tree_path"))
    );
    let longest_leaf = "x".repeat(MAX_ITEM_TITLE_BYTES);
    assert!(coordinate(&longest_leaf).is_ok());
    assert_eq!(
        coordinate(&format!("{longest_leaf}x")),
        Err(Failure("source_tree_path"))
    );
    let multibyte_leaf = "é".repeat(MAX_ITEM_TITLE_BYTES / 2 + 1);
    assert_eq!(
        coordinate(&multibyte_leaf),
        Err(Failure("source_tree_path"))
    );
}
