use super::*;
use serde_json::json;
use weft_core::service::Owner;

const PROVIDER: &str = "trove.fixture";
const URL: &str = "https://fixture.invalid/work/1";

fn key(namespace: &str, id: &str) -> String {
    ExternalId {
        namespace: namespace.into(),
        value: id.into(),
    }
    .key()
    .unwrap()
}

fn metadata(id: &str, ty: &str, properties: ItemProperties) -> ItemMutation {
    ItemMutation::Create {
        temp_id: id.into(),
        kind: ItemContentKind::Metadata,
        types: vec![ty.into()],
        title: id.into(),
        properties,
        file: None,
    }
}

fn work(id: &str) -> ItemMutation {
    metadata(
        id,
        WORK_TYPE,
        [(EXTERNAL_ID_PROPERTY.into(), key(PROVIDER, id).into())].into(),
    )
}

fn file() -> ItemMutation {
    ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: "fixture.bin".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "ab".repeat(32),
            size: 1,
            media_type: "application/octet-stream".into(),
        }),
    }
}

fn edge(relation: &str, parent: &str, child: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: format!("{parent}-{child}"),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        order: ItemOrderTarget::End,
        properties: ItemProperties::new(),
    }
}

fn artifact(work: &str, id: &str, role: &str, media: &str) -> [ItemMutation; 3] {
    [
        metadata(
            id,
            ARTIFACT_TYPE,
            [
                (MEDIA_ROLE.into(), role.into()),
                (PRESENTATION_FACTS.into(), json!({"provider_file_id":media})),
            ]
            .into(),
        ),
        edge(WORK_ARTIFACT_RELATION, work, id),
        edge(ARTIFACT_FILE_RELATION, id, "file"),
    ]
}

fn owned_artifact(work: &str, id: &str, provider_work_id: &str, media: &str) -> [ItemMutation; 3] {
    let mut mutations = artifact(work, id, "primary", media);
    let ItemMutation::Create { properties, .. } = &mut mutations[0] else {
        unreachable!()
    };
    properties.get_mut(PRESENTATION_FACTS).unwrap()["provider_work_id"] = provider_work_id.into();
    mutations
}

fn probe(work: &str, media: &[&str]) -> ImportProbe {
    ImportProbe {
        work_id: Some(work.into()),
        source_url: None,
        media_ids: media.iter().map(|id| id.to_string()).collect(),
    }
}

fn found(imported: bool, media: &[usize]) -> ImportMatch {
    ImportMatch {
        imported,
        media: media.to_vec(),
    }
}

#[tokio::test]
async fn exact_work_queries_require_live_primary_files_across_a_full_batch() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "import-status");
    library.catalog().initialize().await.unwrap();
    let mut mutations = vec![
        file(),
        work("registered"),
        work("cover"),
        work("gone"),
        work("live"),
        metadata(
            "source",
            WORK_TYPE,
            [
                (SOURCE_KEY.into(), key(PROVIDER, "key-only").into()),
                (SOURCE_URL.into(), URL.into()),
                (SOURCE_PROVIDER.into(), "fixture".into()),
            ]
            .into(),
        ),
    ];
    for (work, id, role) in [
        ("cover", "poster", "cover"),
        ("gone", "removed", "primary"),
        ("live", "clip", "primary"),
        ("source", "src", "primary"),
    ] {
        mutations.extend(artifact(work, id, role, id));
    }
    let created = library
        .apply("setup".into(), None, mutations)
        .await
        .unwrap();
    library
        .apply(
            "remove".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: created.created_edges["removed-file"].clone(),
            }],
        )
        .await
        .unwrap();
    let mut probes: Vec<_> = (0..32)
        .map(|i| probe(&format!("missing-{i}"), &[]))
        .collect();
    probes[0] = probe("live", &[]);
    probes[1] = probe("cover", &[]);
    probes[2] = probe("registered", &[]);
    probes[3] = probe("gone", &[]);
    probes[16] = probe("key-only", &[]);
    probes[17].source_url = Some(URL.into());
    probes[18] = ImportProbe {
        work_id: None,
        source_url: Some(URL.into()),
        media_ids: vec![],
    };
    probes[19] = ImportProbe {
        work_id: None,
        source_url: Some(format!("{URL}/")),
        media_ids: vec![],
    };
    probes[31] = probes[0].clone();
    let state = library.state().await.unwrap();
    let results = query(&library, PROVIDER, &probes).await.unwrap();
    assert_eq!(results.len(), probes.len());
    for (index, result) in results.iter().enumerate() {
        assert_eq!(
            result,
            &found(matches!(index, 0 | 16 | 18 | 31), &[]),
            "{index}"
        );
    }
    assert!(
        query(&library, "trove.other", &probes)
            .await
            .unwrap()
            .iter()
            .all(|item| !item.imported)
    );
    assert_eq!(library.state().await.unwrap(), state);
    library
        .apply(
            "delete".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(created.created_items["file"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        query(&library, PROVIDER, &probes[..1]).await.unwrap(),
        [found(false, &[])]
    );
    library.client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn media_witnesses_preserve_indexes_and_never_cross_work_boundaries() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "media-status");
    library.catalog().initialize().await.unwrap();
    let page = capture_id("page", "fixture", "post:42");
    let media = capture_id("media", &page, "file:7");
    let mut mutations = vec![
        file(),
        work("one"),
        work("two"),
        metadata(
            "capture",
            WORK_TYPE,
            [(
                EXTERNAL_ID_PROPERTY.into(),
                key(BROWSER_PUBLICATION_PROVIDER, &page).into(),
            )]
            .into(),
        ),
    ];
    mutations.extend(owned_artifact("one", "p1", "one", "one:page:1"));
    mutations.extend(artifact("one", "p2", "primary", "short-id"));
    mutations.extend(artifact("one", "poster", "cover", "cover-id"));
    mutations.extend(artifact("two", "p3", "primary", "other-id"));
    mutations.extend(owned_artifact("capture", "captured", &page, &media));
    let created = library
        .apply("setup".into(), None, mutations)
        .await
        .unwrap();
    let mut first = probe(
        "one",
        &[
            "other-id",
            "one:page:1",
            "short-id",
            "cover-id",
            "two:page:1",
            "page:1",
        ],
    );
    first.media_ids.resize(127, "absent".into());
    first.media_ids.push("short-id".into());
    let probes = [
        first,
        probe("two", &["one:page:1", "short-id", "other-id"]),
        probe("post:42", &["file:8", "file:7"]),
        probe("one", &["missing"]),
    ];
    assert_eq!(
        query(&library, PROVIDER, &probes).await.unwrap(),
        [
            found(true, &[1, 2, 5, 127]),
            found(true, &[2]),
            found(true, &[1]),
            found(true, &[])
        ],
    );
    let version = ItemReadVersion::from(&library.state().await.unwrap());
    library
        .apply(
            "unlink".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: created.created_edges["one-p2"].clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        query(&library, PROVIDER, &probes[..1]).await.unwrap(),
        [found(true, &[1, 5])]
    );
    let one = created.created_items["one"].clone();
    let stale = read_details(
        &library,
        &version,
        vec![one.clone()],
        &WorkProbes::from([(
            one,
            MatchedWork {
                probes: vec![0],
                ..Default::default()
            },
        )]),
        &mut [Evidence::default()],
        MAX_PAGES,
    )
    .await
    .unwrap_err();
    assert_eq!(stale.code, weft_core::ErrorCode::Aborted);
    assert_eq!(
        query(&library, "trove.other", &probes[2..3]).await.unwrap(),
        [found(false, &[])]
    );
    library.client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn a_duplicate_on_the_next_work_page_can_supply_the_only_live_file() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "paged-status");
    library.catalog().initialize().await.unwrap();
    let records = (0..=MAX_ITEM_PAGE)
        .map(|i| {
            metadata(
                &format!("duplicate-{i}"),
                WORK_TYPE,
                [(
                    EXTERNAL_ID_PROPERTY.into(),
                    key(PROVIDER, "duplicate").into(),
                )]
                .into(),
            )
        })
        .collect();
    let created = library
        .apply("duplicates".into(), None, records)
        .await
        .unwrap();
    // The default Item page order is ascending UUID.
    let last = created.created_items.values().max().unwrap().clone();
    let [item, mut link, representation] = artifact("last", "art", "primary", "file-id");
    let ItemMutation::Link { parent, .. } = &mut link else {
        unreachable!()
    };
    *parent = ItemRef::Id(last);
    library
        .apply(
            "represent".into(),
            None,
            vec![file(), item, link, representation],
        )
        .await
        .unwrap();
    assert_eq!(
        query(&library, PROVIDER, &[probe("duplicate", &[])])
            .await
            .unwrap(),
        [found(true, &[])]
    );
    library.client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn a_shared_artifact_only_confirms_media_for_its_stated_work() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "shared-media");
    library.catalog().initialize().await.unwrap();
    let mut mutations = vec![
        file(),
        work("one"),
        metadata(
            "two",
            WORK_TYPE,
            [
                (SOURCE_KEY.into(), key(PROVIDER, "two").into()),
                (SOURCE_URL.into(), URL.into()),
                (SOURCE_PROVIDER.into(), "fixture".into()),
            ]
            .into(),
        ),
    ];
    mutations.extend(owned_artifact("one", "shared", "one", "page:1"));
    mutations.push(edge(WORK_ARTIFACT_RELATION, "two", "shared"));
    // A representation can carry the same ownership fact independently.
    mutations.push(work("three"));
    let mut binding = artifact("three", "bound", "primary", "page:1");
    let ItemMutation::Link { properties, .. } = &mut binding[2] else {
        unreachable!()
    };
    properties.insert(PRESENTATION_FACTS.into(), json!({"provider_work_id":"one"}));
    mutations.extend(binding);
    library
        .apply("shared".into(), None, mutations)
        .await
        .unwrap();

    let probes = [
        probe("one", &["page:1", "one:page:1"]),
        probe("two", &["page:1", "two:page:1"]),
        probe("three", &["page:1"]),
        ImportProbe {
            work_id: None,
            source_url: Some(URL.into()),
            media_ids: vec!["page:1".into()],
        },
    ];
    assert_eq!(
        query(&library, PROVIDER, &probes).await.unwrap(),
        [
            found(true, &[0, 1]),
            found(true, &[]),
            found(true, &[]),
            found(true, &[])
        ]
    );
    assert_eq!(
        query(&library, PROVIDER, &probes[1..2]).await.unwrap(),
        [found(true, &[])]
    );
    library.client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn a_complete_match_can_stop_before_the_last_representation_page() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "large-detail");
    library.catalog().initialize().await.unwrap();
    let mut mutations = vec![file(), work("one")];
    mutations.extend(owned_artifact("one", "art", "one", "page:1"));
    // Each assertion has a different edge UUID. Every page proves the same media ID.
    for n in 0..MAX_ITEM_PAGE {
        let mut another = edge(ARTIFACT_FILE_RELATION, "art", "file");
        let ItemMutation::Link { temp_id, .. } = &mut another else {
            unreachable!()
        };
        *temp_id = format!("representation-{n}");
        mutations.push(another);
    }
    library
        .apply("large".into(), None, mutations)
        .await
        .unwrap();
    let probe = probe("one", &["one:page:1", "page:1", "page:1"]);
    let key = WorkKey::new(&probe, PROVIDER, "fixture").unwrap();
    let (works, version) = find_works(&library, "fixture", &[key]).await.unwrap();
    let version = version.unwrap();
    let ids: Vec<_> = works.keys().cloned().collect();
    let mut evidence = [Evidence::new(&probe, "fixture")];
    read_details(&library, &version, ids.clone(), &works, &mut evidence, 1)
        .await
        .unwrap();
    assert!(evidence[0].complete());
    let mut incomplete = probe;
    incomplete.media_ids.push("page:2".into());
    let mut evidence = [Evidence::new(&incomplete, "fixture")];
    let error = read_details(&library, &version, ids, &works, &mut evidence, 1)
        .await
        .unwrap_err();
    assert_eq!(error.code, weft_core::ErrorCode::ResourceExhausted);
    library.client.close().await;
    owner.close().await.unwrap();
}
