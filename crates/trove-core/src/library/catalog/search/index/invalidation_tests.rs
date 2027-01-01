use super::*;
use crate::library::{
    Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, FILE_TYPE, PERSON_IDENTITY_RELATION,
        PERSON_TYPE, PUBLIC_IDENTITY_TYPE, WORK_ARTIFACT_RELATION, WORK_TYPE,
        search::{SearchPage, SearchRequest},
    },
};
use weft_core::service::Owner;

const SIBLINGS: usize = INPUT_BATCH + 1;

fn item(id: &str, ty: &str, title: &str, number: usize) -> ItemMutation {
    let file = (ty == FILE_TYPE).then(|| ItemFile {
        hash: format!("{number:064x}"),
        size: 1,
        media_type: "application/octet-stream".into(),
    });
    let mut types = vec![ty.into()];
    if matches!(ty, PERSON_TYPE | PUBLIC_IDENTITY_TYPE) {
        types.push(AUTHOR_TYPE.into());
    }
    ItemMutation::Create {
        temp_id: id.into(),
        kind: if file.is_some() {
            ItemContentKind::File
        } else {
            ItemContentKind::Metadata
        },
        types,
        title: title.into(),
        properties: Default::default(),
        file,
    }
}

fn link(relation: &str, parent: ItemRef, child: ItemRef, name: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent,
        child,
        relation: relation.into(),
        name: name.into(),
        types: Vec::new(),
        order: ItemOrderTarget::End,
        properties: Default::default(),
    }
}

fn temp(id: &str) -> ItemRef {
    ItemRef::Temp(id.into())
}

async fn apply(library: &Library, mutations: Vec<ItemMutation>) -> ItemMutationResult {
    library
        .apply(uuid::Uuid::now_v7().to_string(), None, mutations)
        .await
        .unwrap()
}

async fn search(library: &Library, text: &str) -> SearchPage {
    library
        .catalog()
        .search(SearchRequest {
            text: text.into(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            after: String::new(),
            limit: MAX_ITEM_PAGE,
        })
        .await
        .unwrap()
}

async fn rows(library: &Library) -> BTreeMap<String, i64> {
    let space = library.space();
    library
        .local_owner()
        .unwrap()
        .storage(move |store| {
            Box::pin(async move {
                let query = Query::select()
                    .column("item_id")
                    .expr_as(Expr::col("rowid"), "document_row")
                    .from(DOCUMENT)
                    .and_where(Expr::col("workspace").eq(space.workspace_id))
                    .to_owned();
                let rows = db!(store.connection().query_all(&query)).map_err(database_error)?;
                Ok(rows
                    .iter()
                    .map(|row| {
                        (
                            row.try_get::<String>("", "item_id").unwrap(),
                            row.try_get::<i64>("", "document_row").unwrap(),
                        )
                    })
                    .collect())
            })
        })
        .await
        .unwrap()
}

async fn baseline(library: &Library) -> (ItemReadVersion, BTreeMap<String, i64>) {
    library.catalog().rebuild_search().await.unwrap();
    // Keep a higher SQLite rowid live so delete + insert cannot reuse sibling rowids.
    apply(library, vec![item("anchor", WORK_TYPE, "Anchor", 0)]).await;
    let version = search(library, "Anchor").await.version;
    (version, rows(library).await)
}

async fn delta(library: &Library, from: ItemReadVersion) -> Box<ItemChangeSummary> {
    let space = library.space();
    library
        .local_owner()
        .unwrap()
        .storage(move |store| {
            Box::pin(async move {
                let latest = version(store, &space).await?;
                let page = store
                    .item_change_summary_page(&space, &from, &latest)
                    .await
                    .map_err(item_error)?
                    .unwrap();
                assert_eq!(page.through, latest);
                assert!(!page.summary.existing_edges_changed && !page.summary.edge_reparented);
                Ok(page.summary)
            })
        })
        .await
        .unwrap()
}

fn rewritten(
    seed: &ItemMutationResult,
    before: &BTreeMap<String, i64>,
    after: &BTreeMap<String, i64>,
) -> usize {
    (0..SIBLINGS)
        .filter(|i| {
            let id = &seed.created_items[&format!("sibling{i}")];
            before[id] != after[id]
        })
        .count()
}

#[tokio::test]
async fn directory_append_preserves_siblings() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner, "directory-append");
    library.catalog().initialize().await.unwrap();
    let mut mutations = vec![
        item("root", DIRECTORY_TYPE, "Root", 0),
        item("folder", DIRECTORY_TYPE, "Folder", 0),
        item("other", DIRECTORY_TYPE, "Other", 0),
        link(DIRECTORY_RELATION, temp("root"), temp("folder"), "Alpine"),
        link(DIRECTORY_RELATION, temp("root"), temp("other"), "Desert"),
    ];
    for i in 0..SIBLINGS {
        let id = format!("sibling{i}");
        mutations.push(item(&id, FILE_TYPE, &id, i + 1));
        mutations.push(link(
            DIRECTORY_RELATION,
            temp("folder"),
            temp(&id),
            &format!("old{i}"),
        ));
    }
    let seed = apply(&library, mutations).await;
    let (from, before) = baseline(&library).await;
    let folder = seed.created_items["folder"].clone();
    let added = apply(
        &library,
        vec![
            item("file", FILE_TYPE, "Canonical", 999),
            link(
                DIRECTORY_RELATION,
                ItemRef::Id(folder.clone()),
                temp("file"),
                "Quartz.bin",
            ),
        ],
    )
    .await;
    let file = &added.created_items["file"];
    let summary = delta(&library, from).await;
    assert_eq!(summary.added_edges.len(), 1);
    assert_eq!(
        summary.edge_endpoint_ids,
        [folder.clone(), file.clone()].into()
    );
    assert!(!summary.touched_item_ids.contains(&folder));
    let page = search(&library, "Alpine/Quartz.bin").await;
    assert_eq!(page.total, 1);
    assert_eq!(&page.hits[0].item_id, file);
    assert_eq!(page.hits[0].title, "Quartz.bin");
    let count = rewritten(&seed, &before, &rows(&library).await);
    library.catalog().rebuild_search().await.unwrap();
    assert_eq!(search(&library, "Alpine/Quartz.bin").await, page);

    apply(
        &library,
        vec![ItemMutation::SetEdgeName {
            edge_id: seed.created_edges["Alpine"].clone(),
            name: "Ocean".into(),
        }],
    )
    .await;
    assert_eq!(search(&library, "Alpine/Quartz.bin").await.total, 0);
    assert_eq!(search(&library, "Ocean/Quartz.bin").await.total, 1);
    apply(
        &library,
        vec![ItemMutation::MoveEdge {
            edge_id: added.created_edges["Quartz.bin"].clone(),
            parent: ItemRef::Id(seed.created_items["other"].clone()),
            order: ItemOrderTarget::End,
        }],
    )
    .await;
    assert_eq!(search(&library, "Ocean/Quartz.bin").await.total, 0);
    assert_eq!(search(&library, "Desert/Quartz.bin").await.total, 1);
    apply(
        &library,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(file.clone()),
        }],
    )
    .await;
    assert_eq!(search(&library, "Quartz.bin").await.total, 0);
    assert_eq!(count, 0, "rewritten directory siblings");
}

#[tokio::test]
async fn attaching_an_existing_subtree_also_updates_its_old_children() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner, "attach-subtree");
    library.catalog().initialize().await.unwrap();
    let seed = apply(
        &library,
        vec![
            item("root", DIRECTORY_TYPE, "Root", 0),
            item("folder", DIRECTORY_TYPE, "Folder", 0),
            item("old", FILE_TYPE, "Original", 1),
            item("new", FILE_TYPE, "Additional", 2),
            link(
                DIRECTORY_RELATION,
                temp("folder"),
                temp("old"),
                "TreeBirch.bin",
            ),
        ],
    )
    .await;
    let from = library.catalog().rebuild_search().await.unwrap();
    let id = |name: &str| ItemRef::Id(seed.created_items[name].clone());
    apply(
        &library,
        vec![
            link(DIRECTORY_RELATION, id("root"), id("folder"), "Forest"),
            link(DIRECTORY_RELATION, id("folder"), id("new"), "TreeMaple.bin"),
        ],
    )
    .await;
    let summary = delta(&library, from).await;
    assert_eq!(summary.added_edges.len(), 2);
    let page = search(&library, "Forest/Tree").await;
    assert_eq!(page.total, 2);
    for name in ["old", "new"] {
        assert!(
            page.hits
                .iter()
                .any(|hit| hit.item_id == seed.created_items[name])
        );
    }
    library.catalog().rebuild_search().await.unwrap();
    assert_eq!(search(&library, "Forest/Tree").await, page);
}

async fn check_first_identity_title(append: bool) {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner, "first-identity-title");
    library.catalog().initialize().await.unwrap();
    let seed = apply(
        &library,
        vec![
            item("person", PERSON_TYPE, "Robin", 0),
            item("identity", PUBLIC_IDENTITY_TYPE, "", 0),
            item("first", WORK_TYPE, "Sunrise", 0),
            item("second", WORK_TYPE, "Moonlight", 0),
            link(
                PERSON_IDENTITY_RELATION,
                temp("person"),
                temp("identity"),
                "profile",
            ),
            link(AUTHORED_RELATION, temp("person"), temp("first"), "credit"),
        ],
    )
    .await;
    let from = library.catalog().rebuild_search().await.unwrap();
    assert_eq!(search(&library, "Quartz").await.total, 0);
    let id = |name: &str| ItemRef::Id(seed.created_items[name].clone());
    let mut changes = vec![ItemMutation::SetTitle {
        item: id("identity"),
        title: "Quartz".into(),
    }];
    if append {
        changes.push(link(
            AUTHORED_RELATION,
            id("person"),
            id("second"),
            "new-credit",
        ));
    }
    apply(&library, changes).await;
    let summary = delta(&library, from).await;
    assert!(
        summary
            .title_item_ids
            .contains(&seed.created_items["identity"])
    );
    assert_eq!(summary.added_edges.len(), usize::from(append));
    let incremental = search(&library, "Quartz").await;
    library.catalog().rebuild_search().await.unwrap();
    let rebuilt = search(&library, "Quartz").await;
    assert_eq!(rebuilt.total, if append { 4 } else { 3 });
    assert_eq!(incremental, rebuilt);
}

#[tokio::test]
async fn first_identity_title_with_appended_credit_updates_person_and_prior_work() {
    check_first_identity_title(true).await;
}

#[tokio::test]
async fn first_identity_title_alone_updates_person_and_prior_work() {
    check_first_identity_title(false).await;
}

#[tokio::test]
async fn authored_append_preserves_siblings() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner, "authored-append");
    library.catalog().initialize().await.unwrap();
    let mut mutations = vec![
        item("author", PERSON_TYPE, "Sapphire", 0),
        item("file", FILE_TYPE, "Canonical", 999),
        item("uncredited", WORK_TYPE, "Meadow", 0),
    ];
    for i in 0..SIBLINGS {
        let id = format!("sibling{i}");
        mutations.push(item(&id, WORK_TYPE, &id, 0));
        mutations.push(link(
            AUTHORED_RELATION,
            temp("author"),
            temp(&id),
            &format!("old{i}"),
        ));
    }
    let seed = apply(&library, mutations).await;
    let (from, before) = baseline(&library).await;
    let author = seed.created_items["author"].clone();
    let file = &seed.created_items["file"];
    let added = apply(
        &library,
        vec![
            item("work", WORK_TYPE, "Sunrise", 0),
            item("artifact", ARTIFACT_TYPE, "Artifact", 0),
            link(
                AUTHORED_RELATION,
                ItemRef::Id(author.clone()),
                temp("work"),
                "credit",
            ),
            link(
                WORK_ARTIFACT_RELATION,
                temp("work"),
                temp("artifact"),
                "media",
            ),
            link(
                ARTIFACT_FILE_RELATION,
                temp("artifact"),
                ItemRef::Id(file.clone()),
                "Cobalt.bin",
            ),
        ],
    )
    .await;
    let summary = delta(&library, from).await;
    assert_eq!(summary.added_edges.len(), 3);
    assert_eq!(summary.edge_endpoint_ids.len(), 4);
    assert_eq!(summary.created_item_ids.len(), 2);
    assert!(!summary.touched_item_ids.contains(&author));
    let mut incomplete = *summary.clone();
    incomplete
        .added_edges
        .retain(|edge| edge.relation != AUTHORED_RELATION);
    assert!(invalidation_sources(incomplete).contains(&author));
    let mut legacy = *summary;
    legacy.edge_reparented = true;
    assert!(invalidation_sources(legacy).contains(&author));
    let page = search(&library, "Sapphire").await;
    assert_eq!(page.total, SIBLINGS as u64 + 2);
    assert!(
        page.hits
            .iter()
            .any(|hit| hit.item_id == added.created_items["work"] && hit.title == "Sunrise")
    );
    assert_eq!(&search(&library, "Cobalt.bin").await.hits[0].item_id, file);
    let count = rewritten(&seed, &before, &rows(&library).await);
    library.catalog().rebuild_search().await.unwrap();
    assert_eq!(search(&library, "Sapphire").await, page);

    apply(
        &library,
        vec![
            ItemMutation::SetTitle {
                item: ItemRef::Id(author.clone()),
                title: "Emerald".into(),
            },
            link(
                AUTHORED_RELATION,
                ItemRef::Id(author),
                ItemRef::Id(seed.created_items["uncredited"].clone()),
                "second-credit",
            ),
        ],
    )
    .await;
    assert_eq!(search(&library, "Sapphire").await.total, 0);
    assert_eq!(search(&library, "Emerald").await.total, page.total + 1);
    apply(
        &library,
        vec![ItemMutation::Unlink {
            edge_id: added.created_edges["credit"].clone(),
        }],
    )
    .await;
    let remaining = search(&library, "Emerald").await;
    assert_eq!(remaining.total, page.total);
    assert!(
        remaining
            .hits
            .iter()
            .all(|hit| hit.item_id != added.created_items["work"])
    );
    assert_eq!(count, 0, "rewritten author siblings");
}
