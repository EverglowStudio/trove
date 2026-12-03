use super::{directory, edge, file, record, request};
use trove_core::library::{
    Library,
    catalog::{WORK_TYPE, search::*},
};
use weft_core::items::*;

pub(super) const SPACE: &str = "catalog-search-directory-paths";
const PLACEMENTS: u32 = MAX_ITEM_PAGE * 2 + 4;
const INITIAL_PLACEMENTS: u32 = MAX_ITEM_PAGE - 3;
const PATH: &str = "evening/bluelantern.tiff";

pub(super) struct Fixture {
    root: String,
    file: String,
    unrelated: String,
}

impl Fixture {
    fn request(&self, text: &str, depth: ItemQueryDepth) -> SearchRequest {
        SearchRequest {
            scope: ItemQueryScope::Reachable {
                root: self.root.clone(),
                relation: DIRECTORY_RELATION.into(),
                direction: ItemRelationDirection::Outgoing,
                depth,
                include_self: true,
            },
            ..request(text)
        }
    }
}

async fn place(library: &Library, parent: &str, file: &str, range: std::ops::Range<u32>) {
    let command = format!("wide-paths-{}", range.start);
    let mut mutations = Vec::new();
    for n in range {
        let dirname = format!("shelf-{n:03}");
        mutations.extend([
            directory(&dirname, "Placement folder"),
            ItemMutation::Link {
                temp_id: format!("shelf-edge-{n}"),
                relation: DIRECTORY_RELATION.into(),
                types: Vec::new(),
                parent: ItemRef::Id(parent.into()),
                child: ItemRef::Temp(dirname.clone()),
                name: dirname.clone(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            },
            ItemMutation::Link {
                temp_id: format!("placement-{n}"),
                relation: DIRECTORY_RELATION.into(),
                types: Vec::new(),
                parent: ItemRef::Temp(dirname),
                child: ItemRef::Id(file.into()),
                name: format!("widecatalog-position-{n:03}.tiff"),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            },
        ]);
    }
    library.apply(command, None, mutations).await.unwrap();
}

pub(super) async fn verify(library: &Library) -> Fixture {
    library.catalog().initialize().await.unwrap();
    let mut mutations = vec![
        directory("outer", "Private collection"),
        directory("scope", "Selected directory"),
        directory("evening", "Selected subdirectory"),
        directory("side", "Other collection"),
        file("target", "Canonical"),
        record(
            "unrelated",
            WORK_TYPE,
            "unrelatedmarker",
            None,
            Default::default(),
        ),
    ];
    let edges = [
        ("scope", "outer", "scope", "secretancestor"),
        ("evening", "scope", "evening", "evening"),
        ("side", "outer", "side", "outsidebranch"),
        ("public-name", "evening", "target", "bluelantern.tiff"),
        ("entrypoint", "scope", "target", "a-entrypoint.tiff"),
        ("private-name", "side", "target", "shadowname.tiff"),
    ];
    mutations.extend(edges.map(|(id, parent, child, name)| {
        edge(
            id,
            DIRECTORY_RELATION,
            parent,
            child,
            name,
            Default::default(),
        )
    }));
    let setup = library
        .apply("scoped-paths".into(), None, mutations)
        .await
        .unwrap();
    let fixture = Fixture {
        root: setup.created_items["scope"].clone(),
        file: setup.created_items["target"].clone(),
        unrelated: setup.created_items["unrelated"].clone(),
    };
    let placements = &setup.created_items["side"];
    let catalog = library.catalog();
    place(library, placements, &fixture.file, 0..INITIAL_PLACEMENTS).await;
    let unrelated = catalog.search(request("unrelatedmarker")).await.unwrap();
    assert_eq!(unrelated.hits[0].item_id, fixture.unrelated);

    place(
        library,
        placements,
        &fixture.file,
        INITIAL_PLACEMENTS..INITIAL_PLACEMENTS + 1,
    )
    .await;
    let unrelated = catalog.search(request("unrelatedmarker")).await.unwrap();
    assert_eq!(unrelated.hits[0].item_id, fixture.unrelated);
    place(
        library,
        placements,
        &fixture.file,
        INITIAL_PLACEMENTS + 1..PLACEMENTS,
    )
    .await;
    verify_current(library, &fixture).await;
    for text in ["bluelantern", PATH] {
        let boundary = catalog
            .search(fixture.request(text, ItemQueryDepth::UpTo { hops: 1 }))
            .await
            .unwrap();
        assert_eq!(boundary.total, 0, "{text}");
        assert!(boundary.hits.is_empty());
        assert!(boundary.next.is_none());
    }
    let shallow = catalog
        .search(fixture.request("entrypoint", ItemQueryDepth::UpTo { hops: 1 }))
        .await
        .unwrap();
    assert_eq!(shallow.hits[0].item_id, fixture.file);
    let deeper = catalog
        .search(fixture.request(PATH, ItemQueryDepth::UpTo { hops: 2 }))
        .await
        .unwrap();
    assert_eq!(deeper.hits[0].snippet, PATH);

    let evening = setup.created_edges["evening"].clone();
    library
        .apply(
            "scoped-paths-revoke".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: evening.clone(),
            }],
        )
        .await
        .unwrap();
    for text in ["bluelantern", PATH] {
        let revoked = catalog
            .search(fixture.request(text, ItemQueryDepth::All))
            .await
            .unwrap();
        assert_eq!(revoked.total, 0, "{text}");
        assert!(revoked.hits.is_empty());
        assert!(revoked.next.is_none());
    }
    assert_eq!(
        catalog
            .search(fixture.request("entrypoint", ItemQueryDepth::All))
            .await
            .unwrap()
            .hits[0]
            .item_id,
        fixture.file,
    );
    library
        .apply(
            "scoped-paths-restore".into(),
            None,
            vec![ItemMutation::RestoreEdge { edge_id: evening }],
        )
        .await
        .unwrap();
    verify_current(library, &fixture).await;
    catalog.rebuild_search().await.unwrap();
    verify_current(library, &fixture).await;
    fixture
}

pub(super) async fn verify_current(library: &Library, fixture: &Fixture) {
    let catalog = library.catalog();
    let unrelated = catalog.search(request("unrelatedmarker")).await.unwrap();
    assert_eq!(unrelated.total, 1);
    assert_eq!(unrelated.hits[0].item_id, fixture.unrelated);

    let last = format!("widecatalog-position-{:03}.tiff", PLACEMENTS - 1);
    let exact = catalog.search(request(&last)).await.unwrap();
    assert_eq!(exact.total, 1);
    assert_eq!(exact.hits[0].item_id, fixture.file);
    assert_eq!(exact.hits[0].title, last);
    let page = catalog
        .search(SearchRequest {
            limit: 1,
            ..request("widecatalog")
        })
        .await
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.hits[0].item_id, fixture.file);
    assert!(page.next.is_none());

    let global = catalog.search(request(PATH)).await.unwrap();
    assert_eq!(global.hits[0].snippet, format!("secretancestor/{PATH}"));
    let scoped = catalog
        .search(fixture.request(PATH, ItemQueryDepth::All))
        .await
        .unwrap();
    assert_eq!(scoped.total, 1);
    assert_eq!(scoped.hits[0].item_id, fixture.file);
    assert_eq!(scoped.hits[0].field, SearchField::RelativePath);
    assert_eq!(scoped.hits[0].title, "bluelantern.tiff");
    assert_eq!(scoped.hits[0].snippet, PATH);
    for text in [
        "outsidebranch/shadowname",
        "shadowname",
        "secretancestor",
        "widecatalog",
    ] {
        let hidden = catalog
            .search(fixture.request(text, ItemQueryDepth::All))
            .await
            .unwrap();
        assert_eq!(hidden.total, 0, "{text}");
        assert!(hidden.hits.is_empty());
        assert!(hidden.next.is_none());
    }
}

#[cfg(target_arch = "wasm32")]
pub(super) async fn verify_in_new_worker(library: &Library) {
    let catalog = library.catalog();
    let directories = catalog.search(request("Selected directory")).await.unwrap();
    let root = directories
        .hits
        .into_iter()
        .find(|hit| hit.kind == SearchKind::Directory && hit.title == "Selected directory")
        .unwrap()
        .item_id;
    let file = catalog
        .search(request(PATH))
        .await
        .unwrap()
        .hits
        .remove(0)
        .item_id;
    let unrelated = catalog
        .search(request("unrelatedmarker"))
        .await
        .unwrap()
        .hits
        .remove(0)
        .item_id;
    verify_current(
        library,
        &Fixture {
            root,
            file,
            unrelated,
        },
    )
    .await;
}
