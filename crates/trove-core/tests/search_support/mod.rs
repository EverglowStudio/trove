mod vnext_catalog;

use serde::Serialize;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    Library,
    catalog::{projection::SUMMARY_PROPERTY, search::*, *},
};
use web_time::Instant;
use weft_core::{ErrorCode, items::*, service::Owner};
use weft_storage::{
    db,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Expr, Func, Query},
    },
};

mod scoped_paths;

const SPACE: &str = "catalog-search-contract";
const HASH: &str = "b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0";

fn record(
    id: &str,
    ty: &str,
    title: &str,
    code: Option<&str>,
    properties: ItemProperties,
) -> ItemMutation {
    record_mutation(
        id.into(),
        Record {
            type_id: ty.into(),
            title: title.into(),
            external_id: code.map(|value| ExternalId {
                namespace: "fixture.public".into(),
                value: value.into(),
            }),
            properties,
        },
    )
    .unwrap()
}

fn directory(id: &str, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: id.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: title.into(),
        properties: Default::default(),
        file: None,
    }
}

fn file(id: &str, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: id.into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: title.into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: HASH.into(),
            size: 128,
            media_type: "application/octet-stream".into(),
        }),
    }
}

fn edge(
    id: &str,
    relation: &str,
    parent: &str,
    child: &str,
    name: &str,
    properties: ItemProperties,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: id.into(),
        relation: relation.into(),
        types: Vec::new(),
        parent: ItemRef::Temp(parent.into()),
        child: ItemRef::Temp(child.into()),
        name: name.into(),
        properties,
        order: ItemOrderTarget::End,
    }
}

fn request(text: &str) -> SearchRequest {
    SearchRequest {
        text: text.into(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::default(),
        limit: 20,
        after: String::new(),
    }
}

struct Fixture {
    items: BTreeMap<String, String>,
    edges: BTreeMap<String, String>,
}

impl Fixture {
    async fn create(library: &Library) -> Self {
        library.catalog().initialize().await.unwrap();
        let title = "重庆夜景-AB-012.mp4";
        let result = library
            .apply(
                "seed-search".into(),
                None,
                vec![
                    directory("root", "媒体库"),
                    directory("travel", "旅行"),
                    directory("music", "音乐"),
                    directory("mountain", "山城"),
                    file("video", title),
                    file("audio", "雨天.flac"),
                    file("managed", "隐去目击.mp4"),
                    record(
                        "featured",
                        WORK_TYPE,
                        "重庆夜景",
                        Some("AB-012"),
                        [
                            (ALIASES_PROPERTY.into(), json!(["渝中夜游"])),
                            (SUMMARY_PROPERTY.into(), json!("城市摄影记录")),
                        ]
                        .into(),
                    ),
                    // Inject an unlisted private property via raw mutation to verify
                    // catalog search never indexes arbitrary non-public properties.
                    ItemMutation::SetProperty {
                        item: ItemRef::Temp("featured".into()),
                        key: "private:credential".into(),
                        value: Some(json!("onlyprivate-secret")),
                    },
                    record(
                        "mass",
                        WORK_TYPE,
                        "重量测量",
                        Some("AB-120"),
                        Default::default(),
                    ),
                    record("decoy", WORK_TYPE, "春泉游记", None, Default::default()),
                    record(
                        "private",
                        WORK_TYPE,
                        "重庆夜景私有",
                        Some("AB-012"),
                        [(SUMMARY_PROPERTY.into(), json!("私有记录撤权样本"))].into(),
                    ),
                    record(
                        "artist",
                        PUBLIC_IDENTITY_TYPE,
                        "望川",
                        None,
                        [(ALIASES_PROPERTY.into(), json!(["高原来客"]))].into(),
                    ),
                    record("curator", PERSON_TYPE, "山野客", None, Default::default()),
                    record("tag", TAG_TYPE, "城市摄影", None, Default::default()),
                    record("alias", TAG_TYPE, "公路胶卷", None, Default::default()),
                    record(
                        "hidden-author",
                        PERSON_TYPE,
                        "未授权作者",
                        None,
                        Default::default(),
                    ),
                    record(
                        "managed-work",
                        WORK_TYPE,
                        "更新稿",
                        None,
                        Default::default(),
                    ),
                    record("member-a", ARTIFACT_TYPE, "初稿", None, Default::default()),
                    record("member-b", ARTIFACT_TYPE, "更新", None, Default::default()),
                    edge(
                        "travel",
                        DIRECTORY_RELATION,
                        "root",
                        "travel",
                        "旅行",
                        Default::default(),
                    ),
                    edge(
                        "music",
                        DIRECTORY_RELATION,
                        "root",
                        "music",
                        "音乐",
                        Default::default(),
                    ),
                    edge(
                        "mountain",
                        DIRECTORY_RELATION,
                        "root",
                        "mountain",
                        "山城",
                        Default::default(),
                    ),
                    edge(
                        "video",
                        DIRECTORY_RELATION,
                        "travel",
                        "video",
                        title,
                        Default::default(),
                    ),
                    edge(
                        "audio",
                        DIRECTORY_RELATION,
                        "music",
                        "audio",
                        "雨天.flac",
                        Default::default(),
                    ),
                    edge(
                        "featured",
                        DIRECTORY_RELATION,
                        "root",
                        "featured",
                        "featured",
                        Default::default(),
                    ),
                    edge(
                        "mass",
                        DIRECTORY_RELATION,
                        "root",
                        "mass",
                        "mass",
                        Default::default(),
                    ),
                    edge(
                        "decoy",
                        DIRECTORY_RELATION,
                        "root",
                        "decoy",
                        "decoy",
                        Default::default(),
                    ),
                    edge(
                        "artist",
                        DIRECTORY_RELATION,
                        "root",
                        "artist",
                        "artist",
                        Default::default(),
                    ),
                    edge(
                        "curator",
                        DIRECTORY_RELATION,
                        "root",
                        "curator",
                        "curator",
                        Default::default(),
                    ),
                    edge(
                        "tag",
                        DIRECTORY_RELATION,
                        "root",
                        "tag",
                        "tag",
                        Default::default(),
                    ),
                    edge(
                        "alias",
                        DIRECTORY_RELATION,
                        "root",
                        "alias",
                        "alias",
                        Default::default(),
                    ),
                    edge(
                        "creator",
                        AUTHORED_RELATION,
                        "artist",
                        "featured",
                        "",
                        [(ROLE_PROPERTY.into(), json!("creator"))].into(),
                    ),
                    edge(
                        "private-creator",
                        AUTHORED_RELATION,
                        "hidden-author",
                        "featured",
                        "",
                        [(ROLE_PROPERTY.into(), json!("reviewer"))].into(),
                    ),
                    edge(
                        "person",
                        PERSON_IDENTITY_RELATION,
                        "curator",
                        "artist",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "tagged",
                        WORK_TAG_RELATION,
                        "featured",
                        "tag",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "synonym",
                        TAG_ALIAS_RELATION,
                        "alias",
                        "tag",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "managed-a",
                        WORK_ARTIFACT_RELATION,
                        "managed-work",
                        "member-a",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "managed-b",
                        WORK_ARTIFACT_RELATION,
                        "managed-work",
                        "member-b",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "binding-a",
                        ARTIFACT_FILE_RELATION,
                        "member-a",
                        "managed",
                        "隐去目击.mp4",
                        Default::default(),
                    ),
                    edge(
                        "binding-b",
                        ARTIFACT_FILE_RELATION,
                        "member-b",
                        "managed",
                        "可见版本.mp4",
                        Default::default(),
                    ),
                ],
            )
            .await
            .unwrap();
        Self {
            items: result.created_items,
            edges: result.created_edges,
        }
    }

    fn scope(&self) -> ItemQueryScope {
        ItemQueryScope::Reachable {
            root: self.items["root"].clone(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        }
    }
}

#[derive(Default, Serialize)]
struct Quality {
    queries: usize,
    hits_at_ten: usize,
    relevant: usize,
    retrieved: usize,
    retrieved_relevant: usize,
    zero_results: usize,
}

#[derive(Serialize)]
pub struct Report {
    synthetic_works: u32,
    quality: BTreeMap<&'static str, Quality>,
    cold_ms: f64,
    hot_p50_ms: f64,
    hot_p95_ms: f64,
    incremental_ms: f64,
    rebuild_ms: f64,
    reopened_ms: f64,
    unauthorized_hits: usize,
    indexed_documents: i64,
    index_payload_bytes: i64,
}

fn elapsed(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1_000.0
}

async fn seed_scale(library: &Library, total: u32) {
    const GROUPS: [&str; 5] = [
        "城市纪录",
        "Music Archive",
        "海上 Night Scenes",
        "森林留影",
        "Field Notes",
    ];
    const BATCH: u32 = 512;
    for start in (0..total).step_by(BATCH as usize) {
        let mutations = (start..(start + BATCH).min(total))
            .map(|row| {
                let prefix = GROUPS[row as usize % GROUPS.len()];
                let code = row.wrapping_mul(0x9e3779b1);
                record(
                    &format!("generated-{row}"),
                    WORK_TYPE,
                    &format!("{prefix} {code:08x}"),
                    None,
                    Default::default(),
                )
            })
            .collect();
        library
            .apply(format!("search-generated-{start}"), None, mutations)
            .await
            .unwrap();
    }
}

/// Logical indexed payload. All identifiers are ASCII; encoding tokens as
/// UTF-8 on each backend makes the values comparable.
async fn index_metrics(owner: &Owner) -> (i64, i64) {
    owner
        .storage(|store| {
            Box::pin(async move {
                use weft_storage::sea_orm::{DbBackend, sea_query::ExprTrait};
                let conn = store.connection();
                let mut documents = 0;
                let mut bytes = 0;
                for (table, columns) in [
                    (
                        "trove_search_document",
                        &["workspace", "item_id", "body"][..],
                    ),
                    (
                        "trove_search_posting",
                        &["workspace", "token", "item_id"][..],
                    ),
                    (
                        "trove_search_literal",
                        &["workspace", "term", "item_id", "priority"][..],
                    ),
                    (
                        "trove_search_dependency",
                        &["workspace", "source_id", "item_id"][..],
                    ),
                ] {
                    let length = |column: &'static str| {
                        if column == "priority" {
                            return Expr::val(4);
                        }
                        if conn.get_database_backend() == DbBackend::Postgres {
                            Expr::from(Func::cust("octet_length").arg(Expr::col(column)))
                        } else {
                            Expr::from(Func::cust("length").arg(Expr::col(column).cast_as("blob")))
                        }
                    };
                    let len = columns
                        .iter()
                        .fold(Expr::val(0), |size, &col| size.add(length(col)));
                    let stmt = Query::select()
                        .expr_as(Func::count(Expr::val(1)), "count")
                        .expr_as(Func::sum(len), "bytes")
                        .from(table)
                        .and_where(Expr::col("workspace").eq(SPACE))
                        .to_owned();
                    let row = db!(conn.query_one(&stmt)).unwrap().unwrap();
                    if table == "trove_search_document" {
                        documents = row.try_get("", "count").unwrap();
                    }
                    bytes += row
                        .try_get::<Option<i64>>("", "bytes")
                        .unwrap()
                        .unwrap_or_default();
                }
                Ok((documents, bytes))
            })
        })
        .await
        .unwrap()
}

async fn ranked_pages(library: &Library, mut query: SearchRequest) -> (u64, Vec<SearchHit>) {
    let mut hits = Vec::new();
    loop {
        let page = library.catalog().search(query.clone()).await.unwrap();
        hits.extend(page.hits);
        if let Some(next) = page.next {
            query.after = next;
        } else {
            assert_eq!(page.total, hits.len() as u64);
            return (page.total, hits);
        }
    }
}

async fn verify_ranked_literals(library: &Library) {
    library.catalog().initialize().await.unwrap();
    let fixture = library
        .apply(
            "ranked-literals-source".into(),
            None,
            vec![
                directory("root", "开放目录"),
                directory("private", "另一个目录"),
                directory("prefix", "Prearchive shots"),
                file("file", "canonical.bin"),
                record("title", WORK_TYPE, "Archive", None, Default::default()),
                record("han", TAG_TYPE, "城市", None, Default::default()),
                record("spaced", WORK_TYPE, "城 市", None, Default::default()),
                record(
                    "inside",
                    WORK_TYPE,
                    "Prearchive entries",
                    None,
                    [(ALIASES_PROPERTY.into(), json!(["archive copy"]))].into(),
                ),
                record(
                    "summary",
                    WORK_TYPE,
                    "Filing",
                    None,
                    [(SUMMARY_PROPERTY.into(), json!("archive"))].into(),
                ),
                record(
                    "typo",
                    WORK_TYPE,
                    "archivf",
                    None,
                    [(SUMMARY_PROPERTY.into(), json!("archive"))].into(),
                ),
                edge(
                    "title",
                    DIRECTORY_RELATION,
                    "root",
                    "title",
                    "entry",
                    Default::default(),
                ),
                edge(
                    "good",
                    DIRECTORY_RELATION,
                    "root",
                    "file",
                    "archive public.png",
                    Default::default(),
                ),
                edge(
                    "other",
                    DIRECTORY_RELATION,
                    "private",
                    "file",
                    "archive private.png",
                    Default::default(),
                ),
            ],
        )
        .await
        .unwrap();
    let exact_reference = ItemPredicate::Ids {
        ids: fixture.created_items.values().cloned().collect(),
    };
    for term in ["archive", "archiv", "城市"] {
        let query = SearchRequest {
            limit: 2,
            ..request(term)
        };
        let ranked = ranked_pages(library, query.clone()).await;
        assert_eq!(
            ranked,
            ranked_pages(
                library,
                SearchRequest {
                    predicate: exact_reference.clone(),
                    ..query
                }
            )
            .await,
            "{term}"
        );
    }
    let catalog = library.catalog();
    let all = catalog.search(request("archive")).await.unwrap();
    assert_eq!(all.total, 6);
    assert_eq!(all.hits[0].item_id, fixture.created_items["title"]);
    assert_eq!(all.hits[4].matched_as, SearchMatch::Typo);
    assert_eq!(all.hits[5].field, SearchField::Summary);
    assert!(all.hits.iter().any(|hit| {
        hit.item_id == fixture.created_items["inside"] && hit.field == SearchField::Title
    }));
    let work = catalog
        .search(SearchRequest {
            predicate: ItemFilter {
                types: vec![WORK_TYPE.into()],
                properties: Vec::new(),
            }
            .into(),
            ..request("archive")
        })
        .await
        .unwrap();
    assert_eq!(work.total, 4);
    assert!(work.hits.iter().all(|hit| hit.kind == SearchKind::Work));
    let scope = ItemQueryScope::Reachable {
        root: fixture.created_items["root"].clone(),
        relation: DIRECTORY_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: false,
    };
    let scoped = SearchRequest {
        scope,
        ..request("archive")
    };
    let first = catalog.search(scoped.clone()).await.unwrap();
    assert_eq!(first.total, 2);
    assert_eq!(first.hits[1].snippet, "archive public.png");

    let page = catalog
        .search(SearchRequest {
            limit: 1,
            ..request("archive")
        })
        .await
        .unwrap();
    let item = ItemRef::Id(fixture.created_items["title"].clone());
    let edge_id = fixture.created_edges["good"].clone();
    library
        .apply(
            "ranked-literals-hide".into(),
            None,
            vec![
                ItemMutation::Delete { item: item.clone() },
                ItemMutation::Unlink {
                    edge_id: edge_id.clone(),
                },
            ],
        )
        .await
        .unwrap();
    let hidden = catalog.search(request("archive")).await.unwrap();
    assert_eq!(hidden.total, all.total - 1);
    assert_eq!(catalog.search(scoped.clone()).await.unwrap().total, 0);
    let stale = catalog
        .search(SearchRequest {
            after: page.next.unwrap(),
            ..request("archive")
        })
        .await
        .unwrap_err();
    assert_eq!(stale.code, ErrorCode::Aborted);

    library
        .apply(
            "ranked-literals-resume".into(),
            None,
            vec![
                ItemMutation::Restore { item },
                ItemMutation::RestoreEdge { edge_id },
            ],
        )
        .await
        .unwrap();
    assert_eq!(catalog.search(scoped).await.unwrap().hits, first.hits);
    let restored = catalog.search(request("archive")).await.unwrap();
    assert_eq!(restored.hits, all.hits);
    catalog.rebuild_search().await.unwrap();
    assert_eq!(catalog.search(request("archive")).await.unwrap(), restored);
}

pub async fn run(database: &str, synthetic_works: u32) -> Report {
    let owner = Owner::open(database).await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let fixture = Fixture::create(&library).await;
    seed_scale(&library, synthetic_works).await;
    let catalog = library.catalog();
    let mut annotations: BTreeMap<&'static str, Quality> = BTreeMap::new();
    let mut query_times = Vec::new();
    let started = Instant::now();
    catalog.search(request("重庆")).await.unwrap();
    let cold_ms = elapsed(started);
    for (group, text, labels) in [
        ("literal", "夜", &["featured", "video"][..]),
        ("literal", "重庆", &["featured", "video"][..]),
        ("literal", "山城", &["mountain"][..]),
        ("literal", "音乐", &["music", "audio"][..]),
        ("literal", "渝中夜游", &["featured"][..]),
        ("literal", "公路胶卷", &["alias", "tag", "featured"][..]),
        ("literal", "山野客", &["curator", "artist", "featured"][..]),
        ("pinyin", "chongqing", &["featured", "video"][..]),
        ("pinyin", "cqyj", &["featured", "video"][..]),
        ("pinyin", "zhongliang", &["mass"][..]),
        ("pinyin", "yinyue", &["music", "audio"][..]),
        ("mixed", "重庆yj", &["featured", "video"][..]),
        ("mixed", "chongq夜景", &["featured", "video"][..]),
        ("mixed", "山yeke", &["curator", "artist", "featured"][..]),
        ("mixed", "音乐yutian", &["audio"][..]),
        ("typo", "chongqign", &["featured", "video"][..]),
        ("typo", "chongqng", &["featured", "video"][..]),
        ("typo", "重亲夜景", &["featured", "video"][..]),
    ] {
        let started = Instant::now();
        let page = catalog
            .search(SearchRequest {
                scope: fixture.scope(),
                ..request(text)
            })
            .await
            .unwrap();
        query_times.push(elapsed(started));
        let relevant: BTreeSet<_> = labels.iter().map(|key| &fixture.items[*key]).collect();
        let retrieved: BTreeSet<_> = page.hits.iter().take(10).map(|hit| &hit.item_id).collect();
        let overlap = relevant.intersection(&retrieved).count();
        assert_eq!(overlap, relevant.len(), "{text} => {:?}", page.hits);
        let metrics = annotations.entry(group).or_default();
        metrics.queries += 1;
        metrics.hits_at_ten += usize::from(overlap != 0);
        metrics.relevant += relevant.len();
        metrics.retrieved += retrieved.len();
        metrics.retrieved_relevant += overlap;
        metrics.zero_results += usize::from(retrieved.is_empty());
    }

    let exact = catalog
        .search(SearchRequest {
            scope: fixture.scope(),
            limit: 1,
            ..request("AB012")
        })
        .await
        .unwrap();
    assert_eq!(exact.total, 2);
    assert_eq!(exact.hits[0].item_id, fixture.items["featured"]);
    let cursor = exact.next.as_ref().unwrap();
    let second = catalog
        .search(SearchRequest {
            scope: fixture.scope(),
            after: cursor.clone(),
            ..request("AB012")
        })
        .await
        .unwrap();
    assert_eq!(second.total, exact.total);
    assert_eq!(second.hits[0].item_id, fixture.items["video"]);
    for (text, scope) in [
        ("AB021", ItemQueryScope::All),
        ("onlyprivate", ItemQueryScope::All),
        ("私有记录撤权样本", fixture.scope()),
        ("未授权作者", fixture.scope()),
        ("重庆夜景私有", fixture.scope()),
    ] {
        let rows = catalog
            .search(SearchRequest {
                scope,
                ..request(text)
            })
            .await
            .unwrap();
        assert_eq!(rows.total, 0, "{text} => {:?}", rows.hits);
        assert!(rows.hits.is_empty());
    }

    let started = Instant::now();
    library
        .apply(
            "change-search".into(),
            None,
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(fixture.items["alias"].clone()),
                    title: "博物馆幻灯".into(),
                },
                ItemMutation::Unlink {
                    edge_id: fixture.edges["featured"].clone(),
                },
                ItemMutation::Unlink {
                    edge_id: fixture.edges["binding-a"].clone(),
                },
                ItemMutation::MoveEdge {
                    edge_id: fixture.edges["video"].clone(),
                    parent: ItemRef::Id(fixture.items["music"].clone()),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::SetEdgeName {
                    edge_id: fixture.edges["video"].clone(),
                    name: "海上落日.mp4".into(),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        catalog
            .search(SearchRequest {
                scope: fixture.scope(),
                ..request("AB012")
            })
            .await
            .unwrap()
            .total,
        0
    );
    let incremental_ms = elapsed(started);
    let stale = catalog
        .search(SearchRequest {
            scope: fixture.scope(),
            after: cursor.clone(),
            ..request("AB012")
        })
        .await
        .unwrap_err();
    assert_eq!(stale.code, ErrorCode::Aborted);
    assert_eq!(catalog.search(request("隐去目击")).await.unwrap().total, 0);
    assert_eq!(
        catalog.search(request("可见版本")).await.unwrap().hits[0].title,
        "可见版本.mp4"
    );
    let moved = catalog.search(request("音乐海上落日")).await.unwrap();
    assert_eq!(moved.hits[0].item_id, fixture.items["video"]);
    assert_eq!(moved.hits[0].snippet, "音乐/海上落日.mp4");
    assert_eq!(
        catalog.search(request("博物馆幻灯")).await.unwrap().total,
        3
    );
    assert_eq!(catalog.search(request("公路胶卷")).await.unwrap().total, 0);
    library
        .apply(
            "restore-search".into(),
            None,
            vec![
                ItemMutation::RestoreEdge {
                    edge_id: fixture.edges["binding-a"].clone(),
                },
                ItemMutation::Unlink {
                    edge_id: fixture.edges["synonym"].clone(),
                },
            ],
        )
        .await
        .unwrap();
    let before = catalog.search(request("隐去目击")).await.unwrap();
    assert_eq!(before.total, 1);
    assert_eq!(
        catalog.search(request("博物馆幻灯")).await.unwrap().total,
        1
    );
    let started = Instant::now();
    catalog.rebuild_search().await.unwrap();
    let rebuild_ms = elapsed(started);
    assert_eq!(catalog.search(request("隐去目击")).await.unwrap(), before);

    let vnext = vnext_catalog::Fixture::create(&owner).await;
    vnext.verify_and_hide(&owner).await;
    library
        .apply(
            "search-before-restart".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(fixture.items["mountain"].clone()),
                title: "断点高地".into(),
            }],
        )
        .await
        .unwrap();
    let scoped = Library::local(owner.clone(), scoped_paths::SPACE);
    let placements = scoped_paths::verify(&scoped).await;
    owner.close().await.unwrap();
    let started = Instant::now();
    #[cfg(not(target_arch = "wasm32"))]
    let reopened = Owner::open_existing(database).await.unwrap();
    #[cfg(target_arch = "wasm32")]
    let reopened = Owner::open(database).await.unwrap();
    let library = Library::local(reopened.clone(), SPACE);
    let after = library.catalog().search(request("隐去目击")).await.unwrap();
    assert_eq!(after.hits, before.hits);
    assert!(after.version.change_head > before.version.change_head);
    assert_eq!(
        library
            .catalog()
            .search(request("断点高地"))
            .await
            .unwrap()
            .hits[0]
            .item_id,
        fixture.items["mountain"]
    );
    let reopened_ms = elapsed(started);
    let scoped = Library::local(reopened.clone(), scoped_paths::SPACE);
    scoped_paths::verify_current(&scoped, &placements).await;
    let (indexed_documents, index_payload_bytes) = index_metrics(&reopened).await;
    vnext.restore_and_verify(&reopened).await;
    let ranked = Library::local(reopened.clone(), "catalog-search-ranked-literals");
    verify_ranked_literals(&ranked).await;
    reopened.close().await.unwrap();
    query_times.sort_by(f64::total_cmp);
    Report {
        synthetic_works,
        quality: annotations,
        cold_ms,
        hot_p50_ms: query_times[(query_times.len() - 1) / 2],
        hot_p95_ms: query_times[(query_times.len() * 95).div_ceil(100) - 1],
        incremental_ms,
        rebuild_ms,
        reopened_ms,
        unauthorized_hits: 0,
        indexed_documents,
        index_payload_bytes,
    }
}

#[cfg(target_arch = "wasm32")]
pub async fn reopen_in_worker(database: &str) -> bool {
    let owner = Owner::open(database).await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let page = library.catalog().search(request("断点高地")).await.unwrap();
    let found = page.total == 1 && page.hits[0].title == "断点高地";
    let scoped = Library::local(owner.clone(), scoped_paths::SPACE);
    scoped_paths::verify_in_new_worker(&scoped).await;
    owner.close().await.unwrap();
    found
}
