//! E02 continuations on the same million-item store after all E05 samples.
use super::*;
use futures::StreamExt;
use trove_core::library::{ItemChildrenAnchor, ItemList, ItemReadVersion, views::GroupValue};
use trove_ui::{
    driver::{LiveViewSession, execute_view_work, project_search_page_to_resident},
    view_session::{
        MAX_RESIDENT_PAGES, PageRequestDirection, ViewIntent, ViewPhase, ViewReply, ViewWork,
    },
};

const SIZE: usize = DEFAULT_PAGE_SIZE as usize;
const PAGES: usize = 100;
const TERM: &str = "Scale";

struct Oracle {
    version: ItemReadVersion,
    columns: Vec<usize>,
    rated: Vec<usize>,
    hits: Vec<usize>,
}

impl Oracle {
    async fn new(library: &Library, works: &[ScaleWorkMeta]) -> Self {
        let version = ItemReadVersion::from(&library.state().await.unwrap());
        let mut columns: Vec<_> = (0..works.len()).collect();
        columns.sort_by_key(|&i| (&works[i].title, &works[i].work_id));
        let rated = columns
            .iter()
            .copied()
            .filter(|&i| works[i].rating100.is_some())
            .collect();
        // Only Work titles contain this literal in the fixture. Exact matches
        // precede original-text matches; ties use the immutable Item ID.
        let mut hits: Vec<_> = (0..works.len())
            .filter(|&i| works[i].title.contains(TERM))
            .collect();
        hits.sort_by_key(|&i| (works[i].title != TERM, &works[i].work_id));
        Self {
            version,
            columns,
            rated,
            hits,
        }
    }
}

#[derive(Default)]
struct Scroll {
    cursor: Option<String>,
    anchor: Option<String>,
    seen: BTreeSet<String>,
    next: usize,
}

impl Scroll {
    fn relocate(&mut self, order: &[usize], works: &[ScaleWorkMeta]) {
        let id = self.anchor.as_ref().unwrap();
        self.next = order.iter().position(|&i| &works[i].work_id == id).unwrap() + 1;
    }

    fn emit(&mut self, id: &str, order: &[usize], works: &[ScaleWorkMeta]) {
        assert_eq!(id, works[order[self.next]].work_id, "ordinal {}", self.next);
        assert!(self.seen.insert(id.to_owned()), "duplicate {id}");
        self.anchor = Some(id.to_owned());
        self.next += 1;
    }
}

fn check_rated(page: &ViewQueryPage, start: usize, oracle: &Oracle, works: &[ScaleWorkMeta]) {
    assert_eq!(page.read_version, oracle.version);
    assert_eq!(page.total_rows, oracle.rated.len() as u64);
    assert_eq!(page.rows.len(), SIZE);
    assert!(page.has_more);
    for (offset, row) in page.rows.iter().enumerate() {
        let expected = &works[oracle.rated[start + offset]];
        assert_eq!(row.row_id, expected.work_id);
        let actual = unwrap_work(&row.payload);
        assert_eq!(actual.work_id, expected.work_id);
        assert_eq!(actual.rating100, expected.rating100);
    }
}

async fn rated_page(
    client: &ViewQueryClient,
    spec: &ViewSpec,
    scroll: &mut Scroll,
    oracle: &Oracle,
    works: &[ScaleWorkMeta],
    changed: bool,
) {
    let result = client
        .query_view_page(
            spec,
            ViewQueryRequest {
                cursor: scroll.cursor.clone(),
                ..Default::default()
            },
            &[],
        )
        .await;
    let (page, skip) = if changed {
        assert_eq!(result.unwrap_err().code, ErrorCode::Aborted);
        let before = scroll.next;
        scroll.relocate(&oracle.rated, works);
        assert_eq!(scroll.next, before + 1, "rated anchor must shift");
        let row_id = scroll.anchor.clone().unwrap();
        let page = client
            .locate_view_anchor(
                spec,
                ItemQueryScope::All,
                ViewAnchor {
                    row_id: row_id.clone(),
                    last_known_keys: None,
                },
                DEFAULT_PAGE_SIZE,
                &[],
            )
            .await
            .unwrap();
        assert_eq!(page.anchor_exact, Some(true));
        let index = page.anchor_index.unwrap();
        assert_eq!(index, (scroll.next - 1) % SIZE);
        assert_eq!(page.rows[index].row_id, row_id);
        (page, index + 1)
    } else {
        (result.unwrap(), 0)
    };
    check_rated(&page, scroll.next - skip, oracle, works);
    for row in &page.rows[skip..] {
        scroll.emit(&row.row_id, &oracle.rated, works);
    }
    scroll.cursor = Some(page.next_cursor.unwrap());
}

fn search_request(scroll: &Scroll) -> SearchRequest {
    SearchRequest {
        text: TERM.into(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::default(),
        after: scroll.cursor.clone().unwrap_or_default(),
        limit: DEFAULT_PAGE_SIZE,
    }
}

async fn search_page(
    library: &Library,
    scroll: &mut Scroll,
    oracle: &Oracle,
    works: &[ScaleWorkMeta],
    changed: bool,
) {
    let result = library.catalog().search(search_request(scroll)).await;
    let page = if changed {
        assert_eq!(result.unwrap_err().code, ErrorCode::Aborted);
        scroll.relocate(&oracle.hits, works);
        // Exercise the production continuation, including the suffix after a
        // displaced anchor. Never replace it with a scan in the test.
        let reply = execute_view_work(
            library,
            ViewWork::ExecuteSearch {
                session_id: "e02-search".into(),
                generation: 1,
                text: TERM.into(),
                scope: ItemQueryScope::All,
                direction: PageRequestDirection::Next,
                cursor: scroll.cursor.clone(),
                limit: DEFAULT_PAGE_SIZE,
                reanchor_after_row_id: Some(format!(
                    "search:Work:{}",
                    scroll.anchor.as_ref().unwrap()
                )),
                reanchor_page_index: None,
            },
        )
        .await;
        let ViewReply::SearchLoaded {
            read_version,
            page,
            total_rows,
            ..
        } = reply
        else {
            panic!("search relocation failed: {reply:?}");
        };
        assert_eq!(read_version.as_ref(), Some(&oracle.version));
        assert_eq!(total_rows, oracle.hits.len() as u64);
        page
    } else {
        let page = result.unwrap();
        assert_eq!(page.version, oracle.version);
        assert_eq!(page.total, oracle.hits.len() as u64);
        project_search_page_to_resident(&page, scroll.cursor.is_some())
    };
    assert_eq!(page.rows.len(), SIZE - scroll.next % SIZE);
    assert!(page.has_more);
    for row in page.rows {
        let id = row.work_id.unwrap();
        assert_eq!(row.row_id, format!("search:Work:{id}"));
        scroll.emit(&id, &oracle.hits, works);
    }
    scroll.cursor = Some(page.next_cursor.unwrap());
}

// The physical directory has 10,000 equal-position entries. Weft breaks ties by
// edge ID, independently of the file name, file ID and insertion sequence.
struct Directory {
    parent: String,
    entries: Vec<(String, String)>,
    cursor: String,
    anchor: Option<String>,
    next: usize,
}

impl Directory {
    fn new(first_file: usize) -> Self {
        let mut entries: Vec<_> = (first_file..first_file + 10_000)
            .map(|f| {
                (
                    deterministic_uuid(&format!("df:{f}")).to_string(),
                    deterministic_uuid(&format!("f:{f}")).to_string(),
                )
            })
            .collect();
        entries.sort_unstable();
        Self {
            parent: deterministic_uuid("dir:0").to_string(),
            entries,
            cursor: String::new(),
            anchor: None,
            next: 0,
        }
    }

    async fn continuation(&self, library: &Library) -> ItemList {
        library
            .children(
                Some(self.parent.clone()),
                self.cursor.clone(),
                DEFAULT_PAGE_SIZE,
            )
            .await
            .unwrap()
    }

    async fn page(&mut self, library: &Library, oracle: &Oracle, changed: bool) {
        // ItemList uses live keysets. Bracket every read with the graph
        // watermark and reopen inclusively at the last Entry after a write.
        assert_eq!(
            ItemReadVersion::from(&library.state().await.unwrap()),
            oracle.version
        );
        let page = if changed {
            library
                .children_window(
                    ItemChildrenAnchor::Entry {
                        parent_id: self.parent.clone(),
                        entry_id: self.anchor.clone().unwrap(),
                    },
                    DEFAULT_PAGE_SIZE,
                )
                .await
                .unwrap()
        } else {
            self.continuation(library).await
        };
        assert_eq!(
            ItemReadVersion::from(&library.state().await.unwrap()),
            oracle.version
        );
        let start = self.next - usize::from(changed);
        self.check(&page, start);
        let last = page.entries.last().unwrap();
        self.anchor = Some(last.edge.as_ref().unwrap().id.clone());
        self.cursor = page.through;
        self.next = start + SIZE;
    }

    fn check(&self, page: &ItemList, start: usize) {
        assert!(page.has_more && !page.through.is_empty());
        assert_eq!(page.entries.len(), SIZE);
        for (offset, entry) in page.entries.iter().enumerate() {
            let (edge_id, file_id) = &self.entries[start + offset];
            let edge = entry.edge.as_ref().unwrap();
            assert_eq!(edge.parent, self.parent);
            assert_eq!(&edge.id, edge_id);
            assert_eq!(&edge.child, file_id);
            assert_eq!(&entry.item.id, file_id);
        }
    }
}

// A saved Work directory uses the same forward-only mount pages and column
// recovery as the app. Both imports move previously displayed directory rows.
async fn open_column(library: Arc<Library>) -> LiveViewSession {
    let mut definition = presets::native();
    definition.identity.id = "trove:e02:columns".into();
    definition.tree = Node {
        id: "e02:works".into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens: vec![NameToken::Title],
                separator: " ".into(),
            },
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: "e02:files".into(),
                    operation: Operation::ExpandWork {
                        policy: presets::representations(),
                        name: NameTemplate {
                            tokens: vec![NameToken::WorkLeaf],
                            separator: " ".into(),
                        },
                    },
                }),
            },
        },
    };
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let spec = ViewSpec::for_mount("E02 columns", definition, matching, vec![], false);
    let id = library
        .view_store()
        .create(new_id(), None, spec.clone(), true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    LiveViewSession::start("e02-column", id, spec, library).unwrap()
}

async fn column_page(
    session: &LiveViewSession,
    number: usize,
    oracle: &Oracle,
    works: &[ScaleWorkMeta],
    last: &mut Option<String>,
    changed: bool,
) {
    let mut updates = session.updates();
    let intent = if number == 1 {
        ViewIntent::RequestPage {
            direction: PageRequestDirection::Initial,
        }
    } else {
        ViewIntent::ColumnRequestPage { column_index: 0 }
    };
    session.dispatch(intent).await.unwrap();
    let snapshot = tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let view = updates.next().await.unwrap().unwrap().view;
            match view.phase {
                ViewPhase::Ready => {
                    let col = &view.column_navigator.as_ref().unwrap().columns[0];
                    if !col.loading && col.window_start_index + col.resident_page_count >= number {
                        return view;
                    }
                }
                ViewPhase::Idle | ViewPhase::Loading => {}
                other => panic!("column {number}: {other:?}"),
            }
        }
    })
    .await
    .expect("column continuation timed out");
    assert_eq!(snapshot.read_version.as_ref(), Some(&oracle.version));
    let nav = snapshot.column_navigator.unwrap();
    let col = &nav.columns[0];
    assert_eq!(col.rows, snapshot.rows);
    assert!(col.has_more);
    let count = number.min(MAX_RESIDENT_PAGES);
    assert_eq!(col.resident_page_count, count);
    assert_eq!(col.window_start_index, number - count);
    assert_eq!(col.rows.len(), count * SIZE);
    if let Some(anchor) = last {
        let index = (count - 1) * SIZE - 1 + usize::from(changed);
        assert_eq!(
            col.rows[index].row_id, *anchor,
            "column {number} lost its boundary"
        );
    }
    for (offset, row) in col.rows.iter().enumerate() {
        let key = row
            .binding
            .as_ref()
            .unwrap()
            .directory_key
            .as_ref()
            .unwrap();
        let GroupValue::Item { id } = &key.groups.last().unwrap().value else {
            panic!("expected a Work directory");
        };
        let ordinal = col.window_start_index * SIZE + offset;
        assert_eq!(
            id, &works[oracle.columns[ordinal]].work_id,
            "column ordinal {ordinal}"
        );
    }
    *last = Some(col.rows.last().unwrap().row_id.clone());
}

pub(super) async fn verify(
    owner: Arc<Owner>,
    workspace: &str,
    mut works: Vec<ScaleWorkMeta>,
    spec: &ViewSpec,
    first_file: usize,
) {
    let library = Arc::new(Library::local(owner.clone(), workspace));
    let writer = Library::local(owner.clone(), workspace);
    let node = ConnectedViewNode::connect(owner, workspace);
    let client = ViewQueryClient::new(node.client.clone(), workspace);
    let column = open_column(library.clone()).await;
    let mut oracle = Oracle::new(&library, &works).await;
    assert_eq!(oracle.hits.len(), 50_000);
    let mut rated = Scroll::default();
    let mut search = Scroll::default();
    let mut directory = Directory::new(first_file);
    let mut column_anchor = None;

    // Two extra continuations cover the boundary rows repeated on relocation.
    // Race each import with the outstanding continuations. Always exercise
    // recovery after commit, even if the racing readers saw the old version.
    for number in 1..=PAGES + 2 {
        let import = match number {
            9 => Some(TERM),
            67 => Some("A Scale Import"),
            _ => None,
        };
        if let Some(title) = import {
            let ts = shanghai_ms(2026, 6, 3, 10, 0, 0) + number as i64 * 1_000;
            let catalog = library.catalog();
            let (read, hits, files, (work, _, _)) = tokio::join!(
                client.query_view_page(
                    spec,
                    ViewQueryRequest {
                        cursor: rated.cursor.clone(),
                        expected_read_version: Some(oracle.version.clone()),
                        ..Default::default()
                    },
                    &[]
                ),
                catalog.search(search_request(&search)),
                directory.continuation(&library),
                seed_work(
                    &writer,
                    title,
                    Some(80),
                    None,
                    vec![ArtifactSeed {
                        title: "Page import",
                        media_kind: "image",
                        media_mime: "image/jpeg",
                        media_role: "primary",
                        page_ordinal: 1,
                        latest_import_ms: Some(ts),
                        first_import_ms: None,
                        reps: vec![("page.jpg", "original", true, 4096)],
                    }]
                ),
            );
            eprintln!(
                "E02 race page={number} old_head={} rated_aborted={} search_aborted={}",
                oracle.version.change_head,
                read.is_err(),
                hits.is_err()
            );
            match read {
                Ok(page) => check_rated(&page, rated.next, &oracle, &works),
                Err(error) => assert_eq!(error.code, ErrorCode::Aborted),
            }
            match hits {
                Ok(page) => {
                    assert_eq!(page.version, oracle.version);
                    assert_eq!(page.total, oracle.hits.len() as u64);
                    assert_eq!(page.hits.len(), SIZE);
                    for (i, hit) in page.hits.iter().enumerate() {
                        assert_eq!(hit.kind, SearchKind::Work);
                        assert_eq!(hit.item_id, works[oracle.hits[search.next + i]].work_id);
                    }
                }
                Err(error) => assert_eq!(error.code, ErrorCode::Aborted),
            }
            // This live read can straddle the commit. Its membership is invariant;
            // only the subsequent version-bracketed read advances the scroll.
            directory.check(&files, directory.next);
            works.push(ScaleWorkMeta {
                work_id: work.work_id,
                title: work.title,
                rating100: work.rating100,
                latest_import_ms: Some(ts),
                import_day: Some(oracle_shanghai_day(ts)),
                has_video: false,
            });
            let updated = Oracle::new(&library, &works).await;
            assert_eq!(updated.version.epoch, oracle.version.epoch);
            assert!(updated.version.change_head > oracle.version.change_head);
            assert_eq!(updated.hits.len(), oracle.hits.len() + 1);
            assert_eq!(updated.rated.len(), oracle.rated.len() + 1);
            oracle = updated;
        }
        let changed = import.is_some();
        rated_page(&client, spec, &mut rated, &oracle, &works, changed).await;
        directory.page(&library, &oracle, changed).await;
        column_page(
            &column,
            number,
            &oracle,
            &works,
            &mut column_anchor,
            changed,
        )
        .await;
        search_page(&library, &mut search, &oracle, &works, changed).await;
        if changed {
            // New leading rows belong to a fresh query, outside the scroll.
            let mut fresh_rated = Scroll::default();
            rated_page(&client, spec, &mut fresh_rated, &oracle, &works, false).await;
            let imported = &works.last().unwrap().work_id;
            assert!(fresh_rated.seen.contains(imported));
            assert!(!rated.seen.contains(imported));
            let mut fresh_search = Scroll::default();
            search_page(&library, &mut fresh_search, &oracle, &works, false).await;
            if import == Some(TERM) {
                // The exact match now leads all partial matches. Its arrival
                // shifts the previous search boundary into the next page.
                assert_eq!(oracle.hits[0], works.len() - 1);
                assert!(fresh_search.seen.contains(imported));
                assert!(!search.seen.contains(imported));
                assert_eq!(search.seen.len(), number * SIZE - 1);
            }
        }
        if changed || number.is_multiple_of(10) {
            eprintln!(
                "E02 page={number} head={} imported={changed} rated={} files={} column_end={} hits={}",
                oracle.version.change_head,
                rated.seen.len(),
                directory.next,
                number * SIZE,
                search.seen.len()
            );
        }
    }
    assert!(rated.seen.len() >= PAGES * SIZE);
    assert!(directory.next >= PAGES * SIZE);
    assert!(search.seen.len() >= PAGES * SIZE);
    assert_eq!(
        ItemReadVersion::from(&library.state().await.unwrap()),
        oracle.version
    );
    eprintln!(
        "E02 verified {} pages per path, rated={} files={} column_end={} hits={} imports=2",
        PAGES + 2,
        rated.seen.len(),
        directory.next,
        (PAGES + 2) * SIZE,
        search.seen.len()
    );
    column.close().await.unwrap();
    node.close().await;
}
