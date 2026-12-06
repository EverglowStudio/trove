use super::*;
use std::sync::Arc;
use trove_core::library::catalog::{
    facts::{
        Facts, MediaFacts, MediaKind, MediaRole, PresentationFacts, SOURCE_PARENT_DIR,
        SOURCE_PROVIDER, SOURCE_REL_PATH, fact_properties,
    },
    projection::MAX_SUMMARY_BYTES,
};

const SPACE: &str = "catalog-search-vnext";
const LOC_PATH: &str = "albums/spring/lantern-harbor.jpg";
const REP_NAME: &str = "vintage-camera-roll.mp4";
const SIBLING_NAME: &str = "shared-aurora.mp4";

pub(super) struct Fixture {
    work: String,
    body: String,
    file: String,
    scope_root: String,
    loc_edge: String,
    rep_edge: String,
}

impl Fixture {
    pub(super) async fn create(owner: &Arc<Owner>) -> Self {
        let library = Library::local(owner.clone(), SPACE);
        library.catalog().initialize().await.unwrap();
        let media = fact_properties(&Facts {
            media: Some(MediaFacts {
                kind: MediaKind::Video,
                role: MediaRole::Primary,
                mime: Some("video/mp4".into()),
                display_unit_ref: None,
                page_ordinal: None,
            }),
            presentation: Some(PresentationFacts {
                original_name: Some(REP_NAME.into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        let sibling_media = fact_properties(&Facts {
            media: Some(MediaFacts {
                kind: MediaKind::Video,
                role: MediaRole::Primary,
                mime: Some("video/mp4".into()),
                display_unit_ref: None,
                page_ordinal: None,
            }),
            presentation: Some(PresentationFacts {
                original_name: Some(SIBLING_NAME.into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        let result = library
            .apply(
                "seed-vnext-search".into(),
                None,
                vec![
                    directory("scope", "Authorized directory"),
                    file("file", "Shared bytes"),
                    record(
                        "work",
                        WORK_TYPE,
                        "Harbor Story",
                        Some("vnext-work-1"),
                        Default::default(),
                    ),
                    record(
                        "work-peer",
                        WORK_TYPE,
                        "Harbor Almanac",
                        Some("vnext-work-2"),
                        Default::default(),
                    ),
                    record(
                        "member",
                        ARTIFACT_TYPE,
                        "Primary member",
                        None,
                        Default::default(),
                    ),
                    record(
                        "sibling",
                        ARTIFACT_TYPE,
                        "Sibling member",
                        None,
                        Default::default(),
                    ),
                    record(
                        "location",
                        SOURCE_LOCATION_TYPE,
                        "lantern-harbor.jpg",
                        None,
                        [
                            (SOURCE_PROVIDER.into(), json!("local")),
                            (SOURCE_PARENT_DIR.into(), json!("albums/spring")),
                            (SOURCE_REL_PATH.into(), json!(LOC_PATH)),
                        ]
                        .into(),
                    ),
                    edge(
                        "work-member",
                        WORK_ARTIFACT_RELATION,
                        "work",
                        "member",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "work-sibling",
                        WORK_ARTIFACT_RELATION,
                        "work",
                        "sibling",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "loc-edge",
                        LOCATED_AT_RELATION,
                        "member",
                        "location",
                        "",
                        Default::default(),
                    ),
                    edge(
                        "rep-edge",
                        ARTIFACT_FILE_RELATION,
                        "member",
                        "file",
                        REP_NAME,
                        media,
                    ),
                    edge(
                        "sibling-rep",
                        ARTIFACT_FILE_RELATION,
                        "sibling",
                        "file",
                        SIBLING_NAME,
                        sibling_media,
                    ),
                    edge(
                        "scope-file",
                        DIRECTORY_RELATION,
                        "scope",
                        "file",
                        "visible.dat",
                        Default::default(),
                    ),
                    edge(
                        "scope-work",
                        DIRECTORY_RELATION,
                        "scope",
                        "work",
                        "work",
                        Default::default(),
                    ),
                    edge(
                        "scope-member",
                        DIRECTORY_RELATION,
                        "scope",
                        "member",
                        "member",
                        Default::default(),
                    ),
                ],
            )
            .await
            .unwrap();
        let work = result.created_items["work"].clone();
        // Create a lazy `trove:work_body` (> 2 KiB) whose tail holds a unique search marker
        // beyond the inline `trove:summary` prefix.
        let mut long_body = "Introductory notes for the harbor archive. ".repeat(60);
        assert!(long_body.len() > MAX_SUMMARY_BYTES);
        long_body.push_str("unique-body-token-zephyr");
        let body = library
            .catalog()
            .upsert_work_body(&work, &long_body, Some("markdown"))
            .await
            .unwrap()
            .expect("body > 2 KiB must lazily create trove:work_body");
        Self {
            work,
            body,
            file: result.created_items["file"].clone(),
            scope_root: result.created_items["scope"].clone(),
            loc_edge: result.created_edges["loc-edge"].clone(),
            rep_edge: result.created_edges["rep-edge"].clone(),
        }
    }

    fn scope(&self) -> ItemQueryScope {
        ItemQueryScope::Reachable {
            root: self.scope_root.clone(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        }
    }

    pub(super) async fn verify_and_hide(&self, owner: &Arc<Owner>) {
        let library = Library::local(owner.clone(), SPACE);
        let catalog = library.catalog();

        // 1. Long body text beyond the 2 KiB summary is searchable in global and directory scope.
        for scope in [ItemQueryScope::All, self.scope()] {
            let body_hit = catalog
                .search(SearchRequest {
                    scope,
                    ..request("zephyr")
                })
                .await
                .unwrap();
            assert_eq!(body_hit.total, 1, "work_body tail must be searchable");
            assert_eq!(body_hit.hits[0].item_id, self.work);
            assert_eq!(body_hit.hits[0].kind, SearchKind::Work);
            assert_eq!(body_hit.hits[0].field, SearchField::Summary);
        }

        // 2. Body-only edit (no graph change_head advance) incrementally updates search index
        //    AND invalidates existing continuation cursors via body_cursor!
        let first_page = catalog
            .search(SearchRequest {
                limit: 1,
                ..request("Harbor")
            })
            .await
            .unwrap();
        let next_cursor = first_page
            .next
            .expect("need a continuation cursor across two Harbor works");
        let version_before = library.state().await.unwrap().applied_version;
        // Keep the first 2 KiB identical to `long_body` so `trove:summary` on the Work does NOT
        // change (graph version stays unchanged and ONLY `body_cursor` advances), while placing:
        // - a phrase spanning a 1024-char window boundary (~char 3072),
        // - an ASCII keyword past 22 KiB, and
        // - a Han literal past 22 KiB.
        let mut updated_body = "Introductory notes for the harbor archive. ".repeat(71); // 3053 chars (identical first 2 KiB)
        updated_body.push_str("boundaryphrase crimson horizon ");
        updated_body.push_str(&"archival filler paragraph text. ".repeat(750)); // > 24 KiB
        updated_body.push_str("updated-body-token-solstice deeparchivebeacon 星海档案馆");
        assert!(updated_body.len() > 24_000);
        let reused = catalog
            .upsert_work_body(&self.work, &updated_body, Some("markdown"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reused, self.body);
        assert_eq!(
            library.state().await.unwrap().applied_version,
            version_before,
            "body-only edit keeps graph version unchanged"
        );
        let stale_cursor = catalog
            .search(SearchRequest {
                after: next_cursor,
                limit: 1,
                ..request("Harbor")
            })
            .await
            .unwrap_err();
        assert_eq!(
            stale_cursor.code,
            weft_core::ErrorCode::Aborted,
            "body-only mutation must invalidate search continuation cursors"
        );
        assert_eq!(catalog.search(request("zephyr")).await.unwrap().total, 0);
        for deep_query in [
            "solstice",
            "crimson horizon",
            "deeparchivebeacon",
            "星海档案馆",
        ] {
            let hit = catalog.search(request(deep_query)).await.unwrap();
            assert_eq!(
                hit.total, 1,
                "expected uncapped windowed body search to match {deep_query:?}"
            );
            assert_eq!(hit.hits[0].item_id, self.work);
        }

        // 3. `trove:source_location` filename + relative path & `trove:representation` name are searchable.
        let loc_hit = catalog.search(request("lantern harbor")).await.unwrap();
        assert_eq!(loc_hit.total, 1);
        assert_eq!(loc_hit.hits[0].item_id, self.file);
        assert_eq!(loc_hit.hits[0].snippet, "lantern-harbor.jpg");
        let path_hit = catalog
            .search(request("albums spring lantern"))
            .await
            .unwrap();
        assert_eq!(path_hit.total, 1);
        assert_eq!(path_hit.hits[0].item_id, self.file);
        assert_eq!(path_hit.hits[0].snippet, LOC_PATH);

        let rep_hit = catalog.search(request("vintage camera")).await.unwrap();
        assert_eq!(rep_hit.total, 1);
        assert_eq!(rep_hit.hits[0].item_id, self.file);
        assert_eq!(rep_hit.hits[0].snippet, REP_NAME);

        // 4. Unlink `located_at` and `representation`: both disappear, sibling representation stays.
        library
            .apply(
                "hide-vnext-edges".into(),
                None,
                vec![
                    ItemMutation::Unlink {
                        edge_id: self.loc_edge.clone(),
                    },
                    ItemMutation::Unlink {
                        edge_id: self.rep_edge.clone(),
                    },
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            catalog
                .search(request("lantern harbor"))
                .await
                .unwrap()
                .total,
            0
        );
        assert_eq!(
            catalog
                .search(request("vintage camera"))
                .await
                .unwrap()
                .total,
            0
        );
        let sibling = catalog.search(request("shared aurora")).await.unwrap();
        assert_eq!(sibling.total, 1);
        assert_eq!(sibling.hits[0].item_id, self.file);
        assert_eq!(sibling.hits[0].snippet, SIBLING_NAME);
    }

    pub(super) async fn restore_and_verify(&self, owner: &Arc<Owner>) {
        let library = Library::local(owner.clone(), SPACE);
        let catalog = library.catalog();
        // Body-only edit survives reopen cleanly.
        let after_reopen = catalog.search(request("solstice")).await.unwrap();
        assert_eq!(after_reopen.total, 1);
        assert_eq!(after_reopen.hits[0].item_id, self.work);
        assert_eq!(
            catalog
                .search(request("lantern harbor"))
                .await
                .unwrap()
                .total,
            0
        );

        library
            .apply(
                "restore-vnext-edges".into(),
                None,
                vec![
                    ItemMutation::RestoreEdge {
                        edge_id: self.loc_edge.clone(),
                    },
                    ItemMutation::RestoreEdge {
                        edge_id: self.rep_edge.clone(),
                    },
                ],
            )
            .await
            .unwrap();
        assert_eq!(
            catalog
                .search(request("lantern harbor"))
                .await
                .unwrap()
                .total,
            1
        );
        assert_eq!(
            catalog
                .search(request("vintage camera"))
                .await
                .unwrap()
                .total,
            1
        );
        catalog.rebuild_search().await.unwrap();
        assert_eq!(catalog.search(request("solstice")).await.unwrap().total, 1);
        assert_eq!(
            catalog
                .search(request("lantern harbor"))
                .await
                .unwrap()
                .total,
            1
        );
        assert_eq!(
            catalog
                .search(request("vintage camera"))
                .await
                .unwrap()
                .total,
            1
        );
    }
}
