use super::*;
use std::sync::Arc;
use trove_core::library::{
    catalog::{
        facts::{
            FactOrigin, Facts, MediaFacts, MediaKind, MediaRole, SourceFacts, TimeField, TimeInput,
            fact_properties,
        },
        normalize::normalize_time,
    },
    views::{
        EntryIdentity, ViewLookupRequest, ViewTarget,
        date_layout::{HistoricalVideoPath, historical_video_coordinates},
        presets,
    },
};
use weft_storage::sea_orm::sea_query::{Alias, ExprTrait};

const SPACE: &str = "catalog-search-historical-video";
const DAY: &str = "2026-09-23";
const NAMES: [&str; 2] = [
    "rv.上海夜间海岸线 Sky 2031 - LanternFields12.mp4",
    "st.h.桥边夜景 07 - RT_00421.mp4",
];
const SOURCES: [&str; 2] = ["fixture-one", "fixture-two"];
const COLLECTION: &str = "Channel";
const ORIGINAL_NAME: &str = "source-video.mp4";

fn fixture_names() -> [String; 2] {
    // The native tests can replay witnessed names without committing them.
    #[cfg(not(target_arch = "wasm32"))]
    if let Ok(names) = std::env::var("TROVE_SEARCH_HISTORICAL_VIDEO_TEST_NAMES") {
        return serde_json::from_str(&names).expect("expected two witnessed filenames");
    }
    NAMES.map(str::to_owned)
}

pub(super) struct Fixture {
    file: String,
    root: String,
    members: [String; 2],
    bindings: [String; 2],
    first_scope: String,
    names: [String; 2],
}

impl Fixture {
    pub(super) async fn create(owner: &Arc<Owner>) -> Self {
        let library = Library::local(owner.clone(), SPACE);
        library.catalog().initialize().await.unwrap();
        library.saved_views().initialize().await.unwrap();
        let names = fixture_names();
        let mut mutations = vec![
            directory("scope", "Authorized directory"),
            file("video", "Shared bytes"),
            edge(
                "scope-video",
                DIRECTORY_RELATION,
                "scope",
                "video",
                ORIGINAL_NAME,
                Default::default(),
            ),
        ];
        let media = MediaFacts {
            kind: MediaKind::Video,
            role: MediaRole::Primary,
            mime: None,
            display_unit_ref: None,
            page_ordinal: None,
        };
        for (i, (provider, name)) in SOURCES.into_iter().zip(&names).enumerate() {
            let work = format!("work-{i}");
            let member = format!("member-{i}");
            let parent = format!("{DAY}/video/{provider}/{COLLECTION}");
            let logical = format!("{parent}/Album/{ORIGINAL_NAME}");
            let registered = format!("date-type/{parent}/{name}");
            let (mut artifact_properties, mut binding_properties) =
                historical_video_coordinates(HistoricalVideoPath {
                    view: "date-type",
                    rule: "date_type",
                    day: DAY,
                    type_group: "video",
                    source: provider,
                    logical: &logical,
                    registered: Some(&registered),
                })
                .unwrap()
                .unwrap();
            artifact_properties.extend(
                fact_properties(&Facts {
                    source: Some(SourceFacts {
                        provider: Some(provider.into()),
                        key: member.clone(),
                    }),
                    media: Some(media.clone()),
                    times: vec![normalize_time(
                        TimeField::LatestImport,
                        Some(TimeInput::Text(format!("{DAY}T10:00:00+08:00"))),
                        FactOrigin {
                            source_key: member.clone(),
                            field: "imported_at".into(),
                        },
                        None,
                    )],
                    ..Default::default()
                })
                .unwrap(),
            );
            binding_properties.extend(
                fact_properties(&Facts {
                    media: Some(media.clone()),
                    ..Default::default()
                })
                .unwrap(),
            );
            mutations.extend([
                record(&work, WORK_TYPE, &work, None, Default::default()),
                record(&member, ARTIFACT_TYPE, &member, None, artifact_properties),
                edge(
                    &format!("owns-{i}"),
                    WORK_ARTIFACT_RELATION,
                    &work,
                    &member,
                    "",
                    Default::default(),
                ),
                edge(
                    &format!("binding-{i}"),
                    ARTIFACT_FILE_RELATION,
                    &member,
                    "video",
                    ORIGINAL_NAME,
                    binding_properties,
                ),
                edge(
                    &format!("scope-work-{i}"),
                    DIRECTORY_RELATION,
                    "scope",
                    &work,
                    &work,
                    Default::default(),
                ),
                edge(
                    &format!("scope-member-{i}"),
                    DIRECTORY_RELATION,
                    "scope",
                    &member,
                    &member,
                    Default::default(),
                ),
            ]);
        }
        let graph = library
            .apply("seed-video-search".into(), None, mutations)
            .await
            .unwrap();
        Self {
            file: graph.created_items["video"].clone(),
            root: graph.created_items["scope"].clone(),
            members: std::array::from_fn(|i| graph.created_items[&format!("member-{i}")].clone()),
            bindings: std::array::from_fn(|i| graph.created_edges[&format!("binding-{i}")].clone()),
            first_scope: graph.created_edges["scope-member-0"].clone(),
            names,
        }
    }

    async fn view_and_search(&self, library: &Library) {
        let views = library.views().unwrap();
        let view = presets::date_type().identity;
        let plan = views.open(&view).await.unwrap();
        for (index, (provider, name)) in SOURCES.into_iter().zip(self.names.each_ref()).enumerate()
        {
            let name = name.as_str();
            let mut directory = plan.root.clone();
            for component in [DAY, "video", provider, COLLECTION, name] {
                let row = views
                    .lookup(ViewLookupRequest {
                        view: view.clone(),
                        directory: directory.clone(),
                        generation: plan.generation.clone(),
                        name: component.into(),
                    })
                    .await
                    .unwrap()
                    .entry
                    .unwrap();
                assert_eq!(row.name, component);
                if let ViewTarget::Directory { key } = row.target {
                    assert!(component != name, "the date leaf must be a file");
                    directory = key;
                } else {
                    assert!(component == name);
                    let EntryIdentity::Representation {
                        artifact,
                        binding,
                        file,
                        ..
                    } = row.identity
                    else {
                        panic!("expected a date video binding");
                    };
                    assert_eq!(artifact, self.members[index]);
                    assert_eq!(binding, self.bindings[index]);
                    assert_eq!(file, self.file);
                }
            }
            self.hit(library, name, ItemQueryScope::All).await;
            self.hit(library, name, self.scope()).await;
        }
    }

    async fn hit(&self, library: &Library, name: &str, scope: ItemQueryScope) {
        let page = library
            .catalog()
            .search(SearchRequest {
                scope,
                limit: 1,
                ..request(name)
            })
            .await
            .unwrap();
        assert_eq!(page.total, 1, "full historical video name did not match");
        assert_eq!(page.hits.len(), 1);
        assert!(page.next.is_none());
        let found = &page.hits[0];
        assert_eq!(found.item_id, self.file);
        assert_eq!(found.kind, SearchKind::File);
        assert_eq!(found.field, SearchField::FileName);
        assert_eq!(found.matched_as, SearchMatch::Exact);
        assert!(
            found.snippet == name,
            "the snippet must retain the dated filename spelling"
        );
    }

    fn scope(&self) -> ItemQueryScope {
        ItemQueryScope::Reachable {
            root: self.root.clone(),
            relation: DIRECTORY_RELATION.into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        }
    }

    pub(super) async fn verify_before_reopen(&self, owner: &Arc<Owner>) -> Checkpoint {
        let library = Library::local(owner.clone(), SPACE);
        Box::pin(self.view_and_search(&library)).await;
        library
            .apply(
                "revoke-video-owner".into(),
                None,
                vec![ItemMutation::Unlink {
                    edge_id: self.first_scope.clone(),
                }],
            )
            .await
            .unwrap();
        let revoked = library
            .catalog()
            .search(SearchRequest {
                scope: self.scope(),
                ..request(&self.names[0])
            })
            .await
            .unwrap();
        assert_eq!(revoked.total, 0);
        assert!(revoked.hits.is_empty() && revoked.next.is_none());
        self.hit(&library, &self.names[0], ItemQueryScope::All)
            .await;
        self.hit(&library, &self.names[1], self.scope()).await;
        library
            .apply(
                "grant-video-owner".into(),
                None,
                vec![ItemMutation::RestoreEdge {
                    edge_id: self.first_scope.clone(),
                }],
            )
            .await
            .unwrap();
        self.hit(&library, &self.names[0], self.scope()).await;
        let before = checkpoint(owner).await;

        // Persist the previous watermark at the current graph version so the
        // next open has to rebuild even though no graph changes are pending.
        owner
            .storage(|store| {
                Box::pin(async move {
                    let update = Query::update()
                        .table(Alias::new("trove_search_watermark"))
                        .value(Alias::new("format"), 3)
                        .and_where(Expr::col(Alias::new("workspace")).eq(SPACE))
                        .to_owned();
                    assert_eq!(
                        db!(store.connection().execute(&update))
                            .unwrap()
                            .rows_affected(),
                        1
                    );
                    Ok(())
                })
            })
            .await
            .unwrap();
        before
    }

    pub(super) async fn verify_after_reopen(&self, owner: &Arc<Owner>, before: &Checkpoint) {
        assert_eq!(checkpoint(owner).await.format, 3);
        let library = Library::local(owner.clone(), SPACE);
        Box::pin(self.view_and_search(&library)).await;
        let after = checkpoint(owner).await;
        assert!(after.format > 3);
        assert_eq!(after.head, before.head);
        assert_ne!(after.incarnation, before.incarnation);
    }
}

pub(super) struct Checkpoint {
    format: i32,
    head: i64,
    incarnation: String,
}

async fn checkpoint(owner: &Owner) -> Checkpoint {
    owner
        .storage(|store| {
            Box::pin(async move {
                let query = Query::select()
                    .columns(["format", "change_head", "incarnation"].map(Alias::new))
                    .from(Alias::new("trove_search_watermark"))
                    .and_where(Expr::col(Alias::new("workspace")).eq(SPACE))
                    .to_owned();
                let row = db!(store.connection().query_one(&query)).unwrap().unwrap();
                Ok(Checkpoint {
                    format: row.try_get("", "format").unwrap(),
                    head: row.try_get("", "change_head").unwrap(),
                    incarnation: row.try_get("", "incarnation").unwrap(),
                })
            })
        })
        .await
        .unwrap()
}
