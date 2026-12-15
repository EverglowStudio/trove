use super::*;
use trove_core::library::Item;
use weft_core::files::Manifest;

const PUBLISHER: &str = "trove.browser";

fn capture(site: &str, key: &str) -> Value {
    let external = |id: &str| json!({"namespace": PUBLISHER, "value": format!("{key}/{id}")});
    json!({
        "work": {"external_id": external("work"), "title": "Article", "site_provider":site,
                 "source_host":format!("{key}.example"), "summary":"Description"},
        "author":{"external_id":external("author"), "title":"Author"},
        "media":{"external_id":external("media"), "name":"movie.mp4", "kind":"video", "mime":"video/mp4"},
        "tags":["landscape"]
    })
}

fn view(id: &str) -> ProviderViewSpec {
    ProviderViewSpec {
        id: id.into(),
        label: id.into(),
        short_code: None,
        layout: NativeViewLayout::FlatWorks,
        creator_role: None,
        group_as_work_in_date_type: true,
        date_keep_videos_flat: false,
        date_creator_split_at: None,
        date_source_label: None,
    }
}

async fn fixture(temp: &Path) -> (Library, Manifest) {
    let owner = Owner::open(&format!("sqlite:{}", temp.join("library.sqlite").display()))
        .await
        .unwrap();
    let manifest = import(&owner, temp).await;
    let library = Library::local(owner, SPACE);
    library.catalog().initialize().await.unwrap();
    (library, manifest)
}

async fn projected_item(library: &Library, kind: &str, id: &ExternalId) -> Item {
    let page = library
        .catalog()
        .lookup(Some(kind.into()), id.clone(), String::new(), 2)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    library.get(page.entries[0].item.id.clone()).await.unwrap()
}

#[tokio::test]
async fn browser_site_rejects_foreign_entities_before_changing_a_native_work_or_body() {
    let temp = tempdir().unwrap();
    let (library, manifest) = fixture(temp.path()).await;
    let catalog = library.catalog();
    let file = publish(&library, &manifest, "capture").await;
    let mut native = json!({"work": {
        "external_id": {"namespace": "gallery", "value": "original/work"},
        "title": "Original", "summary": "Teaser", "body": "Original full article"
    }});
    let work = catalog
        .project_work_publication("gallery", &serde_json::to_vec(&native).unwrap())
        .await
        .unwrap();
    native["work"]["site_provider"] = "gallery".into();
    native["work"]["title"] = "Replacement".into();
    native["work"].as_object_mut().unwrap().remove("body");
    let before = library.state().await.unwrap();
    for publisher in ["browser", PUBLISHER] {
        let error = catalog
            .project_work_publication(publisher, &serde_json::to_vec(&native).unwrap())
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        for field in ["work", "author", "media"] {
            for namespace in ["gallery", "browser", "trove.browser.other"] {
                let mut payload = capture("gallery", "original");
                payload[field]["external_id"]["namespace"] = namespace.into();
                let error = catalog
                    .project_publication(publisher, &file, &serde_json::to_vec(&payload).unwrap())
                    .await
                    .unwrap_err();
                assert_eq!(
                    error.code,
                    ErrorCode::InvalidArgument,
                    "{publisher} {field} {namespace}"
                );
            }
        }
    }
    assert_eq!(library.state().await.unwrap(), before);
    assert_eq!(
        library.get(work.clone()).await.unwrap().summary.title,
        "Original"
    );
    assert_eq!(
        catalog.read_work_body_text(&work).await.unwrap().as_deref(),
        Some("Original full article")
    );
}

#[tokio::test]
async fn browser_site_default_location_cannot_displace_the_native_artifact() {
    let temp = tempdir().unwrap();
    let (library, manifest) = fixture(temp.path()).await;
    let catalog = library.catalog();
    let mut bindings = Vec::new();
    for (publisher, root) in [("trove.gallery", "gallery"), (PUBLISHER, "browser")] {
        let mut payload = capture("gallery", root);
        if publisher != PUBLISHER {
            payload["work"]
                .as_object_mut()
                .unwrap()
                .remove("site_provider");
            for field in ["work", "author", "media"] {
                payload[field]["external_id"]["namespace"] = publisher.into();
            }
        }
        let file = publish(&library, &manifest, root).await;
        let metadata = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap())
            .unwrap()
            .with_source_location(None, "clip.mp4")
            .unwrap();
        catalog
            .project_metadata(
                publisher,
                PublishedFile {
                    item_id: &file,
                    ..Default::default()
                },
                &metadata,
            )
            .await
            .unwrap();
        let id = metadata.member_external_id(publisher).unwrap();
        let artifact = projected_item(&library, ARTIFACT_TYPE, &id).await;
        bindings.push((artifact.summary.id, root));
    }
    for (artifact, root) in bindings {
        let locations = edges(&library, &artifact, LOCATED_AT_RELATION).await;
        assert_eq!(locations.len(), 1, "{root}");
        let location = library.get(locations[0].child.clone()).await.unwrap();
        assert_eq!(location.properties[SOURCE_ROOT_ID], root);
        assert_eq!(location.properties[SOURCE_REL_PATH], "clip.mp4");
    }
}

#[tokio::test]
async fn browser_site_routes_to_registered_and_new_native_directories_without_rebinding() {
    let temp = tempdir().unwrap();
    let (library, manifest) = fixture(temp.path()).await;
    let catalog = library.catalog();
    let providers = [view("browser"), view("gallery")];
    let mut shared_tags = BTreeSet::new();
    for (key, site) in [("first", "gallery"), ("new", "new.example")] {
        let file = publish(&library, &manifest, key).await;
        let publication = PublishedFile {
            item_id: &file,
            view: Some(&providers[0]),
            ..Default::default()
        };
        let mut payload = capture(site, key);
        payload["tags"] =
            json!(["landscape", "gallery:landscape", {"name":"photo", "namespace":"kind"}]);
        let metadata = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
        if key == "first" {
            let mut generic = payload.clone();
            generic["work"]
                .as_object_mut()
                .unwrap()
                .remove("site_provider");
            let old = PublicationMetadata::parse(&serde_json::to_vec(&generic).unwrap()).unwrap();
            catalog
                .project_metadata(PUBLISHER, publication, &old)
                .await
                .unwrap();
            let work = projected_item(&library, WORK_TYPE, old.work_external_id()).await;
            shared_tags = edges(&library, &work.summary.id, WORK_TAG_RELATION)
                .await
                .into_iter()
                .map(|edge| edge.child)
                .collect();
            assert_eq!(shared_tags.len(), 3);
        }
        for publisher in ["browser", PUBLISHER] {
            catalog
                .project_metadata(publisher, publication, &metadata)
                .await
                .unwrap();
        }
        let work = projected_item(&library, WORK_TYPE, metadata.work_external_id()).await;
        let members = edges(&library, &work.summary.id, WORK_ARTIFACT_RELATION).await;
        assert_eq!(members.len(), 1);
        let artifact = library.get(members[0].child.clone()).await.unwrap();
        let author = projected_item(
            &library,
            PUBLIC_IDENTITY_TYPE,
            metadata.author_external_ids()[0],
        )
        .await;
        for item in [&work, &artifact, &author] {
            assert_eq!(item.properties[SOURCE_PROVIDER], site);
            assert_eq!(item.properties[PUBLICATION_PROVIDER], PUBLISHER);
        }
        let tags = edges(&library, &work.summary.id, WORK_TAG_RELATION).await;
        assert_eq!(tags.len(), shared_tags.len());
        let mut titles = BTreeSet::new();
        for edge in tags {
            assert!(shared_tags.contains(&edge.child));
            assert_eq!(edge.properties[SOURCE_PROPERTY], PUBLISHER);
            let tag = library.get(edge.child).await.unwrap();
            assert_eq!(tag.properties[SOURCE_PROVIDER], "browser");
            assert_eq!(tag.properties[PUBLICATION_PROVIDER], PUBLISHER);
            if tag.summary.title == "photo" {
                assert_eq!(
                    tag.properties[PROVIDER_TAG_KEY],
                    json!(["browser", "kind", "photo"]).to_string()
                );
            }
            titles.insert(tag.summary.title);
        }
        assert_eq!(
            titles,
            ["landscape", "gallery:landscape", "photo"]
                .map(String::from)
                .into()
        );
        assert_eq!(work.properties[SOURCE_HOST], format!("{key}.example"));
        assert_eq!(
            edges(&library, &artifact.summary.id, ARTIFACT_FILE_RELATION).await[0].child,
            file
        );
        payload["work"]["site_provider"] = "another.example".into();
        let rebound = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
        assert!(
            catalog
                .project_metadata(PUBLISHER, publication, &rebound)
                .await
                .is_err()
        );
    }
    let views = library.views_with_providers(&providers).unwrap();
    let plan = Box::pin(views.open(&ViewRef {
        id: presets::NATIVE_VIEW.into(),
        version: 1,
    }))
    .await
    .unwrap();
    let page = |directory| ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory,
        generation: Some(plan.generation.clone()),
        after: String::new(),
        limit: 128,
    };
    let root = view_page_boxed(&views, page(plan.root.clone())).await;
    for (name, count) in [("gallery", 1), ("new.example", 1), ("browser", 0)] {
        let dir = root
            .entries
            .iter()
            .find(|entry| entry.name == name)
            .expect("missing provider directory");
        let EntryIdentity::Directory { key } = &dir.identity else {
            panic!("expected directory")
        };
        let children = view_page_boxed(&views, page(key.clone())).await;
        assert_eq!(
            children.entries.len(),
            count,
            "unexpected grouping for {name}"
        );
    }
}

#[test]
fn site_provider_is_restricted_to_browser_publications_and_safe_slugs() {
    for site in [
        "../a",
        "a..b",
        "trove.local",
        "browser",
        "local",
        "a:account",
        "x/y",
        " a",
        "a\n",
    ] {
        assert!(
            PublicationMetadata::parse(&serde_json::to_vec(&capture(site, "key")).unwrap())
                .is_err(),
            "{site}"
        );
    }
    let mut other = envelope("member");
    other["work"]["site_provider"] = "new.example".into();
    let metadata = PublicationMetadata::parse(&serde_json::to_vec(&other).unwrap()).unwrap();
    assert!(
        metadata
            .validate_namespaces(PROVIDER, &AccountScope::Shared)
            .is_err()
    );
}
