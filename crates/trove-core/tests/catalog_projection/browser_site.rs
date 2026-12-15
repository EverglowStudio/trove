use super::*;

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

#[tokio::test]
async fn browser_site_routes_to_registered_and_new_native_directories_without_rebinding() {
    let temp = tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("library.sqlite").display()
    ))
    .await
    .unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let providers = [view("browser"), view("gallery")];
    for (key, site) in [("first", "gallery"), ("new", "new.example")] {
        let file = publish(&library, &manifest, key).await;
        let publication = PublishedFile {
            item_id: &file,
            view: Some(&providers[0]),
            ..Default::default()
        };
        let mut payload = capture(site, key);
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
        }
        for _ in 0..2 {
            catalog
                .project_metadata(PUBLISHER, publication, &metadata)
                .await
                .unwrap();
        }
        let works = catalog
            .lookup(
                Some(WORK_TYPE.into()),
                metadata.work_external_id().clone(),
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(works.entries.len(), 1);
        let work = library.get(works.entries[0].item.id.clone()).await.unwrap();
        let members = edges(&library, &work.summary.id, WORK_ARTIFACT_RELATION).await;
        assert_eq!(members.len(), 1);
        let artifact = library.get(members[0].child.clone()).await.unwrap();
        for item in [&work, &artifact] {
            assert_eq!(item.properties[SOURCE_PROVIDER], site);
            assert_eq!(item.properties[PUBLICATION_PROVIDER], PUBLISHER);
        }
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
