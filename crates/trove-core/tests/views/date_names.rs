use super::*;
use catalog::projection::{PublicationMetadata, PublishedFile};
use serde_json::json;
use unicode_normalization::UnicodeNormalization;
use weft_core::files::FileStore;

const PROVIDER: &str = "fixture.stream";

#[tokio::test]
async fn dynamic_date_names_order_collisions_cleanly_preserve_literal_suffixes_and_avoid_crdt_writes()
 {
    boxed_fixture(dynamic_date_names_fixture).await;
}

async fn dynamic_date_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("date-names.sqlite").display());
    let owner = Owner::open(&url).await.unwrap();
    let cas = temp.path().join("cas");
    owner.attach_files(FileStore::open(&cas).unwrap()).unwrap();
    let library = Library::local(owner.clone(), "date-name-allocation");
    library.catalog().initialize().await.unwrap();
    let mut spec = test_providers()
        .into_iter()
        .find(|spec| spec.id == "stream")
        .unwrap();
    // Even a provider that splits creators and groups Works cannot nest videos.
    spec.date_creator_split_at = Some(1);
    spec.group_as_work_in_date_type = true;
    let store = library.view_store();
    store.initialize().await.unwrap();
    let definition = presets::date_type_with_providers(std::slice::from_ref(&spec));
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = store
        .create(
            "date-type".into(),
            None,
            ViewSpec::for_mount("date-type", definition, matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let input = temp.path().join("input");
    let bytes = b"one body, distinct members";
    std::fs::write(&input, bytes).unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "video/mp4".into(),
    };

    // 1. Historical pre-2026-06-01 import is NOT cut off and has deterministic mtime_ns.
    let old_import_ms = chrono::DateTime::parse_from_rfc3339("2025-11-20T12:00:00+08:00")
        .unwrap()
        .timestamp_millis();
    publish_work(
        &library,
        &spec,
        &file,
        "historic-work",
        "Historic Clip",
        None,
        "historic-media",
        "historic.mp4",
        old_import_ms,
    )
    .await;
    let historic = listing_on_day(&library, &view, &owner, "2025-11-20").await;
    assert_eq!(historic.len(), 1);
    assert_eq!(historic[0].name, "st.channel Historic Clip.mp4");
    assert!(!historic[0].name.contains("unknown"));

    // 2. Verify zero materialized `trove:date_*` properties exist on the projected Artifact or Work.
    let EntryIdentity::Representation { work, artifact, .. } = &historic[0].identity else {
        panic!("expected representation");
    };
    for id in [work, artifact] {
        let item = library.get(id.clone()).await.unwrap();
        assert!(
            item.properties
                .keys()
                .all(|key| key == DATE_FACTS || !key.starts_with("trove:date_")),
            "unexpected materialized date property on {id}: {:?}",
            item.properties.keys().collect::<Vec<_>>()
        );
    }

    // 3. Collision ordering by `(first_import_ms ASC, artifact_id ASC, variant_key ASC)`,
    //    preserving literal ` (2)` names and skipping to ` (3)` with zero `__8hex`/`~2`.
    let day_base_ms = chrono::DateTime::parse_from_rfc3339("2026-12-03T09:00:00+08:00")
        .unwrap()
        .timestamp_millis();
    let first_file = publish_work(
        &library,
        &spec,
        &file,
        "work-first",
        "Cafe\u{301} Clip",
        None,
        "m-first",
        "clip.mp4",
        day_base_ms,
    )
    .await;
    let literal_file = publish_work(
        &library,
        &spec,
        &file,
        "work-literal",
        "Café Clip (2)",
        None,
        "m-literal",
        "clip-literal.mp4",
        day_base_ms + 1_000,
    )
    .await;
    let second_file = publish_work(
        &library,
        &spec,
        &file,
        "work-second",
        "Café Clip",
        None,
        "m-second",
        "clip.mp4",
        day_base_ms + 2_000,
    )
    .await;

    let listed = listing_on_day(&library, &view, &owner, "2026-12-03").await;
    let by_file: std::collections::BTreeMap<&str, &str> = listed
        .iter()
        .map(|entry| (member_file(entry), entry.name.as_str()))
        .collect();
    assert_eq!(by_file[first_file.as_str()], "st.channel Café Clip.mp4");
    assert_eq!(
        by_file[literal_file.as_str()],
        "st.channel Café Clip (2).mp4"
    );
    assert_eq!(
        by_file[second_file.as_str()],
        "st.channel Café Clip (3).mp4"
    );
    assert!(listed.iter().all(|entry| !entry.name.contains("__")));
    assert!(listed.iter().all(|entry| !entry.name.contains('~')));

    // The unshortened name fits in NFC but exceeds the macOS component limit in NFD.
    let long_title = format!("{}{}A", "が".repeat(8), "雪".repeat(62));
    let original = format!("st.channel [26-12-03 00.00] {long_title}.mp4");
    assert_eq!(original.len(), 243);
    assert_eq!(original.nfd().collect::<String>().len(), 267);
    let long_a = publish_work(
        &library,
        &spec,
        &file,
        "work-long-a",
        &long_title,
        Some(1_796_227_200_000),
        "m-long-a",
        "long.mp4",
        day_base_ms + 3_000,
    )
    .await;
    let long_b = publish_work(
        &library,
        &spec,
        &file,
        "work-long-b",
        &long_title,
        Some(1_796_227_200_000),
        "m-long-b",
        "long.mp4",
        day_base_ms + 4_000,
    )
    .await;
    let before_read = library.state().await.unwrap().applied_version;
    let after = listing_on_day(&library, &view, &owner, "2026-12-03").await;
    let entry_a = after.iter().find(|e| member_file(e) == long_a).unwrap();
    let entry_b = after.iter().find(|e| member_file(e) == long_b).unwrap();
    assert!(entry_a.name.len() <= 245);
    assert!(entry_b.name.len() <= 255);
    assert_eq!(entry_a.name.nfd().collect::<String>().len(), 245);
    assert_eq!(entry_b.name.nfd().collect::<String>().len(), 249);
    assert!(entry_a.name.ends_with("….mp4"));
    assert!(entry_b.name.ends_with("… (2).mp4"));
    assert!(entry_a.name.contains(" [26-12-03 00.00] "));
    assert!(!entry_b.name.contains("__") && !entry_b.name.contains('~'));
    let EntryIdentity::Representation {
        work,
        file: file_id,
        ..
    } = &entry_a.identity
    else {
        panic!()
    };
    assert_eq!(
        library.get(work.clone()).await.unwrap().summary.title,
        long_title
    );
    assert_eq!(
        library.get(file_id.clone()).await.unwrap().summary.title,
        "long.mp4"
    );
    assert_eq!(library.state().await.unwrap().applied_version, before_read);

    #[cfg(target_os = "macos")]
    for entry in [entry_a, entry_b] {
        std::fs::write(temp.path().join(&entry.name), member_file(entry)).unwrap();
        let decomposed = entry.name.nfd().collect::<String>();
        assert_eq!(
            std::fs::read_to_string(temp.path().join(decomposed)).unwrap(),
            member_file(entry)
        );
    }

    // 5. Survives reopen cleanly and CAS bytes match.
    drop(library);
    owner.close().await.unwrap();
    let reopened = Owner::open_existing(&url).await.unwrap();
    reopened
        .attach_files(FileStore::open(&cas).unwrap())
        .unwrap();
    let library = Library::local(reopened.clone(), "date-name-allocation");
    assert_eq!(
        listing_on_day(&library, &view, &reopened, "2026-12-03").await,
        after
    );
    let mut reader = reopened
        .files()
        .unwrap()
        .open_reader(&file.hash)
        .await
        .unwrap();
    assert_eq!(reader.read_at(0, file.size).unwrap().as_ref(), bytes);
    reopened.close().await.unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn publish_work(
    library: &Library,
    view: &ProviderViewSpec,
    file: &ItemFile,
    work_id: &str,
    work_title: &str,
    published_at_ms: Option<i64>,
    media_id: &str,
    media_name: &str,
    imported_at_ms: i64,
) -> String {
    let receipt = library
        .apply(
            format!("publish-{media_id}"),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: media_name.into(),
                properties: ItemProperties::new(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = receipt.created_items["file"].clone();
    let external = |value: &str| json!({"namespace": PROVIDER, "value": value});
    let mut work = json!({
        "external_id": external(work_id),
        "title": work_title,
    });
    if let Some(ms) = published_at_ms {
        work["published_at_ms"] = json!(ms);
    }
    let payload = json!({
        "author": {"external_id": external("channel"), "title": "Channel"},
        "work": work,
        "media": {
            "external_id": external(media_id),
            "name": media_name,
            "kind": "video",
            "mime": "video/mp4",
            "collection": "channel"
        }
    });
    let public = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    let receipt = PublishedFile {
        item_id: &file_id,
        file: Some(file),
        first_published_at_ms: Some(imported_at_ms),
        view: Some(view),
        ..PublishedFile::default()
    };
    let catalog = library.catalog();
    catalog
        .project_metadata(PROVIDER, receipt, &public)
        .await
        .unwrap();
    // Idempotent replay produces zero mutations.
    let version = library.state().await.unwrap().applied_version;
    catalog
        .project_metadata(PROVIDER, receipt, &public)
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap().applied_version, version);
    file_id
}

fn member_file(entry: &ViewEntry) -> &str {
    let EntryIdentity::Representation { file, .. } = &entry.identity else {
        panic!()
    };
    file
}

async fn listing_on_day(
    library: &Library,
    id: &str,
    owner: &std::sync::Arc<Owner>,
    date: &str,
) -> Vec<ViewEntry> {
    let store = library.view_store();
    let plan = store.open_mount(id.into()).await.unwrap();
    let lookup = |directory, name: String| {
        store.lookup_mount(
            id.into(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory,
                generation: plan.generation.clone(),
                name,
            },
        )
    };
    let day = lookup(plan.root.clone(), date.into())
        .await
        .unwrap()
        .entry
        .unwrap();
    assert!(day.mtime_ns.is_some());
    let parent = directory(&day);
    let state = library.state().await.unwrap();
    let compiler = ViewCompiler::new(owner.clone(), state.key.clone(), (&state).into());
    let materialized = compiler
        .views(&plan)
        .unwrap()
        .materialize_directory_bounded(
            &plan.definition.identity,
            &parent,
            &plan.generation,
            MaterializeBudget::new(32, 1024),
        )
        .await
        .unwrap();
    let mut entries = Vec::new();
    let mut after = String::new();
    loop {
        let page = store
            .page_mount(
                id.into(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: parent.clone(),
                    generation: Some(plan.generation.clone()),
                    after,
                    limit: 1,
                },
            )
            .await
            .unwrap();
        for entry in page.entries {
            assert_eq!(
                lookup(parent.clone(), entry.name.clone())
                    .await
                    .unwrap()
                    .entry,
                Some(entry.clone())
            );
            let nfd: String = entry.name.nfd().collect();
            assert_eq!(
                materialized.lookup_name(&nfd).unwrap().as_ref(),
                Some(&entry)
            );
            if nfd != entry.name {
                assert_eq!(
                    lookup(parent.clone(), nfd).await.unwrap().entry.as_ref(),
                    Some(&entry)
                );
            }
            entries.push(entry);
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    assert_eq!(entries, materialized.into_vec().unwrap());
    let other = entries.remove(0);
    assert_eq!(other.name, "other");
    assert!(matches!(other.target, ViewTarget::Directory { .. }));
    assert!(
        entries
            .iter()
            .all(|entry| matches!(entry.target, ViewTarget::File { .. }))
    );
    entries
}

#[tokio::test]
async fn dotted_configured_and_unregistered_providers_resolve_in_date_type_page_and_lookup() {
    boxed_fixture(dotted_provider_date_names_fixture).await;
}

async fn dotted_provider_date_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        temp.path().join("dotted-date-names.sqlite").display()
    );
    let owner = Owner::open(&url).await.unwrap();
    let cas = temp.path().join("cas");
    owner.attach_files(FileStore::open(&cas).unwrap()).unwrap();
    let library = Library::local(owner.clone(), "dotted-date-names");
    library.catalog().initialize().await.unwrap();

    let dotted_spec = presets::ProviderViewSpec {
        id: "org.feed".into(),
        label: "Org Feed".into(),
        short_code: Some("org.feed".into()),
        layout: presets::NativeViewLayout::CreatorWorks,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    };
    let store = library.view_store();
    store.initialize().await.unwrap();
    let definition = presets::date_type_with_providers(std::slice::from_ref(&dotted_spec));
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = store
        .create(
            "date-type-dotted".into(),
            None,
            ViewSpec::for_mount("date-type-dotted", definition, matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let input = temp.path().join("clip.bin");
    std::fs::write(&input, b"dotted provider clip").unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "video/mp4".into(),
    };
    let import_ms = chrono::DateTime::parse_from_rfc3339("2026-07-10T10:00:00+08:00")
        .unwrap()
        .timestamp_millis();

    // 1. Registered provider with dotted code "org.feed".
    publish_work(
        &library,
        &dotted_spec,
        &file,
        "dotted-reg-work",
        "Configured Clip",
        Some(import_ms),
        "dotted-reg-media",
        "configured.mp4",
        import_ms,
    )
    .await;

    // 2. Unregistered provider whose source_provider itself contains a dot ("fixture.unreg").
    let unreg_file = library
        .apply(
            "file-unreg".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "unreg.mp4".into(),
                file: Some(file.clone()),
                properties: Default::default(),
            }],
        )
        .await
        .unwrap()
        .created_items["file"]
        .clone();
    let unreg_payload = json!({
        "author": {
            "external_id": { "namespace": "fixture.unreg", "value": "author/beta" },
            "title": "BetaCreator"
        },
        "work": {
            "external_id": { "namespace": "fixture.unreg", "value": "work/unreg-1" },
            "title": "Unregistered Clip",
            "published_at_ms": import_ms
        },
        "media": {
            "external_id": { "namespace": "fixture.unreg", "value": "media/unreg-1" },
            "name": "unreg.mp4",
            "kind": "video",
            "mime": "video/mp4"
        }
    });
    let unreg_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&unreg_payload).unwrap()).unwrap();
    library
        .catalog()
        .project_metadata(
            "fixture.unreg",
            PublishedFile {
                item_id: &unreg_file,
                file: Some(&file),
                first_published_at_ms: Some(import_ms + 1_000),
                view: None,
                ..PublishedFile::default()
            },
            &unreg_meta,
        )
        .await
        .unwrap();

    // listing_on_day verifies limit=1 pagination AND cold lookup of every rendered name match materialized!
    let entries = listing_on_day(&library, &view, &owner, "2026-07-10").await;
    let names: Vec<_> = entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names.len(), 2);
    assert!(
        names
            .iter()
            .any(|name| name.starts_with("org.feed.") && name.contains("Configured Clip")),
        "expected dotted configured provider entry, got {names:?}"
    );
    assert!(
        names
            .iter()
            .any(|name| name.starts_with("fixture.unreg.") && name.contains("Unregistered Clip")),
        "expected dotted unregistered provider entry, got {names:?}"
    );

    drop(library);
    owner.close().await.unwrap();
}
