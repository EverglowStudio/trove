#![cfg(not(target_arch = "wasm32"))]

#[path = "catalog_projection/browser_site.rs"]
mod browser_site;
#[path = "catalog_projection/budget.rs"]
mod budget;
#[path = "catalog_projection/hardening.rs"]
mod hardening;
#[path = "catalog_projection/quality.rs"]
mod quality;
#[path = "catalog_projection/retry.rs"]
mod retry;

use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path};
use tempfile::tempdir;
use trove_core::library::{
    Library,
    catalog::{
        facts::*,
        projection::{
            AccountScope, MAX_EXT_BYTES, MAX_SUMMARY_BYTES, PUBLICATION_PROVIDER, PromotionOutcome,
            PromotionRequest, PublicationMetadata, PublishedFile, SUMMARY_PROPERTY,
        },
        *,
    },
    views::{
        DirectoryKey, EntryIdentity, NativeViewLayout, ProviderViewSpec, ViewEntry,
        ViewLookupRequest, ViewPageRequest, ViewRef, presets,
    },
};
use weft_core::{
    ErrorCode,
    files::FileStore,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemEdge, ItemFile, ItemMutation,
        ItemOrderTarget, ItemQuery, ItemQueryOrder, ItemQueryScope, ItemRef, ItemSortDirection,
    },
    service::Owner,
};

const PROVIDER: &str = "fixture.provider";
const SPACE: &str = "projection";
const BYTES: &[u8] = b"fixture publication contents";

fn external(value: &str) -> ExternalId {
    ExternalId {
        namespace: PROVIDER.into(),
        value: value.into(),
    }
}

fn envelope(media: &str) -> Value {
    json!({
        "author": {"external_id": external("collection/42")},
        "work": {"external_id": external("entry/42/18"), "title": "Public title",
                 "summary": "Public summary", "published_at_ms": 1700000018000_i64},
        "media": {"external_id": external(media), "name": "18.bin", "kind": "document",
                  "mime": "application/octet-stream"},
        "tags": ["nature", "photo", "nature"]
    })
}

async fn publish(library: &Library, manifest: &weft_core::files::Manifest, name: &str) -> String {
    let result = library
        .apply(
            format!("publish-{name}"),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: name.into(),
                file: Some(ItemFile {
                    hash: manifest.hash.clone(),
                    size: manifest.size,
                    media_type: "application/octet-stream".into(),
                }),
                properties: Default::default(),
            }],
        )
        .await
        .unwrap();
    assert!(result.receipt.applied && result.receipt.durable);
    result.created_items["file"].clone()
}

async fn import(owner: &Owner, temp: &Path) -> weft_core::files::Manifest {
    owner
        .attach_files(FileStore::open(temp.join("cas")).unwrap())
        .unwrap();
    let path = temp.join("input");
    fs::write(&path, BYTES).unwrap();
    owner.files().unwrap().import_file(path).await.unwrap()
}

async fn edges(library: &Library, parent: &str, relation: &str) -> Vec<ItemEdge> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: parent.into(),
                    relation: relation.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            10,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries
        .into_iter()
        .map(|entry| entry.edge.unwrap())
        .collect()
}

async fn lookup(library: &Library, ty: &str, id: &str) -> String {
    let page = library
        .catalog()
        .lookup(Some(ty.into()), external(id), String::new(), 2)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    page.entries[0].item.id.clone()
}

#[tokio::test]
async fn published_file_replays_across_reopen_and_concurrent_representations_share_one_work() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let sibling = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let first_file = publish(&library, &manifest, "source.bin").await;
    let second_file = publish(&library, &manifest, "source-2.bin").await;
    let author = catalog
        .create(
            "existing-author".into(),
            Record {
                type_id: PUBLIC_IDENTITY_TYPE.into(),
                title: "Curated author".into(),
                external_id: Some(external("collection/42")),
                properties: [
                    (SOURCE_PROVIDER.into(), PROVIDER.into()),
                    ("fixture:curated".into(), true.into()),
                ]
                .into(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let directory = library
        .apply(
            "directory".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "dir".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: "Downloads".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "entry".into(),
                    parent: ItemRef::Temp("dir".into()),
                    child: ItemRef::Id(first_file.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: "source.bin".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let baseline = library.state().await.unwrap();
    let mut first = envelope("media/42/18/0");
    first["author"]["title"] = "Provider author".into();
    let mut second = envelope("media/42/18/1");
    second["media"]["name"] = "18-alt.jpg".into();
    second["media"]["kind"] = "image".into();
    second["media"]["mime"] = "image/jpeg".into();
    let first = serde_json::to_vec(&first).unwrap();
    let second = serde_json::to_vec(&second).unwrap();
    let peer_catalog = sibling.catalog();
    let first_metadata = PublicationMetadata::parse(&first).unwrap();
    let second_metadata = PublicationMetadata::parse(&second).unwrap();
    let before_midnight = 1_796_227_140_000;
    let after_midnight = 1_796_227_260_000;
    let (a, b) = tokio::join!(
        catalog.project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &first_file,
                first_published_at_ms: Some(before_midnight),
                ..PublishedFile::default()
            },
            &first_metadata,
        ),
        peer_catalog.project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &second_file,
                first_published_at_ms: Some(after_midnight),
                ..PublishedFile::default()
            },
            &second_metadata,
        ),
    );
    a.unwrap();
    b.unwrap();

    assert_eq!(
        author,
        lookup(&library, PUBLIC_IDENTITY_TYPE, "collection/42").await
    );
    let author_item = library.get(author.clone()).await.unwrap();
    assert_eq!(author_item.summary.title, "Curated author");
    assert_eq!(author_item.properties["fixture:curated"], true);
    let work_id = lookup(&library, WORK_TYPE, "entry/42/18").await;
    let work = library.get(work_id.clone()).await.unwrap();
    assert_eq!(work.summary.title, "Public title");
    assert_eq!(
        work.properties
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        [
            EXTERNAL_ID_PROPERTY,
            SOURCE_PROVIDER,
            SOURCE_KEY,
            SUMMARY_PROPERTY,
            DATE_FACTS,
            TimeField::Published.property()
        ]
        .into()
    );
    assert_eq!(work.properties[SUMMARY_PROPERTY], "Public summary");
    assert_eq!(
        work.properties[TimeField::Published.property()],
        1700000018000_i64
    );
    let dates: std::collections::BTreeMap<TimeField, TimeFact> =
        serde_json::from_value(work.properties[DATE_FACTS].clone()).unwrap();
    assert_eq!(
        dates[&TimeField::Published].value,
        TimeValue::Instant {
            utc_ms: 1700000018000
        }
    );
    let ordered = catalog
        .works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: vec![ItemQueryOrder::Time {
                    path: vec![TimeField::Published.property().into()],
                    direction: ItemSortDirection::Desc,
                }],
            },
            String::new(),
            1,
        )
        .await
        .unwrap();
    assert_eq!(ordered.entries[0].item.id, work_id);

    let authored = edges(&library, &author, AUTHORED_RELATION).await;
    assert_eq!(authored.len(), 1);
    assert_eq!(authored[0].child, work_id);
    assert_eq!(authored[0].properties[ROLE_PROPERTY], "author");
    assert_eq!(authored[0].properties[SOURCE_PROPERTY], PROVIDER);
    let tags = edges(&library, &work_id, WORK_TAG_RELATION).await;
    assert_eq!(tags.len(), 2);
    for tag in ["nature", "photo"] {
        let id = lookup(&library, TAG_TYPE, tag).await;
        assert!(tags.iter().any(|edge| edge.child == id));
        assert_eq!(
            catalog
                .works_by_tag(id, String::new(), 1)
                .await
                .unwrap()
                .entries[0]
                .item
                .id,
            work_id
        );
    }
    // Work -> File shortcut relation is retired; zero Work -> File edges are emitted.
    assert!(
        edges(&library, &work_id, WORK_FILE_RELATION)
            .await
            .is_empty()
    );
    let work_files = catalog.files_for_work(&work_id).await.unwrap();
    assert_eq!(work_files.len(), 2);
    for (id, meta_bytes) in [(&first_file, &first), (&second_file, &second)] {
        let parsed = PublicationMetadata::parse(meta_bytes).unwrap();
        let member_ext = parsed.member_external_id(PROVIDER).unwrap();
        let expected_file_key = identity::file_external_id(&member_ext, DEFAULT_VARIANT_KEY)
            .unwrap()
            .key()
            .unwrap();
        let file = library.get(id.clone()).await.unwrap();
        assert_eq!(file.summary.file.unwrap().hash, manifest.hash);
        assert!(file.summary.types.iter().any(|ty| ty == FILE_TYPE));
        assert_eq!(file.properties[EXTERNAL_ID_PROPERTY], expected_file_key);
        let parent_works = catalog.works_for_file(id).await.unwrap();
        assert_eq!(parent_works.len(), 1);
        assert_eq!(parent_works[0].summary.id, work_id);
    }
    let directory_entries = edges(
        &library,
        &directory.created_items["dir"],
        DIRECTORY_RELATION,
    )
    .await;
    assert_eq!(directory_entries[0].id, directory.created_edges["entry"]);
    assert_eq!(directory_entries[0].name, "source.bin");
    let artifacts = edges(&library, &work_id, WORK_ARTIFACT_RELATION).await;
    assert_eq!(artifacts.len(), 2);
    for artifact in artifacts {
        let bindings = edges(&library, &artifact.child, ARTIFACT_FILE_RELATION).await;
        let [binding] = bindings.as_slice() else {
            panic!("one canonical binding for each logical member");
        };
        let (expected, kind, mime, key) = if binding.child == first_file {
            (
                before_midnight,
                "document",
                "application/octet-stream",
                "media/42/18/0",
            )
        } else {
            assert_eq!(binding.child, second_file);
            (after_midnight, "image", "image/jpeg", "media/42/18/1")
        };
        assert_eq!(binding.properties[MEDIA_KIND], kind);
        assert_eq!(binding.properties[MEDIA_MIME], mime);
        assert_eq!(binding.properties[SOURCE_PROVIDER], PROVIDER);
        assert_eq!(
            binding.properties[PRESENTATION_FACTS]["provider_file_id"],
            key
        );
        let member = library.catalog().get(artifact.child).await.unwrap();
        assert_eq!(
            member.properties[TimeField::FirstImport.property()],
            expected
        );
        assert_eq!(
            member.properties[TimeField::LatestImport.property()],
            expected
        );
        assert_eq!(
            binding.properties[TimeField::BindingImported.property()],
            expected
        );
    }
    let ready = library.state().await.unwrap();
    assert_eq!(ready.item_count, baseline.item_count + 5);
    // 1 authored + 2 tagged + 2 has_artifact + 2 representation = 7 (Work -> File retired).
    assert_eq!(ready.edge_count, baseline.edge_count + 7);
    assert_eq!(ready.change_head, baseline.change_head + 2);
    drop(sibling);
    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open_existing(&db).await.unwrap();
    owner
        .attach_files(FileStore::open(temp.path().join("cas")).unwrap())
        .unwrap();
    let library = Library::local(owner.clone(), SPACE);
    library
        .catalog()
        .project_publication(PROVIDER, &first_file, &first)
        .await
        .unwrap();
    library
        .catalog()
        .project_publication(PROVIDER, &second_file, &second)
        .await
        .unwrap();
    assert_eq!(ready, library.state().await.unwrap());
    assert!(
        edges(&library, &work_id, WORK_FILE_RELATION)
            .await
            .is_empty()
    );
    assert_eq!(
        library
            .catalog()
            .files_for_work(&work_id)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(tags, edges(&library, &work_id, WORK_TAG_RELATION).await);
    assert_eq!(authored, edges(&library, &author, AUTHORED_RELATION).await);
    // A previously cataloged work can already have both a publication day
    // and other source dates. The precise instant replaces only its own day.
    let key = external("entry/42/18").key().unwrap();
    let origin = FactOrigin {
        source_key: key.clone(),
        field: "fixture date".into(),
    };
    let other_date = normalize::normalize_time(
        TimeField::ContentCreated,
        Some(TimeInput::EpochMilliseconds(17)),
        origin.clone(),
        None,
    );
    let day = normalize::normalize_time(
        TimeField::Published,
        Some(TimeInput::Text("2000-01-01".into())),
        origin,
        None,
    );
    library
        .apply(
            "set-earlier-dates".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(work_id.clone()),
                mutations: fact_property_mutations(&Facts {
                    source: Some(SourceFacts {
                        provider: Some(PROVIDER.into()),
                        key,
                    }),
                    times: vec![day, other_date.clone()],
                    ..Facts::default()
                })
                .unwrap(),
            }],
        )
        .await
        .unwrap();
    library
        .catalog()
        .project_publication(PROVIDER, &first_file, &first)
        .await
        .unwrap();
    let updated = library.get(work_id.clone()).await.unwrap();
    assert!(
        !updated
            .properties
            .contains_key(TimeField::Published.civil_property())
    );
    assert_eq!(
        updated.properties[TimeField::Published.property()],
        1700000018000_i64
    );
    assert_eq!(updated.properties[TimeField::ContentCreated.property()], 17);
    assert_eq!(
        updated.properties[DATE_FACTS]["content_created"],
        json!(other_date)
    );
    let path = temp.path().join("replacement");
    fs::write(&path, b"verified replacement").unwrap();
    let replacement = owner.files().unwrap().import_file(path).await.unwrap();
    let file = ItemFile {
        hash: replacement.hash,
        size: replacement.size,
        media_type: "application/octet-stream".into(),
    };
    library
        .apply(
            "reimport-content".into(),
            None,
            vec![ItemMutation::SetFile {
                item: ItemRef::Id(first_file.clone()),
                file: file.clone(),
            }],
        )
        .await
        .unwrap();
    let reopened_artifacts = edges(&library, &work_id, WORK_ARTIFACT_RELATION).await;
    let reimported = after_midnight + 86_400_000;
    let catalog = library.catalog();
    catalog
        .project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &first_file,
                file: Some(&file),
                first_published_at_ms: Some(before_midnight),
                reimported_at_ms: Some(reimported),
                ..PublishedFile::default()
            },
            &first_metadata,
        )
        .await
        .unwrap();
    let after = library.state().await.unwrap();
    catalog
        .project_publication(PROVIDER, &first_file, &first)
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap(), after);
    assert_eq!(
        edges(&library, &work_id, WORK_ARTIFACT_RELATION).await,
        reopened_artifacts
    );
    for artifact in reopened_artifacts {
        let binding = edges(&library, &artifact.child, ARTIFACT_FILE_RELATION).await;
        if binding[0].child == first_file {
            let artifact = catalog.get(artifact.child).await.unwrap();
            assert_eq!(
                artifact.properties[TimeField::FirstImport.property()],
                before_midnight
            );
            assert_eq!(
                artifact.properties[TimeField::LatestImport.property()],
                reimported
            );
        }
    }
    let mut reader = owner
        .files()
        .unwrap()
        .open_reader(&manifest.hash)
        .await
        .unwrap();
    assert_eq!(reader.read_at(0, manifest.size).unwrap().as_ref(), BYTES);
    drop(reader);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn rejects_unlisted_fields_invalid_input_and_conflicting_bindings_before_any_write() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file = publish(&library, &manifest, "fixture.bin").await;
    let example = envelope("media/42/18/0");
    let before = library.state().await.unwrap();
    for path in [
        "",
        "/author",
        "/author/external_id",
        "/work",
        "/work/external_id",
        "/media",
        "/media/external_id",
    ] {
        let mut bad = example.clone();
        bad.pointer_mut(path).unwrap()["private_parameter"] =
            json!({"nested": "private-fixture-value"});
        let error = catalog
            .project_publication(PROVIDER, &file, &serde_json::to_vec(&bad).unwrap())
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert!(!error.to_string().contains("private-fixture-value"));
    }
    let good = example.to_string();
    let mut conflicting_dates = example.clone();
    conflicting_dates["work"]["published_at"] = json!("2020-01-09");
    let mut bad_inputs = vec![
        serde_json::to_vec(&conflicting_dates).unwrap(),
        Vec::new(),
        b"{".to_vec(),
        format!("{good}[]").into_bytes(),
        good.replacen("\"title\":", "\"title\":\"duplicate\",\"title\":", 1)
            .into_bytes(),
        [good.as_bytes(), &vec![b' '; 1024 * 1024]].concat(),
    ];
    for (path, value) in [
        ("/author", Value::Null),
        ("/work/title", json!("")),
        ("/media/name", json!("../private.txt")),
        ("/media/kind", json!("undefined-kind")),
        ("/media/kind", json!({"document": null})),
        ("/work/published_at_ms", json!(1.5)),
        ("/work/summary", Value::Null),
        ("/media/mime", json!("broken")),
        ("/media/external_id", json!([PROVIDER, "media/42/18/0"])),
        ("/work/external_id/value", json!(" ")),
        ("/tags", json!(["ok", 3])),
    ] {
        let mut bad = example.clone();
        *bad.pointer_mut(path).unwrap() = value;
        bad_inputs.push(serde_json::to_vec(&bad).unwrap());
    }
    for bad in bad_inputs {
        assert_eq!(
            catalog
                .project_publication(PROVIDER, &file, &bad)
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
    assert_eq!(before, library.state().await.unwrap());
    let make = |provider: &str| Record {
        type_id: PUBLIC_IDENTITY_TYPE.into(),
        title: "Already registered".into(),
        external_id: Some(external("collection/42")),
        properties: [(SOURCE_PROVIDER.into(), json!(provider))].into(),
    };
    let other_author = catalog
        .create("other-author".into(), make("other.provider"))
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let shared = good.as_bytes();
    let before = library.state().await.unwrap();
    assert_eq!(
        catalog
            .project_publication(PROVIDER, &other_author, shared)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        catalog
            .project_publication(PROVIDER, &file, shared)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(before, library.state().await.unwrap());
    catalog
        .create("duplicate-author".into(), make(PROVIDER))
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    assert_eq!(
        catalog
            .project_publication(PROVIDER, &file, shared)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(before, library.state().await.unwrap());
    assert!(library.get(file).await.unwrap().properties.is_empty());
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn shared_file_keeps_distinct_members_and_rejects_a_member_rebound_to_other_bytes() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    // Distinct logical members with identical CAS bytes must hold independent File items
    // so write-ownership isolation prevents cross-member File hijacking.
    let file_one = publish(&library, &manifest, "shared-1.bin").await;
    let file_two = publish(&library, &manifest, "shared-2.bin").await;
    let first = envelope("media/1");
    let mut second = envelope("media/2");
    second["media"]["name"] = json!("second.bin");
    catalog
        .project_publication(PROVIDER, &file_one, &serde_json::to_vec(&first).unwrap())
        .await
        .unwrap();
    // Reusing file_one for a DIFFERENT logical member must fail closed!
    let hijack = catalog
        .project_publication(PROVIDER, &file_one, &serde_json::to_vec(&second).unwrap())
        .await
        .unwrap_err();
    assert_eq!(hijack.code, ErrorCode::FailedPrecondition);

    catalog
        .project_publication(PROVIDER, &file_two, &serde_json::to_vec(&second).unwrap())
        .await
        .unwrap();
    // Replay on the same owning File item is strictly idempotent.
    catalog
        .project_publication(PROVIDER, &file_one, &serde_json::to_vec(&first).unwrap())
        .await
        .unwrap();

    let work = lookup(&library, WORK_TYPE, "entry/42/18").await;
    let members = edges(&library, &work, WORK_ARTIFACT_RELATION).await;
    assert_eq!(members.len(), 2);
    let mut names = std::collections::BTreeSet::new();
    let mut bound_files = std::collections::BTreeSet::new();
    for member in members {
        let bindings = edges(&library, &member.child, ARTIFACT_FILE_RELATION).await;
        assert_eq!(bindings.len(), 1);
        bound_files.insert(bindings[0].child.clone());
        names.insert(bindings[0].name.clone());
    }
    assert_eq!(names, ["18.bin".to_owned(), "second.bin".to_owned()].into());
    assert_eq!(bound_files, [file_one, file_two].into());
    assert!(edges(&library, &work, WORK_FILE_RELATION).await.is_empty());

    let input = temp.path().join("different");
    fs::write(&input, b"different content").unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let other = publish(&library, &manifest, "different.bin").await;
    let before = library.state().await.unwrap();
    let error = catalog
        .project_publication(PROVIDER, &other, &serde_json::to_vec(&second).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    assert_eq!(before, library.state().await.unwrap());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn independent_sqlite_owners_bind_the_same_author_during_projection() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file = publish(&library, &manifest, "file.bin").await;
    let other = Owner::open_existing(&db).await.unwrap();
    let subscriber = Library::local(other.clone(), SPACE);
    let subscriptions = subscriber.catalog();
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Public author".into(),
        external_id: external("collection/42"),
        source_provider: PROVIDER.into(),
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "node-a".into(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
        },
    };
    let collection = SubscriptionDraft {
        kind: SubscriptionKind::Collection,
        external_id: external("collection/other"),
        ..draft.clone()
    };
    let mut metadata = envelope("media/42/18/0");
    metadata["author"]["title"] = draft.title.clone().into();
    metadata.as_object_mut().unwrap().remove("tags");
    metadata["work"].as_object_mut().unwrap().remove("summary");
    metadata["work"]
        .as_object_mut()
        .unwrap()
        .remove("published_at_ms");
    metadata["media"].as_object_mut().unwrap().remove("mime");
    let data = serde_json::to_vec(&metadata).unwrap();
    let before = library.state().await.unwrap();
    let (projected, bound) = tokio::join!(
        catalog.project_publication(PROVIDER, &file, &data),
        subscriptions.ensure_subscription("bind-author".into(), draft.clone()),
    );
    projected.unwrap();
    let bound = bound.unwrap();
    assert_eq!(bound.subscription, draft);
    assert_eq!(
        bound.item_id,
        lookup(&library, PUBLIC_IDENTITY_TYPE, "collection/42").await
    );
    let work = lookup(&library, WORK_TYPE, "entry/42/18").await;
    assert_eq!(
        edges(&library, &bound.item_id, AUTHORED_RELATION).await[0].child,
        work
    );
    assert_eq!(
        library.state().await.unwrap().item_count,
        before.item_count + 3
    );
    let before_replay = subscriber.state().await.unwrap();
    subscriptions
        .project_publication(PROVIDER, &file, &data)
        .await
        .unwrap();
    assert_eq!(subscriber.state().await.unwrap(), before_replay);
    assert_eq!(
        catalog
            .subscription(bound.item_id)
            .await
            .unwrap()
            .subscription,
        draft
    );

    subscriptions
        .ensure_subscription("bind-collection".into(), collection.clone())
        .await
        .unwrap();
    metadata["author"]["external_id"] = serde_json::to_value(collection.external_id).unwrap();
    let before_conflict = subscriber.state().await.unwrap();
    assert_eq!(
        catalog
            .project_publication(PROVIDER, &file, &serde_json::to_vec(&metadata).unwrap())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(subscriber.state().await.unwrap(), before_conflict);
    drop(subscriber);
    other.close().await.unwrap();
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn authorless_public_metadata_projects_work_media_and_tags_without_author() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("library.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_id = publish(&library, &manifest, "authorless.bin").await;
    let mut metadata = envelope("media/authorless/1");
    metadata.as_object_mut().unwrap().remove("author");
    let data = serde_json::to_vec(&metadata).unwrap();
    PublicationMetadata::parse(&data).unwrap();

    catalog
        .project_publication(PROVIDER, &file_id, &data)
        .await
        .unwrap();

    let work_id = lookup(&library, WORK_TYPE, "entry/42/18").await;
    assert!(
        edges(&library, &work_id, WORK_FILE_RELATION)
            .await
            .is_empty()
    );
    let work_files = catalog.files_for_work(&work_id).await.unwrap();
    assert_eq!(work_files.len(), 1);
    assert_eq!(work_files[0].summary.id, file_id);
    let tag_edges = edges(&library, &work_id, WORK_TAG_RELATION).await;
    assert_eq!(tag_edges.len(), 2);

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn vnext_ext_cap_lazy_work_body_and_multi_variant_representations() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("vnext.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let alt_path = temp.path().join("input-alt");
    fs::write(&alt_path, b"second variant bytes for quality upgrade").unwrap();
    let alt_manifest = owner.files().unwrap().import_file(alt_path).await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let orig_file = publish(&library, &manifest, "orig.mp4").await;
    let hd_file = publish(&library, &alt_manifest, "hd.mp4").await;

    // 1. Oversized `trove:ext` (> 4 KiB) is rejected at parse time.
    let mut oversized = envelope("media/ext-too-big/0");
    oversized["work"]["ext"] = json!({ "blob": "x".repeat(MAX_EXT_BYTES + 16) });
    assert_eq!(
        PublicationMetadata::parse(&serde_json::to_vec(&oversized).unwrap())
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidArgument
    );

    // 2. Short summary (<= 2 KiB) stays inline on Work with zero `trove:work_body` created.
    let mut short = envelope("media/vnext/0");
    short["work"]["external_id"] = serde_json::to_value(external("entry/vnext/1")).unwrap();
    short["work"]["summary"] = json!("Short inline summary");
    short["work"]["source_url"] = json!("https://example.invalid/posts/1");
    short["work"]["source_host"] = json!("example.invalid");
    short["work"]["collection"] = json!("favorites");
    short["work"]["ext"] = json!({ "alpha": 1, "keep": "original" });
    short["media"]["kind"] = json!("video");
    short["media"]["mime"] = json!("video/mp4");
    short["media"]["width"] = json!(1920);
    short["media"]["height"] = json!(1080);
    short["media"]["duration_ms"] = json!(12_500);
    short["media"]["variant_key"] = json!("original");
    short["media"]["is_preferred"] = json!(true);
    let short_meta = PublicationMetadata::parse(&serde_json::to_vec(&short).unwrap()).unwrap();
    catalog
        .project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &orig_file,
                first_published_at_ms: Some(1_796_227_200_000),
                ..PublishedFile::default()
            },
            &short_meta,
        )
        .await
        .unwrap();

    let work_id = lookup(&library, WORK_TYPE, "entry/vnext/1").await;
    assert!(
        edges(&library, &work_id, HAS_BODY_RELATION)
            .await
            .is_empty()
    );
    let work = library.get(work_id.clone()).await.unwrap();
    assert_eq!(
        work.properties[SOURCE_URL],
        "https://example.invalid/posts/1"
    );
    assert_eq!(work.properties[SOURCE_HOST], "example.invalid");
    assert_eq!(work.properties[EXT_PROPERTY]["alpha"], 1);
    assert_eq!(work.properties[EXT_PROPERTY]["keep"], "original");

    // 3. Field-level `ext_patch_mutations` updates one key without clobbering siblings,
    //    and a second projection with > 2 KiB body lazily creates a `trove:work_body`
    //    plus a second `trove:representation` variant on the SAME `trove:artifact`.
    let patch_mutations = ext_patch_mutations(
        ItemRef::Id(work_id.clone()),
        work.properties.get(EXT_PROPERTY).and_then(Value::as_object),
        &serde_json::from_value(json!({ "beta": "added" })).unwrap(),
    )
    .unwrap();
    library
        .apply("ext-field-patch".into(), None, patch_mutations)
        .await
        .unwrap();
    let long_body = "Long body paragraph for lazy text storage. ".repeat(80);
    assert!(long_body.len() > MAX_SUMMARY_BYTES);
    let mut second_variant = short.clone();
    second_variant["work"]["body"] = json!(long_body);
    second_variant["work"]["body_format"] = json!("markdown");
    second_variant["work"]["ext"] = json!({ "gamma": true });
    second_variant["media"]["variant_key"] = json!("1080p");
    second_variant["media"]["is_preferred"] = json!(false);
    let second_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&second_variant).unwrap()).unwrap();
    catalog
        .project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &hd_file,
                first_published_at_ms: Some(1_796_227_260_000),
                ..PublishedFile::default()
            },
            &second_meta,
        )
        .await
        .unwrap();

    let updated_work = library.get(work_id.clone()).await.unwrap();
    assert_eq!(updated_work.properties[BODY_FORMAT_PROPERTY], "markdown");
    assert!(
        updated_work.properties[SUMMARY_PROPERTY]
            .as_str()
            .unwrap()
            .len()
            <= MAX_SUMMARY_BYTES
    );
    assert_eq!(updated_work.properties[EXT_PROPERTY]["alpha"], 1);
    assert_eq!(updated_work.properties[EXT_PROPERTY]["keep"], "original");
    assert_eq!(updated_work.properties[EXT_PROPERTY]["beta"], "added");
    assert_eq!(updated_work.properties[EXT_PROPERTY]["gamma"], true);
    let body_edges = edges(&library, &work_id, HAS_BODY_RELATION).await;
    assert_eq!(body_edges.len(), 1);
    let body_item = library.get(body_edges[0].child.clone()).await.unwrap();
    assert_eq!(body_item.summary.kind, ItemContentKind::Text);
    assert!(body_item.summary.types.iter().any(|t| t == WORK_BODY_TYPE));

    let artifact_edges = edges(&library, &work_id, WORK_ARTIFACT_RELATION).await;
    assert_eq!(artifact_edges.len(), 1);
    let reps = edges(&library, &artifact_edges[0].child, ARTIFACT_FILE_RELATION).await;
    assert_eq!(reps.len(), 2);
    assert!(reps.iter().any(|e| {
        e.child == orig_file
            && e.properties[VARIANT_KEY] == "original"
            && e.properties[IS_PREFERRED] == true
            && e.properties[WIDTH] == 1920
            && e.properties[HEIGHT] == 1080
            && e.properties[DURATION_MS] == 12_500
    }));
    assert!(reps.iter().any(|e| {
        e.child == hd_file
            && e.properties[VARIANT_KEY] == "1080p"
            && e.properties[IS_PREFERRED] == false
    }));

    // Write-ownership isolation: each File item carries only its canonical (member, variant) claim.
    let member_ext = short_meta.member_external_id(PROVIDER).unwrap();
    let orig_item = library.get(orig_file).await.unwrap();
    let hd_item = library.get(hd_file).await.unwrap();
    assert_eq!(
        orig_item.properties,
        [(
            EXTERNAL_ID_PROPERTY.into(),
            identity::file_external_id(&member_ext, "original")
                .unwrap()
                .key()
                .unwrap()
                .into()
        )]
        .into()
    );
    assert_eq!(
        hd_item.properties,
        [(
            EXTERNAL_ID_PROPERTY.into(),
            identity::file_external_id(&member_ext, "1080p")
                .unwrap()
                .key()
                .unwrap()
                .into()
        )]
        .into()
    );
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn atomic_three_branch_local_to_provider_promotion() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("promote.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest_a = import(&owner, temp.path()).await;
    let alt_path = temp.path().join("input-b");
    fs::write(&alt_path, b"second local variant bytes").unwrap();
    let manifest_b = owner.files().unwrap().import_file(alt_path).await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();

    let file_a = publish(&library, &manifest_a, "local-a.mp4").await;
    let file_b = publish(&library, &manifest_b, "local-b.mp4").await;
    library
        .apply(
            "tag-local-files".into(),
            None,
            vec![
                ItemMutation::AddType {
                    item: ItemRef::Id(file_a.clone()),
                    type_id: FILE_TYPE.into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(file_b.clone()),
                    type_id: FILE_TYPE.into(),
                },
            ],
        )
        .await
        .unwrap();

    // Seed two local shells (work + artifact + representation + source_location + tag).
    let seed = library
        .apply(
            "seed-local-shells".into(),
            None,
            vec![
                record_mutation(
                    "tag".into(),
                    Record {
                        type_id: TAG_TYPE.into(),
                        title: "Curated".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "work-a".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Local Clip A".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "work-a".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art-a".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Local Clip A".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "art-a".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "loc-a".into(),
                    Record {
                        type_id: SOURCE_LOCATION_TYPE.into(),
                        title: "clip-a.mp4".into(),
                        external_id: None,
                        properties: [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (SOURCE_PARENT_DIR.into(), "inbox".into()),
                            (SOURCE_REL_PATH.into(), "inbox/clip-a.mp4".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Link {
                    temp_id: "wa".into(),
                    parent: ItemRef::Temp("work-a".into()),
                    child: ItemRef::Temp("art-a".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "ra".into(),
                    parent: ItemRef::Temp("art-a".into()),
                    child: ItemRef::Id(file_a.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "clip-a.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "la".into(),
                    parent: ItemRef::Temp("art-a".into()),
                    child: ItemRef::Temp("loc-a".into()),
                    relation: LOCATED_AT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "ta".into(),
                    parent: ItemRef::Temp("work-a".into()),
                    child: ItemRef::Temp("tag".into()),
                    relation: WORK_TAG_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "user".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                record_mutation(
                    "work-b".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Local Clip B".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "work-b".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art-b".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Local Clip B".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: "art-b".into(),
                        }),
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "loc-b".into(),
                    Record {
                        type_id: SOURCE_LOCATION_TYPE.into(),
                        title: "clip-b.mp4".into(),
                        external_id: None,
                        properties: [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (SOURCE_PARENT_DIR.into(), "archive".into()),
                            (SOURCE_REL_PATH.into(), "archive/clip-b.mp4".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Link {
                    temp_id: "wb".into(),
                    parent: ItemRef::Temp("work-b".into()),
                    child: ItemRef::Temp("art-b".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "rb".into(),
                    parent: ItemRef::Temp("art-b".into()),
                    child: ItemRef::Id(file_b.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "clip-b.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "1080p".into()),
                        (IS_PREFERRED.into(), false.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "lb".into(),
                    parent: ItemRef::Temp("art-b".into()),
                    child: ItemRef::Temp("loc-b".into()),
                    relation: LOCATED_AT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let art_a = seed.created_items["art-a"].clone();
    let work_a = seed.created_items["work-a"].clone();
    let art_b = seed.created_items["art-b"].clone();
    let tag_id = seed.created_items["tag"].clone();

    let mut payload = envelope("media/promo/0");
    payload["work"]["external_id"] = serde_json::to_value(external("entry/promo/1")).unwrap();
    payload["media"]["kind"] = json!("video");
    payload["media"]["mime"] = json!("video/mp4");
    let metadata = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    let version = library.state().await.unwrap().applied_version;

    // Branch 1: target deleted suppression fence prevents any graph mutation.
    let suppressed = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_a,
            provider: PROVIDER,
            metadata: &metadata,
            view: None,
            account_scope: None,
            target_deleted: true,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
            expected_version: version.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(
        suppressed,
        PromotionOutcome::SuppressedByDeletion { .. }
    ));
    assert_eq!(library.state().await.unwrap().applied_version, version);

    // A promotion must never expose a transferred claim without retiring the old owner.
    let mut large = payload.clone();
    large["tags"] = json!((0..90).map(|i| format!("tag-{i}")).collect::<Vec<_>>());
    let large = PublicationMetadata::parse(&serde_json::to_vec(&large).unwrap()).unwrap();
    let error = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_a,
            provider: PROVIDER,
            metadata: &large,
            view: None,
            account_scope: None,
            target_deleted: false,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
            expected_version: version.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert!(
        error
            .message
            .unwrap()
            .contains("single atomic mutation unit")
    );
    assert_eq!(library.state().await.unwrap().applied_version, version);

    // Branch 2: create canonical entity, migrate representation + location + user tag, retire local shell.
    let created = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_a,
            provider: PROVIDER,
            metadata: &metadata,
            view: None,
            account_scope: None,
            target_deleted: false,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
            expected_version: version.clone(),
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        work_id: canonical_work,
        artifact_id: canonical_artifact,
        retired_artifact_id,
        retired_work_id,
        retired_binding_edge_ids,
        created_binding_edge_ids,
    } = created
    else {
        panic!("expected CreatedCanonical, got {created:?}");
    };
    assert_ne!(canonical_artifact, art_a);
    assert_eq!(retired_artifact_id, art_a);
    assert_eq!(retired_work_id.as_deref(), Some(work_a.as_str()));
    assert_eq!(retired_binding_edge_ids.len(), 1);
    assert_eq!(created_binding_edge_ids.len(), 1);
    assert!(!library.get(art_a.clone()).await.unwrap().summary.alive);
    assert!(!library.get(work_a).await.unwrap().summary.alive);
    assert!(
        edges(&library, &canonical_work, WORK_TAG_RELATION)
            .await
            .iter()
            .any(|e| e.child == tag_id)
    );
    assert_eq!(
        edges(&library, &canonical_artifact, LOCATED_AT_RELATION)
            .await
            .len(),
        1
    );

    // Stale expected_version is rejected with Aborted.
    assert_eq!(
        catalog
            .promote_local_member(PromotionRequest {
                source_artifact_id: &art_b,
                provider: PROVIDER,
                metadata: &metadata,
                view: None,
                account_scope: None,
                target_deleted: false,
                retained_work_id: None,
                block_work_retirement: false,
                retained_source_bindings: BTreeSet::new(),
                expected_version: version,
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );

    // Branch 3: merge second local shell (different variant_key + location) into existing canonical Artifact.
    let current = library.state().await.unwrap().applied_version;
    let merged = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_b,
            provider: PROVIDER,
            metadata: &metadata,
            view: None,
            account_scope: None,
            target_deleted: false,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
            expected_version: current,
        })
        .await
        .unwrap();
    let PromotionOutcome::MergedIntoExisting {
        work_id: merged_work,
        artifact_id: merged_artifact,
        retired_artifact_id: merged_retired_art,
        retired_work_id: merged_retired_work,
        added_variants,
        added_locations,
        retired_binding_edge_ids: merged_retired_edges,
        created_binding_edge_ids: merged_created_edges,
    } = merged
    else {
        panic!("expected MergedIntoExisting, got {merged:?}");
    };
    assert_eq!(merged_work, canonical_work);
    assert_eq!(merged_artifact, canonical_artifact);
    assert_eq!(merged_retired_art, art_b);
    assert_eq!(
        merged_retired_work.as_deref(),
        Some(seed.created_items["work-b"].as_str())
    );
    assert_eq!(added_variants, vec!["1080p".to_owned()]);
    assert_eq!(added_locations, 1);
    assert_eq!(merged_retired_edges.len(), 1);
    assert_eq!(merged_created_edges.len(), 1);
    assert_eq!(
        edges(&library, &canonical_artifact, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        2
    );
    assert_eq!(
        edges(&library, &canonical_artifact, LOCATED_AT_RELATION)
            .await
            .len(),
        2
    );
    assert!(!library.get(art_b).await.unwrap().summary.alive);

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn subscription_and_projection_preserve_plugin_and_view_providers_when_distinct() {
    const PLUGIN_ID: &str = "management-fixture";
    const VIEW_ID: &str = "synthetic";

    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("sub-view.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();

    let file_a = publish(&library, &manifest, "a.bin").await;
    let file_b = publish(&library, &manifest, "b.bin").await;
    let view = ProviderViewSpec {
        id: VIEW_ID.into(),
        label: "Synthetic".into(),
        short_code: Some("sy".into()),
        layout: NativeViewLayout::CreatorWorks,
        creator_role: None,
        group_as_work_in_date_type: true,
        date_keep_videos_flat: false,
        date_creator_split_at: None,
        date_source_label: None,
    };
    let make_draft = |value: &str, provider: &str| SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Creator".into(),
        external_id: ExternalId {
            namespace: PLUGIN_ID.into(),
            value: value.into(),
        },
        source_provider: provider.into(),
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "node-a".into(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
        },
    };
    let make_meta = |author_val: &str, work_val: &str, media_val: &str| {
        let ext = |v: &str| json!({ "namespace": PLUGIN_ID, "value": v });
        let payload = json!({
            "author": { "external_id": ext(author_val), "title": "Creator" },
            "work": { "external_id": ext(work_val), "title": "Work" },
            "media": { "external_id": ext(media_val), "name": "clip.bin", "kind": "document" }
        });
        PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap()
    };

    // Ordering A: ensure_subscription -> project_metadata (view.id != plugin_id) -> observe -> re-ensure.
    let draft_a = make_draft("creator/a", PLUGIN_ID);
    let bound_a = catalog
        .ensure_subscription("ensure-a-1".into(), draft_a.clone())
        .await
        .unwrap();
    let meta_a = make_meta("creator/a", "work/a", "media/a");
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &file_a,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &meta_a,
        )
        .await
        .unwrap();

    // Raw CRDT item preserves view SOURCE_PROVIDER for view grouping and plugin PUBLICATION_PROVIDER.
    let raw_a = library.get(bound_a.item_id.clone()).await.unwrap();
    assert_eq!(raw_a.properties[SOURCE_PROVIDER], VIEW_ID);
    assert_eq!(raw_a.properties[PUBLICATION_PROVIDER], PLUGIN_ID);

    // Observing and re-ensuring under PLUGIN_ID succeeds without conflict.
    let observed_a = catalog.subscription(bound_a.item_id.clone()).await.unwrap();
    assert_eq!(observed_a.subscription, draft_a);
    let (reused_a, created) = catalog
        .ensure_subscription_outcome("ensure-a-2".into(), draft_a.clone())
        .await
        .unwrap();
    assert!(!created);
    assert_eq!(reused_a, observed_a);

    // Re-ensuring under wrong provider OR under the short view ID is rejected.
    for wrong_provider in ["other-plugin", VIEW_ID] {
        assert_eq!(
            catalog
                .ensure_subscription(
                    format!("ensure-a-wrong-{wrong_provider}"),
                    make_draft("creator/a", wrong_provider),
                )
                .await
                .unwrap_err()
                .code,
            ErrorCode::FailedPrecondition
        );
    }

    // Ordering B: project_metadata (view.id != plugin_id) FIRST -> ensure_subscription -> replay.
    let meta_b = make_meta("creator/b", "work/b", "media/b");
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &file_b,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &meta_b,
        )
        .await
        .unwrap();
    let draft_b = make_draft("creator/b", PLUGIN_ID);
    let (bound_b, created_b) = catalog
        .ensure_subscription_outcome("ensure-b-1".into(), draft_b.clone())
        .await
        .unwrap();
    assert!(created_b);
    assert_eq!(bound_b.subscription, draft_b);

    // Binding subscription onto projected author must NOT clobber view SOURCE_PROVIDER.
    let raw_b = library.get(bound_b.item_id.clone()).await.unwrap();
    assert_eq!(raw_b.properties[SOURCE_PROVIDER], VIEW_ID);
    assert_eq!(raw_b.properties[PUBLICATION_PROVIDER], PLUGIN_ID);
    assert_eq!(
        catalog
            .subscription(bound_b.item_id)
            .await
            .unwrap()
            .subscription,
        draft_b
    );

    // Replaying projection with view is strictly idempotent; replaying without view
    // preserves SOURCE_PROVIDER = VIEW_ID; spoofing with VIEW_ID as publisher fails.
    let version = library.state().await.unwrap().applied_version;
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &file_b,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &meta_b,
        )
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap().applied_version, version);
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &file_b,
                ..PublishedFile::default()
            },
            &meta_b,
        )
        .await
        .unwrap();
    let raw_b_after = library.get(raw_b.summary.id.clone()).await.unwrap();
    assert_eq!(raw_b_after.properties[SOURCE_PROVIDER], VIEW_ID);
    assert_eq!(raw_b_after.properties[PUBLICATION_PROVIDER], PLUGIN_ID);
    assert_eq!(
        catalog
            .project_metadata(
                VIEW_ID,
                PublishedFile {
                    item_id: &file_b,
                    ..PublishedFile::default()
                },
                &meta_b,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn source_tree_live_publication_upserts_location_updates_moves_and_rejects_traversal() {
    Box::pin(source_tree_live_publication_fixture()).await;
}

async fn view_page_boxed(
    views: &trove_core::library::views::Views<'_, Library>,
    request: ViewPageRequest,
) -> trove_core::library::views::ViewPage {
    Box::pin(views.page(request)).await.unwrap()
}

async fn view_lookup_boxed(
    views: &trove_core::library::views::Views<'_, Library>,
    request: ViewLookupRequest,
) -> Option<ViewEntry> {
    Box::pin(views.lookup(request)).await.unwrap().entry
}

async fn source_tree_live_publication_fixture() {
    const PLUGIN_ID: &str = "fixture.drive";
    const VIEW_ID: &str = "drive";

    let temp = tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("source-tree.sqlite").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();

    let clip_file = publish(&library, &manifest, "clip.mp4").await;
    let top_file = publish(&library, &manifest, "top.mp4").await;
    let direct_file = publish(&library, &manifest, "direct.mp4").await;

    let view = ProviderViewSpec {
        id: VIEW_ID.into(),
        label: VIEW_ID.into(),
        short_code: Some("dr".into()),
        layout: NativeViewLayout::SourceTree,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_creator_split_at: None,
        date_source_label: None,
    };

    let make_payload = |work_id: &str,
                        media_id: &str,
                        name: &str,
                        direct_rel: Option<&str>,
                        ext_rel: Option<&str>,
                        root_folder_id: Option<&str>| {
        let mut media = json!({
            "external_id": { "namespace": PLUGIN_ID, "value": media_id },
            "name": name,
            "kind": "video",
            "mime": "video/mp4",
        });
        if let Some(rel) = direct_rel {
            media["source_rel_path"] = json!(rel);
        }
        let mut ext = serde_json::Map::new();
        if let Some(rel) = ext_rel {
            ext.insert("source_rel_path".into(), json!(rel));
        }
        if let Some(root) = root_folder_id {
            ext.insert("root_folder_id".into(), json!(root));
        }
        if !ext.is_empty() {
            media["ext"] = Value::Object(ext);
        }
        serde_json::to_vec(&json!({
            "work": {
                "external_id": { "namespace": PLUGIN_ID, "value": work_id },
                "title": name,
            },
            "media": media,
        }))
        .unwrap()
    };

    // Path traversal and empty/invalid paths must fail cleanly before any DB write.
    let before = library.state().await.unwrap();
    for bad in [
        "../escape.mp4",
        "dir_a/../escape.mp4",
        "./clip.mp4",
        "dir_a/./clip.mp4",
        "/",
        "///",
        "/Users/secret/file.jpg",
        "https://cdn.example.org/a?token=secret",
        "dir_a\\escape.mp4",
    ] {
        let ext_payload = make_payload("w/bad", "m/bad", "bad.mp4", None, Some(bad), None);
        assert_eq!(
            PublicationMetadata::parse(&ext_payload).err().unwrap().code,
            ErrorCode::InvalidArgument,
            "ext source_rel_path {bad:?} must be rejected"
        );
        let direct_payload = make_payload("w/bad", "m/bad", "bad.mp4", Some(bad), None, None);
        assert_eq!(
            PublicationMetadata::parse(&direct_payload)
                .err()
                .unwrap()
                .code,
            ErrorCode::InvalidArgument,
            "direct source_rel_path {bad:?} must be rejected"
        );
    }
    let empty_direct = make_payload("w/bad", "m/bad", "bad.mp4", Some(""), None, None);
    assert_eq!(
        PublicationMetadata::parse(&empty_direct)
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(library.state().await.unwrap(), before);

    // 1. Live publication with media.ext["source_rel_path"] + explicit root_folder_id.
    let initial_meta = PublicationMetadata::parse(&make_payload(
        "w/1",
        "m/1",
        "clip.mp4",
        None,
        Some("dir_a/dir_b/clip.mp4"),
        Some("root-42"),
    ))
    .unwrap();
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &clip_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &initial_meta,
        )
        .await
        .unwrap();

    // 2. Top-level file via ext["source_rel_path"] without root_folder_id defaults root_id to view.id.
    let top_meta = PublicationMetadata::parse(&make_payload(
        "w/2",
        "m/2",
        "top.mp4",
        None,
        Some("top.mp4"),
        None,
    ))
    .unwrap();
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &top_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &top_meta,
        )
        .await
        .unwrap();

    // 3. Direct media.source_rel_path takes precedence over media.ext["source_rel_path"].
    let direct_meta = PublicationMetadata::parse(&make_payload(
        "w/3",
        "m/3",
        "direct.mp4",
        Some("direct_dir/direct.mp4"),
        Some("ignored_dir/ignored.mp4"),
        None,
    ))
    .unwrap();
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &direct_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &direct_meta,
        )
        .await
        .unwrap();

    // Verify deterministic trove:source_location properties keyed by
    // (account_scope, root_id, blake3(canonical_rel_path)).
    let expected_loc_ext = identity::source_location_external_id(
        &AccountScope::Shared,
        "root-42",
        "dir_a/dir_b/clip.mp4",
    )
    .unwrap();
    let loc_lookup = catalog
        .lookup(
            Some(SOURCE_LOCATION_TYPE.into()),
            expected_loc_ext,
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(loc_lookup.entries.len(), 1);
    let loc_id = loc_lookup.entries[0].item.id.clone();
    let loc_item = library.get(loc_id.clone()).await.unwrap();
    assert_eq!(loc_item.summary.title, "clip.mp4");
    assert_eq!(loc_item.properties[SOURCE_PROVIDER], VIEW_ID);
    assert_eq!(loc_item.properties[SOURCE_ROOT_ID], "root-42");
    assert_eq!(loc_item.properties[SOURCE_PARENT_DIR], "dir_a/dir_b");
    assert_eq!(loc_item.properties[SOURCE_REL_PATH], "dir_a/dir_b/clip.mp4");
    assert_eq!(
        loc_item.properties[SOURCE_DIR_COMPONENTS],
        json!(["dir_a", "dir_b"])
    );

    let top_loc_lookup = catalog
        .lookup(
            Some(SOURCE_LOCATION_TYPE.into()),
            identity::source_location_external_id(&AccountScope::Shared, VIEW_ID, "top.mp4")
                .unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(top_loc_lookup.entries.len(), 1);
    let top_loc = library
        .get(top_loc_lookup.entries[0].item.id.clone())
        .await
        .unwrap();
    assert_eq!(top_loc.properties[SOURCE_ROOT_ID], VIEW_ID);
    assert_eq!(top_loc.properties[SOURCE_PARENT_DIR], "");
    assert_eq!(top_loc.properties[SOURCE_REL_PATH], "top.mp4");
    assert_eq!(top_loc.properties[SOURCE_DIR_COMPONENTS], json!([]));

    // Verify exact replay is strictly idempotent.
    let version_after_create = library.state().await.unwrap().applied_version;
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &clip_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &initial_meta,
        )
        .await
        .unwrap();
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_after_create
    );

    // Compile & traverse presets::native_with_providers(&[view]) (NativeViewLayout::SourceTree).
    let providers = [view.clone()];
    assert_eq!(
        presets::native_with_providers(&providers).identity.id,
        presets::NATIVE_VIEW
    );
    let views = library.views_with_providers(&providers).unwrap();
    let dir_key = |entry: &ViewEntry| -> DirectoryKey {
        match &entry.identity {
            EntryIdentity::Directory { key } => key.clone(),
            _ => panic!("expected directory entry, got {entry:?}"),
        }
    };
    let open_provider_dir = || async {
        let plan = Box::pin(views.open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        }))
        .await
        .unwrap();
        let roots = view_page_boxed(
            &views,
            ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: plan.root.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 128,
            },
        )
        .await;
        let provider_entry = roots
            .entries
            .iter()
            .find(|entry| entry.name == VIEW_ID)
            .expect("SourceTree provider directory missing at native root");
        (plan, dir_key(provider_entry))
    };

    let (plan, provider_dir) = open_provider_dir().await;
    let top_entries = view_page_boxed(
        &views,
        ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: provider_dir.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 128,
        },
    )
    .await;
    let top_names: Vec<_> = top_entries
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(top_names, vec!["dir_a", "direct_dir", "top.mp4"]);

    let dir_a = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: provider_dir.clone(),
            generation: plan.generation.clone(),
            name: "dir_a".into(),
        },
    )
    .await
    .expect("dir_a missing");
    let dir_b = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: dir_key(&dir_a),
            generation: plan.generation.clone(),
            name: "dir_b".into(),
        },
    )
    .await
    .expect("dir_b missing");
    let clip_entry = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: dir_key(&dir_b),
            generation: plan.generation.clone(),
            name: "clip.mp4".into(),
        },
    )
    .await
    .expect("clip.mp4 missing");
    assert!(matches!(
        clip_entry.identity,
        EntryIdentity::LocationOccurrence { ref location, ref file, .. }
            if location == &loc_id && file == &clip_file
    ));

    let direct_dir = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: provider_dir,
            generation: plan.generation.clone(),
            name: "direct_dir".into(),
        },
    )
    .await
    .expect("direct_dir missing");
    let direct_entry = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: dir_key(&direct_dir),
            generation: plan.generation.clone(),
            name: "direct.mp4".into(),
        },
    )
    .await
    .expect("direct.mp4 missing");
    assert!(matches!(
        direct_entry.identity,
        EntryIdentity::LocationOccurrence { ref file, .. } if file == &direct_file
    ));

    // 4. Explicit move of the same member to "dir_c/renamed.mp4" (same root_folder_id)
    //    retires "dir_a/dir_b/clip.mp4" cleanly with zero ghost entries at dir_a/dir_b/clip.mp4.
    let initial_loc_edge_id = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: loc_id.clone(),
                    relation: LOCATED_AT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    let moved_meta = PublicationMetadata::parse(&make_payload(
        "w/1",
        "m/1",
        "renamed.mp4",
        None,
        Some("dir_c/renamed.mp4"),
        Some("root-42"),
    ))
    .unwrap()
    .with_source_location_move(
        Some("root-42"),
        "dir_c/renamed.mp4",
        Some("root-42"),
        "dir_a/dir_b/clip.mp4",
        &initial_loc_edge_id,
    )
    .unwrap();
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &clip_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &moved_meta,
        )
        .await
        .unwrap();
    // Replaying the exact same explicit move is strictly idempotent.
    let version_after_move = library.state().await.unwrap().applied_version;
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &clip_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &moved_meta,
        )
        .await
        .unwrap();
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_after_move
    );

    let moved_loc_ext = identity::source_location_external_id(
        &AccountScope::Shared,
        "root-42",
        "dir_c/renamed.mp4",
    )
    .unwrap();
    let moved_loc_id = catalog
        .lookup(
            Some(SOURCE_LOCATION_TYPE.into()),
            moved_loc_ext,
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let moved_loc = library.get(moved_loc_id.clone()).await.unwrap();
    assert_eq!(moved_loc.summary.title, "renamed.mp4");
    assert_eq!(moved_loc.properties[SOURCE_PARENT_DIR], "dir_c");
    assert_eq!(moved_loc.properties[SOURCE_REL_PATH], "dir_c/renamed.mp4");
    assert_eq!(
        moved_loc.properties[SOURCE_DIR_COMPONENTS],
        json!(["dir_c"])
    );
    assert!(
        !library.get(loc_id).await.unwrap().summary.alive,
        "old location must be retired after explicit move"
    );

    let (moved_plan, moved_provider_dir) = open_provider_dir().await;
    let moved_top = view_page_boxed(
        &views,
        ViewPageRequest {
            view: moved_plan.definition.identity.clone(),
            directory: moved_provider_dir.clone(),
            generation: Some(moved_plan.generation.clone()),
            after: String::new(),
            limit: 128,
        },
    )
    .await;
    let moved_top_names: Vec<_> = moved_top.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(moved_top_names, vec!["dir_c", "direct_dir", "top.mp4"]);
    assert!(
        view_lookup_boxed(
            &views,
            ViewLookupRequest {
                view: moved_plan.definition.identity.clone(),
                directory: moved_provider_dir.clone(),
                generation: moved_plan.generation.clone(),
                name: "dir_a".into(),
            },
        )
        .await
        .is_none(),
        "ghost directory dir_a must not exist after move"
    );
    let dir_c = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: moved_plan.definition.identity.clone(),
            directory: moved_provider_dir,
            generation: moved_plan.generation.clone(),
            name: "dir_c".into(),
        },
    )
    .await
    .expect("dir_c missing");
    let renamed_entry = view_lookup_boxed(
        &views,
        ViewLookupRequest {
            view: moved_plan.definition.identity.clone(),
            directory: dir_key(&dir_c),
            generation: moved_plan.generation.clone(),
            name: "renamed.mp4".into(),
        },
    )
    .await
    .expect("renamed.mp4 missing");
    assert!(matches!(
        renamed_entry.identity,
        EntryIdentity::LocationOccurrence { ref location, ref file, .. }
            if location == &moved_loc_id && file == &clip_file
    ));

    // 5. Explicitly move the same member all the way to root level ("moved_root.mp4"):
    //    dir_c vanishes cleanly and moved_root.mp4 appears directly under <provider>/.
    let moved_loc_edge_id = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: moved_loc_id.clone(),
                    relation: LOCATED_AT_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    let root_move_meta = PublicationMetadata::parse(&make_payload(
        "w/1",
        "m/1",
        "moved_root.mp4",
        None,
        Some("moved_root.mp4"),
        Some("root-42"),
    ))
    .unwrap()
    .with_source_location_move(
        Some("root-42"),
        "moved_root.mp4",
        Some("root-42"),
        "dir_c/renamed.mp4",
        &moved_loc_edge_id,
    )
    .unwrap();
    catalog
        .project_metadata(
            PLUGIN_ID,
            PublishedFile {
                item_id: &clip_file,
                view: Some(&view),
                ..PublishedFile::default()
            },
            &root_move_meta,
        )
        .await
        .unwrap();
    let root_loc_ext =
        identity::source_location_external_id(&AccountScope::Shared, "root-42", "moved_root.mp4")
            .unwrap();
    let root_loc_id = catalog
        .lookup(
            Some(SOURCE_LOCATION_TYPE.into()),
            root_loc_ext,
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let root_loc = library.get(root_loc_id).await.unwrap();
    assert_eq!(root_loc.summary.title, "moved_root.mp4");
    assert_eq!(root_loc.properties[SOURCE_PARENT_DIR], "");
    assert_eq!(root_loc.properties[SOURCE_REL_PATH], "moved_root.mp4");
    assert_eq!(root_loc.properties[SOURCE_DIR_COMPONENTS], json!([]));

    let (root_plan, root_provider_dir) = open_provider_dir().await;
    let root_top = view_page_boxed(
        &views,
        ViewPageRequest {
            view: root_plan.definition.identity.clone(),
            directory: root_provider_dir.clone(),
            generation: Some(root_plan.generation.clone()),
            after: String::new(),
            limit: 128,
        },
    )
    .await;
    let root_top_names: Vec<_> = root_top.entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        root_top_names,
        vec!["direct_dir", "moved_root.mp4", "top.mp4"]
    );
    assert!(
        view_lookup_boxed(
            &views,
            ViewLookupRequest {
                view: root_plan.definition.identity.clone(),
                directory: root_provider_dir,
                generation: root_plan.generation.clone(),
                name: "dir_c".into(),
            },
        )
        .await
        .is_none(),
        "ghost directory dir_c must not exist after moving to root"
    );

    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
