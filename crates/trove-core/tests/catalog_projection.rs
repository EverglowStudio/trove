#![cfg(not(target_arch = "wasm32"))]

#[path = "catalog_projection/retry.rs"]
mod retry;

use serde_json::{Value, json};
use std::{fs, path::Path};
use tempfile::tempdir;
use trove_core::library::{
    Library,
    catalog::{
        facts::*,
        projection::{PublicationMetadata, PublishedFile, SUMMARY_PROPERTY},
        *,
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
    let files = edges(&library, &work_id, WORK_FILE_RELATION).await;
    assert_eq!(files.len(), 2);
    for (id, name) in [(&first_file, "18.bin"), (&second_file, "18-alt.jpg")] {
        let file = library.get(id.clone()).await.unwrap();
        assert_eq!(file.summary.file.unwrap().hash, manifest.hash);
        assert!(file.properties.is_empty());
        assert!(
            files
                .iter()
                .any(|edge| edge.child == *id && edge.name == name)
        );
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
    assert_eq!(ready.edge_count, baseline.edge_count + 9);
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
    assert_eq!(files, edges(&library, &work_id, WORK_FILE_RELATION).await);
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
    let file = publish(&library, &manifest, "shared.bin").await;
    let first = envelope("media/1");
    let mut second = envelope("media/2");
    second["media"]["name"] = json!("second.bin");
    for metadata in [&first, &second, &first] {
        catalog
            .project_publication(PROVIDER, &file, &serde_json::to_vec(metadata).unwrap())
            .await
            .unwrap();
    }
    let work = lookup(&library, WORK_TYPE, "entry/42/18").await;
    let members = edges(&library, &work, WORK_ARTIFACT_RELATION).await;
    assert_eq!(members.len(), 2);
    let mut names = std::collections::BTreeSet::new();
    for member in members {
        let bindings = edges(&library, &member.child, ARTIFACT_FILE_RELATION).await;
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].child, file);
        names.insert(bindings[0].name.clone());
    }
    assert_eq!(names, ["18.bin".to_owned(), "second.bin".to_owned()].into());
    let association = edges(&library, &work, WORK_FILE_RELATION).await;
    assert_eq!(association.len(), 1);
    assert_eq!(association[0].name, "18.bin");
    assert!(library.get(file).await.unwrap().properties.is_empty());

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
    let work_edges = edges(&library, &work_id, WORK_FILE_RELATION).await;
    assert_eq!(work_edges.len(), 1);
    assert_eq!(work_edges[0].child, file_id);
    let tag_edges = edges(&library, &work_id, WORK_TAG_RELATION).await;
    assert_eq!(tag_edges.len(), 2);

    drop(library);
    owner.close().await.unwrap();
}
