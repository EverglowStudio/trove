use super::*;
use std::sync::Arc;
use trove_core::library::views::ViewTarget;

const REVISION: &str = "page-revision-1";
const IMPORT: i64 = 1_700_000_000_000;

fn metadata(variant: &str) -> PublicationMetadata {
    let mut data = envelope("pages/7");
    data["media"] = json!({
        "external_id": external("pages/7"), "name": "007.jpg", "kind": "image",
        "mime": "image/jpeg", "page_ordinal": 7, "width": 900, "height": 1200,
        "source_rel_path": "Book/007.jpg",
    });
    match variant {
        "resized" => {
            data["media"]["variant_key"] = json!("resized");
            data["media"]["ext"] =
                json!({"quality":"direct", "quality_revision": REVISION, "keep":true});
        }
        "source" => {
            data["media"]["variant_key"] = json!("source");
            data["media"]["is_preferred"] = json!(true);
            data["media"]["ext"] = json!({"quality":"verified", "quality_revision": REVISION});
            data["media"]["name"] = json!("007.webp");
            data["media"]["mime"] = json!("image/webp");
            data["media"]["width"] = json!(1800);
            data["media"]["height"] = json!(2400);
            data["media"]["source_rel_path"] = json!("Elsewhere/007.webp");
            data["work"]["title"] = json!("Unrelated replacement title");
        }
        "original" => (),
        _ => unreachable!(),
    }
    PublicationMetadata::parse(&serde_json::to_vec(&data).unwrap()).unwrap()
}

fn provider() -> ProviderViewSpec {
    ProviderViewSpec {
        id: "sample".into(),
        label: "Sample".into(),
        short_code: Some("sm".into()),
        layout: NativeViewLayout::FlatWorks,
        creator_role: None,
        group_as_work_in_date_type: true,
        date_keep_videos_flat: false,
        date_creator_split_at: None,
        date_source_label: None,
    }
}

struct Fixture {
    temp: tempfile::TempDir,
    owner: Arc<Owner>,
    library: Library,
    work: String,
    artifact: String,
    old_id: String,
    old: ItemFile,
    new_id: String,
    new: ItemFile,
}

impl Fixture {
    async fn new(variant: &str) -> Self {
        let temp = tempdir().unwrap();
        let db = format!("sqlite:{}", temp.path().join("quality.sqlite").display());
        let owner = Owner::open(&db).await.unwrap();
        let manifest = import(&owner, temp.path()).await;
        let library = Library::local(owner.clone(), SPACE);
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();
        let old_id = publish(&library, &manifest, "007.jpg").await;
        let old = library
            .get(old_id.clone())
            .await
            .unwrap()
            .summary
            .file
            .unwrap();
        let new_path = temp.path().join("007.webp");
        fs::write(&new_path, b"verified source bytes").unwrap();
        let new_manifest = owner.files().unwrap().import_file(new_path).await.unwrap();
        let new_id = publish(&library, &new_manifest, "007.webp").await;
        let new = library
            .get(new_id.clone())
            .await
            .unwrap()
            .summary
            .file
            .unwrap();
        let meta = metadata(variant);
        Box::pin(catalog.project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &old_id,
                file: Some(&old),
                first_published_at_ms: Some(IMPORT),
                view: Some(&provider()),
                ..Default::default()
            },
            &meta,
        ))
        .await
        .unwrap();
        let work = lookup(&library, WORK_TYPE, "entry/42/18").await;
        let artifact = edges(&library, &work, WORK_ARTIFACT_RELATION).await[0]
            .child
            .clone();
        Self {
            temp,
            owner,
            library,
            work,
            artifact,
            old_id,
            old,
            new_id,
            new,
        }
    }

    fn source(&self) -> PublishedFile<'_> {
        PublishedFile {
            item_id: &self.new_id,
            file: Some(&self.new),
            first_published_at_ms: Some(IMPORT + 86_400_000),
            reimported_at_ms: Some(IMPORT + 86_400_000),
            ..Default::default()
        }
    }

    async fn upgrade(&self) -> Result<(), weft_core::ConnectError> {
        self.library
            .catalog()
            .project_quality_upgrade(
                PROVIDER,
                self.source(),
                &metadata("source"),
                &self.old_id,
                &self.old,
                REVISION,
            )
            .await
    }

    async fn rescan(&self, variant: &str) {
        Box::pin(self.library.catalog().project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &self.old_id,
                file: Some(&self.old),
                view: Some(&provider()),
                reimported_at_ms: Some(IMPORT + 172_800_000),
                ..Default::default()
            },
            &metadata(variant),
        ))
        .await
        .unwrap();
    }
}

async fn read_view(library: &Library, view: ViewRef) -> Vec<(Vec<String>, String, ItemFile)> {
    let providers = [provider()];
    let views = library.views_with_providers(&providers).unwrap();
    let plan = Box::pin(views.open(&view)).await.unwrap();
    let mut stack = vec![(plan.root, Vec::new())];
    let mut files = Vec::new();
    while let Some((directory, path)) = stack.pop() {
        let page = view_page_boxed(
            &views,
            ViewPageRequest {
                view: view.clone(),
                directory: directory.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 128,
            },
        )
        .await;
        assert!(!page.has_more);
        for entry in page.entries {
            let mut next = path.clone();
            next.push(entry.name.clone());
            if let ViewTarget::Directory { key } = entry.target {
                stack.push((key, next));
                continue;
            }
            let actual = view_lookup_boxed(
                &views,
                ViewLookupRequest {
                    view: view.clone(),
                    directory: directory.clone(),
                    generation: plan.generation.clone(),
                    name: entry.name.clone(),
                },
            )
            .await
            .unwrap();
            assert_eq!(actual, entry);
            let ViewTarget::File { item } = entry.target else {
                unreachable!()
            };
            files.push((next, item.id, item.file.unwrap()));
        }
    }
    files
}

#[tokio::test]
async fn upgrade_is_one_commit_and_both_directories_keep_one_page_on_rescan() {
    Box::pin(upgrade_and_read_back()).await;
}

async fn upgrade_and_read_back() {
    let f = Box::pin(Fixture::new("resized")).await;
    let library = &f.library;
    library
        .apply(
            "rate".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(f.artifact.clone()),
                key: RATING100.into(),
                value: Some(95.into()),
            }],
        )
        .await
        .unwrap();
    let work = library.get(f.work.clone()).await.unwrap();
    let locations = edges(library, &f.artifact, LOCATED_AT_RELATION).await;
    assert_eq!(locations.len(), 1);
    let mut reader = f
        .owner
        .files()
        .unwrap()
        .open_reader(&f.old.hash)
        .await
        .unwrap();
    let native = presets::native().identity;
    let date = presets::date_type().identity;
    let old_native = Box::pin(read_view(library, native.clone())).await;
    let old_date = Box::pin(read_view(library, date.clone())).await;
    let state = library.state().await.unwrap();
    Box::pin(f.upgrade()).await.unwrap();
    let after = library.state().await.unwrap();
    assert_eq!(after.change_head, state.change_head + 1);
    assert_eq!(after.item_count, state.item_count);
    assert_eq!(after.edge_count, state.edge_count);
    assert_eq!(work, library.get(f.work.clone()).await.unwrap());
    assert_eq!(
        locations,
        edges(library, &f.artifact, LOCATED_AT_RELATION).await
    );
    let artifact = library.get(f.artifact.clone()).await.unwrap();
    assert_eq!(artifact.properties[RATING100], 95);
    assert_eq!(
        artifact.properties[TimeField::FirstImport.property()],
        IMPORT
    );
    assert_eq!(
        artifact.properties[TimeField::LatestImport.property()],
        IMPORT
    );
    assert_eq!(artifact.properties[PAGE_ORDINAL], 7);
    assert_eq!(artifact.properties[WIDTH], 1800);
    assert_eq!(artifact.properties[EXT_PROPERTY]["keep"], true);
    let bindings = edges(library, &f.artifact, ARTIFACT_FILE_RELATION).await;
    assert_eq!(bindings.len(), 1);
    let binding = &bindings[0];
    assert_eq!(binding.child, f.new_id);
    assert_eq!(binding.properties[VARIANT_KEY], "source");
    assert_eq!(binding.properties[IS_PREFERRED], true);
    assert_eq!(binding.properties[EXT_PROPERTY]["quality"], "verified");
    assert_eq!(
        binding.properties[EXT_PROPERTY]["quality_revision"],
        REVISION
    );
    assert_eq!(
        binding.properties[TimeField::BindingImported.property()],
        IMPORT
    );
    let old = library.get(f.old_id.clone()).await.unwrap();
    assert!(old.summary.alive);
    assert_eq!(old.summary.file.as_ref(), Some(&f.old));
    assert_eq!(reader.read_at(0, f.old.size).unwrap().as_ref(), BYTES);
    drop(reader);

    Box::pin(f.upgrade()).await.unwrap();
    Box::pin(f.rescan("resized")).await;
    Box::pin(f.rescan("original")).await;
    assert_eq!(after, library.state().await.unwrap());
    for (view, old) in [(native, old_native), (date, old_date)] {
        assert_eq!(old.len(), 1);
        let actual = Box::pin(read_view(library, view)).await;
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].1, f.new_id);
        assert_eq!(actual[0].2, f.new);
        let (filename, parent) = actual[0].0.split_last().unwrap();
        let (old_filename, old_parent) = old[0].0.split_last().unwrap();
        assert_eq!(parent, old_parent);
        assert!(old_filename.ends_with(".jpg"), "{old_filename}");
        assert!(filename.ends_with(".webp"), "{filename}");
    }
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn default_key_needs_original_file_evidence_and_replays_do_not_add_a_page() {
    let f = Box::pin(Fixture::new("original")).await;
    let before = f.library.state().await.unwrap();
    let catalog = f.library.catalog();
    Box::pin(f.rescan("resized")).await;
    assert_eq!(before, f.library.state().await.unwrap());
    // Even a verified first-publication envelope cannot replace a local page.
    let mut source = envelope("pages/7");
    source["media"]["variant_key"] = json!("source");
    source["media"]["is_preferred"] = json!(true);
    source["media"]["ext"] = json!({"quality":"verified", "quality_revision": REVISION});
    let meta = PublicationMetadata::parse(&serde_json::to_vec(&source).unwrap()).unwrap();
    Box::pin(catalog.project_metadata(
        PROVIDER,
        PublishedFile {
            view: Some(&provider()),
            ..f.source()
        },
        &meta,
    ))
    .await
    .unwrap();
    assert_eq!(before, f.library.state().await.unwrap());
    let source = metadata("source");
    for (file, id) in [(&f.old, &f.new_id), (&f.new, &f.old_id)] {
        let error = Box::pin(catalog.project_quality_upgrade(
            PROVIDER,
            f.source(),
            &source,
            id,
            file,
            REVISION,
        ))
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::FailedPrecondition);
        assert_eq!(before, f.library.state().await.unwrap());
    }
    Box::pin(f.upgrade()).await.unwrap();
    let after = f.library.state().await.unwrap();
    Box::pin(f.rescan("resized")).await;
    Box::pin(f.rescan("original")).await;
    assert_eq!(after, f.library.state().await.unwrap());
    let files = catalog.files_for_work(&f.work).await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].summary.id, f.new_id);
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn verified_same_bytes_preserve_the_binding_and_its_variant_claim() {
    let f = Box::pin(Fixture::new("resized")).await;
    let original = f.library.get(f.old_id.clone()).await.unwrap();
    let old_binding = edges(&f.library, &f.artifact, ARTIFACT_FILE_RELATION)
        .await
        .remove(0);
    let duplicate = f
        .owner
        .files()
        .unwrap()
        .import_file(f.temp.path().join("input"))
        .await
        .unwrap();
    let duplicate_id = publish(&f.library, &duplicate, "same.jpg").await;
    let before = f.library.state().await.unwrap();
    for id in [&duplicate_id, &f.old_id] {
        Box::pin(f.library.catalog().project_quality_upgrade(
            PROVIDER,
            PublishedFile {
                item_id: id,
                file: Some(&f.old),
                ..Default::default()
            },
            &metadata("source"),
            &f.old_id,
            &f.old,
            REVISION,
        ))
        .await
        .unwrap();
    }
    Box::pin(f.rescan("resized")).await;
    let state = f.library.state().await.unwrap();
    assert_eq!(state.change_head, before.change_head + 1);
    assert_eq!(original, f.library.get(f.old_id.clone()).await.unwrap());
    let bindings = edges(&f.library, &f.artifact, ARTIFACT_FILE_RELATION).await;
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].id, old_binding.id);
    assert_eq!(bindings[0].child, f.old_id);
    assert_eq!(bindings[0].properties[VARIANT_KEY], "resized");
    assert_eq!(bindings[0].properties[EXT_PROPERTY]["quality"], "verified");
    assert_eq!(bindings[0].properties[EXT_PROPERTY]["keep"], true);
    assert!(
        !f.library
            .get(duplicate_id)
            .await
            .unwrap()
            .properties
            .contains_key(EXTERNAL_ID_PROPERTY)
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn changed_graph_deleted_items_or_replaced_file_cannot_commit_a_stale_upgrade() {
    let f = Box::pin(Fixture::new("resized")).await;
    let library = &f.library;
    let old_version = library.state().await.unwrap().applied_version;
    for id in [&f.old_id, &f.new_id, &f.work, &f.artifact] {
        library
            .apply(
                format!("delete-{id}"),
                None,
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        let before = library.state().await.unwrap();
        assert!(Box::pin(f.upgrade()).await.is_err());
        assert_eq!(before, library.state().await.unwrap());
        library
            .apply(
                format!("restore-{id}"),
                None,
                vec![ItemMutation::Restore {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
    }
    let before = library.state().await.unwrap();
    let result = Box::pin(library.catalog().project_quality_upgrade_at(
        PROVIDER,
        f.source(),
        &metadata("source"),
        &f.old_id,
        &f.old,
        REVISION,
        old_version,
    ))
    .await;
    assert_eq!(result.unwrap_err().code, ErrorCode::Aborted);
    assert_eq!(before, library.state().await.unwrap());
    for (id, other, own) in [(&f.old_id, &f.new, &f.old), (&f.new_id, &f.old, &f.new)] {
        library
            .apply(
                format!("replace-{id}"),
                None,
                vec![ItemMutation::SetFile {
                    item: ItemRef::Id(id.clone()),
                    file: other.clone(),
                }],
            )
            .await
            .unwrap();
        let before = library.state().await.unwrap();
        assert!(Box::pin(f.upgrade()).await.is_err());
        assert_eq!(before, library.state().await.unwrap());
        library
            .apply(
                format!("reset-{id}"),
                None,
                vec![ItemMutation::SetFile {
                    item: ItemRef::Id(id.clone()),
                    file: own.clone(),
                }],
            )
            .await
            .unwrap();
    }
    let bindings = edges(library, &f.artifact, ARTIFACT_FILE_RELATION).await;
    assert_eq!(bindings.len(), 1);
    assert_eq!(bindings[0].child, f.old_id);
    assert_eq!(bindings[0].properties[IS_PREFERRED], true);
    Box::pin(f.upgrade()).await.unwrap();
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn conflicting_primary_blocks_switch_and_independent_attachment_stays_visible() {
    let f = Box::pin(Fixture::new("resized")).await;
    let library = &f.library;
    let path = f.temp.path().join("extra");
    fs::write(&path, b"another representation").unwrap();
    let extra = f.owner.files().unwrap().import_file(path).await.unwrap();
    let extra_id = publish(library, &extra, "extra.bin").await;
    let extra_ref = ItemRef::Id(extra_id.clone());
    let link = |role: &str| ItemMutation::Link {
        temp_id: "extra".into(),
        parent: ItemRef::Id(f.artifact.clone()),
        child: extra_ref.clone(),
        relation: ARTIFACT_FILE_RELATION.into(),
        types: vec![],
        name: "extra.bin".into(),
        properties: [
            (SOURCE_PROPERTY.into(), "local".into()),
            (MEDIA_ROLE.into(), role.into()),
            (VARIANT_KEY.into(), "extra".into()),
            (IS_PREFERRED.into(), false.into()),
            (MEDIA_KIND.into(), "document".into()),
            (
                PRESENTATION_FACTS.into(),
                json!(PresentationFacts {
                    original_name: Some("extra.bin".into()),
                    ..Default::default()
                }),
            ),
        ]
        .into(),
        order: ItemOrderTarget::End,
    };
    let extra_edge = library
        .apply(
            "add-local".into(),
            None,
            vec![
                ItemMutation::AddType {
                    item: extra_ref.clone(),
                    type_id: CATALOG_TYPE.into(),
                },
                ItemMutation::AddType {
                    item: extra_ref.clone(),
                    type_id: FILE_TYPE.into(),
                },
                link("primary"),
            ],
        )
        .await
        .unwrap()
        .created_edges["extra"]
        .clone();
    let state = library.state().await.unwrap();
    assert_eq!(
        Box::pin(f.upgrade()).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(state, library.state().await.unwrap());
    let attachment_id = library
        .apply(
            "add-independent".into(),
            None,
            vec![
                ItemMutation::Unlink {
                    edge_id: extra_edge,
                },
                link("attachment"),
            ],
        )
        .await
        .unwrap()
        .created_edges["extra"]
        .clone();
    let attachment = edges(library, &f.artifact, ARTIFACT_FILE_RELATION)
        .await
        .into_iter()
        .find(|edge| edge.id == attachment_id)
        .unwrap();
    Box::pin(f.upgrade()).await.unwrap();
    let bindings = edges(library, &f.artifact, ARTIFACT_FILE_RELATION).await;
    assert_eq!(bindings.len(), 2);
    assert!(bindings.contains(&attachment));
    let expected = BTreeSet::from([f.new_id.clone(), extra_id.clone()]);
    for view in [presets::native().identity, presets::date_type().identity] {
        let files = Box::pin(read_view(library, view)).await;
        assert_eq!(files.len(), 2);
        assert_eq!(
            files
                .into_iter()
                .map(|(_, id, _)| id)
                .collect::<BTreeSet<_>>(),
            expected
        );
    }
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn replay_cannot_resurrect_a_removed_verified_page() {
    let f = Box::pin(Fixture::new("resized")).await;
    Box::pin(f.upgrade()).await.unwrap();
    let binding = edges(&f.library, &f.artifact, ARTIFACT_FILE_RELATION)
        .await
        .remove(0);
    f.library
        .apply(
            "unlink-source".into(),
            None,
            vec![ItemMutation::Unlink {
                edge_id: binding.id,
            }],
        )
        .await
        .unwrap();
    let state = f.library.state().await.unwrap();
    assert!(Box::pin(f.upgrade()).await.is_err());
    Box::pin(f.rescan("resized")).await;
    Box::pin(f.rescan("original")).await;
    assert_eq!(state, f.library.state().await.unwrap());
    assert!(
        f.library
            .catalog()
            .files_for_work(&f.work)
            .await
            .unwrap()
            .is_empty()
    );
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn equal_bytes_owned_by_another_member_cannot_prove_quality() {
    let f = Box::pin(Fixture::new("resized")).await;
    let other = f
        .owner
        .files()
        .unwrap()
        .import_file(f.temp.path().join("input"))
        .await
        .unwrap();
    let other_id = publish(&f.library, &other, "other.jpg").await;
    let catalog = f.library.catalog();
    Box::pin(catalog.project_publication(
        PROVIDER,
        &other_id,
        &serde_json::to_vec(&envelope("pages/8")).unwrap(),
    ))
    .await
    .unwrap();
    let state = f.library.state().await.unwrap();
    let result = Box::pin(catalog.project_quality_upgrade(
        PROVIDER,
        PublishedFile {
            item_id: &other_id,
            file: Some(&f.old),
            ..Default::default()
        },
        &metadata("source"),
        &f.old_id,
        &f.old,
        REVISION,
    ))
    .await;
    assert_eq!(result.unwrap_err().code, ErrorCode::FailedPrecondition);
    assert_eq!(state, f.library.state().await.unwrap());
    f.owner.close().await.unwrap();
}

async fn set_binding_field(f: &Fixture, key: &str, value: Value) {
    use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};
    let binding = edges(&f.library, &f.artifact, ARTIFACT_FILE_RELATION)
        .await
        .remove(0);
    let head = f.library.state().await.unwrap().change_head;
    f.library
        .apply(
            format!("set-field-{head}"),
            None,
            vec![ItemMutation::EditEdgeProperties {
                edge_id: binding.id,
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: key.into(),
                    value: ItemPropertyValue::Atomic(value),
                }],
            }],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn native_import_accepts_only_the_exact_default_file_key_then_emits_a_member_key() {
    let f = Box::pin(Fixture::new("original")).await;
    let source = metadata("source");
    let member_id = source.member_external_id(PROVIDER).unwrap();
    let file_key = |variant| {
        identity::file_external_id(&member_id, variant)
            .unwrap()
            .key()
            .unwrap()
    };
    set_binding_field(&f, SOURCE_KEY, file_key("resized").into()).await;
    let before = f.library.state().await.unwrap();
    assert!(Box::pin(f.upgrade()).await.is_err());
    assert_eq!(before, f.library.state().await.unwrap());
    set_binding_field(&f, SOURCE_KEY, file_key("original").into()).await;
    let catalog = f.library.catalog();
    for already_applied in [false, true] {
        let plan = Box::pin(catalog.plan_quality_upgrade(
            PROVIDER,
            f.source(),
            &source,
            &f.old_id,
            &f.old,
            REVISION,
        ))
        .await
        .unwrap();
        assert_eq!(plan.is_empty(), already_applied);
        assert_eq!(
            plan.into_batches(None).unwrap().len(),
            usize::from(!already_applied)
        );
        Box::pin(f.upgrade()).await.unwrap();
    }
    let source = edges(&f.library, &f.artifact, ARTIFACT_FILE_RELATION)
        .await
        .remove(0);
    assert_eq!(source.properties[SOURCE_KEY], member_id.key().unwrap());
    assert_eq!(source.child, f.new_id);
    f.owner.close().await.unwrap();
}

#[tokio::test]
async fn a_new_revision_or_foreign_binding_fails_without_touching_the_page() {
    let f = Box::pin(Fixture::new("resized")).await;
    set_binding_field(
        &f,
        EXT_PROPERTY,
        json!({"quality":"direct", "quality_revision":"changed"}),
    )
    .await;
    let before = f.library.state().await.unwrap();
    assert!(Box::pin(f.upgrade()).await.is_err());
    assert_eq!(before, f.library.state().await.unwrap());
    set_binding_field(
        &f,
        EXT_PROPERTY,
        json!({"quality":"direct", "quality_revision":REVISION}),
    )
    .await;
    set_binding_field(&f, SOURCE_PROPERTY, "another-source".into()).await;
    let before = f.library.state().await.unwrap();
    assert!(Box::pin(f.upgrade()).await.is_err());
    assert_eq!(before, f.library.state().await.unwrap());
    f.owner.close().await.unwrap();
}
