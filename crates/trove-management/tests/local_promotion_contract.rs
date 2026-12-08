#![cfg(unix)]

use serde_json::json;
use std::{path::Path, sync::Arc, time::Duration};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemQuery, ItemQueryScope, ItemRef,
    Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, ExternalId, FILE_TYPE,
        LOCATED_AT_RELATION, Record, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, TAG_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_KIND, MEDIA_ROLE, RATING100, SOURCE_PARENT_DIR, SOURCE_PROVIDER,
            SOURCE_REL_PATH, USER_NOTE_PROPERTY, VARIANT_KEY,
        },
        projection::{PromotionOutcome, PublicationMetadata, PublishedFile},
        record_mutation,
    },
    views::{DirectoryKey, ProviderViewSpec, presets::DATE_TYPE_VIEW},
};
use trove_management::{
    Error, LocalPromotion, Management, ManagementStore, api::*, recently_deleted::TrashScope,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::{Config, IngestRuntime};
use weft_plugin_host::Host;
use weft_storage::Store;

const WORKSPACE: &str = "synthetic.local-promotion";
const PROVIDER: &str = "trove.alpha";

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn alpha_view() -> ProviderViewSpec {
    serde_json::from_value(json!({
        "id": "alpha",
        "short_code": "al",
        "layout": "creator_flat"
    }))
    .unwrap()
}

struct PromotionFixture {
    owner: Arc<Owner>,
    platform: Arc<Store>,
    files: Arc<ManagedFiles>,
    ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    logging: Arc<Logging>,
    management: Arc<Management>,
}

impl PromotionFixture {
    async fn open(root: &Path) -> Self {
        let url = format!("sqlite:{}", root.join("promotion.db").display());
        let owner = Owner::open(&url).await.unwrap();
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.join("cas")).unwrap(),
        ));
        let host = Arc::new(Host::new());
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                files.clone(),
                root.join("staging"),
                Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(15),
                    max_staging_bytes: 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(Logging::open(root.join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging.clone(),
        );
        Self {
            owner,
            platform,
            files,
            ingest,
            host,
            logging,
            management,
        }
    }

    async fn close(self) {
        self.management.close().await.unwrap();
        drop(self.management);
        drop(self.ingest);
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.files.close().await.unwrap();
        self.logging.close().await.unwrap();
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    fn library(&self) -> Library {
        Library::local(self.owner.clone(), WORKSPACE)
    }

    async fn import_file(&self, root: &Path, name: &str, bytes: &[u8]) -> ItemFile {
        let path = root.join(format!("{}-{name}", id()));
        std::fs::write(&path, bytes).unwrap();
        let manifest = self.files.import_file(&path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        }
    }
}

struct SeededLocalShell {
    work_id: String,
    artifact_id: String,
    location_id: String,
    tag_id: String,
    file_id: String,
}

#[allow(clippy::too_many_arguments)]
async fn seed_local_shell(
    library: &Library,
    tag_name: &str,
    rel_path: &str,
    variant_key: &str,
    file: &ItemFile,
    rating100: Option<i64>,
    user_note: Option<&str>,
    extra_variant: Option<(&str, &ItemFile)>,
) -> SeededLocalShell {
    let parent_dir = rel_path
        .rsplit_once('/')
        .map(|(dir, _)| dir)
        .unwrap_or_default();
    let leaf = rel_path
        .rsplit_once('/')
        .map(|(_, name)| name)
        .unwrap_or(rel_path);
    let mut work_props =
        trove_core::library::ItemProperties::from([(SOURCE_PROVIDER.into(), "local".into())]);
    if let Some(rating) = rating100 {
        work_props.insert(RATING100.into(), rating.into());
    }
    if let Some(note) = user_note {
        work_props.insert(USER_NOTE_PROPERTY.into(), note.into());
    }
    let mut mutations = vec![
        record_mutation(
            "tag".into(),
            Record {
                type_id: TAG_TYPE.into(),
                title: tag_name.into(),
                external_id: None,
                properties: Default::default(),
            },
        )
        .unwrap(),
        record_mutation(
            "work".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: format!("Local {leaf}"),
                external_id: Some(ExternalId {
                    namespace: "local".into(),
                    value: format!("work:{}", id()),
                }),
                properties: work_props,
            },
        )
        .unwrap(),
        record_mutation(
            "artifact".into(),
            Record {
                type_id: ARTIFACT_TYPE.into(),
                title: leaf.into(),
                external_id: Some(ExternalId {
                    namespace: "local".into(),
                    value: format!("art:{}", id()),
                }),
                properties: [
                    (SOURCE_PROVIDER.into(), "local".into()),
                    (MEDIA_KIND.into(), "video".into()),
                    (MEDIA_ROLE.into(), "primary".into()),
                ]
                .into(),
            },
        )
        .unwrap(),
        record_mutation(
            "loc".into(),
            Record {
                type_id: SOURCE_LOCATION_TYPE.into(),
                title: leaf.into(),
                external_id: None,
                properties: [
                    (SOURCE_PROVIDER.into(), "local".into()),
                    (SOURCE_PARENT_DIR.into(), parent_dir.into()),
                    (SOURCE_REL_PATH.into(), rel_path.into()),
                ]
                .into(),
            },
        )
        .unwrap(),
        ItemMutation::Create {
            temp_id: "file".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: leaf.into(),
            properties: Default::default(),
            file: Some(file.clone()),
        },
        ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("work".into()),
            child: ItemRef::Temp("artifact".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            temp_id: "rep".into(),
            parent: ItemRef::Temp("artifact".into()),
            child: ItemRef::Temp("file".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: leaf.into(),
            properties: [
                (VARIANT_KEY.into(), variant_key.into()),
                (IS_PREFERRED.into(), true.into()),
                (MEDIA_KIND.into(), "video".into()),
                (MEDIA_ROLE.into(), "primary".into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            temp_id: "loc-edge".into(),
            parent: ItemRef::Temp("artifact".into()),
            child: ItemRef::Temp("loc".into()),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            temp_id: "tag-edge".into(),
            parent: ItemRef::Temp("work".into()),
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
    ];
    if let Some((alt_variant, alt_file)) = extra_variant {
        mutations.push(ItemMutation::Create {
            temp_id: "alt-file".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: format!("{alt_variant}-{leaf}"),
            properties: Default::default(),
            file: Some(alt_file.clone()),
        });
        mutations.push(ItemMutation::Link {
            temp_id: "alt-rep".into(),
            parent: ItemRef::Temp("artifact".into()),
            child: ItemRef::Temp("alt-file".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: format!("{alt_variant}-{leaf}"),
            properties: [
                (VARIANT_KEY.into(), alt_variant.into()),
                (IS_PREFERRED.into(), false.into()),
                (MEDIA_KIND.into(), "video".into()),
                (MEDIA_ROLE.into(), "primary".into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }
    let created = library.apply(id(), None, mutations).await.unwrap();
    SeededLocalShell {
        work_id: created.created_items["work"].clone(),
        artifact_id: created.created_items["artifact"].clone(),
        location_id: created.created_items["loc"].clone(),
        tag_id: created.created_items["tag"].clone(),
        file_id: created.created_items["file"].clone(),
    }
}

fn canonical_metadata(
    provider: &str,
    work_value: &str,
    media_value: &str,
    title: &str,
    filename: &str,
) -> (Vec<u8>, PublicationMetadata) {
    let bytes = serde_json::to_vec(&json!({
        "work": {
            "external_id": { "namespace": provider, "value": work_value },
            "title": title,
        },
        "media": {
            "external_id": { "namespace": provider, "value": media_value },
            "name": filename,
            "kind": "video",
            "mime": "video/mp4",
        }
    }))
    .unwrap();
    let parsed = PublicationMetadata::parse(&bytes).unwrap();
    (bytes, parsed)
}

async fn children(
    library: &Library,
    parent: &str,
    relation: &str,
) -> Vec<trove_core::library::ItemEntry> {
    library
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
            64,
        )
        .await
        .unwrap()
        .entries
}

async fn seed_canonical_publication(
    library: &Library,
    file: &ItemFile,
    name: &str,
    meta: &PublicationMetadata,
    view: &ProviderViewSpec,
) -> (String, String, String, String) {
    let file_id = library
        .apply(
            id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: name.into(),
                properties: Default::default(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap()
        .created_items["file"]
        .clone();
    library
        .catalog()
        .project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &file_id,
                file: Some(file),
                first_published_at_ms: Some(1_796_227_200_000),
                view: Some(view),
                ..Default::default()
            },
            meta,
        )
        .await
        .unwrap();
    let work_id = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            meta.work_external_id().clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let artifact_id = children(library, &work_id, WORK_ARTIFACT_RELATION).await[0]
        .item
        .id
        .clone();
    let binding_id = children(library, &artifact_id, ARTIFACT_FILE_RELATION).await[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    (work_id, artifact_id, binding_id, file_id)
}

struct TrashTarget<'a> {
    work_id: String,
    artifact_id: String,
    binding_id: String,
    file_id: String,
    file: &'a ItemFile,
    name: &'a str,
}

async fn trash_member(
    fixture: &PromotionFixture,
    library: &Library,
    scope: &TrashScope,
    target: TrashTarget<'_>,
) -> MemberTrashReceipt {
    fixture
        .management
        .delete_member(
            scope,
            TrashMemberRequest {
                workspace_id: WORKSPACE.into(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id: target.work_id,
                    artifact_id: target.artifact_id,
                    binding_id: target.binding_id,
                    file_id: target.file_id,
                    file: Some(PublicationFile {
                        hash: target.file.hash.clone(),
                        size: target.file.size,
                        media_type: target.file.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: target.name.into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: library.space(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "fixture".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_local_member_branch1_blocks_deleted_resurrection() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let fixture = PromotionFixture::open(temp.path()).await;
    let library = fixture.library();
    library.catalog().initialize().await.unwrap();
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let view = alpha_view();

    let deleted_file = fixture
        .import_file(temp.path(), "deleted.mp4", b"previously-deleted-video")
        .await;
    let (deleted_meta_bytes, deleted_meta) = canonical_metadata(
        PROVIDER,
        "alpha:post:deleted",
        "alpha:media:deleted",
        "Deleted Clip",
        "deleted.mp4",
    );
    let (work_id, art_id, binding_id, file_id) =
        seed_canonical_publication(&library, &deleted_file, "deleted.mp4", &deleted_meta, &view)
            .await;
    trash_member(
        &fixture,
        &library,
        &scope,
        TrashTarget {
            work_id,
            artifact_id: art_id.clone(),
            binding_id,
            file_id,
            file: &deleted_file,
            name: "deleted.mp4",
        },
    )
    .await;

    let local_shell = seed_local_shell(
        &library,
        "local-deleted-tag",
        "inbox/deleted.mp4",
        "original",
        &deleted_file,
        Some(70),
        None,
        None,
    )
    .await;
    let version_before = library.state().await.unwrap().applied_version;
    let outcome = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_shell.artifact_id,
            provider: PROVIDER,
            metadata_json: &deleted_meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert_eq!(
        outcome,
        PromotionOutcome::SuppressedByDeletion {
            member_external_id: deleted_meta.member_external_id(PROVIDER).unwrap(),
        }
    );
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_before
    );
    assert!(!library.get(art_id).await.unwrap().summary.alive);
    assert!(
        library
            .get(local_shell.artifact_id)
            .await
            .unwrap()
            .summary
            .alive
    );

    drop(library);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_local_member_branch2_creates_canonical_preserves_curation_and_is_idempotent() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let fixture = PromotionFixture::open(temp.path()).await;
    let library = fixture.library();
    library.catalog().initialize().await.unwrap();
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let view = alpha_view();

    let orig = fixture
        .import_file(temp.path(), "fresh-orig.mp4", b"fresh-primary-bytes")
        .await;
    let preview = fixture
        .import_file(temp.path(), "fresh-preview.mp4", b"fresh-preview-bytes")
        .await;
    let local = seed_local_shell(
        &library,
        "Favorite",
        "organized/fresh.mp4",
        "original",
        &orig,
        Some(92),
        Some("curated note"),
        Some(("preview", &preview)),
    )
    .await;
    let (meta_bytes, meta) = canonical_metadata(
        PROVIDER,
        "alpha:post:fresh",
        "alpha:media:fresh",
        "Fresh Canonical Clip",
        "fresh.mp4",
    );
    let created = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        work_id,
        artifact_id,
        retired_artifact_id,
        retired_work_id,
        retired_binding_edge_ids,
        created_binding_edge_ids,
    } = created
    else {
        panic!("expected CreatedCanonical, got {created:?}");
    };
    assert_eq!(retired_artifact_id, local.artifact_id);
    assert_eq!(retired_work_id.as_deref(), Some(local.work_id.as_str()));
    assert_eq!(retired_binding_edge_ids.len(), 2);
    assert_eq!(created_binding_edge_ids.len(), 2);
    assert!(
        !library
            .get(local.artifact_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(
        !library
            .get(local.work_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    let work = library.get(work_id.clone()).await.unwrap();
    assert_eq!(work.properties[SOURCE_PROVIDER], "alpha");
    assert_eq!(work.properties[RATING100], 92);
    assert_eq!(work.properties[USER_NOTE_PROPERTY], "curated note");
    assert!(
        children(&library, &work_id, WORK_TAG_RELATION)
            .await
            .iter()
            .any(|e| e.item.id == local.tag_id)
    );
    let locs = children(&library, &artifact_id, LOCATED_AT_RELATION).await;
    assert_eq!(locs.len(), 1);
    assert_eq!(locs[0].item.id, local.location_id);
    let reps = children(&library, &artifact_id, ARTIFACT_FILE_RELATION).await;
    assert_eq!(reps.len(), 2);
    assert!(reps.iter().any(|e| {
        e.item.id == local.file_id
            && e.edge.as_ref().unwrap().properties[VARIANT_KEY] == "original"
            && e.edge.as_ref().unwrap().properties[IS_PREFERRED] == true
    }));
    assert!(reps.iter().any(|e| {
        e.edge.as_ref().unwrap().properties[VARIANT_KEY] == "preview"
            && e.edge.as_ref().unwrap().properties[IS_PREFERRED] == false
    }));

    // Idempotent retry applies zero mutations.
    let version_after_create = library.state().await.unwrap().applied_version;
    let retried = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert_eq!(
        retried,
        PromotionOutcome::MergedIntoExisting {
            work_id: work_id.clone(),
            artifact_id: artifact_id.clone(),
            retired_artifact_id: local.artifact_id.clone(),
            retired_work_id: Some(local.work_id.clone()),
            retired_binding_edge_ids,
            created_binding_edge_ids: Vec::new(),
            added_variants: Vec::new(),
            added_locations: 0,
        }
    );
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_after_create
    );

    // Deleting ONLY one variant while the sibling "preview" variant remains live records
    // variant-scoped suppression (NOT whole-member suppression).
    let primary_binding = reps
        .iter()
        .find(|entry| entry.item.id == local.file_id)
        .unwrap()
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    let preview_entry = reps
        .into_iter()
        .find(|entry| entry.item.id != local.file_id)
        .unwrap();
    trash_member(
        &fixture,
        &library,
        &scope,
        TrashTarget {
            work_id: work_id.clone(),
            artifact_id: artifact_id.clone(),
            binding_id: primary_binding,
            file_id: local.file_id,
            file: &orig,
            name: "fresh.mp4",
        },
    )
    .await;
    let still_idempotent = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        still_idempotent,
        PromotionOutcome::MergedIntoExisting { .. }
    ));

    // Deleting the LAST remaining binding ("preview") engages whole-member Branch 1 suppression.
    trash_member(
        &fixture,
        &library,
        &scope,
        TrashTarget {
            work_id,
            artifact_id: artifact_id.clone(),
            binding_id: preview_entry.edge.unwrap().id,
            file_id: preview_entry.item.id,
            file: &preview,
            name: "preview-fresh.mp4",
        },
    )
    .await;
    // Replaying the already-completed historical promotion receipt does NOT resurrect the trashed target.
    let ver_after_trash = library.state().await.unwrap().applied_version;
    let replayed = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert!(matches!(
        replayed,
        PromotionOutcome::MergedIntoExisting { .. }
    ));
    assert_eq!(
        library.state().await.unwrap().applied_version,
        ver_after_trash
    );
    assert!(!library.get(artifact_id).await.unwrap().summary.alive);

    // Promoting a fresh local shell to this whole-member deleted identity hits Branch 1 suppression.
    let fresh_local = seed_local_shell(
        &library,
        "SecondAttempt",
        "organized/fresh-again.mp4",
        "original",
        &orig,
        None,
        None,
        None,
    )
    .await;
    let suppressed = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &fresh_local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert_eq!(
        suppressed,
        PromotionOutcome::SuppressedByDeletion {
            member_external_id: meta.member_external_id(PROVIDER).unwrap(),
        }
    );

    drop(library);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_local_member_branch3_merges_dedups_variants_and_aborts_on_conflict() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let fixture = PromotionFixture::open(temp.path()).await;
    let library = fixture.library();
    library.catalog().initialize().await.unwrap();
    let view = alpha_view();

    let sub_orig = fixture
        .import_file(temp.path(), "sub-orig.mp4", b"subscribed-canonical-bytes")
        .await;
    let sub_4k = fixture
        .import_file(temp.path(), "sub-4k.mp4", b"local-4k-upgrade-bytes")
        .await;
    let sub_clashing = fixture
        .import_file(temp.path(), "sub-clash.mp4", b"different-corrupt-bytes")
        .await;
    let (sub_meta_bytes, sub_meta) = canonical_metadata(
        PROVIDER,
        "alpha:post:sub",
        "alpha:media:sub",
        "Subscribed Clip",
        "sub-orig.mp4",
    );
    let (canonical_work, canonical_art, _, _) =
        seed_canonical_publication(&library, &sub_orig, "sub-orig.mp4", &sub_meta, &view).await;

    // 3a: identical bytes on "original" deduplicates without duplicating Work or File.
    let local_dup = seed_local_shell(
        &library,
        "Subscribed-Tag",
        "downloads/sub-orig.mp4",
        "original",
        &sub_orig,
        Some(85),
        None,
        None,
    )
    .await;
    let merged_dup = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_dup.artifact_id,
            provider: PROVIDER,
            metadata_json: &sub_meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    let PromotionOutcome::MergedIntoExisting {
        work_id: dup_work,
        artifact_id: dup_art,
        retired_artifact_id: dup_retired_art,
        retired_work_id: dup_retired_work,
        retired_binding_edge_ids: dup_retired_bindings,
        created_binding_edge_ids: dup_created_bindings,
        added_variants: dup_added_variants,
        added_locations: dup_added_locations,
    } = merged_dup
    else {
        panic!("expected MergedIntoExisting, got {merged_dup:?}");
    };
    assert_eq!(dup_work, canonical_work);
    assert_eq!(dup_art, canonical_art);
    assert_eq!(dup_retired_art, local_dup.artifact_id);
    assert_eq!(
        dup_retired_work.as_deref(),
        Some(local_dup.work_id.as_str())
    );
    assert_eq!(dup_retired_bindings.len(), 1);
    assert!(dup_created_bindings.is_empty());
    assert!(dup_added_variants.is_empty());
    assert_eq!(dup_added_locations, 1);
    assert_eq!(
        children(&library, &canonical_art, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        1
    );
    assert_eq!(
        children(&library, &canonical_art, LOCATED_AT_RELATION)
            .await
            .len(),
        1
    );
    assert_eq!(
        library
            .get(canonical_work.clone())
            .await
            .unwrap()
            .properties[RATING100],
        85
    );
    assert!(
        !library
            .get(local_dup.artifact_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // Idempotent retry after Branch 3 applies zero mutations.
    let version_after_merge = library.state().await.unwrap().applied_version;
    let retried_merge = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_dup.artifact_id,
            provider: PROVIDER,
            metadata_json: &sub_meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert_eq!(
        retried_merge,
        PromotionOutcome::MergedIntoExisting {
            work_id: canonical_work.clone(),
            artifact_id: canonical_art.clone(),
            retired_artifact_id: local_dup.artifact_id.clone(),
            retired_work_id: Some(local_dup.work_id.clone()),
            retired_binding_edge_ids: Vec::new(),
            created_binding_edge_ids: Vec::new(),
            added_variants: Vec::new(),
            added_locations: 0,
        }
    );
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_after_merge
    );

    // 3b: distinct variant_key ("4k") merges cleanly onto the existing canonical Artifact.
    let local_4k = seed_local_shell(
        &library,
        "4K-Tag",
        "downloads/sub-4k.mp4",
        "4k",
        &sub_4k,
        None,
        None,
        None,
    )
    .await;
    let merged_4k = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_4k.artifact_id,
            provider: PROVIDER,
            metadata_json: &sub_meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    let PromotionOutcome::MergedIntoExisting {
        work_id: k_work,
        artifact_id: k_art,
        retired_artifact_id: k_retired_art,
        retired_work_id: k_retired_work,
        retired_binding_edge_ids: k_retired_bindings,
        created_binding_edge_ids: k_created_bindings,
        added_variants: k_added_variants,
        added_locations: k_added_locations,
    } = merged_4k
    else {
        panic!("expected MergedIntoExisting, got {merged_4k:?}");
    };
    assert_eq!(k_work, canonical_work);
    assert_eq!(k_art, canonical_art);
    assert_eq!(k_retired_art, local_4k.artifact_id);
    assert_eq!(k_retired_work.as_deref(), Some(local_4k.work_id.as_str()));
    assert_eq!(k_retired_bindings.len(), 1);
    assert_eq!(k_created_bindings.len(), 1);
    assert_eq!(k_added_variants, vec!["4k".to_owned()]);
    assert_eq!(k_added_locations, 1);
    assert_eq!(
        children(&library, &canonical_art, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        2
    );
    assert_eq!(
        children(&library, &canonical_art, LOCATED_AT_RELATION)
            .await
            .len(),
        2
    );

    // 3c: conflicting bytes on the same variant_key ("original") aborts to Conflict.
    let local_clash = seed_local_shell(
        &library,
        "Clash-Tag",
        "downloads/sub-clash.mp4",
        "original",
        &sub_clashing,
        None,
        None,
        None,
    )
    .await;
    let version_before_clash = library.state().await.unwrap().applied_version;
    let conflict = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_clash.artifact_id,
            provider: PROVIDER,
            metadata_json: &sub_meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert!(matches!(conflict, PromotionOutcome::Conflict { .. }));
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_before_clash
    );
    assert!(
        library
            .get(local_clash.artifact_id)
            .await
            .unwrap()
            .summary
            .alive
    );

    drop(library);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_local_member_rejects_unrecorded_trashed_source_even_when_target_bytes_match() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let fixture = PromotionFixture::open(temp.path()).await;
    let library = fixture.library();
    library.catalog().initialize().await.unwrap();
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let view = alpha_view();

    let shared_file = fixture
        .import_file(temp.path(), "same.mp4", b"same-bytes-independent")
        .await;
    let (meta_bytes, meta) = canonical_metadata(
        PROVIDER,
        "alpha:post:indep",
        "alpha:media:indep",
        "Independent Canonical",
        "same.mp4",
    );
    // Independently publish canonical target AND independently trash a local shell with identical bytes.
    seed_canonical_publication(&library, &shared_file, "same.mp4", &meta, &view).await;
    let local = seed_local_shell(
        &library,
        "Trashed-Local",
        "inbox/same.mp4",
        "original",
        &shared_file,
        None,
        None,
        None,
    )
    .await;
    let local_binding = children(&library, &local.artifact_id, ARTIFACT_FILE_RELATION).await[0]
        .edge
        .as_ref()
        .unwrap()
        .id
        .clone();
    trash_member(
        &fixture,
        &library,
        &scope,
        TrashTarget {
            work_id: local.work_id,
            artifact_id: local.artifact_id.clone(),
            binding_id: local_binding,
            file_id: local.file_id,
            file: &shared_file,
            name: "same.mp4",
        },
    )
    .await;
    assert!(
        !library
            .get(local.artifact_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // Without a durable promotion receipt, promoting a non-live source MUST fail cleanly.
    let result = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await;
    assert!(matches!(result, Err(Error::Conflict)));

    drop(library);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_local_member_blocks_retirement_when_source_has_retained_deleted_binding_or_sibling()
 {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let fixture = PromotionFixture::open(temp.path()).await;
    let library = fixture.library();
    library.catalog().initialize().await.unwrap();
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let view = alpha_view();

    // Case 1: local Artifact has two variants ("original" + "preview") and "preview" is trashed.
    let f1 = fixture
        .import_file(temp.path(), "keep.mp4", b"local-keep-bytes")
        .await;
    let f2 = fixture
        .import_file(temp.path(), "trashed-var.mp4", b"local-trashed-var-bytes")
        .await;
    let local = seed_local_shell(
        &library,
        "MultiVar",
        "inbox/keep.mp4",
        "original",
        &f1,
        None,
        None,
        Some(("preview", &f2)),
    )
    .await;
    let preview_entry = children(&library, &local.artifact_id, ARTIFACT_FILE_RELATION)
        .await
        .into_iter()
        .find(|e| e.item.id != local.file_id)
        .unwrap();
    trash_member(
        &fixture,
        &library,
        &scope,
        TrashTarget {
            work_id: local.work_id.clone(),
            artifact_id: local.artifact_id.clone(),
            binding_id: preview_entry.edge.unwrap().id,
            file_id: preview_entry.item.id,
            file: &f2,
            name: "trashed-var.mp4",
        },
    )
    .await;

    let (meta1_bytes, _) = canonical_metadata(
        PROVIDER,
        "alpha:post:guard1",
        "alpha:media:guard1",
        "Guarded 1",
        "keep.mp4",
    );
    let version_before = library.state().await.unwrap().applied_version;
    let outcome = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta1_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    assert!(matches!(outcome, PromotionOutcome::Conflict { .. }));
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_before
    );
    assert!(library.get(local.artifact_id).await.unwrap().summary.alive);

    // Case 2: local Work has 2 sibling Artifacts (art_live + art_trashed) and art_trashed is deleted.
    let f_live = fixture
        .import_file(temp.path(), "sib-live.mp4", b"sib-live-bytes")
        .await;
    let f_dead = fixture
        .import_file(temp.path(), "sib-dead.mp4", b"sib-dead-bytes")
        .await;
    let sib_shell = seed_local_shell(
        &library,
        "SibTag",
        "inbox/sib-live.mp4",
        "original",
        &f_live,
        None,
        None,
        None,
    )
    .await;
    let extra_sib = library
        .apply(
            id(),
            None,
            vec![
                record_mutation(
                    "sib-art".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "sib-dead.mp4".into(),
                        external_id: Some(ExternalId {
                            namespace: "local".into(),
                            value: format!("art:{}", id()),
                        }),
                        properties: [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (MEDIA_KIND.into(), "video".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Create {
                    temp_id: "sib-file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "sib-dead.mp4".into(),
                    properties: Default::default(),
                    file: Some(f_dead.clone()),
                },
                ItemMutation::Link {
                    temp_id: "sib-wa".into(),
                    parent: ItemRef::Id(sib_shell.work_id.clone()),
                    child: ItemRef::Temp("sib-art".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "sib-rep".into(),
                    parent: ItemRef::Temp("sib-art".into()),
                    child: ItemRef::Temp("sib-file".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "sib-dead.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "original".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let sib_art_id = extra_sib.created_items["sib-art"].clone();
    let sib_trash = trash_member(
        &fixture,
        &library,
        &scope,
        TrashTarget {
            work_id: sib_shell.work_id.clone(),
            artifact_id: sib_art_id.clone(),
            binding_id: extra_sib.created_edges["sib-rep"].clone(),
            file_id: extra_sib.created_items["sib-file"].clone(),
            file: &f_dead,
            name: "sib-dead.mp4",
        },
    )
    .await;

    // With `block_work_retirement: true`, promoting the live sibling artifact succeeds
    // while keeping the local parent Work alive so the trashed sibling remains restorable.
    let (meta2_bytes, _) = canonical_metadata(
        PROVIDER,
        "alpha:post:guard2",
        "alpha:media:guard2",
        "Guarded 2",
        "sib-live.mp4",
    );
    let outcome2 = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &sib_shell.artifact_id,
            provider: PROVIDER,
            metadata_json: &meta2_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        retired_artifact_id,
        retired_work_id,
        retired_binding_edge_ids,
        created_binding_edge_ids,
        ..
    } = outcome2
    else {
        panic!("expected CreatedCanonical with work retirement blocked, got {outcome2:?}");
    };
    assert_eq!(retired_artifact_id, sib_shell.artifact_id);
    assert_eq!(retired_work_id, None);
    assert!(!retired_binding_edge_ids.is_empty());
    assert!(!created_binding_edge_ids.is_empty());
    assert!(
        !library
            .get(sib_shell.artifact_id)
            .await
            .unwrap()
            .summary
            .alive
    );
    assert!(library.get(sib_shell.work_id).await.unwrap().summary.alive);

    // Restoring the trashed sibling back onto the retained local Work succeeds cleanly.
    fixture
        .management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: sib_trash.key,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(library.get(sib_art_id).await.unwrap().summary.alive);

    drop(library);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_local_member_reuses_retained_canonical_work_uuid_from_recently_deleted() {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let fixture = PromotionFixture::open(temp.path()).await;
    let library = fixture.library();
    library.catalog().initialize().await.unwrap();
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let view = alpha_view();

    // Canonical Work W has Page 1 deleted into recently_deleted (hiding Work W).
    let page1_file = fixture
        .import_file(temp.path(), "page1.mp4", b"page-1-deleted-bytes")
        .await;
    let (_, page1_meta) = canonical_metadata(
        PROVIDER,
        "alpha:post:multi",
        "alpha:media:page1",
        "Multi Page Work",
        "page1.mp4",
    );
    let (canonical_work_id, page1_art_id, page1_binding, page1_file_id) =
        seed_canonical_publication(&library, &page1_file, "page1.mp4", &page1_meta, &view).await;
    let trash_receipt = fixture
        .management
        .delete_member(
            &scope,
            TrashMemberRequest {
                workspace_id: WORKSPACE.into(),
                command_id: id(),
                member: Some(TrashMember {
                    work_id: canonical_work_id.clone(),
                    artifact_id: page1_art_id.clone(),
                    binding_id: page1_binding,
                    file_id: page1_file_id,
                    file: Some(PublicationFile {
                        hash: page1_file.hash.clone(),
                        size: page1_file.size,
                        media_type: page1_file.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: "page1.mp4".into(),
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: library.space(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "fixture".into(),
                        groups: Vec::new(),
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(
        !library
            .get(canonical_work_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // Promote a local shell representing Page 2 of the SAME canonical Work W.
    let page2_file = fixture
        .import_file(temp.path(), "page2.mp4", b"page-2-live-bytes")
        .await;
    let local_p2 = seed_local_shell(
        &library,
        "Page2Tag",
        "inbox/page2.mp4",
        "original",
        &page2_file,
        None,
        None,
        None,
    )
    .await;
    let (page2_meta_bytes, _) = canonical_metadata(
        PROVIDER,
        "alpha:post:multi",
        "alpha:media:page2",
        "Multi Page Work",
        "page2.mp4",
    );
    let promoted = fixture
        .management
        .promote_local_member(LocalPromotion {
            workspace_id: WORKSPACE,
            source_artifact_id: &local_p2.artifact_id,
            provider: PROVIDER,
            metadata_json: &page2_meta_bytes,
            view: Some(&view),
            account_scope: None,
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        work_id: promoted_work_id,
        ..
    } = promoted
    else {
        panic!("expected CreatedCanonical, got {promoted:?}");
    };
    // MUST reuse the EXACT canonical Work UUID while keeping Page 1 hidden and restorable!
    assert_eq!(promoted_work_id, canonical_work_id);
    assert!(
        !library
            .get(page1_art_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    fixture
        .management
        .restore_member(
            &scope,
            RestoreMemberRequest {
                command_id: id(),
                key: trash_receipt.key,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(library.get(page1_art_id).await.unwrap().summary.alive);

    drop(library);
    fixture.close().await;
}
