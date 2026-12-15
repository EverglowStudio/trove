use super::*;
use std::sync::Arc;
use trove_core::library::catalog::projection::{
    LocalMemberIdentity, LocalPromotionEvidence, LocalPromotionRepresentation,
    LocalPromotionSource, WORK_BODY_TEMP_ID,
};
use weft_core::{client::Client, items::ItemBodyKey};

const LOCAL_IMPORT_PROVIDER: &str = "weft.local-import";

async fn read_body_text(owner: &Arc<Owner>, library: &Library, body_id: &str) -> String {
    let response = Client::direct(owner.clone())
        .item_body_get(ItemBodyKey {
            space: library.space(),
            item_id: body_id.into(),
        })
        .await
        .unwrap();
    response.text.unwrap_or_default()
}

async fn import_bytes(
    owner: &Owner,
    temp: &Path,
    filename: &str,
    data: &[u8],
) -> weft_core::files::Manifest {
    let path = temp.join(filename);
    fs::write(&path, data).unwrap();
    owner.files().unwrap().import_file(path).await.unwrap()
}

#[tokio::test]
async fn source_url_hygiene_rejects_credentials_and_signed_urls_in_metadata() {
    // Canonical public URLs on author, work, and media all parse cleanly.
    let mut valid = envelope("media/url/valid");
    valid["author"]["source_url"] = json!("https://example.org/creators/alice?id=42");
    valid["work"]["source_url"] = json!("https://example.org/watch?v=abc123&viewkey=deadbeef");
    valid["media"]["source_url"] = json!("https://example.org/media/item?id=99");
    PublicationMetadata::parse(&serde_json::to_vec(&valid).unwrap()).unwrap();

    // Signed/credentialed URLs are rejected on every entity field.
    for (section, bad_url) in [
        ("author", "https://user:pass@example.org/creators/alice"),
        (
            "work",
            "https://cdn.example.org/watch?X-Amz-Signature=deadbeef&X-Amz-Credential=abc",
        ),
        (
            "media",
            "https://cdn.example.org/video.mp4?Expires=1700000000&Signature=abc&Key-Pair-Id=K1",
        ),
        (
            "media",
            "https://cdn.example.org/video.mp4?exp=1700000000&hash=deadbeef",
        ),
        ("media", "https://cdn.example.org/~hmac=deadbeef/video.mp4"),
        ("work", "https://example.org/post#access_token=secret"),
        ("work", "file:///etc/passwd"),
    ] {
        let mut payload = envelope("media/url/invalid");
        payload[section]["source_url"] = json!(bad_url);
        let err = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap())
            .err()
            .expect("expected invalid source_url error");
        assert_eq!(
            err.code,
            ErrorCode::InvalidArgument,
            "expected InvalidArgument for {section}.source_url = {bad_url}"
        );
    }
}

#[tokio::test]
async fn work_body_aba_restore_fencing_cleanup_short_distinct_and_retained_work() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("body.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_id = publish(&library, &manifest, "body.bin").await;

    let body_a = format!("Version Alpha narrative. {}", "alpha ".repeat(450));
    let body_b = format!("Version Beta narrative. {}", "beta ".repeat(450));
    assert!(body_a.len() > MAX_SUMMARY_BYTES && body_b.len() > MAX_SUMMARY_BYTES);

    // 1. A -> B -> A via project_metadata restores A cleanly (no command ID collision).
    let make_meta = |summary: Option<&str>, body: Option<&str>| {
        let mut payload = envelope("media/body/1");
        payload["work"]["external_id"] = serde_json::to_value(external("entry/body/1")).unwrap();
        let work_obj = payload["work"].as_object_mut().unwrap();
        work_obj.remove("summary");
        work_obj.remove("body");
        if let Some(s) = summary {
            work_obj.insert("summary".into(), json!(s));
        }
        if let Some(b) = body {
            work_obj.insert("body".into(), json!(b));
        }
        PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap()
    };

    let meta_a = make_meta(None, Some(&body_a));
    let meta_b = make_meta(None, Some(&body_b));
    let published = PublishedFile {
        item_id: &file_id,
        first_published_at_ms: Some(1_700_000_000_000),
        ..PublishedFile::default()
    };

    catalog
        .project_metadata(PROVIDER, published, &meta_a)
        .await
        .unwrap();
    let work_id = lookup(&library, WORK_TYPE, "entry/body/1").await;
    let body_edges = edges(&library, &work_id, HAS_BODY_RELATION).await;
    assert_eq!(body_edges.len(), 1);
    let body_id = body_edges[0].child.clone();
    assert_eq!(read_body_text(&owner, &library, &body_id).await, body_a);
    let version_after_a = library.state().await.unwrap().applied_version;

    catalog
        .project_metadata(PROVIDER, published, &meta_b)
        .await
        .unwrap();
    assert_eq!(read_body_text(&owner, &library, &body_id).await, body_b);

    // 2. Stale paused publication A cannot overwrite B when fenced to its observed graph version.
    let stale_err = catalog
        .finalize_publication_body(&meta_a, Some(&work_id), Some(&body_id), &version_after_a)
        .await
        .unwrap_err();
    assert_eq!(stale_err.code, ErrorCode::Aborted);
    assert_eq!(read_body_text(&owner, &library, &body_id).await, body_b);

    // 3. Re-publishing A after B restores A cleanly.
    catalog
        .project_metadata(PROVIDER, published, &meta_a)
        .await
        .unwrap();
    assert_eq!(read_body_text(&owner, &library, &body_id).await, body_a);

    // 4. Direct upsert_work_body also supports A -> B -> A and short-text cleanup.
    catalog
        .upsert_work_body(&work_id, &body_b, Some("markdown"))
        .await
        .unwrap();
    assert_eq!(read_body_text(&owner, &library, &body_id).await, body_b);
    catalog
        .upsert_work_body(&work_id, &body_a, Some("markdown"))
        .await
        .unwrap();
    assert_eq!(read_body_text(&owner, &library, &body_id).await, body_a);

    // Short text via upsert_work_body unlinks has_body and soft-deletes obsolete work_body.
    let short_result = catalog
        .upsert_work_body(&work_id, "Compact summary", Some("plain"))
        .await
        .unwrap();
    assert_eq!(short_result, None);
    assert!(
        edges(&library, &work_id, HAS_BODY_RELATION)
            .await
            .is_empty()
    );
    assert!(!library.get(body_id.clone()).await.unwrap().summary.alive);

    // 5. Short distinct body + summary (< 2 KiB) persists trove:work_body so full body is not dropped.
    let meta_short_distinct = make_meta(Some("Short teaser"), Some("Distinct complete body text"));
    catalog
        .project_metadata(PROVIDER, published, &meta_short_distinct)
        .await
        .unwrap();
    let distinct_edges = edges(&library, &work_id, HAS_BODY_RELATION).await;
    assert_eq!(distinct_edges.len(), 1);
    let distinct_body_id = distinct_edges[0].child.clone();
    assert_eq!(
        library.get(work_id.clone()).await.unwrap().properties[SUMMARY_PROPERTY],
        "Short teaser"
    );
    assert_eq!(
        read_body_text(&owner, &library, &distinct_body_id).await,
        "Distinct complete body text"
    );

    // 6. Omitting BOTH summary and body preserves existing work_body untouched.
    let meta_omitted = make_meta(None, None);
    catalog
        .project_metadata(PROVIDER, published, &meta_omitted)
        .await
        .unwrap();
    assert_eq!(edges(&library, &work_id, HAS_BODY_RELATION).await.len(), 1);
    assert!(
        library
            .get(distinct_body_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );

    // 7. Explicitly replacing with short summary-only unlinks and deletes obsolete work_body.
    let meta_summary_only = make_meta(Some("Summary replaces body"), None);
    catalog
        .project_metadata(PROVIDER, published, &meta_summary_only)
        .await
        .unwrap();
    assert!(
        edges(&library, &work_id, HAS_BODY_RELATION)
            .await
            .is_empty()
    );
    assert!(!library.get(distinct_body_id).await.unwrap().summary.alive);

    // 8. Retained-work subscription path shares finalize_publication_body using WORK_BODY_TEMP_ID.
    let retained_work = catalog
        .create(
            "retained-work".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: "Retained Work".into(),
                external_id: Some(external("entry/body/retained")),
                properties: Default::default(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let retained_item = library.get(retained_work.clone()).await.unwrap();
    let mut retained_payload = envelope("media/body/retained");
    retained_payload["work"]["external_id"] =
        serde_json::to_value(external("entry/body/retained")).unwrap();
    retained_payload["work"]["body"] = json!(body_b);
    let retained_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&retained_payload).unwrap()).unwrap();
    let retained_file = publish(&library, &manifest, "retained-body.bin").await;
    let retained_published = PublishedFile {
        item_id: &retained_file,
        first_published_at_ms: Some(1_700_000_000_000),
        ..PublishedFile::default()
    };
    let mutations = catalog
        .plan_publication(
            PROVIDER,
            retained_published,
            &retained_meta,
            Some(&retained_item),
        )
        .await
        .unwrap()
        .into_batches(None)
        .unwrap();
    assert_eq!(mutations.len(), 1);
    let version = library.state().await.unwrap().applied_version;
    let applied = library
        .apply(
            "retained-body-apply".into(),
            Some(version),
            mutations[0].flattened_mutations(),
        )
        .await
        .unwrap();
    let created_body_id = applied
        .created_items
        .get(WORK_BODY_TEMP_ID)
        .map(String::as_str);
    assert!(created_body_id.is_some());
    catalog
        .finalize_publication_body(
            &retained_meta,
            Some(&retained_work),
            created_body_id,
            &applied.state.applied_version,
        )
        .await
        .unwrap();
    assert_eq!(
        read_body_text(&owner, &library, created_body_id.unwrap()).await,
        body_b
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn duplicate_representation_edges_converge_when_bytes_match_and_fail_on_mismatch() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("dup.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest_a = import(&owner, temp.path()).await;
    let manifest_b = import_bytes(&owner, temp.path(), "other.bin", b"different bytes").await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_a = publish(&library, &manifest_a, "dup-a.bin").await;
    let file_b = publish(&library, &manifest_b, "dup-b.bin").await;

    let mut payload = envelope("media/dup/1");
    payload["work"]["external_id"] = serde_json::to_value(external("entry/dup/1")).unwrap();
    let meta = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    let published = PublishedFile {
        item_id: &file_a,
        first_published_at_ms: Some(1_700_000_000_000),
        ..PublishedFile::default()
    };
    catalog
        .project_metadata(PROVIDER, published, &meta)
        .await
        .unwrap();

    let artifact_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            meta.member_external_id(PROVIDER).unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let initial_edges = edges(&library, &artifact_id, ARTIFACT_FILE_RELATION).await;
    assert_eq!(initial_edges.len(), 1);

    // Inject a concurrent replica duplicate edge for the same variant_key and same canonical File.
    let dup_apply = library
        .apply(
            "inject-dup-rep".into(),
            None,
            vec![ItemMutation::Link {
                temp_id: "dup-edge".into(),
                parent: ItemRef::Id(artifact_id.clone()),
                child: ItemRef::Id(file_a.clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: "18.bin".into(),
                properties: [
                    (VARIANT_KEY.into(), DEFAULT_VARIANT_KEY.into()),
                    (IS_PREFERRED.into(), true.into()),
                    (MEDIA_KIND.into(), "document".into()),
                    (MEDIA_ROLE.into(), "primary".into()),
                ]
                .into(),
                order: ItemOrderTarget::End,
            }],
        )
        .await
        .unwrap();
    let expected_winner = initial_edges[0]
        .id
        .clone()
        .min(dup_apply.created_edges["dup-edge"].clone());
    assert_eq!(
        edges(&library, &artifact_id, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        2
    );

    // Re-projecting converges cleanly to the lowest edge ID and preserves is_preferred.
    catalog
        .project_metadata(PROVIDER, published, &meta)
        .await
        .unwrap();
    let converged = edges(&library, &artifact_id, ARTIFACT_FILE_RELATION).await;
    assert_eq!(converged.len(), 1);
    assert_eq!(converged[0].id, expected_winner);
    assert_eq!(
        converged[0].properties.get(IS_PREFERRED),
        Some(&json!(true))
    );

    // Injecting a conflicting duplicate edge pointing to DIFFERENT bytes must fail cleanly.
    library
        .apply(
            "inject-conflict-rep".into(),
            None,
            vec![
                ItemMutation::AddType {
                    item: ItemRef::Id(file_b.clone()),
                    type_id: FILE_TYPE.into(),
                },
                ItemMutation::Link {
                    temp_id: "conflict-edge".into(),
                    parent: ItemRef::Id(artifact_id.clone()),
                    child: ItemRef::Id(file_b.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "18.bin".into(),
                    properties: [
                        (VARIANT_KEY.into(), DEFAULT_VARIANT_KEY.into()),
                        (IS_PREFERRED.into(), false.into()),
                        (MEDIA_KIND.into(), "document".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let err = catalog
        .project_metadata(PROVIDER, published, &meta)
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::FailedPrecondition);

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn local_source_location_via_metadata_creates_location_and_rejects_absolute_host_paths() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("local-loc.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest = import(&owner, temp.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_id = publish(&library, &manifest, "clip.mp4").await;
    let file_item = library.get(file_id.clone()).await.unwrap();
    let item_file = file_item.summary.file.as_ref().unwrap();

    let local_id = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
    // Reject absolute host paths and invalid root IDs.
    for (root, path) in [
        (Some("root-alpha"), "/Users/alice/clip.mp4"),
        (Some("root-alpha"), "C:\\Users\\alice\\clip.mp4"),
        (Some("root-alpha"), "D:/media/clip.mp4"),
        (Some("root-alpha"), "../escape/clip.mp4"),
        (Some("/Volumes/External"), "albums/clip.mp4"),
        (Some("C:\\Root"), "albums/clip.mp4"),
        (Some("../bad-root"), "albums/clip.mp4"),
    ] {
        let err =
            PublicationMetadata::from_local_member(local_id.clone(), "clip.mp4", item_file, None)
                .unwrap()
                .with_source_location(root, path)
                .err()
                .expect("expected invalid local source location error");
        assert_eq!(
            err.code,
            ErrorCode::InvalidArgument,
            "expected InvalidArgument for root={root:?}, path={path:?}"
        );
    }

    // Valid logical root_id + relative path creates trove:source_location on projection.
    let meta = PublicationMetadata::from_local_member(local_id, "clip.mp4", item_file, None)
        .unwrap()
        .with_source_location(Some("root-alpha"), "albums/2026/clip.mp4")
        .unwrap();
    catalog
        .project_metadata(
            LOCAL_IMPORT_PROVIDER,
            PublishedFile {
                item_id: &file_id,
                file: Some(item_file),
                first_published_at_ms: Some(1_700_000_000_000),
                ..PublishedFile::default()
            },
            &meta,
        )
        .await
        .unwrap();

    let artifact_ext = meta.member_external_id(LOCAL_IMPORT_PROVIDER).unwrap();
    let art_page = catalog
        .lookup(Some(ARTIFACT_TYPE.into()), artifact_ext, String::new(), 2)
        .await
        .unwrap();
    assert_eq!(art_page.entries.len(), 1);
    let loc_edges = edges(&library, &art_page.entries[0].item.id, LOCATED_AT_RELATION).await;
    assert_eq!(loc_edges.len(), 1);
    let loc = library.get(loc_edges[0].child.clone()).await.unwrap();
    assert_eq!(loc.properties[SOURCE_PROVIDER], "local");
    assert_eq!(loc.properties[SOURCE_ROOT_ID], "root-alpha");
    assert_eq!(loc.properties[SOURCE_PARENT_DIR], "albums/2026");
    assert_eq!(loc.properties[SOURCE_REL_PATH], "albums/2026/clip.mp4");

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn local_promotion_guards_provenance_collisions_curation_retained_work_and_bindings() {
    let temp = tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("promo-hard.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let manifest_a = import(&owner, temp.path()).await;
    let manifest_b = import_bytes(&owner, temp.path(), "second.bin", b"second video bytes").await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_provider = publish(&library, &manifest_a, "provider-a.mp4").await;
    let file_a = publish(&library, &manifest_a, "clip-a.mp4").await;
    let file_b = publish(&library, &manifest_b, "clip-b.mp4").await;
    library
        .apply(
            "tag-promo-files".into(),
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

    // 1. Provider-owned Artifact must be rejected before any write (#9).
    let mut provider_payload = envelope("media/provider-owned/1");
    provider_payload["work"]["external_id"] =
        serde_json::to_value(external("entry/provider-owned/1")).unwrap();
    let provider_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&provider_payload).unwrap()).unwrap();
    catalog
        .project_metadata(
            PROVIDER,
            PublishedFile {
                item_id: &file_provider,
                first_published_at_ms: Some(1_700_000_000_000),
                ..PublishedFile::default()
            },
            &provider_meta,
        )
        .await
        .unwrap();
    let provider_art = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            provider_meta.member_external_id(PROVIDER).unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let version = library.state().await.unwrap().applied_version;
    let err = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &provider_art,
            provider: PROVIDER,
            metadata: &provider_meta,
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
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
    assert_eq!(library.state().await.unwrap().applied_version, version);

    // 2. Branch 2: conflicting intra-source variant_key pointing to different Files returns Conflict (#10).
    let colliding_seed = library
        .apply(
            "seed-colliding-local".into(),
            None,
            vec![
                record_mutation(
                    "work-col".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Colliding Local".into(),
                        external_id: None,
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art-col".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Colliding Local".into(),
                        external_id: None,
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                ItemMutation::Link {
                    temp_id: "w-col".into(),
                    parent: ItemRef::Temp("work-col".into()),
                    child: ItemRef::Temp("art-col".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "r-col-1".into(),
                    parent: ItemRef::Temp("art-col".into()),
                    child: ItemRef::Id(file_a.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "a.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "1080p".into()),
                        (IS_PREFERRED.into(), true.into()),
                        (MEDIA_KIND.into(), "video".into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "r-col-2".into(),
                    parent: ItemRef::Temp("art-col".into()),
                    child: ItemRef::Id(file_b.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "b.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "1080p".into()),
                        (IS_PREFERRED.into(), false.into()),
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
    let art_col = colliding_seed.created_items["art-col"].clone();
    let mut target_payload = envelope("media/promo-hard/1");
    target_payload["work"]["external_id"] =
        serde_json::to_value(external("entry/promo-hard/1")).unwrap();
    target_payload["media"]["kind"] = json!("video");
    target_payload["media"]["mime"] = json!("video/mp4");
    target_payload["media"]["variant_key"] = json!("1080p");
    let long_body = format!("Promoted work full body. {}", "details ".repeat(400));
    target_payload["work"]["body"] = json!(long_body);
    let target_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&target_payload).unwrap()).unwrap();
    let version = library.state().await.unwrap().applied_version;
    let outcome = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_col,
            provider: PROVIDER,
            metadata: &target_meta,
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
    assert!(matches!(outcome, PromotionOutcome::Conflict { .. }));
    assert_eq!(library.state().await.unwrap().applied_version, version);

    // 3. Branch 2 with retained_work_id, inspect_local_promotion_source, retained_source_bindings,
    //    block_work_retirement, unlinked retired edges, and long body finalization (#12, #13, #14, #15).
    let retained_work = catalog
        .create(
            "retained-promo-work".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: "Pre-existing Retained Work".into(),
                external_id: Some(external("entry/promo-hard/1")),
                properties: [
                    (RATING100.into(), 80.into()),
                    (USER_NOTE_PROPERTY.into(), "canonical note".into()),
                ]
                .into(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let local_seed = library
        .apply(
            "seed-local-clean".into(),
            None,
            vec![
                record_mutation(
                    "work-local".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Local Source Work".into(),
                        external_id: None,
                        properties: [
                            (SOURCE_PROVIDER.into(), "local".into()),
                            (RATING100.into(), 80.into()),
                            (USER_NOTE_PROPERTY.into(), "canonical note".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art-local".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Local Source Art".into(),
                        external_id: None,
                        properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                    },
                )
                .unwrap(),
                ItemMutation::Link {
                    temp_id: "w-loc".into(),
                    parent: ItemRef::Temp("work-local".into()),
                    child: ItemRef::Temp("art-local".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "r-loc".into(),
                    parent: ItemRef::Temp("art-local".into()),
                    child: ItemRef::Id(file_a.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "local.mp4".into(),
                    properties: [
                        (VARIANT_KEY.into(), "1080p".into()),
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
    let work_local = local_seed.created_items["work-local"].clone();
    let art_local = local_seed.created_items["art-local"].clone();
    let local_edge_id = local_seed.created_edges["r-loc"].clone();

    let inspected = catalog
        .inspect_local_promotion_source(&art_local)
        .await
        .unwrap();
    assert_eq!(
        inspected,
        LocalPromotionSource {
            artifact_id: art_local.clone(),
            work_id: Some(work_local.clone()),
            binding_edge_ids: vec![local_edge_id.clone()],
            file_ids: vec![file_a.clone()],
            representations: vec![LocalPromotionRepresentation {
                binding_edge_id: local_edge_id.clone(),
                file_id: file_a.clone(),
                variant_key: "1080p".into(),
                is_preferred: true,
            }],
        }
    );

    // Passing a retained_source_bindings guard must refuse with Conflict and zero mutations.
    let version = library.state().await.unwrap().applied_version;
    let guarded = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_local,
            provider: PROVIDER,
            metadata: &target_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            retained_work_id: Some(&retained_work),
            block_work_retirement: true,
            retained_source_bindings: BTreeSet::from([local_edge_id.clone()]),
            expected_version: version.clone(),
        })
        .await
        .unwrap();
    assert!(matches!(guarded, PromotionOutcome::Conflict { .. }));
    assert_eq!(library.state().await.unwrap().applied_version, version);

    // Promote with retained_work_id + block_work_retirement = true.
    let created = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &art_local,
            provider: PROVIDER,
            metadata: &target_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            retained_work_id: Some(&retained_work),
            block_work_retirement: true,
            retained_source_bindings: BTreeSet::new(),
            expected_version: version,
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        work_id,
        artifact_id: canonical_art,
        retired_artifact_id,
        retired_work_id,
        retired_binding_edge_ids,
        created_binding_edge_ids,
    } = created
    else {
        panic!("expected CreatedCanonical, got {created:?}");
    };
    assert_eq!(work_id, retained_work, "retained_work_id must be reused");
    assert_eq!(retired_artifact_id, art_local);
    assert_eq!(
        retired_work_id, None,
        "block_work_retirement must keep local work alive"
    );
    assert!(library.get(work_local).await.unwrap().summary.alive);
    assert!(!library.get(art_local.clone()).await.unwrap().summary.alive);
    assert_eq!(retired_binding_edge_ids, vec![local_edge_id]);
    assert!(
        edges(&library, &art_local, ARTIFACT_FILE_RELATION)
            .await
            .is_empty(),
        "retired binding edges must be explicitly unlinked"
    );
    let canonical_edges = edges(&library, &canonical_art, ARTIFACT_FILE_RELATION).await;
    assert_eq!(canonical_edges.len(), 1);
    assert_eq!(
        created_binding_edge_ids,
        vec![canonical_edges[0].id.clone()]
    );
    // Long body text was written by Branch 2 promotion.
    let body_edges = edges(&library, &retained_work, HAS_BODY_RELATION).await;
    assert_eq!(body_edges.len(), 1);
    assert_eq!(
        read_body_text(&owner, &library, &body_edges[0].child).await,
        long_body
    );

    // 4. Branch 3: curation conflict (different rating100 / user_note) & variant collision return Conflict (#10, #11).
    let make_merge_candidate = |tag: &str, rating: i64, note: &str, variant: &str, file: &str| {
        vec![
            record_mutation(
                format!("w-{tag}"),
                Record {
                    type_id: WORK_TYPE.into(),
                    title: format!("Merge {tag}"),
                    external_id: None,
                    properties: [
                        (SOURCE_PROVIDER.into(), "local".into()),
                        (RATING100.into(), rating.into()),
                        (USER_NOTE_PROPERTY.into(), note.into()),
                    ]
                    .into(),
                },
            )
            .unwrap(),
            record_mutation(
                format!("a-{tag}"),
                Record {
                    type_id: ARTIFACT_TYPE.into(),
                    title: format!("Merge {tag}"),
                    external_id: None,
                    properties: [(SOURCE_PROVIDER.into(), "local".into())].into(),
                },
            )
            .unwrap(),
            ItemMutation::Link {
                temp_id: format!("wa-{tag}"),
                parent: ItemRef::Temp(format!("w-{tag}")),
                child: ItemRef::Temp(format!("a-{tag}")),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: Default::default(),
                order: ItemOrderTarget::End,
            },
            ItemMutation::Link {
                temp_id: format!("af-{tag}"),
                parent: ItemRef::Temp(format!("a-{tag}")),
                child: ItemRef::Id(file.to_owned()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: format!("{tag}.mp4"),
                properties: [
                    (VARIANT_KEY.into(), variant.into()),
                    (IS_PREFERRED.into(), false.into()),
                    (MEDIA_KIND.into(), "video".into()),
                    (MEDIA_ROLE.into(), "primary".into()),
                ]
                .into(),
                order: ItemOrderTarget::End,
            },
        ]
    };

    let mut merge_mutations = Vec::new();
    // Rating conflict (60 vs 80), distinct variant_key
    merge_mutations.extend(make_merge_candidate(
        "rating",
        60,
        "canonical note",
        "720p",
        &file_b,
    ));
    // Note conflict ("different note" vs "canonical note"), distinct variant_key
    merge_mutations.extend(make_merge_candidate(
        "note",
        80,
        "different note",
        "480p",
        &file_b,
    ));
    // Variant collision ("1080p" -> file_b vs canonical "1080p" -> file_a)
    merge_mutations.extend(make_merge_candidate(
        "var",
        80,
        "canonical note",
        "1080p",
        &file_b,
    ));
    // Clean equal curation + distinct variant ("720p")
    merge_mutations.extend(make_merge_candidate(
        "ok",
        80,
        "canonical note",
        "720p",
        &file_b,
    ));
    let merge_seed = library
        .apply("seed-merge-cases".into(), None, merge_mutations)
        .await
        .unwrap();

    let mut merge_meta_payload = target_payload.clone();
    merge_meta_payload["media"]
        .as_object_mut()
        .unwrap()
        .remove("variant_key");
    let merge_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&merge_meta_payload).unwrap()).unwrap();

    for conflict_key in ["a-rating", "a-note", "a-var"] {
        let version = library.state().await.unwrap().applied_version;
        let outcome = catalog
            .promote_local_member(PromotionRequest {
                source_artifact_id: &merge_seed.created_items[conflict_key],
                provider: PROVIDER,
                metadata: &merge_meta,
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
        assert!(
            matches!(outcome, PromotionOutcome::Conflict { .. }),
            "expected Conflict for {conflict_key}, got {outcome:?}"
        );
        assert_eq!(library.state().await.unwrap().applied_version, version);
    }

    // Equal curation + distinct variant merges cleanly!
    let version = library.state().await.unwrap().applied_version;
    let merged = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &merge_seed.created_items["a-ok"],
            provider: PROVIDER,
            metadata: &merge_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
            expected_version: version,
        })
        .await
        .unwrap();
    let PromotionOutcome::MergedIntoExisting {
        added_variants,
        retired_binding_edge_ids,
        created_binding_edge_ids,
        ..
    } = merged
    else {
        panic!("expected MergedIntoExisting, got {merged:?}");
    };
    assert_eq!(added_variants, vec!["720p".to_owned()]);
    assert_eq!(
        retired_binding_edge_ids,
        vec![merge_seed.created_edges["af-ok"].clone()]
    );
    assert_eq!(created_binding_edge_ids.len(), 1);
    assert_eq!(
        edges(&library, &canonical_art, ARTIFACT_FILE_RELATION)
            .await
            .len(),
        2
    );

    drop(library);
    owner.close().await.unwrap();
}
