//! VQ1 domain contracts use the existing bounded importer and real Library.
use super::*;
use trove_core::library::catalog::{facts::*, *};

fn vq1_seeds() -> Vec<Seed> {
    let mut seeds = all_seeds();
    for seed in &mut seeds {
        let fields = &mut seed.fields;
        match seed.name {
            "work" => {
                fields.insert("provider_id".into(), json!("site-a"));
                fields.insert("kind".into(), json!("gallery"));
                fields.insert("published_at".into(), json!("2026-10-29T00:30:00+08:00"));
                fields.insert("remote_created_at".into(), json!("2024-02-29"));
                fields.insert("remote_updated_at".into(), json!("2026-10-29 00:30:00"));
            }
            "other-work" => {
                fields.insert("provider_id".into(), json!("site-b"));
            }
            "artifact" | "other-artifact" => {
                fields.insert("kind".into(), json!("image"));
                fields.insert("mime_type".into(), json!("image/jpeg"));
                fields.insert(
                    "ordinal".into(),
                    json!(if seed.name == "artifact" { 0 } else { 1 }),
                );
                fields.insert(
                    "metadata_json".into(),
                    json!({"external_media": {
                        "provider": if seed.name == "artifact" { "site-a" } else { "site-b" },
                        "media": {"index": if seed.name == "artifact" { 0 } else { 1 }}
                    }}),
                );
            }
            "variant" => {
                fields.insert("mime_type".into(), json!("image/png"));
            }
            "blob-row" => {
                fields.insert("role".into(), json!("content"));
                fields.insert("imported_at".into(), json!("2026-10-29T01:00:00Z"));
            }
            "provider" => {
                fields.insert("provider_id".into(), json!("site-a"));
                fields.insert("namespace".into(), json!("female"));
                fields.insert("normalized_name".into(), json!("glasses"));
            }
            "tagging" => {
                fields.insert("observed_at".into(), json!("2026-10-29T02:00:00Z"));
            }
            _ => {}
        }
    }
    seeds.extend([
        seed("second-provider", "provider_tags", json!({"id": 2, "provider_id": "site-b", "namespace": "male", "normalized_name": "longhair", "display_name": "same display"})),
        seed("second-tagging", "taggings", json!({"id": 2, "target_type": "resource", "target_id": 1, "concept_id": 2, "scope_concept_id": 1, "provider_tag_id": 2, "source": "other-observation", "observed_at": "2026-10-30T02:00:00Z"})),
        seed("second-binding", "artifact_blobs", json!({"id": 2, "artifact_id": 2, "variant_id": null, "role": "original", "imported_at": "2026-10-30T01:00:00Z"})),
        seed("other-artifact-source", "artifact_sources", json!({"id": 2, "artifact_id": 1, "rel_path": "other/source/page.png"})),
        seed("rejected-mapping", "provider_tag_mappings", json!({"provider_tag_id": 2, "concept_id": 1, "scope_concept_id": 2, "status": "rejected"})),
    ]);
    seeds
}

#[tokio::test]
async fn presentation_pointer_projection_is_narrow_identical_across_reads_and_fingerprinted() {
    let fixture = Fixture::new().await;
    let mut seeds = vq1_seeds();
    let artifact = seeds
        .iter_mut()
        .find(|seed| seed.name == "artifact")
        .unwrap();
    artifact.fields.insert("metadata_json".into(), json!({"external_media": {
        "provider":"site-a", "identity":{"provider_item_id":"work-code", "provider_file_id":"file-code", "private":"excluded"},
        "media":{"index":0,"local_filename":"local-name.jpg","representation":"excluded"},
        "source":{"source_rel_path":"excluded/path"}, "download":{"imported_at":"2000-01-01"}
    }}));
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let artifact = &rows["artifact"];
    assert_eq!(
        artifact.fields[source::METADATA_POINTERS_KEY],
        json!({
            "/external_media/download/imported_at":"2000-01-01",
            "/external_media/provider":"site-a",
            "/external_media/identity/provider_item_id":"work-code",
            "/external_media/identity/provider_file_id":"file-code",
            "/external_media/media/index":0,
            "/external_media/media/local_filename":"local-name.jpg"
        })
    );
    let by_id = open.source.by_ids("artifacts", &[1]).await.unwrap();
    let by_key = open
        .source
        .by_key("artifacts", &artifact.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(by_id[&1].fields, artifact.fields);
    assert_eq!(by_key.fields, artifact.fields);
    assert_eq!(by_id[&1].fingerprint, artifact.fingerprint);
    assert_eq!(by_key.fingerprint, artifact.fingerprint);
    let mut changed = artifact.fields.clone();
    changed.get_mut(source::METADATA_POINTERS_KEY).unwrap()["/external_media/media/index"] =
        json!(1);
    assert_ne!(digest(&changed).unwrap(), artifact.fingerprint);
    open.close().await;
}

#[tokio::test]
async fn saved_local_dates_keep_exact_source_owner_and_only_selected_json_scalars() {
    let fixture = Fixture::new().await;
    let mut seeds = vq1_seeds();
    for seed in &mut seeds {
        let metadata = match seed.name {
            "artifact" => json!({
                "local_import": {
                    "first_imported_at": "1969-12-31T23:59:59Z",
                    "last_imported_at": "1970-01-01T00:00:00.123456789Z",
                    "import_count": 7,
                    "source": {"uri": "excluded-test-locator"},
                    "filesystem": {
                        "source_created_time_ns": -1,
                        "source_modified_time_ns": 9_007_199_254_740_993_i64,
                        "mode": 420
                    }
                },
                "external_media": {"download": {"imported_at": "1900-01-01T00:00:00Z"}},
                "credentials": "excluded-test-value"
            }),
            "other-artifact" => json!({
                "local_import": {
                    "first_imported_at": "1970-01-02T00:00:00Z"
                },
                "external_media": {"download": {"imported_at": "2026-12-03 00:01:00"}},
                "download": {"imported_at": "2026-12-02T15:59:00Z"}
            }),
            "node" => json!({
                "local_import": {
                    "first_imported_at": "2024-02-29",
                    "last_imported_at": "2026-10-29 12:00:00",
                    "filesystem": {"source_created_time_ns": null}
                }
            }),
            _ => continue,
        };
        seed.fields.insert("metadata_json".into(), metadata);
    }
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let artifact_row = &rows["artifact"];
    assert!(!artifact_row.fields.contains_key("metadata_json"));
    assert_eq!(
        artifact_row.fields[source::METADATA_POINTERS_KEY],
        json!({
            "/external_media/download/imported_at": "1900-01-01T00:00:00Z",
            "/local_import/first_imported_at": "1969-12-31T23:59:59Z",
            "/local_import/last_imported_at": "1970-01-01T00:00:00.123456789Z",
            "/local_import/filesystem/source_created_time_ns": -1,
            "/local_import/filesystem/source_modified_time_ns": 9_007_199_254_740_993_i64
        })
    );
    assert_eq!(
        rows["node"].metadata("/local_import/filesystem/source_created_time_ns"),
        Some(&Value::Null)
    );
    assert!(
        rows["node"]
            .metadata("/local_import/filesystem/source_modified_time_ns")
            .is_none()
    );
    // Every read path uses the same narrow projection and fingerprint.
    assert_eq!(
        open.source.by_ids("artifacts", &[1]).await.unwrap()[&1].fingerprint,
        artifact_row.fingerprint
    );
    assert_eq!(
        open.source
            .by_key("artifacts", &artifact_row.key)
            .await
            .unwrap()
            .unwrap()
            .fields,
        artifact_row.fields
    );
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let items = imported_items(&open.library, &open.source.source_id, &rows).await;
    let artifact = &items["artifact"];
    let dates: BTreeMap<TimeField, TimeFact> =
        serde_json::from_value(artifact.properties[DATE_FACTS].clone()).unwrap();
    assert_eq!(
        artifact.properties[TimeField::FirstImport.property()],
        -1_000
    );
    assert_eq!(artifact.properties[TimeField::LatestImport.property()], 123);
    assert_eq!(
        artifact.properties[TimeField::FilesystemBirth.property()],
        -1
    );
    assert_eq!(
        artifact.properties[TimeField::FilesystemMtime.property()],
        9_007_199_254_i64
    );
    assert_eq!(
        dates[&TimeField::FilesystemMtime].raw,
        Some(TimeInput::EpochNanoseconds(9_007_199_254_740_993))
    );
    assert_eq!(
        dates[&TimeField::LatestImport].precision,
        TimePrecision::Fraction { digits: 9 }
    );
    let remote = &items["other-artifact"].properties;
    let remote_dates: BTreeMap<TimeField, TimeFact> =
        serde_json::from_value(remote[DATE_FACTS].clone()).unwrap();
    assert_eq!(
        remote_dates[&TimeField::LatestImport].value,
        TimeValue::CivilDate {
            year: 2026,
            month: 12,
            day: 3
        }
    );
    assert_eq!(
        remote_dates[&TimeField::LatestImport].source_record.field,
        "metadata_json#/external_media/download/imported_at"
    );
    assert_eq!(
        remote_dates[&TimeField::LatestImport].raw,
        Some(TimeInput::Text("2026-12-03 00:01:00".into()))
    );
    for (field, pointer) in [
        (TimeField::FirstImport, "/local_import/first_imported_at"),
        (TimeField::LatestImport, "/local_import/last_imported_at"),
        (
            TimeField::FilesystemBirth,
            "/local_import/filesystem/source_created_time_ns",
        ),
        (
            TimeField::FilesystemMtime,
            "/local_import/filesystem/source_modified_time_ns",
        ),
    ] {
        assert_eq!(
            dates[&field].source_record.source_key,
            artifact.properties[SOURCE_KEY].as_str().unwrap()
        );
        assert_eq!(
            dates[&field].source_record.field,
            format!("metadata_json#{pointer}")
        );
        assert!(dates[&field].import_event_id.is_none());
        assert!(!artifact.properties.contains_key(field.civil_property()));
    }
    assert_eq!(
        items["node"].properties[TimeField::FirstImport.civil_property()],
        19_782
    );
    for field in [
        TimeField::FirstImport,
        TimeField::LatestImport,
        TimeField::FilesystemBirth,
        TimeField::FilesystemMtime,
    ] {
        assert!(!items["node"].properties.contains_key(field.property()));
        assert!(
            !items["child-node"]
                .properties
                .contains_key(field.property())
        );
        assert!(
            !items["child-node"]
                .properties
                .contains_key(field.civil_property())
        );
        assert!(!items["work"].properties.contains_key(field.property()));
        assert!(
            !items["other-work"]
                .properties
                .contains_key(field.property())
        );
        assert!(!items["blob"].properties.contains_key(field.property()));
    }
    assert_ne!(
        artifact.properties[SOURCE_KEY],
        items["node"].properties[SOURCE_KEY]
    );
    for (work, count) in [("work", 1), ("other-work", 0)] {
        let page = open
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: items[work].summary.id.clone(),
                        relation: "file-store:artifact".into(),
                    },
                    predicate: ItemFilter {
                        types: Vec::new(),
                        properties: vec![ItemPropertyFilter {
                            path: vec![TimeField::FirstImport.property().into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::Integer(-1_000),
                        }],
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(page.entries.len(), count);
        assert!(!page.has_more);
    }
    for (row, parent, relation, slot) in [
        ("artifact", "work", "file-store:artifact", "resource"),
        ("node", "node", "file-store:target", "target"),
    ] {
        let edge = query_edge(
            &open.library,
            &items[parent].summary.id,
            relation,
            &assertion(&open.source.source_id, &rows[row], slot),
        )
        .await;
        assert!(!edge.properties.contains_key(DATE_FACTS));
        check_record(
            &source_records::resolve(&open.library, &edge.properties)
                .await
                .unwrap(),
            &open.source.source_id,
            &rows[row],
        );
    }
    let binding = query_edge(
        &open.library,
        &artifact.summary.id,
        "file-store:blob",
        &assertion(&open.source.source_id, &rows["blob-row"], "blob"),
    )
    .await;
    assert_eq!(
        binding.properties[DISPLAY_UNIT_REF],
        items["work"].summary.id
    );
    assert!(
        !binding
            .properties
            .contains_key(TimeField::FirstImport.property())
    );
    let before = artifact.properties.clone();
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    assert_eq!(
        imported_items(&open.library, &open.source.source_id, &rows).await["artifact"].properties,
        before
    );
    open.close().await;
    let open = fixture.open(true).await;
    open.engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    assert_eq!(
        imported_items(&open.library, &open.source.source_id, &rows).await["artifact"].properties,
        before
    );
    open.close().await;
}

#[tokio::test]
async fn local_date_pointer_types_are_not_coerced_or_expanded() {
    for value in [
        json!(9_223_372_036_854_775_808_u64),
        json!(1.5),
        json!(true),
        json!({"unexpected": "object"}),
    ] {
        let fixture = Fixture::new().await;
        let seeds = [seed(
            "artifact",
            "artifacts",
            json!({"metadata_json": {
                "local_import": {"filesystem": {"source_modified_time_ns": value}}
            }}),
        )];
        insert_seeds(&fixture, &seeds).await;
        let open = fixture.open(false).await;
        let error = match open.source.by_id("artifacts", 1).await {
            Ok(row) => mapping::entity(&open.source.source_id, &row).err().unwrap(),
            Err(error) => error,
        };
        assert_eq!(error.0, "source_value");
        open.close().await;
    }
}

#[tokio::test]
async fn vq1_import_projects_same_edge_facts_without_duplicate_tag_edges_or_cas_identity() {
    let fixture = Fixture::new().await;
    let seeds = vq1_seeds();
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let mut reports = open.reports();
    open.engine(true, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["taggings"].edges_created, 2);
    assert_eq!(reports["taggings"].skipped_endpoints, 0);
    let items = imported_items(&open.library, &open.source.source_id, &rows).await;
    let tag = query_edge(
        &open.library,
        &items["work"].summary.id,
        WORK_TAG_RELATION,
        &assertion(&open.source.source_id, &rows["tagging"], "tag"),
    )
    .await;
    assert_eq!(tag.properties[TAG_SCOPE_REF], items["scope"].summary.id);
    assert_eq!(
        tag.properties[PROVIDER_TAG_REF],
        items["provider"].summary.id
    );
    assert_eq!(tag.properties[SOURCE_PROVIDER], "site-a");
    assert_eq!(tag.properties[ROW_KEY], json!(rows["tagging"].fields));
    assert_eq!(tag.properties[FINGERPRINT_KEY], rows["tagging"].fingerprint);
    assert!(!tag.properties.contains_key(RECORD_KEY));
    for relation in ["file-store:tag_scope", "file-store:tag_provider"] {
        assert!(
            edges(&open, &items["work"].summary.id, relation)
                .await
                .is_empty()
        );
    }
    let predicate = |scope: &str, provider: &str| ItemQuery {
        scope: ItemQueryScope::All,
        predicate: weft_core::items::ItemRelationFilter {
            relation: WORK_TAG_RELATION.into(),
            direction: weft_core::items::ItemRelationDirection::Outgoing,
            targets: vec![items["tag"].summary.id.clone()],
            mode: weft_core::items::ItemRelationMatch::Any,
            edge_predicate: ItemFilter {
                types: Vec::new(),
                properties: vec![
                    ItemPropertyFilter {
                        path: vec![TAG_SCOPE_REF.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(items[scope].summary.id.clone()),
                    },
                    ItemPropertyFilter {
                        path: vec![SOURCE_PROVIDER.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(provider.into()),
                    },
                ],
            }
            .into(),
        }
        .into(),
        order: Vec::new(),
    };
    assert_eq!(
        open.library
            .catalog()
            .works(predicate("scope", "site-a"), String::new(), 1)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(
        open.library
            .catalog()
            .works(predicate("tag", "site-a"), String::new(), 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        open.library
            .catalog()
            .works(predicate("scope", "site-b"), String::new(), 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let work = &items["work"];
    assert_eq!(work.properties[MEDIA_KIND], "image_set");
    let dates: BTreeMap<TimeField, TimeFact> =
        serde_json::from_value(work.properties[DATE_FACTS].clone()).unwrap();
    assert!(matches!(
        dates[&TimeField::ContentCreated].value,
        TimeValue::CivilDate { .. }
    ));
    assert_eq!(
        work.properties[TimeField::ContentCreated.civil_property()].as_i64(),
        Some(19_782)
    );
    assert!(
        !work
            .properties
            .contains_key(TimeField::ContentCreated.property())
    );
    assert!(
        !work
            .properties
            .contains_key(TimeField::Published.civil_property())
    );
    assert!(
        !work
            .properties
            .contains_key(TimeField::ContentModified.civil_property())
    );
    assert!(matches!(
        dates[&TimeField::ContentModified].value,
        TimeValue::LocalDateTime { .. }
    ));
    assert!(
        !work
            .properties
            .contains_key(TimeField::FirstImport.property())
    );
    let binding = query_edge(
        &open.library,
        &items["artifact"].summary.id,
        "file-store:blob",
        &assertion(&open.source.source_id, &rows["blob-row"], "blob"),
    )
    .await;
    let other = query_edge(
        &open.library,
        &items["other-artifact"].summary.id,
        "file-store:blob",
        &assertion(&open.source.source_id, &rows["second-binding"], "blob"),
    )
    .await;
    assert_eq!(binding.child, other.child);
    assert_ne!(
        binding.properties[DISPLAY_UNIT_REF],
        other.properties[DISPLAY_UNIT_REF]
    );
    assert_ne!(binding.properties[SOURCE_KEY], other.properties[SOURCE_KEY]);
    assert_eq!(binding.properties[PAGE_ORDINAL], 1);
    assert_eq!(other.properties[PAGE_ORDINAL], 2);
    assert_eq!(binding.properties[MEDIA_MIME], "image/png");
    assert_eq!(other.properties[MEDIA_MIME], "image/jpeg");
    assert_eq!(binding.properties[MEDIA_ROLE], "primary");
    assert!(
        binding
            .properties
            .contains_key(TimeField::BindingImported.property())
    );
    assert!(
        !binding
            .properties
            .contains_key(TimeField::FirstImport.property())
    );
    assert!(
        !binding
            .properties
            .contains_key(TimeField::LatestImport.property())
    );
    let presentation: PresentationFacts =
        serde_json::from_value(binding.properties[PRESENTATION_FACTS].clone()).unwrap();
    assert_eq!(
        presentation.variant_ref,
        Some(items["variant"].summary.id.clone())
    );
    assert!(presentation.artifact_source_key.is_none());
    let rejected = query_edge(
        &open.library,
        &items["second-provider"].summary.id,
        TAG_ALIAS_RELATION,
        &assertion(&open.source.source_id, &rows["rejected-mapping"], "alias"),
    )
    .await;
    assert_eq!(rejected.properties[CONFIRMED_PROPERTY], false);
    let accepted = query_edge(
        &open.library,
        &items["provider"].summary.id,
        TAG_ALIAS_RELATION,
        &assertion(&open.source.source_id, &rows["mapping"], "alias"),
    )
    .await;
    assert_eq!(accepted.properties[CONFIRMED_PROPERTY], true);
    assert_ne!(
        items["provider"].properties[PROVIDER_TAG_KEY],
        items["second-provider"].properties[PROVIDER_TAG_KEY]
    );
    let derived = query_edge(
        &open.library,
        &items["work"].summary.id,
        WORK_FILE_RELATION,
        &assertion(&open.source.source_id, &rows["blob-row"], "work_file"),
    )
    .await;
    for key in FULL_KEYS {
        assert!(!derived.properties.contains_key(key));
    }
    assert!(!derived.properties.contains_key(DATE_FACTS));
    check_record(
        &source_records::resolve(&open.library, &derived.properties)
            .await
            .unwrap(),
        &open.source.source_id,
        &rows["blob-row"],
    );
    let before = open.library.state().await.unwrap();
    let mut retry = open.reports();
    open.engine(true, None).run(&mut retry).await.unwrap();
    assert_eq!(retry["taggings"].edges_reused, 2);
    assert_eq!(retry["taggings"].edges_created, 0);
    assert_eq!(
        open.library.state().await.unwrap().edge_count,
        before.edge_count
    );
    open.close().await;
    let open = fixture.open(true).await;
    open.engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let reopened = query_edge(
        &open.library,
        &binding.parent,
        &binding.relation,
        binding.properties[crate::mapping::ASSERTION_KEY]
            .as_str()
            .unwrap(),
    )
    .await;
    assert_eq!(reopened.properties, binding.properties);
    open.close().await;
}

#[tokio::test]
async fn vq1_rejects_cross_artifact_variant_ownership() {
    let fixture = Fixture::new().await;
    let mut seeds = vq1_seeds();
    seeds
        .iter_mut()
        .find(|seed| seed.name == "variant")
        .unwrap()
        .fields
        .insert("artifact_id".into(), json!(2));
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let row = open.source.by_id("artifact_blobs", 1).await.unwrap();
    assert_eq!(
        mapping::links(&open.source, &row).await.err().unwrap().0,
        "variant_ownership"
    );
    open.close().await;
}

fn provider_boundary_seeds() -> Vec<Seed> {
    // Synthetic values exercise the evidenced local Work / remote Artifact
    // ownership model; they are not a reconstruction of production rows.
    let mut seeds = vec![
        seed(
            "local-work",
            "resources",
            json!({
                "id":1,"provider_id":"local","stable_key":"path:local-image.jpg"
            }),
        ),
        seed(
            "remote-work",
            "resources",
            json!({
                "id":2,"provider_id":"remote-provider","stable_key":"remote-image"
            }),
        ),
        seed("shared-blob", "blobs", json!({"size_bytes":4096})),
    ];
    for (id, artifact, variant, work, provider) in [
        (
            1,
            "local-artifact",
            "local-variant",
            1,
            Some("remote-provider"),
        ),
        (
            2,
            "same-artifact",
            "same-variant",
            2,
            Some("remote-provider"),
        ),
        (3, "absent-artifact", "absent-variant", 2, None),
    ] {
        let mut metadata = json!({
            "external_media": {
                "identity": {
                    "provider_item_id":format!("external-work-{id}"),
                    "provider_file_id":format!("external-file-{id}")
                },
                "media":{"index":6,"local_filename":"external-leaf.jpg"}
            },
            "local_import": {
                "first_imported_at":"1970-01-01T00:00:00Z",
                "last_imported_at":"1970-01-01T00:00:01Z",
                "filesystem":{"source_created_time_ns":-1,"source_modified_time_ns":1_000_000}
            }
        });
        if let Some(provider) = provider {
            metadata["external_media"]["provider"] = json!(provider);
        }
        seeds.push(seed(
            artifact,
            "artifacts",
            json!({
                "id":id,"resource_id":work,"kind":"image","asset_key":artifact,
                "ordinal":42,"original_filename":format!("generic-{id}.jpg"),
                "mime_type":"IMAGE/JPEG; charset=binary","metadata_json":metadata
            }),
        ));
        seeds.push(seed(variant, "artifact_variants", json!({
            "id":id,"artifact_id":id,"variant_key":variant,
            "provider_file_id":format!("variant-file-{id}"),"mime_type":"IMAGE/PNG; codec=fixture"
        })));
    }
    for (id, name, artifact, variant, role) in [
        (1, "mismatch-original", 1, None, "original"),
        (2, "mismatch-variant", 1, Some(1), "content"),
        (3, "same-provider", 2, Some(2), "primary"),
        (4, "absent-provider", 3, Some(3), "primary"),
        (5, "mismatch-cover", 1, None, "cover"),
        (6, "mismatch-preview", 1, None, "preview"),
        (7, "mismatch-sidecar", 1, None, "sidecar"),
    ] {
        seeds.push(seed(
            name,
            "artifact_blobs",
            json!({
                "id":id,"artifact_id":artifact,"variant_id":variant,
                "role":role,"imported_at":"2026-10-30T00:00:00Z"
            }),
        ));
    }
    seeds
}

#[tokio::test]
async fn provider_mismatch_preserves_library_owners_and_full_retry_after_reopen() {
    let fixture = Fixture::new().await;
    let seeds = provider_boundary_seeds();
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let mut reports = open.reports();
    open.engine(true, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["artifact_blobs"].selected, 7);
    assert_eq!(reports["artifact_blobs"].edges_created, 17);
    assert!(reports.values().all(|report| report.skipped_endpoints == 0));
    let items = imported_items(&open.library, &open.source.source_id, &rows).await;
    assert_eq!(items.len(), 9);
    assert_eq!(items["local-work"].properties[SOURCE_PROVIDER], "local");
    assert_eq!(
        items["remote-work"].properties[SOURCE_PROVIDER],
        "remote-provider"
    );
    assert_ne!(
        items["local-work"].summary.id,
        items["remote-work"].summary.id
    );
    // Every entity retains its complete allowlisted row and fingerprint.
    for (name, item) in &items {
        check_record(
            &source_records::resolve(&open.library, &item.properties)
                .await
                .unwrap(),
            &open.source.source_id,
            &rows[name],
        );
    }
    for (id, artifact, variant, work, provider) in [
        (
            1,
            "local-artifact",
            "local-variant",
            "local-work",
            Some("remote-provider"),
        ),
        (
            2,
            "same-artifact",
            "same-variant",
            "remote-work",
            Some("remote-provider"),
        ),
        (3, "absent-artifact", "absent-variant", "remote-work", None),
    ] {
        let properties = &items[artifact].properties;
        assert_eq!(
            properties.get(SOURCE_PROVIDER),
            provider.map(|value| json!(value)).as_ref()
        );
        assert_eq!(properties[MEDIA_KIND], "image");
        assert_eq!(properties[MEDIA_MIME], "image/jpeg");
        assert_eq!(properties[MEDIA_ROLE], "unknown");
        assert_eq!(properties[PAGE_ORDINAL], 7);
        assert!(!properties.contains_key(DISPLAY_UNIT_REF));
        for (field, value) in [
            (TimeField::FirstImport, 0),
            (TimeField::LatestImport, 1_000),
            (TimeField::FilesystemBirth, -1),
            (TimeField::FilesystemMtime, 1),
        ] {
            assert_eq!(properties[field.property()], value);
        }
        let presentation: PresentationFacts =
            serde_json::from_value(properties[PRESENTATION_FACTS].clone()).unwrap();
        assert_eq!(
            presentation,
            PresentationFacts {
                original_name: Some("external-leaf.jpg".into()),
                provider_work_id: Some(format!("external-work-{id}")),
                provider_file_id: Some(format!("external-file-{id}")),
                raw_kind: Some("image".into()),
                mime_observations: vec![MimeObservation {
                    raw: "IMAGE/JPEG; charset=binary".into(),
                    source_record: FactOrigin {
                        source_key: properties[SOURCE_KEY].as_str().unwrap().into(),
                        field: "mime_type".into(),
                    },
                }],
                ..PresentationFacts::default()
            }
        );
        let variant_properties = &items[variant].properties;
        let variant_presentation: PresentationFacts =
            serde_json::from_value(variant_properties[PRESENTATION_FACTS].clone()).unwrap();
        assert_eq!(
            variant_presentation,
            PresentationFacts {
                provider_file_id: Some(format!("variant-file-{id}")),
                mime_observations: vec![MimeObservation {
                    raw: "IMAGE/PNG; codec=fixture".into(),
                    source_record: FactOrigin {
                        source_key: variant_properties[SOURCE_KEY].as_str().unwrap().into(),
                        field: "mime_type".into(),
                    },
                }],
                ..PresentationFacts::default()
            }
        );
        assert_eq!(variant_properties[MEDIA_MIME], "image/png");
        assert_eq!(variant_properties[MEDIA_ROLE], "unknown");
        let edge = query_edge(
            &open.library,
            &items[work].summary.id,
            "file-store:artifact",
            &assertion(&open.source.source_id, &rows[artifact], "resource"),
        )
        .await;
        assert_eq!(edge.child, items[artifact].summary.id);
        let edge = query_edge(
            &open.library,
            &items[artifact].summary.id,
            "file-store:variant",
            &assertion(&open.source.source_id, &rows[variant], "variant"),
        )
        .await;
        assert_eq!(edge.child, items[variant].summary.id);
    }
    let mut saved_edges = Vec::new();
    for (name, artifact, work, variant, role, mime, ordinal) in [
        (
            "mismatch-original",
            "local-artifact",
            "local-work",
            None,
            "primary",
            "image/jpeg",
            None,
        ),
        (
            "mismatch-variant",
            "local-artifact",
            "local-work",
            Some("local-variant"),
            "primary",
            "image/png",
            None,
        ),
        (
            "same-provider",
            "same-artifact",
            "remote-work",
            Some("same-variant"),
            "primary",
            "image/png",
            Some(7),
        ),
        (
            "absent-provider",
            "absent-artifact",
            "remote-work",
            Some("absent-variant"),
            "primary",
            "image/png",
            Some(7),
        ),
        (
            "mismatch-cover",
            "local-artifact",
            "local-work",
            None,
            "cover",
            "image/jpeg",
            None,
        ),
        (
            "mismatch-preview",
            "local-artifact",
            "local-work",
            None,
            "preview",
            "image/jpeg",
            None,
        ),
        (
            "mismatch-sidecar",
            "local-artifact",
            "local-work",
            None,
            "sidecar",
            "image/jpeg",
            None,
        ),
    ] {
        let binding = query_edge(
            &open.library,
            &items[artifact].summary.id,
            "file-store:blob",
            &assertion(&open.source.source_id, &rows[name], "blob"),
        )
        .await;
        assert_eq!(binding.parent, items[artifact].summary.id);
        assert_eq!(binding.child, items["shared-blob"].summary.id);
        let properties = &binding.properties;
        assert_eq!(
            properties[SOURCE_PROVIDER],
            items[work].properties[SOURCE_PROVIDER]
        );
        assert_eq!(properties[DISPLAY_UNIT_REF], items[work].summary.id);
        assert_eq!(properties[MEDIA_KIND], "image");
        assert_eq!(properties[MEDIA_MIME], mime);
        assert_eq!(properties[MEDIA_ROLE], role);
        assert_eq!(
            properties.get(PAGE_ORDINAL),
            ordinal.map(|value| json!(value)).as_ref()
        );
        assert!(properties.contains_key(TimeField::BindingImported.property()));
        assert!(!properties.contains_key(TimeField::FirstImport.property()));
        check_record(
            &source_records::resolve(&open.library, properties)
                .await
                .unwrap(),
            &open.source.source_id,
            &rows[name],
        );
        let presentation: PresentationFacts =
            serde_json::from_value(properties[PRESENTATION_FACTS].clone()).unwrap();
        assert_eq!(
            presentation.work_ref.as_deref(),
            Some(items[work].summary.id.as_str())
        );
        assert_eq!(
            presentation.artifact_ref.as_deref(),
            Some(items[artifact].summary.id.as_str())
        );
        assert_eq!(
            presentation.variant_ref.as_deref(),
            variant.map(|name| items[name].summary.id.as_str())
        );
        assert_eq!(
            presentation.binding_key.as_deref(),
            properties[SOURCE_KEY].as_str()
        );
        assert_eq!(presentation.raw_role.as_deref(), rows[name].text("role"));
        assert_eq!(presentation.raw_kind.as_deref(), Some("image"));
        assert!(presentation.artifact_source_key.is_none());
        if work == "local-work" {
            assert_eq!(
                presentation.original_name.as_deref(),
                rows[artifact].text("original_filename")
            );
            assert!(presentation.provider_work_id.is_none());
            assert!(presentation.provider_file_id.is_none());
        } else {
            assert_eq!(
                presentation.original_name.as_deref(),
                Some("external-leaf.jpg")
            );
            assert_eq!(
                presentation.provider_work_id.as_deref(),
                rows[artifact]
                    .metadata("/external_media/identity/provider_item_id")
                    .and_then(Value::as_str)
            );
            assert_eq!(
                presentation.provider_file_id.as_deref(),
                rows[variant.unwrap()].text("provider_file_id")
            );
        }
        let expected_mime: Vec<_> = variant
            .into_iter()
            .chain(std::iter::once(artifact))
            .map(|owner| MimeObservation {
                raw: rows[owner].required_text("mime_type").unwrap().into(),
                source_record: FactOrigin {
                    source_key: items[owner].properties[SOURCE_KEY].as_str().unwrap().into(),
                    field: "mime_type".into(),
                },
            })
            .collect();
        assert_eq!(presentation.mime_observations, expected_mime);
        let derived = query_edge(
            &open.library,
            &items[work].summary.id,
            WORK_FILE_RELATION,
            &assertion(&open.source.source_id, &rows[name], "work_file"),
        )
        .await;
        assert_eq!(derived.child, binding.child);
        check_record(
            &source_records::resolve(&open.library, &derived.properties)
                .await
                .unwrap(),
            &open.source.source_id,
            &rows[name],
        );
        saved_edges.extend([binding, derived]);
        if let Some(variant) = variant {
            let edge = query_edge(
                &open.library,
                &items[variant].summary.id,
                "file-store:variant_blob",
                &assertion(&open.source.source_id, &rows[name], "variant_blob"),
            )
            .await;
            assert_eq!(edge.child, items["shared-blob"].summary.id);
            saved_edges.push(edge);
        }
    }
    let before = open.library.state().await.unwrap();
    assert_eq!(before.pending, 0);
    assert!(open.journal.next_pending().await.unwrap().is_none());
    open.close().await;
    let open = fixture.open(true).await;
    // Both the complete write retry and audit must traverse every selected row.
    for write in [true, false] {
        let mut retry = open.reports();
        open.engine(write, None).run(&mut retry).await.unwrap();
        for report in retry.values() {
            assert_eq!(report.selected, report.source_total);
            assert_eq!(report.rows_resumed, 0);
            assert_eq!(report.entities_created, 0);
            assert_eq!(report.edges_created, 0);
            assert_eq!(report.skipped_endpoints, 0);
        }
        assert_eq!(
            retry
                .values()
                .map(|report| report.entities_reused)
                .sum::<u64>(),
            9
        );
        assert_eq!(retry["artifact_blobs"].edges_reused, 17);
        let state = open.library.state().await.unwrap();
        assert_eq!(state.item_count, before.item_count);
        assert_eq!(state.edge_count, before.edge_count);
        assert_eq!(state.pending, 0);
        assert!(open.journal.next_pending().await.unwrap().is_none());
        let reopened = imported_items(&open.library, &open.source.source_id, &rows).await;
        assert_eq!(reopened.len(), items.len());
        for (name, item) in &items {
            assert_eq!(reopened[name].summary.id, item.summary.id);
            assert_eq!(reopened[name].properties, item.properties);
        }
        for edge in &saved_edges {
            let reopened = query_edge(
                &open.library,
                &edge.parent,
                &edge.relation,
                edge.properties[mapping::ASSERTION_KEY].as_str().unwrap(),
            )
            .await;
            assert_eq!(reopened.id, edge.id);
            assert_eq!(reopened.child, edge.child);
            assert_eq!(reopened.properties, edge.properties);
        }
    }
    open.close().await;
}

#[tokio::test]
async fn vq3_rejects_v5_pending_without_rewriting_or_applying_it() {
    let fixture = Fixture::new().await;
    fixture.resource().await;
    let open = fixture.open(false).await;
    let mut pending = prepare_resource(&open).await;
    pending.scope.mapping_version = 5;
    let old = serde_json::to_string(&pending).unwrap();
    let update = Query::update()
        .table(Alias::new("import_pending"))
        .value(Alias::new("payload"), old.clone())
        .and_where(Expr::col(Alias::new("command_id")).eq(pending.command_id.clone()))
        .to_owned();
    open.journal.connection.execute(&update).await.unwrap();
    let before = open.library.state().await.unwrap();
    let mut metrics = BatchMetrics::default();
    assert_eq!(
        open.engine(true, None)
            .recover(&mut metrics)
            .await
            .err()
            .unwrap()
            .0,
        "journal_scope"
    );
    assert_eq!(metrics.apply_calls, 0);
    assert_eq!(
        open.library.state().await.unwrap().item_count,
        before.item_count
    );
    let query = Query::select()
        .column(Alias::new("payload"))
        .from(Alias::new("import_pending"))
        .to_owned();
    let stored = open
        .journal
        .connection
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get::<String>("", "payload")
        .unwrap();
    assert_eq!(stored, old);
    open.close().await;
}
