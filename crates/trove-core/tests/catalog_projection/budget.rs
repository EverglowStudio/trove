use super::*;
use std::sync::Arc;
use weft_core::items::{
    ItemChangeSummary, ItemReadVersion, MAX_CHANGE_SUMMARY_BYTES, MAX_ITEM_PROPERTIES_BYTES,
};

async fn summaries(
    owner: &Arc<Owner>,
    library: &Library,
    mut from: ItemReadVersion,
) -> Vec<ItemChangeSummary> {
    let space = library.space();
    let end = ItemReadVersion::from(&library.state().await.unwrap());
    owner
        .storage(move |store| {
            Box::pin(async move {
                let mut summaries = Vec::new();
                while from.change_head < end.change_head {
                    let next = from.change_head + 1;
                    let page = store
                        .item_change_summary_page_through(&space, &from, &end, next)
                        .await
                        .unwrap()
                        .expect("every individual commit must retain its summary");
                    assert_eq!(page.through.change_head, next);
                    assert!(
                        serde_json::to_vec(&page.summary).unwrap().len()
                            <= MAX_CHANGE_SUMMARY_BYTES
                    );
                    assert!(
                        !page.summary.items_overflow
                            && !page.summary.edges_overflow
                            && !page.summary.sets_overflow
                    );
                    summaries.push(*page.summary);
                    from = page.through;
                }
                Ok(summaries)
            })
        })
        .await
        .unwrap()
}

async fn tag_titles(library: &Library, work: &str) -> Vec<String> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work.to_owned(),
                    relation: WORK_TAG_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries
        .into_iter()
        .map(|entry| entry.item.title)
        .collect()
}

#[tokio::test]
async fn publication_splits_at_assertions_and_replays_a_committed_prefix() {
    let dir = tempdir().unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let manifest = import(&owner, dir.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_id = publish(&library, &manifest, "ordered.bin").await;
    let file = PublishedFile {
        item_id: &file_id,
        ..PublishedFile::default()
    };
    let mut data = envelope("media/ordered");
    data.as_object_mut().unwrap().remove("author");
    data["authors"] = json!([
        {"external_id": external("collection/42")},
        {"external_id": external("collection/42"), "role": "author"},
        {"external_id": external("collection/42"), "role": "editor"}
    ]);
    let titles: Vec<_> = (0..95).map(|i| format!("topic-{i:03}")).collect();
    data["tags"] = json!(titles);
    data["work"]["body"] = json!("This full body is written after the final graph commit.");
    let metadata = PublicationMetadata::parse(&serde_json::to_vec(&data).unwrap()).unwrap();
    let before = library.state().await.unwrap();

    // Simulate interruption after the first durable command and before the
    // caller could acknowledge the envelope or finalize the text.
    let batches = catalog
        .plan_publication(PROVIDER, file, &metadata, None)
        .await
        .unwrap()
        .into_batches(None)
        .unwrap();
    assert!(batches.len() > 2);
    let mut progress = batch_budget::CatalogBatchProgress::new(before.applied_version.clone());
    let mut first = batches[0].flattened_mutations();
    let command = progress.command("publication", &mut first).unwrap();
    let applied = library
        .apply(
            command.clone(),
            Some(progress.version.clone()),
            first.clone(),
        )
        .await
        .unwrap();
    let work = &applied.created_items["work"];
    let artifact = &applied.created_items["artifact"];
    let body = &applied.created_items[projection::WORK_BODY_TEMP_ID];
    let duplicate = library
        .apply(command, Some(progress.version.clone()), first)
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.created_items, applied.created_items);
    assert_eq!(
        progress.advance(duplicate).unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(progress.version, before.applied_version);
    assert!(progress.created_items.is_empty());
    let prefix = tag_titles(&library, work).await;
    assert!(!prefix.is_empty() && prefix.len() < titles.len());
    assert_eq!(prefix, titles[..prefix.len()]);
    let author = lookup(&library, PUBLIC_IDENTITY_TYPE, "collection/42").await;
    let credits = edges(&library, &author, AUTHORED_RELATION).await;
    assert_eq!(credits.len(), 2);
    assert!(credits.iter().all(|edge| &edge.child == work));
    assert_eq!(credits[0].properties[ROLE_PROPERTY], "author");
    assert_eq!(credits[1].properties[ROLE_PROPERTY], "editor");
    assert_eq!(
        catalog.files_for_work(work).await.unwrap()[0].summary.id,
        file_id
    );

    // A stale writer cannot authorize the suffix with an older version.
    let stale = catalog
        .project_metadata_at(PROVIDER, file, &metadata, before.applied_version.clone())
        .await
        .unwrap_err();
    assert_eq!(stale.code, ErrorCode::Aborted);
    assert_eq!(library.state().await.unwrap(), applied.state);
    catalog
        .project_metadata(PROVIDER, file, &metadata)
        .await
        .unwrap();
    assert_eq!(tag_titles(&library, work).await, titles);
    assert_eq!(
        catalog.read_work_body_text(work).await.unwrap().as_deref(),
        data["work"]["body"].as_str()
    );
    let changes = summaries(&owner, &library, (&before).into()).await;
    assert!(changes.len() > 2);
    for id in [work, artifact, body] {
        assert!(changes[0].created_item_ids.contains(id));
    }
    assert!(changes[0].touched_item_ids.contains(&file_id));
    for relation in [
        HAS_BODY_RELATION,
        WORK_ARTIFACT_RELATION,
        ARTIFACT_FILE_RELATION,
    ] {
        assert!(changes[0].relations.contains(relation));
    }
    let mut seen = BTreeSet::new();
    for change in &changes {
        for edge in change
            .added_edges
            .iter()
            .filter(|edge| edge.relation == WORK_TAG_RELATION)
        {
            assert_eq!(&edge.parent, work);
            assert!(change.created_item_ids.contains(&edge.child));
            assert!(seen.insert(edge.child.clone()));
        }
    }
    assert_eq!(seen.len(), titles.len());
    let committed = library.state().await.unwrap();
    catalog
        .project_metadata(PROVIDER, file, &metadata)
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap(), committed);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn publication_deduplicates_scoped_authors_by_the_view_role() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let view: ProviderViewSpec = serde_json::from_value(json!({
        "id": "fixture", "creator_role": "uploader"
    }))
    .unwrap();
    let scoped = ExternalId {
        namespace: format!("{PROVIDER}:alice"),
        value: "by/1".into(),
    };
    let data = json!({
        "work": {"external_id": external("work/scoped"), "title": "Scoped"},
        "authors": [
            {"external_id": external("by/1")},
            {"external_id": scoped, "role": "uploader"},
            {"external_id": external("by/1"), "role": "author"}
        ]
    });
    let metadata = PublicationMetadata::parse(&serde_json::to_vec(&data).unwrap()).unwrap();
    let work = catalog
        .project_work_metadata(PROVIDER, Some(&view), None, &metadata)
        .await
        .unwrap();
    let matches = catalog
        .lookup(Some(PUBLIC_IDENTITY_TYPE.into()), scoped, String::new(), 2)
        .await
        .unwrap();
    assert_eq!(matches.entries.len(), 1);
    let roles = edges(&library, &matches.entries[0].item.id, AUTHORED_RELATION).await;
    assert_eq!(roles.len(), 2);
    assert!(roles.iter().all(|edge| edge.child == work));
    assert_eq!(roles[0].properties[ROLE_PROPERTY], "uploader");
    assert_eq!(roles[1].properties[ROLE_PROPERTY], "author");
    let committed = library.state().await.unwrap();
    catalog
        .project_work_metadata(PROVIDER, Some(&view), None, &metadata)
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap(), committed);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn publication_checks_complete_tag_properties_before_writing_any_prefix() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let aliases: Vec<_> = (0..20)
        .map(|n| format!("{n}-{}", "a".repeat(940)))
        .collect();
    let mut tags: Vec<_> = (0..70).map(|n| json!(format!("tag-{n:02}"))).collect();
    tags.push(json!({"name": "zz", "aliases": aliases}));
    let body = "Full text. ".repeat(2000);
    let mut data = json!({
        "work": {"external_id": external("work/article"), "title": "Article", "body": body},
        "tags": tags
    });
    let before = library.state().await.unwrap();
    let error = catalog
        .project_work_publication(PROVIDER, &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(library.state().await.unwrap(), before);

    // The patch fits on its own. The unchanged aliases and the rest of the
    // stored tag determine whether the replacement actually fits.
    let seed = json!({
        "work": {"external_id": external("work/seed"), "title": "Seed"},
        "tags": [{"name": "zz", "aliases": aliases[..15], "ext": {"note": ""}}]
    });
    catalog
        .project_work_publication(PROVIDER, &serde_json::to_vec(&seed).unwrap())
        .await
        .unwrap();
    let tag_id = lookup(&library, TAG_TYPE, "zz").await;
    let tag = library.get(tag_id.clone()).await.unwrap();
    let remaining = MAX_ITEM_PROPERTIES_BYTES - serde_json::to_vec(&tag.properties).unwrap().len();
    let before = library.state().await.unwrap();
    data["tags"][70] = json!({"name": "zz", "ext": {"note": "x".repeat(remaining + 1)}});
    let error = catalog
        .project_work_publication(PROVIDER, &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(library.state().await.unwrap(), before);
    assert_eq!(
        library.get(tag_id.clone()).await.unwrap().properties,
        tag.properties
    );

    data["tags"][70]["ext"]["note"] = json!("x".repeat(remaining));
    let work = catalog
        .project_work_publication(PROVIDER, &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap();
    let tag = library.get(tag_id).await.unwrap();
    assert_eq!(
        serde_json::to_vec(&tag.properties).unwrap().len(),
        MAX_ITEM_PROPERTIES_BYTES
    );
    assert_eq!(tag_titles(&library, &work).await.len(), 71);
    assert_eq!(
        catalog.read_work_body_text(&work).await.unwrap(),
        Some(body)
    );

    // A top-level aliases replacement must retain the extension, too.
    // One literal quote costs two compact JSON bytes.
    let committed = library.state().await.unwrap();
    let mut changed = aliases[..15].to_vec();
    changed[0].pop();
    changed[0].push('"');
    data["work"]["external_id"] = json!(external("work/another"));
    data["tags"][70] = json!({"name": "zz", "aliases": changed});
    let error = catalog
        .project_work_publication(PROVIDER, &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(library.state().await.unwrap(), committed);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn preferred_variant_preflights_the_previous_binding_before_claiming_the_file() {
    use weft_core::items::{ItemPropertyMutation, ItemPropertyValue};

    let dir = tempdir().unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let manifest = import(&owner, dir.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let first = publish(&library, &manifest, "first.bin").await;
    let second = publish(&library, &manifest, "second.bin").await;
    let mut data = envelope("media/variants");
    catalog
        .project_publication(PROVIDER, &first, &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap();
    let work = lookup(&library, WORK_TYPE, "entry/42/18").await;
    let artifact = &edges(&library, &work, WORK_ARTIFACT_RELATION).await[0].child;
    let binding = &edges(&library, artifact, ARTIFACT_FILE_RELATION).await[0];
    assert_eq!(binding.properties[IS_PREFERRED], true);

    // Changing true to false takes one more byte on the previous binding.
    let key = "fixture:padding";
    let mut full = binding.properties.clone();
    full.insert(key.into(), json!(""));
    let padding = MAX_ITEM_PROPERTIES_BYTES - serde_json::to_vec(&full).unwrap().len();
    let set_padding = |len| ItemMutation::EditEdgeProperties {
        edge_id: binding.id.clone(),
        mutations: vec![ItemPropertyMutation::MapSet {
            path: vec![],
            key: key.into(),
            value: ItemPropertyValue::Atomic(json!("x".repeat(len))),
        }],
    };
    library
        .apply("full-binding".into(), None, vec![set_padding(padding)])
        .await
        .unwrap();
    let before = library.state().await.unwrap();
    data["media"]["variant_key"] = json!("alternate");
    data["media"]["is_preferred"] = json!(true);
    let bytes = serde_json::to_vec(&data).unwrap();
    let error = catalog
        .project_publication(PROVIDER, &second, &bytes)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert_eq!(library.state().await.unwrap(), before);
    assert!(
        library
            .get(second.clone())
            .await
            .unwrap()
            .properties
            .is_empty()
    );

    library
        .apply("make-room".into(), None, vec![set_padding(padding - 1)])
        .await
        .unwrap();
    catalog
        .project_publication(PROVIDER, &second, &bytes)
        .await
        .unwrap();
    let bindings = edges(&library, artifact, ARTIFACT_FILE_RELATION).await;
    assert_eq!(bindings.len(), 2);
    assert!(
        bindings
            .iter()
            .all(|edge| edge.properties[IS_PREFERRED] == (edge.child == second))
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn zero_media_publication_preflights_oversized_last_unit_and_resolves_repeated_authors() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let before = library.state().await.unwrap();
    let mut authors: Vec<_> = (0..55)
        .map(|i| {
            json!({
                "external_id": external(&format!("by/{i}")), "role": "author"
            })
        })
        .collect();
    authors.push(json!({"external_id": external("by/0"), "role": "editor"}));
    let wide: serde_json::Map<_, _> = (0..190).map(|i| (format!("field{i}"), json!(i))).collect();
    let mut data = json!({
        "work": {"external_id": external("work/only"), "title": "Only metadata"},
        "authors": authors, "tags": [{"name": "wide", "ext": wide}]
    });
    let error = catalog
        .project_work_publication(PROVIDER, &serde_json::to_vec(&data).unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert!(
        error
            .message
            .unwrap()
            .contains("single atomic mutation unit")
    );
    assert_eq!(library.state().await.unwrap(), before);

    data["tags"] = json!([]);
    let data = serde_json::to_vec(&data).unwrap();
    let work = catalog
        .project_work_publication(PROVIDER, &data)
        .await
        .unwrap();
    let changes = summaries(&owner, &library, (&before).into()).await;
    assert!(changes.len() > 1);
    assert_eq!(
        changes
            .iter()
            .map(|change| change.created_item_ids.len())
            .sum::<usize>(),
        56
    );
    let author = lookup(&library, PUBLIC_IDENTITY_TYPE, "by/0").await;
    let roles = edges(&library, &author, AUTHORED_RELATION).await;
    assert_eq!(roles.len(), 2);
    assert!(roles.iter().all(|edge| edge.child == work));
    assert_eq!(roles[0].properties[ROLE_PROPERTY], "author");
    assert_eq!(roles[1].properties[ROLE_PROPERTY], "editor");
    let committed = library.state().await.unwrap();
    assert_eq!(committed.edge_count - before.edge_count, 56);
    assert_eq!(
        catalog
            .project_work_publication(PROVIDER, &data)
            .await
            .unwrap(),
        work
    );
    assert_eq!(library.state().await.unwrap(), committed);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn complete_scan_splits_locations_without_separating_orphan_cleanup() {
    let dir = tempdir().unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let manifest = import(&owner, dir.path()).await;
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let file_id = publish(&library, &manifest, "paths.bin").await;
    let file = PublishedFile {
        item_id: &file_id,
        ..PublishedFile::default()
    };
    let scan = |count: usize| {
        PublicationMetadata::parse(&serde_json::to_vec(&envelope("media/paths")).unwrap())
            .unwrap()
            .with_source_location_complete_scan(
                Some("root"),
                "kept.bin",
                (0..count).map(|i| format!("scan/{i:03}.bin")).collect(),
            )
            .unwrap()
    };
    let before = library.state().await.unwrap();
    catalog
        .project_metadata(PROVIDER, file, &scan(96))
        .await
        .unwrap();
    let added = summaries(&owner, &library, (&before).into()).await;
    assert!(added.len() > 2);
    let mut created = BTreeSet::new();
    for change in &added {
        for edge in change
            .added_edges
            .iter()
            .filter(|edge| edge.relation == LOCATED_AT_RELATION)
        {
            assert!(change.created_item_ids.contains(&edge.child));
            assert!(created.insert((edge.parent.clone(), edge.child.clone())));
        }
    }
    assert_eq!(created.len(), 97);
    let artifact = created.first().unwrap().0.clone();
    let before = library.state().await.unwrap();
    catalog
        .project_metadata(PROVIDER, file, &scan(0))
        .await
        .unwrap();
    let removed = summaries(&owner, &library, (&before).into()).await;
    assert!(removed.len() > 1);
    for change in removed {
        assert!(change.existing_edges_changed);
        for id in change.touched_item_ids {
            assert!(change.edge_endpoint_ids.contains(&id));
            assert!(created.remove(&(artifact.clone(), id)));
        }
    }
    let locations = edges(&library, &artifact, LOCATED_AT_RELATION).await;
    assert_eq!(locations.len(), 1);
    assert_eq!(created, [(artifact, locations[0].child.clone())].into());
    let committed = library.state().await.unwrap();
    catalog
        .project_metadata(PROVIDER, file, &scan(0))
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap(), committed);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn conflicting_alias_removals_keep_order_and_preserve_other_sources() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let tag = |title: String| Record {
        type_id: TAG_TYPE.into(),
        title,
        external_id: None,
        properties: Default::default(),
    };
    let alias = catalog
        .create("alias".into(), tag("alias".into()))
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    // A merge can leave many independent competing aliases on a single tag.
    let mut expected = std::collections::BTreeMap::new();
    for group in 0..6 {
        let mut seed = Vec::new();
        for i in 0..20 {
            let key = format!("target-{group}-{i}");
            seed.push(record_mutation(key.clone(), tag(key.clone())).unwrap());
            seed.push(
                assertion_mutation(
                    key.clone(),
                    TAG_ALIAS_RELATION.into(),
                    ItemRef::Id(alias.clone()),
                    ItemRef::Temp(key),
                    Assertion {
                        source: if (group, i) == (0, 0) {
                            "keep"
                        } else {
                            "remove"
                        }
                        .into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
            );
        }
        let result = library
            .apply(format!("aliases-{group}"), None, seed)
            .await
            .unwrap();
        for (key, edge) in result.created_edges {
            if key != "target-0-0" {
                expected.insert(edge, result.created_items[&key].clone());
            }
        }
    }
    let before = library.state().await.unwrap();
    let removed = catalog
        .remove_tag_alias(&alias, None, Some("remove"))
        .await
        .unwrap();
    assert_eq!(removed, expected.keys().cloned().collect::<Vec<_>>());
    let changes = summaries(&owner, &library, (&before).into()).await;
    assert!(changes.len() > 1);
    let mut remaining = expected.values().cloned();
    for change in changes {
        let mut endpoints = change.edge_endpoint_ids;
        assert!(endpoints.remove(&alias));
        assert_eq!(
            endpoints,
            remaining.by_ref().take(endpoints.len()).collect()
        );
    }
    assert!(remaining.next().is_none());
    let kept = edges(&library, &alias, TAG_ALIAS_RELATION).await;
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].properties[SOURCE_PROPERTY], "keep");
    let committed = library.state().await.unwrap();
    assert!(
        catalog
            .remove_tag_alias(&alias, None, Some("remove"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(library.state().await.unwrap(), committed);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn atomic_work_patch_counts_removed_paths_before_title_or_body_writes() {
    use projection::{WorkBodyPatch, WorkMetadataPatch};
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), SPACE);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let nested: serde_json::Map<_, _> = (0..190).map(|i| (format!("k{i}"), json!(i))).collect();
    let seeded = catalog
        .create(
            "seed-tree".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: "original".into(),
                external_id: None,
                properties: [(
                    EXT_PROPERTY.into(),
                    json!({"tree": nested, "small": {"leaf": 1}}),
                )]
                .into(),
            },
        )
        .await
        .unwrap();
    let work_id = &seeded.created_items["record"];
    let mut patch = WorkMetadataPatch {
        title: Some("changed".into()),
        body: WorkBodyPatch::Set {
            text: "text".into(),
        },
        ext_unset: vec!["tree".into()],
        ..Default::default()
    };
    let error = catalog
        .patch_work_metadata(work_id, &patch, None, None)
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArgument);
    assert!(
        error
            .message
            .unwrap()
            .contains("single atomic mutation unit")
    );
    assert_eq!(library.state().await.unwrap(), seeded.state);
    assert_eq!(catalog.read_work_body_text(work_id).await.unwrap(), None);
    patch.ext_unset = vec!["small".into()];
    catalog
        .patch_work_metadata(work_id, &patch, None, None)
        .await
        .unwrap();
    assert_eq!(
        catalog
            .read_work_body_text(work_id)
            .await
            .unwrap()
            .as_deref(),
        Some("text")
    );
    let changes = summaries(&owner, &library, (&seeded.state).into()).await;
    assert!(changes[0].property_paths.contains(&vec![
        EXT_PROPERTY.into(),
        "small".into(),
        "leaf".into()
    ]));
    assert!(changes[0].title_item_ids.contains(work_id));
    assert!(changes[0].relations.contains(HAS_BODY_RELATION));
    owner.close().await.unwrap();
}
