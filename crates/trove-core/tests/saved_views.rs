#![cfg(not(target_arch = "wasm32"))]

#[path = "saved_views/errors.rs"]
mod errors;
#[path = "saved_views/lifecycle.rs"]
mod lifecycle;

use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    catalog::{facts::*, *},
    views::{names::*, presets, read::ViewReadState, saved::*, *},
    *,
};
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    items::{
        ItemPropertyMutation, ItemPropertyValue, ItemRelationDefinition, ItemSchemaCardinality,
        MAX_ITEM_PROPERTIES_BYTES, RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
    },
    service::Owner,
};

fn definition(id: &str) -> ViewDefinition {
    published_works::definition(ViewRef {
        id: id.into(),
        version: 1,
    })
}

fn compile(definition: &ViewDefinition) -> CompiledQuery {
    presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap()
}

async fn initialize(library: &Library) {
    let catalog = library.catalog().initialize().await.unwrap();
    // Catalog's existing 52 definitions are independent of saved-view schemas;
    // the importer's separate additional schema is not changed by this feature.
    assert_eq!(catalog.created_items.len(), 52);
    let saved = library.saved_views().initialize().await.unwrap();
    assert_eq!(saved.created_items.len(), 3);
    let retried = library.saved_views().initialize().await.unwrap();
    assert!(retried.receipt.duplicate);
    assert_eq!(retried.created_items, saved.created_items);
}

fn item(temp: &str, title: &str, properties: ItemProperties, types: Vec<String>) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types,
        title: title.into(),
        properties,
        file: None,
    }
}

fn link(
    temp: &str,
    parent: &str,
    child: &str,
    relation: &str,
    properties: ItemProperties,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        properties,
        order: ItemOrderTarget::End,
    }
}

async fn fixture(library: &Library) -> BTreeMap<String, String> {
    initialize(library).await;
    let relations = [presets::ARTIFACT_RELATION, presets::FILE_RELATION]
        .into_iter()
        .enumerate()
        .map(|(i, name)| {
            item(
                &format!("relation-{i}"),
                name,
                [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemRelationDefinition {
                        name: name.into(),
                        source_types: Vec::new(),
                        target_types: Vec::new(),
                        cardinality: ItemSchemaCardinality::Many,
                    })
                    .unwrap(),
                )]
                .into(),
                vec![RELATION_SCHEMA_TYPE.into()],
            )
        })
        .collect();
    library
        .apply("relations".into(), None, relations)
        .await
        .unwrap();
    let published = TimeField::Published.property();
    let mut records = vec![
        item(
            "latest",
            "latest",
            [(published.into(), 2000.into())].into(),
            vec![WORK_TYPE.into()],
        ),
        item(
            "tie-a",
            "same",
            [(published.into(), 1000.into())].into(),
            vec![WORK_TYPE.into()],
        ),
        item(
            "tie-b",
            "same",
            [(published.into(), 1000.into())].into(),
            vec![WORK_TYPE.into()],
        ),
        item(
            "tie-z",
            "z-last",
            [(published.into(), 1000.into())].into(),
            vec![WORK_TYPE.into()],
        ),
        item(
            "civil",
            "a-civil",
            [(TimeField::Published.civil_property().into(), 20_000.into())].into(),
            vec![WORK_TYPE.into()],
        ),
        item(
            "fallback",
            "b-fallback",
            [(TimeField::ContentCreated.property().into(), 4000.into())].into(),
            vec![WORK_TYPE.into()],
        ),
        item(
            "unknown",
            "c-unknown",
            ItemProperties::new(),
            vec![WORK_TYPE.into()],
        ),
        item("artifact", "artifact", ItemProperties::new(), Vec::new()),
        item(
            "other-artifact",
            "other artifact",
            ItemProperties::new(),
            Vec::new(),
        ),
    ];
    records.push(ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: Vec::new(),
        title: "shared bytes".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "ab".repeat(32),
            size: 1,
            media_type: "image/jpeg".into(),
        }),
    });
    let ids = library
        .apply("records".into(), None, records)
        .await
        .unwrap()
        .created_items;
    library
        .apply(
            "work-artifacts".into(),
            None,
            vec![
                link(
                    "first",
                    &ids["latest"],
                    &ids["artifact"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "second",
                    &ids["tie-a"],
                    &ids["other-artifact"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
            ],
        )
        .await
        .unwrap();
    let mut bindings = Vec::new();
    // Reuse the existing complete Work -> Artifact -> binding/File fixture
    // shape, with enough independent bindings to require a continuation page.
    for i in 0..130 {
        bindings.push(link(
            &format!("binding-{i}"),
            &ids["artifact"],
            &ids["file"],
            presets::FILE_RELATION,
            binding_properties(i + 1, &ids["latest"], &ids["artifact"], MediaRole::Primary),
        ));
    }
    bindings.push(link(
        "cover",
        &ids["artifact"],
        &ids["file"],
        presets::FILE_RELATION,
        binding_properties(131, &ids["latest"], &ids["artifact"], MediaRole::Cover),
    ));
    bindings.push(link(
        "other",
        &ids["other-artifact"],
        &ids["file"],
        presets::FILE_RELATION,
        binding_properties(
            1,
            &ids["tie-a"],
            &ids["other-artifact"],
            MediaRole::Attachment,
        ),
    ));
    library
        .apply("bindings".into(), None, bindings)
        .await
        .unwrap();
    ids
}

fn binding_properties(ordinal: i64, work: &str, artifact: &str, role: MediaRole) -> ItemProperties {
    fact_properties(&Facts {
        media: Some(MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role,
            display_unit_ref: Some(work.into()),
            page_ordinal: Some(ordinal),
        }),
        presentation: Some(PresentationFacts {
            original_name: Some("original.jpg".into()),
            artifact_ref: Some(artifact.into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap()
}

fn request(plan: &ViewPlan, directory: DirectoryKey, after: String, limit: u32) -> ViewPageRequest {
    ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory,
        generation: Some(plan.generation.clone()),
        after,
        limit,
    }
}

fn directory(entry: &ViewEntry) -> DirectoryKey {
    match &entry.target {
        ViewTarget::Directory { key } => key.clone(),
        _ => panic!("expected Work directory"),
    }
}

fn work_id(entry: &ViewEntry) -> &str {
    match &entry.identity {
        EntryIdentity::Directory { key } => match &key.groups.last().unwrap().value {
            GroupValue::Item { id } => id,
            _ => panic!("expected Work group identity"),
        },
        _ => panic!("expected Work directory identity"),
    }
}

#[test]
fn compiled_plan_keeps_exact_validation_and_hash_without_capturing_old_head() {
    let definition = definition("fixture:published");
    let matching = compile(&definition);
    let state = ViewReadState {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "fixture".into(),
        },
        version: weft_core::items::ItemReadVersion {
            epoch: "00000000-0000-0000-0000-000000000001".into(),
            change_head: 7,
        },
    };
    let first = ViewPlan::from_compiled(definition.clone(), matching.clone(), &state).unwrap();
    assert_eq!(
        first.generation.plan,
        blake3::hash(&serde_json::to_vec(&(&definition, &matching)).unwrap())
            .to_hex()
            .to_string()
    );
    let next = ViewPlan::from_compiled(
        definition.clone(),
        matching.clone(),
        &ViewReadState {
            version: weft_core::items::ItemReadVersion {
                epoch: "00000000-0000-0000-0000-000000000002".into(),
                change_head: 99,
            },
            ..state.clone()
        },
    )
    .unwrap();
    assert_eq!(first.generation.plan, next.generation.plan);
    assert_eq!(
        next.generation.epoch,
        "00000000-0000-0000-0000-000000000002"
    );
    assert_eq!(next.generation.change_head, 99);
    assert_eq!(first.root, next.root);
    assert!(first.read_only().is_err());
    let mut invalid_matching = matching.clone();
    invalid_matching.query.order = definition.order.clone();
    assert!(ViewPlan::from_compiled(definition.clone(), invalid_matching, &state).is_err());
    let mut invalid_matching = matching.clone();
    invalid_matching.references.clear();
    assert!(ViewPlan::from_compiled(definition.clone(), invalid_matching, &state).is_err());
    let mut invalid_matching = matching;
    invalid_matching.result_unit = ResultUnit::Artifact;
    assert!(ViewPlan::from_compiled(definition, invalid_matching, &state).is_err());
}
