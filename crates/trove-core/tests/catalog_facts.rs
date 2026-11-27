use trove_core::library::catalog::{facts::*, normalize::*, *};

#[test]
fn source_directory_components_keep_raw_values_and_exclude_only_the_file_leaf() {
    assert!(source_directory_components("leaf.jpg").is_empty());
    assert_eq!(
        source_directory_components("same/same/Café/Cafe\u{301}/ same /leaf.jpg"),
        vec!["same", "Café", "Cafe\u{301}", " same "]
    );
    assert_eq!(source_directory_components("folder/folder"), vec!["folder"]);
    assert_eq!(
        source_directory_components("a/b/c/leaf.jpg"),
        vec!["a", "b", "c"]
    );
    let long = "🦋".repeat(600);
    assert_eq!(
        source_directory_components(&format!("{long}/leaf.jpg")),
        vec![long]
    );
}

fn source(key: &str) -> SourceFacts {
    SourceFacts {
        provider: Some("fixture".into()),
        key: key.into(),
    }
}

fn time(field: TimeField, text: Option<&str>, key: &str) -> TimeFact {
    normalize_time(
        field,
        text.map(|raw| TimeInput::Text(raw.into())),
        FactOrigin {
            source_key: key.into(),
            field: "timestamp".into(),
        },
        None,
    )
}

#[test]
fn time_preserves_calendar_precision_unknown_zone_and_exact_integers() {
    let offset = time(
        TimeField::Published,
        Some("2026-10-29T00:30:00.123456789+08:00"),
        "a",
    );
    let utc = time(
        TimeField::Published,
        Some("2026-10-28T16:30:00.123456789Z"),
        "a",
    );
    assert_eq!(offset.value, utc.value);
    assert_eq!(offset.precision, TimePrecision::Fraction { digits: 9 });
    assert_eq!(
        offset.zone_origin,
        ZoneOrigin::ExplicitOffset { seconds: 28_800 }
    );
    assert_ne!(offset.raw, utc.raw);
    let date = time(TimeField::Published, Some("2024-02-29"), "a");
    assert_eq!(
        date.value,
        TimeValue::CivilDate {
            year: 2024,
            month: 2,
            day: 29
        }
    );
    assert_eq!(date.precision, TimePrecision::Day);
    let local = time(TimeField::Published, Some("2026-10-29 00:30:00"), "a");
    assert!(matches!(local.value, TimeValue::LocalDateTime { .. }));
    assert_eq!(local.zone_origin, ZoneOrigin::Unknown);
    let unknown_offset = time(TimeField::Published, Some("2026-10-29T00:30:00-00:00"), "a");
    assert!(matches!(
        unknown_offset.value,
        TimeValue::LocalDateTime { .. }
    ));
    let explicit = normalize_time(
        TimeField::Published,
        local.raw.clone(),
        local.source_record.clone(),
        Some(&SourceOffset {
            seconds: 28_800,
            basis: "source schema fixed offset".into(),
        }),
    );
    assert_eq!(
        explicit.value,
        time(TimeField::Published, Some("2026-10-28T16:30:00Z"), "a").value
    );
    assert!(matches!(
        explicit.zone_origin,
        ZoneOrigin::SourceOffset { .. }
    ));
    for value in [
        None,
        Some(""),
        Some("bad date"),
        Some("2023-02-29"),
        Some("2026-01-01T00:00:00.1234567890Z"),
    ] {
        let fact = time(TimeField::Published, value, "a");
        assert!(matches!(fact.value, TimeValue::Unknown { .. }));
        assert_eq!(fact.raw, value.map(|raw| TimeInput::Text(raw.into())));
    }
    let properties = fact_properties(&Facts {
        source: Some(source("a")),
        times: vec![date],
        ..Facts::default()
    })
    .unwrap();
    assert!(!properties.contains_key(TimeField::Published.property()));
    assert!(properties.contains_key(DATE_FACTS));
    for millis in [i64::MIN, -1, 0, 9_007_199_254_740_993, i64::MAX] {
        let fact = normalize_time(
            TimeField::FirstImport,
            Some(TimeInput::EpochMilliseconds(millis)),
            FactOrigin {
                source_key: "a".into(),
                field: "epoch_ms".into(),
            },
            None,
        );
        let properties = fact_properties(&Facts {
            source: Some(source("a")),
            times: vec![fact],
            ..Facts::default()
        })
        .unwrap();
        assert_eq!(
            properties[TimeField::FirstImport.property()].as_i64(),
            Some(millis)
        );
    }
    let nanos = normalize_time(
        TimeField::FilesystemMtime,
        Some(TimeInput::EpochNanoseconds(-1)),
        FactOrigin {
            source_key: "a".into(),
            field: "epoch_ns".into(),
        },
        None,
    );
    assert_eq!(nanos.value, TimeValue::Instant { utc_ms: -1 });
    assert_eq!(nanos.raw, Some(TimeInput::EpochNanoseconds(-1)));
}

#[test]
fn civil_projection_is_epoch_day_and_exclusive_with_instant_projection() {
    use chrono::{Datelike, NaiveDate};
    assert_eq!(civil_day(1970, 1, 1), Some(0));
    assert_eq!(civil_day(1969, 12, 31), Some(-1));
    assert_eq!(civil_day(1970, 1, 2), Some(1));
    assert_eq!(civil_day(0, 1, 1), Some(-719_528));
    assert_eq!(
        civil_day(2000, 3, 1).unwrap() - civil_day(2000, 2, 28).unwrap(),
        2
    );
    assert_eq!(
        civil_day(1900, 3, 1).unwrap() - civil_day(1900, 2, 28).unwrap(),
        1
    );
    assert_eq!(civil_day(1900, 2, 29), None);
    assert_eq!(civil_day(i32::MIN, 1, 1), None);
    assert_eq!(civil_day(i32::MAX, 12, 31), None);
    for date in [NaiveDate::MIN, NaiveDate::MAX] {
        let ordinal = civil_day(date.year(), date.month(), date.day()).unwrap();
        assert_eq!(
            ordinal,
            date.signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
                .num_days()
        );
        let fact = time(TimeField::Published, Some(&date.to_string()), "a");
        let properties = fact_properties(&Facts {
            source: Some(source("a")),
            times: vec![fact],
            ..Facts::default()
        })
        .unwrap();
        assert_eq!(
            properties[TimeField::Published.civil_property()].as_i64(),
            Some(ordinal)
        );
        assert!(!properties.contains_key(TimeField::Published.property()));
    }
    for (raw, day, ms) in [
        (Some("1970-01-01"), Some(0), None),
        (Some("1969-12-31"), Some(-1), None),
        (Some("2000-02-29"), Some(11_016), None),
        (Some("1970-01-01T00:00:00Z"), None, Some(0)),
        (Some("1970-01-01T00:00:00"), None, None),
        (None, None, None),
        (Some("invalid"), None, None),
    ] {
        let facts = Facts {
            source: Some(source("a")),
            times: vec![time(TimeField::Published, raw, "a")],
            ..Facts::default()
        };
        let properties = fact_properties(&facts).unwrap();
        assert_eq!(
            properties
                .get(TimeField::Published.civil_property())
                .and_then(serde_json::Value::as_i64),
            day
        );
        assert_eq!(
            properties
                .get(TimeField::Published.property())
                .and_then(serde_json::Value::as_i64),
            ms
        );
        let preserved: std::collections::BTreeMap<TimeField, TimeFact> =
            serde_json::from_value(properties[DATE_FACTS].clone()).unwrap();
        assert_eq!(preserved[&TimeField::Published], facts.times[0]);
    }
}

#[test]
fn import_events_are_source_bound_and_retries_do_not_become_new_imports() {
    let first = ImportEvent {
        id: "import-a".into(),
        at: time(
            TimeField::FirstImport,
            Some("2026-01-01T00:00:00Z"),
            "source-a",
        ),
    };
    let second = ImportEvent {
        id: "import-b".into(),
        at: time(
            TimeField::LatestImport,
            Some("2026-02-01T00:00:00Z"),
            "source-a",
        ),
    };
    let once = normalize_import_events(&source("source-a"), std::slice::from_ref(&first)).unwrap();
    let retry =
        normalize_import_events(&source("source-a"), &[first.clone(), first.clone()]).unwrap();
    assert_eq!(once, retry);
    let reimport = normalize_import_events(
        &source("source-a"),
        &[second.clone(), first.clone(), second.clone()],
    )
    .unwrap();
    assert_eq!(once[0], reimport[0]);
    assert_ne!(once[1].value, reimport[1].value);
    assert_eq!(reimport[1].value, second.at.value);
    assert!(normalize_import_events(&source("source-b"), std::slice::from_ref(&first)).is_err());
    let mut changed = first.clone();
    changed.at.raw = Some(TimeInput::Text("changed".into()));
    assert!(normalize_import_events(&source("source-a"), &[first, changed]).is_err());
    let binding = ImportEvent {
        id: "binding".into(),
        at: time(
            TimeField::BindingImported,
            Some("2026-03-01T00:00:00Z"),
            "source-a",
        ),
    };
    assert!(normalize_import_events(&source("source-a"), &[binding]).is_err());
    let migrated = time(
        TimeField::TroveMigrated,
        Some("2026-04-01T00:00:00Z"),
        "source-a",
    );
    let properties = fact_properties(&Facts {
        source: Some(source("source-a")),
        times: vec![migrated],
        ..Facts::default()
    })
    .unwrap();
    assert!(!properties.contains_key(TimeField::FirstImport.property()));
    assert!(
        fact_properties(&Facts {
            source: Some(source("source-b")),
            times: reimport,
            ..Facts::default()
        })
        .is_err()
    );
}

#[test]
fn provider_identity_and_confirmation_never_infer_aliases_from_spelling() {
    let a = ProviderTagIdentity {
        provider: "site-a".into(),
        namespace: "female".into(),
        normalized_name: "glasses".into(),
    };
    let mut b = a.clone();
    b.provider = "site-b".into();
    assert_ne!(a.key().unwrap(), b.key().unwrap());
    b = a.clone();
    b.namespace = "male".into();
    assert_ne!(a.key().unwrap(), b.key().unwrap());
    b = a.clone();
    b.normalized_name = "spectacles".into();
    assert_ne!(a.key().unwrap(), b.key().unwrap());
    let tuple: Vec<String> = serde_json::from_str(&a.key().unwrap()).unwrap();
    assert_eq!(tuple, ["site-a", "female", "glasses"]);
    for status in [
        None,
        Some("pending"),
        Some("unconfirmed"),
        Some("rejected"),
        Some("same display name"),
    ] {
        assert!(!mapping_confirmed(status));
    }
    for status in ["confirmed", "verified"] {
        assert!(mapping_confirmed(Some(status)));
    }
    assert!(normalize_tag_assertion("17".into(), None, None, source("a")).is_err());
    assert!(
        normalize_tag_assertion(
            "ABCD0000-0000-0000-0000-000000000001".into(),
            None,
            None,
            source("a")
        )
        .is_err()
    );
}

#[test]
fn shared_bytes_do_not_choose_display_units_pages_or_representations() {
    let id = |n| format!("00000000-0000-7000-8000-{n:012}");
    let build = |work, artifact, binding: &str, ordinal| {
        normalize_representation(
            id(work),
            id(artifact),
            Some(id(9)),
            binding.into(),
            source(binding),
            PresentationFacts {
                original_name: Some("page.png".into()),
                raw_kind: Some("image".into()),
                raw_role: Some("content".into()),
                mime_observations: vec![
                    MimeObservation {
                        raw: "image/png".into(),
                        source_record: FactOrigin {
                            source_key: "variant".into(),
                            field: "mime_type".into(),
                        },
                    },
                    MimeObservation {
                        raw: "application/octet-stream".into(),
                        source_record: FactOrigin {
                            source_key: "artifact".into(),
                            field: "mime_type".into(),
                        },
                    },
                ],
                ..PresentationFacts::default()
            },
            ordinal,
        )
        .unwrap()
    };
    let page1 = build(1, 2, "binding-1", Some(0));
    let page2 = build(1, 3, "binding-2", Some(1));
    let other_work = build(4, 5, "binding-3", None);
    let representation = build(1, 2, "binding-4", Some(0));
    let p1 = fact_properties(&page1).unwrap();
    let p2 = fact_properties(&page2).unwrap();
    assert_eq!(p1[DISPLAY_UNIT_REF], p2[DISPLAY_UNIT_REF]);
    assert_ne!(p1[PAGE_ORDINAL], p2[PAGE_ORDINAL]);
    assert_ne!(
        p1[DISPLAY_UNIT_REF],
        fact_properties(&other_work).unwrap()[DISPLAY_UNIT_REF]
    );
    assert_eq!(
        p1[DISPLAY_UNIT_REF],
        fact_properties(&representation).unwrap()[DISPLAY_UNIT_REF]
    );
    assert_ne!(
        page1.presentation.as_ref().unwrap().binding_key,
        representation.presentation.as_ref().unwrap().binding_key
    );
    assert_eq!(p1[MEDIA_MIME], "image/png");
    assert_eq!(p1[MEDIA_ROLE], "primary");
    assert!(
        !fact_properties(&other_work)
            .unwrap()
            .contains_key(PAGE_ORDINAL)
    );
    assert_eq!(normalize_role(Some("ugoira")), MediaRole::Ugoira);
    assert_eq!(normalize_role(Some("attachment")), MediaRole::Attachment);
    assert_eq!(
        normalize_kind(None, Some("application/octet-stream")),
        MediaKind::Unknown
    );
}

#[cfg(not(target_arch = "wasm32"))]
mod store {
    use super::*;
    use trove_core::library::Library;
    use weft_core::{items::*, service::Owner};

    fn eq(name: &str, value: ItemScalar) -> ItemPropertyFilter {
        ItemPropertyFilter {
            path: vec![name.into()],
            operator: ItemPropertyOperator::Eq,
            value,
        }
    }

    fn query(target: String, conditions: Vec<ItemPropertyFilter>) -> ItemQuery {
        ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemRelationFilter {
                relation: WORK_TAG_RELATION.into(),
                direction: ItemRelationDirection::Outgoing,
                targets: vec![target],
                mode: ItemRelationMatch::Any,
                edge_predicate: ItemFilter {
                    types: Vec::new(),
                    properties: conditions,
                }
                .into(),
            }
            .into(),
            order: Vec::new(),
        }
    }

    #[tokio::test]
    async fn registered_domain_extensions_and_civil_dates_use_normal_library_commands() {
        let temp = tempfile::tempdir().unwrap();
        let owner = Owner::open(&format!(
            "sqlite:{}",
            temp.path().join("extensions.sqlite").display()
        ))
        .await
        .unwrap();
        let library = Library::local(owner.clone(), "extension-test");
        library.catalog().initialize().await.unwrap();
        let custom_type = "fixture:collection";
        let custom_relation = "fixture:includes";
        let definitions = [
            (
                TYPE_SCHEMA_TYPE,
                serde_json::to_value(ItemTypeDefinition {
                    name: custom_type.into(),
                })
                .unwrap(),
            ),
            (
                RELATION_SCHEMA_TYPE,
                serde_json::to_value(ItemRelationDefinition {
                    name: custom_relation.into(),
                    source_types: vec![custom_type.into()],
                    target_types: vec![WORK_TYPE.into()],
                    cardinality: ItemSchemaCardinality::Many,
                })
                .unwrap(),
            ),
        ];
        let mut mutations = Vec::new();
        for (index, (kind, value)) in definitions.into_iter().enumerate() {
            let temp_id = format!("definition-{index}");
            mutations.push(ItemMutation::Create {
                temp_id: temp_id.clone(),
                kind: ItemContentKind::Metadata,
                types: vec![kind.into()],
                title: String::new(),
                properties: [(SCHEMA_DEFINITION_PROPERTY.into(), value.clone())].into(),
                file: None,
            });
            mutations.push(ItemMutation::EditProperties {
                item: ItemRef::Temp(temp_id),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(value),
                }],
            });
        }
        library
            .apply("extension-schema".into(), None, mutations)
            .await
            .unwrap();
        let collection = library
            .catalog()
            .create(
                "collection".into(),
                Record {
                    type_id: custom_type.into(),
                    title: "Collection".into(),
                    external_id: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
        let work = record_with_facts_mutation(
            "dated-work".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: "Dated work".into(),
                external_id: None,
                properties: Default::default(),
            },
            &Facts {
                source: Some(source("calendar-source")),
                times: vec![time(
                    TimeField::Published,
                    Some("1969-12-31"),
                    "calendar-source",
                )],
                ..Facts::default()
            },
        )
        .unwrap();
        let work = library
            .apply("dated-work".into(), None, vec![work])
            .await
            .unwrap();
        library
            .catalog()
            .link(
                "includes".into(),
                custom_relation.into(),
                collection.created_items["record"].clone(),
                work.created_items["dated-work"].clone(),
                Assertion {
                    source: "curation".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap();
        let page = library
            .catalog()
            .works(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: Vec::new(),
                        properties: vec![eq(
                            TimeField::Published.civil_property(),
                            ItemScalar::Integer(-1),
                        )],
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                1,
            )
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].item.id, work.created_items["dated-work"]);
        let item = library
            .get(work.created_items["dated-work"].clone())
            .await
            .unwrap();
        assert!(
            !item
                .properties
                .contains_key(TimeField::Published.property())
        );
        for (command, raw, ms) in [
            ("instant-update", "1970-01-01T00:00:00Z", Some(0)),
            ("local-update", "1970-01-01T00:00:00", None),
            ("unknown-update", "invalid", None),
        ] {
            let mutations = vec![ItemMutation::EditProperties {
                item: ItemRef::Id(work.created_items["dated-work"].clone()),
                mutations: fact_property_mutations(&Facts {
                    source: Some(source("calendar-source")),
                    times: vec![time(TimeField::Published, Some(raw), "calendar-source")],
                    ..Facts::default()
                })
                .unwrap(),
            }];
            library
                .apply(command.into(), None, mutations.clone())
                .await
                .unwrap();
            assert!(
                library
                    .apply(command.into(), None, mutations)
                    .await
                    .unwrap()
                    .receipt
                    .duplicate
            );
            let item = library
                .get(work.created_items["dated-work"].clone())
                .await
                .unwrap();
            assert!(
                !item
                    .properties
                    .contains_key(TimeField::Published.civil_property())
            );
            assert_eq!(
                item.properties
                    .get(TimeField::Published.property())
                    .and_then(serde_json::Value::as_i64),
                ms
            );
        }
        drop(library);
        owner.close().await.unwrap();
    }

    #[tokio::test]
    async fn same_edge_scope_source_role_confirmation_and_time_survive_retry_and_reopen() {
        let temp = tempfile::tempdir().unwrap();
        let database = format!("sqlite:{}", temp.path().join("facts.sqlite").display());
        let owner = Owner::open(&database).await.unwrap();
        let library = Library::local(owner.clone(), "facts-test");
        library.catalog().initialize().await.unwrap();
        let mut ids = std::collections::BTreeMap::new();
        for (name, type_id) in [
            ("work", WORK_TYPE),
            ("female", TAG_TYPE),
            ("male", TAG_TYPE),
            ("glasses", TAG_TYPE),
            ("longhair", TAG_TYPE),
            ("provider", TAG_TYPE),
        ] {
            let result = library
                .catalog()
                .create(
                    format!("create-{name}"),
                    Record {
                        type_id: type_id.into(),
                        title: name.into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .await
                .unwrap();
            ids.insert(name, result.created_items["record"].clone());
        }
        let make = |name: &str,
                    concept: &str,
                    scope: Option<&str>,
                    origin_key: &str,
                    confirmed,
                    role: &str,
                    date: &str| {
            let provenance = source(origin_key);
            let tag = normalize_tag_assertion(
                ids[concept].clone(),
                scope.map(|name| ids[name].clone()),
                Some(ids["provider"].clone()),
                provenance.clone(),
            )
            .unwrap();
            assertion_with_facts_mutation(
                name.into(),
                WORK_TAG_RELATION.into(),
                ItemRef::Id(ids["work"].clone()),
                ItemRef::Id(ids[concept].clone()),
                Assertion {
                    source: origin_key.into(),
                    confirmed,
                    role: Some(role.into()),
                    properties: Default::default(),
                },
                &Facts {
                    source: Some(provenance),
                    tag: Some(tag),
                    times: vec![time(TimeField::SiteObserved, Some(date), origin_key)],
                    ..Facts::default()
                },
            )
            .unwrap()
        };
        let mutations = vec![
            make(
                "female-glasses",
                "glasses",
                Some("female"),
                "source-a",
                true,
                "curated",
                "2026-01-01T00:00:00Z",
            ),
            make(
                "male-longhair",
                "longhair",
                Some("male"),
                "source-b",
                false,
                "observed",
                "2026-02-01T00:00:00Z",
            ),
            make(
                "unscoped-glasses",
                "glasses",
                None,
                "source-c",
                false,
                "observed",
                "2026-03-01T00:00:00Z",
            ),
            make(
                "duplicate-glasses",
                "glasses",
                Some("female"),
                "source-d",
                false,
                "observed",
                "2026-04-01T00:00:00Z",
            ),
        ];
        let original = library
            .apply("tag-facts".into(), None, mutations.clone())
            .await
            .unwrap();
        let retry = library
            .apply("tag-facts".into(), None, mutations)
            .await
            .unwrap();
        assert!(retry.receipt.duplicate);
        assert_eq!(original.created_edges, retry.created_edges);
        let check = |conditions| query(ids["glasses"].clone(), conditions);
        let TimeValue::Instant {
            utc_ms: other_source_time,
        } = time(
            TimeField::SiteObserved,
            Some("2026-04-01T00:00:00Z"),
            "source-d",
        )
        .value
        else {
            panic!("fixture instant");
        };
        let cases = vec![
            (
                vec![eq(TAG_SCOPE_REF, ItemScalar::String(ids["female"].clone()))],
                1,
            ),
            (
                vec![eq(TAG_SCOPE_REF, ItemScalar::String(ids["male"].clone()))],
                0,
            ),
            (
                vec![eq(SOURCE_KEY, ItemScalar::String("source-b".into()))],
                0,
            ),
            (
                vec![
                    eq(SOURCE_KEY, ItemScalar::String("source-c".into())),
                    eq(TAG_SCOPE_REF, ItemScalar::String(ids["female"].clone())),
                ],
                0,
            ),
            (
                vec![
                    eq(SOURCE_KEY, ItemScalar::String("source-a".into())),
                    eq(CONFIRMED_PROPERTY, ItemScalar::Bool(false)),
                ],
                0,
            ),
            (
                vec![
                    eq(SOURCE_KEY, ItemScalar::String("source-a".into())),
                    eq(ROLE_PROPERTY, ItemScalar::String("observed".into())),
                ],
                0,
            ),
            (
                vec![
                    eq(SOURCE_KEY, ItemScalar::String("source-a".into())),
                    eq(
                        TimeField::SiteObserved.property(),
                        ItemScalar::Integer(other_source_time),
                    ),
                ],
                0,
            ),
        ];
        for (conditions, expected) in &cases {
            let page = library
                .catalog()
                .works(check(conditions.clone()), String::new(), 1)
                .await
                .unwrap();
            assert_eq!(page.entries.len(), *expected);
            assert!(!page.has_more);
        }
        let date_raw = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: Vec::new(),
                        properties: vec![eq(DATE_FACTS, ItemScalar::String("raw".into()))],
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                1,
            )
            .await;
        assert!(date_raw.is_err());
        drop(library);
        owner.close().await.unwrap();
        let owner = Owner::open_existing(&database).await.unwrap();
        let library = Library::local(owner.clone(), "facts-test");
        for (conditions, expected) in cases {
            let page = library
                .catalog()
                .works(check(conditions), String::new(), 1)
                .await
                .unwrap();
            assert_eq!(page.entries.len(), expected);
            assert!(!page.has_more);
        }
        drop(library);
        owner.close().await.unwrap();
    }
}
