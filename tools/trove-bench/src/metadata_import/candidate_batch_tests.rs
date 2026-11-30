//! The PG frontier is part of the 4 MiB command budget, including after a flush.
use super::*;
use trove_core::library::ItemVersion;
use weft_storage::items::MAX_ITEM_COMMAND_BYTES;

const ROWS: usize = 1014;

fn wire_bytes(
    space: &ItemSpaceKey,
    id: &str,
    version: Option<&ItemVersion>,
    mutations: &[ItemMutation],
) -> usize {
    serde_json::to_vec(&(space, id, version, mutations))
        .unwrap()
        .len()
}

async fn populate(fixture: &Fixture) {
    let db = source::connect(&fixture.source_path, false).await.unwrap();
    let title = "x".repeat(590);
    let time = "2020-01-01T00:00:00Z";
    for id in 1..=ROWS as i64 {
        insert(
            &db,
            "resources",
            &[
                ("id", id.into()),
                ("provider_id", "legacy".into()),
                ("kind", "document".into()),
                ("stable_key", format!("w/{id}").into()),
                ("title", title.clone().into()),
                ("published_at", time.into()),
                ("remote_created_at", time.into()),
                ("remote_updated_at", time.into()),
                ("created_at", time.into()),
                ("updated_at", time.into()),
            ],
        )
        .await;
    }
    db.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL URL file and the metadata_import binary"]
async fn postgres_default_batches_include_the_current_frontier_and_replay() {
    let path = fixture_path("TROVE_METADATA_TEST_POSTGRES_URL_FILE");
    let url = candidate::database_url(&path).unwrap();
    Owner::migrate(&url)
        .await
        .unwrap_or_else(|_| panic!("isolated fixture database"));
    let owner = Owner::open_existing(&url)
        .await
        .unwrap_or_else(|_| panic!("existing fixture database"));
    let library = Library::local(owner.clone(), uuid::Uuid::now_v7().to_string());
    crate::initialize_schema(&library).await.unwrap();
    let before = library.state().await.unwrap();
    assert!(!before.applied_version.is_empty());

    let fixture = Fixture::new().await;
    populate(&fixture).await;
    let inspect = cli(&fixture, "inspect", None, None);
    passed(&inspect);
    let dir = fixture._directory.path();
    let root = dir.join("journal");
    let descriptor = dir.join("candidate.json");
    let bad_url = dir.join("invalid-url");
    private(&bad_url, b"invalid");
    let mut config = json!({
        "database_url_file": bad_url,
        "owner_id": owner.identity(),
        "workspace_id": before.key.workspace_id,
        "source_id": inspect["result"]["source_id"],
        "source_evidence": inspect["result"]["source_evidence"],
        "bindings": [],
    });
    // Create the local journal ahead of the first PG write so its two receipt
    // transactions can fail independently after the genuine Item commits.
    private(&descriptor, &serde_json::to_vec(&config).unwrap());
    assert_eq!(
        cli(&fixture, "import", Some(&root), Some(&descriptor))["operation"]["error"],
        "candidate_postgres_url"
    );
    config["database_url_file"] = json!(path);
    private(&descriptor, &serde_json::to_vec(&config).unwrap());
    let journal = Journal::new(
        source::connect(&root.join("import.sqlite"), false)
            .await
            .unwrap(),
    );
    journal.connection.execute_unprepared("CREATE TRIGGER stop_receipt BEFORE INSERT ON import_receipts BEGIN SELECT RAISE(ABORT,'test'); END").await.unwrap();
    let run = || cli(&fixture, "import", Some(&root), Some(&descriptor));
    let first_run = run();
    assert_eq!(first_run["operation"]["error"], "journal_write");
    let first = journal.next_pending().await.unwrap().unwrap();
    assert_eq!(first.records.len(), ROWS - 1);
    assert_eq!(
        first.expected_version.as_ref(),
        Some(&before.applied_version)
    );
    let after_first = library.state().await.unwrap();
    assert_ne!(after_first.applied_version, before.applied_version);
    assert_eq!(
        after_first.item_count,
        before.item_count + first.records.len() as u64
    );
    journal
        .connection
        .execute_unprepared("DROP TRIGGER stop_receipt")
        .await
        .unwrap();
    journal.connection.execute_unprepared("CREATE TRIGGER stop_receipt BEFORE INSERT ON import_receipts WHEN NEW.source_key = '[1014]' BEGIN SELECT RAISE(ABORT,'test'); END").await.unwrap();
    let second_run = run();
    assert_eq!(second_run["operation"]["error"], "journal_write");
    assert_eq!(
        second_run["result"]["metrics"]["recovery"]["duplicate_batches"],
        1
    );
    assert_eq!(
        second_run["result"]["metrics"]["recovery"]["duplicate_mutations"],
        ROWS - 1
    );
    let second = journal.next_pending().await.unwrap().unwrap();
    assert_eq!(second.records.len(), 1);
    assert_eq!(
        second.expected_version.as_ref(),
        Some(&after_first.applied_version)
    );
    let after_second = library.state().await.unwrap();
    assert_ne!(after_second.applied_version, after_first.applied_version);
    assert_eq!(after_second.item_count, before.item_count + ROWS as u64);

    let first_bytes = wire_bytes(
        &first.space,
        &first.command_id,
        first.expected_version.as_ref(),
        &first.mutations,
    );
    let second_bytes = wire_bytes(
        &second.space,
        &second.command_id,
        second.expected_version.as_ref(),
        &second.mutations,
    );
    assert!(first_bytes <= MAX_ITEM_COMMAND_BYTES && second_bytes <= MAX_ITEM_COMMAND_BYTES);
    // Restore the last record's actual temp name in the unsplit command.
    let mut last = second.record_mutations().unwrap()[0].clone();
    let ItemMutation::Create { temp_id, .. } = &mut last else {
        panic!("resource create expected")
    };
    assert_eq!(temp_id, "m0");
    *temp_id = format!("m{}", first.records.len());
    let mut all = first.mutations;
    all.push(last);
    let without = wire_bytes(&first.space, &first.command_id, None, &all);
    let with = wire_bytes(
        &first.space,
        &first.command_id,
        first.expected_version.as_ref(),
        &all,
    );
    assert!(without <= MAX_ITEM_COMMAND_BYTES && with > MAX_ITEM_COMMAND_BYTES);
    println!(
        "batch bytes null={without} frontier={with} limit={MAX_ITEM_COMMAND_BYTES} admitted={first_bytes},{second_bytes}"
    );

    journal
        .connection
        .execute_unprepared("DROP TRIGGER stop_receipt")
        .await
        .unwrap();
    for duplicates in [1, 0] {
        let receipt = run();
        passed(&receipt);
        assert_eq!(
            receipt["result"]["metrics"]["recovery"]["duplicate_batches"],
            duplicates
        );
        assert_eq!(receipt["result"]["metrics"]["normal"]["apply_calls"], 0);
        assert_eq!(library.state().await.unwrap(), after_second);
    }
    assert_eq!(journal.counts().await.unwrap(), (ROWS as u64, 0));
    assert!(journal.next_pending().await.unwrap().is_none());
    journal.connection.close().await.unwrap();
    drop(library);

    // Also exercise the frontier change between both batches in one CLI process.
    let fresh = Library::local(owner.clone(), uuid::Uuid::now_v7().to_string());
    crate::initialize_schema(&fresh).await.unwrap();
    config["workspace_id"] = json!(fresh.space().workspace_id);
    let fresh_descriptor = dir.join("uninterrupted.json");
    private(&fresh_descriptor, &serde_json::to_vec(&config).unwrap());
    let receipt = cli(
        &fixture,
        "import",
        Some(&dir.join("uninterrupted")),
        Some(&fresh_descriptor),
    );
    passed(&receipt);
    let batches = &receipt["result"]["metrics"]["normal"];
    assert_eq!(batches["applied_batches"], 2);
    assert_eq!(batches["max_mutations"], ROWS - 1);
    assert_eq!(batches["applied_entities"], ROWS);
    drop(fresh);
    owner.close().await.unwrap();
}
