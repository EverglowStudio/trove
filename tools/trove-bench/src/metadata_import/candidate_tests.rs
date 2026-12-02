//! Opt-in PostgreSQL contracts use a disposable service and only synthetic source bytes.
use super::*;
use crate::candidate;
use serde_json::{Value, json};
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path};
use trove_core::library::{ItemContentKind, ItemFile, ItemSpaceKey, catalog::*};
use weft_ingest::jobs::*;
use weft_storage::sea_orm::TransactionTrait;

const PROVIDER: &str = "fixture";
const BYTES: &[u8] = b"frozen fixture revision";

fn external(value: &str) -> ExternalId {
    ExternalId {
        namespace: "fixture:public".into(),
        value: value.into(),
    }
}

fn private(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn cli(fixture: &Fixture, phase: &str, root: Option<&Path>, descriptor: Option<&Path>) -> Value {
    cli_from(&fixture.source_path, phase, root, descriptor)
}

fn cli_from(source: &Path, phase: &str, root: Option<&Path>, descriptor: Option<&Path>) -> Value {
    let mut command = std::process::Command::new(
        std::env::var_os("TROVE_METADATA_TEST_BIN").expect("metadata_import binary required"),
    );
    command.arg(phase).arg("--source").arg(source);
    if let Some(root) = root {
        command.arg("--data-root").arg(root);
    }
    if let Some(descriptor) = descriptor {
        command.arg("--candidate-postgres").arg(descriptor);
    }
    let output = command.output().unwrap();
    let receipt: Value = serde_json::from_slice(&output.stdout).expect("one JSON receipt");
    assert_eq!(output.status.success(), receipt["operation"]["ok"] == true);
    for (_, outcome) in receipt["cleanup"].as_object().unwrap() {
        assert_eq!(outcome["ok"], true);
    }
    receipt
}

fn passed(receipt: &Value) {
    assert_eq!(receipt["operation"]["error"], Value::Null);
    assert_eq!(receipt["status"], "passed");
}

async fn source_fixture(file: &ItemFile) -> Fixture {
    let fixture = Fixture::new().await;
    let db = source::connect(&fixture.source_path, false).await.unwrap();
    insert(
        &db,
        "actor_accounts",
        &[
            ("id", 1i64.into()),
            ("provider_id", "legacy".into()),
            ("account_key", "acct-1".into()),
            ("display_name", "Legacy title".into()),
        ],
    )
    .await;
    for id in [7i64, 8] {
        insert(
            &db,
            "resources",
            &[
                ("id", id.into()),
                ("provider_id", "legacy".into()),
                ("title", "Old work".into()),
            ],
        )
        .await;
    }
    for (hash, size) in [
        (blake3::Hash::from_hex(&file.hash).unwrap(), file.size),
        (blake3::hash(b"another revision"), 16),
    ] {
        insert(
            &db,
            "blobs",
            &[
                ("hash", hash.as_bytes().to_vec().into()),
                ("size_bytes", (size as i64).into()),
            ],
        )
        .await;
    }
    insert(
        &db,
        "artifacts",
        &[
            ("id", 9i64.into()),
            ("resource_id", 7i64.into()),
            ("kind", "document".into()),
            ("original_filename", "old.bin".into()),
            (
                "metadata_json",
                json!({"local_import": {"imported_at": "2026-06-02T10:00:00Z"}})
                    .to_string()
                    .into(),
            ),
        ],
    )
    .await;
    insert(
        &db,
        "resource_actor_roles",
        &[
            ("actor_account_id", 1i64.into()),
            ("resource_id", 7i64.into()),
            ("role", "author".into()),
        ],
    )
    .await;
    insert(
        &db,
        "artifact_blobs",
        &[
            ("id", 10i64.into()),
            ("artifact_id", 9i64.into()),
            (
                "blob_hash",
                blake3::Hash::from_hex(&file.hash)
                    .unwrap()
                    .as_bytes()
                    .to_vec()
                    .into(),
            ),
            ("role", "primary".into()),
        ],
    )
    .await;
    db.close().await.unwrap();
    fixture
}

async fn publish_fixture(
    owner: &Owner,
    space: ItemSpaceKey,
    envelope: Vec<u8>,
    file: ItemFile,
) -> (JobKey, String, PublicationReceipt) {
    // Exercise the actual seal/publication transaction using the digest and length
    // of known fixture bytes. No file runtime, CAS or provider is attached.
    owner
        .storage(move |store| {
            Box::pin(async move {
                let tx = store.connection().begin().await.unwrap();
                JobStore::ensure_schema(&tx).await.unwrap();
                tx.commit().await.unwrap();
                let jobs = JobStore::new(store);
                let request = SubmitJob {
                    key: JobKey {
                        namespace: "candidate-fixture".into(),
                        command_id: uuid::Uuid::now_v7().to_string(),
                    },
                    publication_scope: space.workspace_id.clone(),
                    target_node: store.identity().await.unwrap(),
                    plugin_id: PROVIDER.into(),
                    artifact: "fixture".into(),
                    space,
                    parent_item_id: None,
                    source: "media/18".into(),
                    incremental: None,
                    expected_root: None,
                    name: "fixture.bin".into(),
                    max_file_bytes: std::cmp::max(file.size, 1),
                };
                jobs.submit(request.clone()).await.unwrap();
                let claim = jobs
                    .claim(&request.key, &request.target_node, "fixture-worker", 60_000)
                    .await
                    .unwrap();
                let target = jobs
                    .record_root(
                        &claim,
                        SourceTarget {
                            id: request.source.clone(),
                            name: request.name.clone(),
                            directory: false,
                            version: "v1".into(),
                            size: Some(file.size),
                            public_metadata: envelope,
                        },
                    )
                    .await
                    .unwrap();
                jobs.pin_publication(&claim, &target.key).await.unwrap();
                jobs.start_staging(&claim, &target.key, "fixture.part")
                    .await
                    .unwrap();
                jobs.progress(&claim, &target.key, "fixture.part", file.size)
                    .await
                    .unwrap();
                jobs.prepare(&claim, &target.key, Some(file.clone()))
                    .await
                    .unwrap();
                jobs.sealed(&claim, &target.key, &file.hash, file.size)
                    .await
                    .unwrap();
                let receipt = publish_job_target(store, &claim, &target.key)
                    .await
                    .unwrap();
                Ok((request.key, target.key, receipt))
            })
        })
        .await
        .unwrap()
}

async fn children(
    library: &Library,
    id: &str,
    relation: &str,
) -> Vec<trove_core::library::ItemEdge> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: id.into(),
                    relation: relation.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries
        .into_iter()
        .map(|entry| entry.edge.unwrap())
        .collect()
}

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    None,
    Receipt,
    Apply,
}

async fn exercise(
    url_file: &Path,
    url: &str,
    stop: Stop,
    file_proof: ItemFile,
    retain: Option<&Path>,
) {
    let interrupted = stop != Stop::None;
    let lost = stop == Stop::Receipt;
    let stale = stop == Stop::Apply;
    let mut fixture = source_fixture(&file_proof).await;
    let dir = retain.unwrap_or(fixture._directory.path()).to_path_buf();
    if retain.is_some() {
        let stable = dir.join("source.sqlite");
        fs::copy(&fixture.source_path, &stable).unwrap();
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&stable, fs::Permissions::from_mode(0o400)).unwrap();
        fixture.source_path = stable;
    }
    let inspect = cli(&fixture, "inspect", None, None);
    passed(&inspect);
    let owner = Owner::open_existing(url)
        .await
        .unwrap_or_else(|_| panic!("isolated PG owner"));
    let workspace_id = uuid::Uuid::now_v7().to_string();
    let library = Library::local(owner.clone(), &workspace_id);
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let standalone = ItemMutation::Create {
        temp_id: "plain".into(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: "Personal label".into(),
        properties: [("custom:curation".into(), json!({"rating":4}))].into(),
        file: None,
    };
    let ordinary = library
        .apply("ordinary".into(), None, vec![standalone.clone()])
        .await
        .unwrap();
    let plain = library
        .get(ordinary.created_items["plain"].clone())
        .await
        .unwrap();
    let draft = SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Curated author".into(),
        external_id: external("author/1"),
        source_provider: PROVIDER.into(),
        config: SubscriptionConfig {
            enabled: false,
            interval_secs: 733,
            filters: Default::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "fixture-node".into(),
            parent_item_id: None,
            account_ref: None,
        },
    };
    let subscription = catalog
        .ensure_subscription("sub".into(), draft.clone())
        .await
        .unwrap();
    let envelope=serde_json::to_vec(&json!({"author":{"external_id":draft.external_id},"work":{"external_id":external("work/7"),"title":"Published title"},"media":{"external_id":external("media/18"),"kind":"document","name":"fixture.bin"}})).unwrap();
    let (job, target, receipt) = publish_fixture(
        &owner,
        library.space(),
        envelope.clone(),
        file_proof.clone(),
    )
    .await;
    assert!(
        receipt
            .item_receipt
            .as_ref()
            .is_some_and(|r| r.applied && r.durable)
    );
    let file = receipt.object.item_id.clone();
    catalog
        .project_publication(PROVIDER, &file, &envelope)
        .await
        .unwrap();
    let work = catalog
        .lookup(Some(WORK_TYPE.into()), external("work/7"), String::new(), 2)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let author = &subscription.item_id;
    let before_items = [
        library.get(author.clone()).await.unwrap(),
        library.get(work.clone()).await.unwrap(),
        library.get(file.clone()).await.unwrap(),
    ];
    let old_authored = children(&library, author, AUTHORED_RELATION).await;
    let old_files = children(&library, &work, WORK_FILE_RELATION).await;
    let before = library.state().await.unwrap();
    assert_eq!((old_authored.len(), old_files.len()), (1, 1));
    let config = json!({"owner_id":owner.identity(),"workspace_id":workspace_id,"database_url_file":url_file,
        "source_id":inspect["result"]["source_id"],"source_evidence":inspect["result"]["source_evidence"],
        "bindings":[{"table":"actor_accounts","key":[1],"external_id":draft.external_id,"source_provider":PROVIDER,"item_id":author},
            {"table":"resources","key":[7],"external_id":external("work/7"),"source_provider":PROVIDER,"item_id":work},
            {"table":"blobs","key":[&file_proof.hash],"external_id":external("media/18"),"source_provider":PROVIDER,"item_id":file,"publication":receipt.object.reference}]});
    let descriptor = dir.join("candidate.json");
    let root = dir.join("journal");
    if retain.is_some() {
        private(&descriptor, &serde_json::to_vec(&config).unwrap());
        let baseline = json!({"workspace_id":workspace_id,"owner_id":owner.identity(),"file_id":file,"hash":file_proof.hash,"size":file_proof.size,"job_command_id":job.command_id,"job_key":job,"target_key":target,"receipt":receipt,"subscription":subscription,"source_id":inspect["result"]["source_id"],"work_id":work,"authored_edge":old_authored[0],"file_edge":old_files[0]});
        private(
            &dir.join("seed.json"),
            &serde_json::to_vec(&baseline).unwrap(),
        );
        drop(library);
        owner.close().await.unwrap();
        return;
    }
    if !interrupted {
        for (i, pointer, value, error) in [
            (
                0,
                "/bindings/0/external_id/value",
                json!("unknown"),
                "candidate_identity",
            ),
            (
                1,
                "/bindings/1/item_id",
                json!(author),
                "candidate_ambiguous_binding",
            ),
            (
                2,
                "/bindings/2/publication/publication_scope",
                json!("elsewhere"),
                "candidate_publication",
            ),
            (3, "/workspace_id", json!("absent"), "candidate_workspace"),
            (4, "/owner_id", json!("unrelated"), "candidate_owner"),
            (5, "/source_evidence", json!("invalid"), "source_changed"),
        ] {
            let mut bad = config.clone();
            *bad.pointer_mut(pointer).unwrap() = value;
            private(&descriptor, &serde_json::to_vec(&bad).unwrap());
            let failure = cli(
                &fixture,
                "import",
                Some(&dir.join(format!("rejected-{i}"))),
                Some(&descriptor),
            );
            assert_eq!(failure["operation"]["error"], error);
            assert_eq!(library.state().await.unwrap(), before);
        }
        let mut missing = config.clone();
        missing["bindings"].as_array_mut().unwrap().pop();
        private(&descriptor, &serde_json::to_vec(&missing).unwrap());
        assert_eq!(
            cli(
                &fixture,
                "import",
                Some(&dir.join("missing-proof")),
                Some(&descriptor)
            )["operation"]["error"],
            "candidate_file_binding_required"
        );
        assert_eq!(library.state().await.unwrap(), before);
    }
    private(&descriptor, &serde_json::to_vec(&config).unwrap());
    drop(library);
    owner.close().await.unwrap();
    if interrupted {
        // A rejected URL creates only the local journal. Install a fixture-only
        // SQL failure on one side of the two real commits, then use the real CLI.
        let mut unavailable = config.clone();
        let invalid = dir.join("invalid-url");
        private(&invalid, b"invalid");
        unavailable["database_url_file"] = json!(invalid);
        private(&descriptor, &serde_json::to_vec(&unavailable).unwrap());
        assert_eq!(
            cli(&fixture, "import", Some(&root), Some(&descriptor))["operation"]["error"],
            "candidate_postgres_url"
        );
        private(&descriptor, &serde_json::to_vec(&config).unwrap());
        let journal = Journal::new(
            source::connect(&root.join("import.sqlite"), false)
                .await
                .unwrap(),
        );
        let constraint = format!("fixture_{}", uuid::Uuid::now_v7().simple());
        let store = weft_storage::Store::open_existing(url).await.unwrap();
        if lost {
            journal.connection.execute_unprepared("CREATE TRIGGER reject_receipt BEFORE INSERT ON import_receipts BEGIN SELECT RAISE(ABORT,'fixture receipt rejection'); END").await.unwrap();
        } else {
            // Both identifiers are generated here. A current-format PG rejects the
            // bound command inside its transaction after the journal's prepare.
            store.connection().execute_unprepared(&format!("ALTER TABLE weft_item_operation ADD CONSTRAINT {constraint} CHECK (workspace_id <> '{workspace_id}' OR command_id NOT LIKE 'file-store:bound:%') NOT VALID")).await.unwrap();
        }
        let failed = cli(&fixture, "import", Some(&root), Some(&descriptor));
        if lost {
            journal
                .connection
                .execute_unprepared("DROP TRIGGER reject_receipt")
                .await
                .unwrap();
            assert_eq!(failed["operation"]["error"], "journal_write");
        } else {
            store
                .connection()
                .execute_unprepared(&format!(
                    "ALTER TABLE weft_item_operation DROP CONSTRAINT {constraint}"
                ))
                .await
                .unwrap();
            assert_eq!(failed["operation"]["error"], "command_apply:database");
        }
        store.close().await.unwrap();
        assert_eq!(failed["result"]["metrics"]["normal"]["apply_calls"], 1);
        assert_eq!(
            failed["result"]["metrics"]["normal"]["finish_calls"],
            u64::from(lost)
        );
        let pending = journal.next_pending().await.unwrap().unwrap();
        assert!(matches!(&pending.records[0].output,Output::BoundItem{id} if id==author));
        journal.connection.close().await.unwrap();
        if stale {
            let other = Owner::open_existing(url).await.unwrap();
            let racing = Library::local(other.clone(), &workspace_id);
            let untouched = racing.get(author.clone()).await.unwrap();
            assert!(!untouched.properties.contains_key(source_records::ROW_KEY));
            racing
                .apply(
                    "curation-during-stop".into(),
                    None,
                    vec![ItemMutation::SetProperty {
                        item: ItemRef::Id(author.clone()),
                        key: "custom:concurrent".into(),
                        value: Some(json!("retained")),
                    }],
                )
                .await
                .unwrap();
            drop(racing);
            other.close().await.unwrap();
        }
        let mut changed = config.clone();
        changed["bindings"][0]["item_id"] = json!(uuid::Uuid::now_v7().to_string());
        private(&descriptor, &serde_json::to_vec(&changed).unwrap());
        assert_eq!(
            cli(&fixture, "import", Some(&root), Some(&descriptor))["operation"]["error"],
            "destination_identity"
        );
        private(&descriptor, &serde_json::to_vec(&config).unwrap());
    }
    let imported = cli(&fixture, "import", Some(&root), Some(&descriptor));
    passed(&imported);
    assert!(!root.join("library.sqlite").exists());
    let result = &imported["result"];
    assert_eq!(
        result["metrics"]["recovery"]["duplicate_batches"],
        u64::from(lost)
    );
    assert_eq!(
        result["metrics"]["recovery"]["stale_batches"],
        u64::from(stale)
    );
    let audit = &result["audit"];
    let baseline = &audit["candidate_baseline"];
    assert_eq!(baseline["items"], before.item_count + 1); // The source assertion index.
    assert_eq!(baseline["edges"], before.edge_count);
    assert_eq!(baseline["ready_files"], 1);
    assert_eq!(audit["bound_items"], 3);
    assert_eq!(audit["items"], before.item_count + 4);
    assert_eq!(audit["edges"], before.edge_count + 4);
    assert_eq!(audit["ready_files"], 1);
    let owner = Owner::open_existing(url).await.unwrap();
    let library = Library::local(owner.clone(), &workspace_id);
    let final_state = library.state().await.unwrap();
    for phase in ["import", "audit", "reopen"] {
        let out = cli(&fixture, phase, Some(&root), Some(&descriptor));
        passed(&out);
        assert_eq!(out["result"]["audit"], *audit);
        assert_eq!(out["result"]["metrics"]["normal"]["apply_calls"], 0);
        assert_eq!(library.state().await.unwrap(), final_state);
    }
    let fresh = cli(
        &fixture,
        "import",
        Some(&dir.join("other-journal")),
        Some(&descriptor),
    );
    assert_eq!(fresh["operation"]["error"], "candidate_journal_conflict");
    assert_eq!(final_state, library.state().await.unwrap());
    let replay = library
        .apply("ordinary".into(), None, vec![standalone])
        .await
        .unwrap();
    assert!(replay.receipt.duplicate);
    assert_eq!(replay.receipt.batch_id, ordinary.receipt.batch_id);
    assert_eq!(ordinary.created_items, replay.created_items);
    assert_eq!(library.get(plain.summary.id.clone()).await.unwrap(), plain);
    let catalog = library.catalog();
    assert_eq!(
        catalog
            .ensure_subscription("sub".into(), draft.clone())
            .await
            .unwrap(),
        subscription
    );
    assert_eq!(
        catalog.subscription(author.clone()).await.unwrap(),
        subscription
    );
    if stale {
        assert_eq!(
            library.get(author.clone()).await.unwrap().properties["custom:concurrent"],
            "retained"
        );
    }
    let looks = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            draft.external_id,
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(looks.entries.len(), 1);
    assert_eq!(looks.entries[0].item.id, *author);
    for (old, table) in before_items
        .iter()
        .zip(["actor_accounts", "resources", "blobs"])
    {
        let new = library.get(old.summary.id.clone()).await.unwrap();
        assert_eq!(old.summary.title, new.summary.title);
        assert_eq!(old.summary.file, new.summary.file);
        assert!(
            old.summary
                .types
                .iter()
                .all(|ty| new.summary.types.contains(ty))
        );
        for (key, value) in &old.properties {
            assert_eq!(&new.properties[key], value);
        }
        let legacy = source_records::resolve(&library, &new.properties)
            .await
            .unwrap();
        assert_eq!(legacy.table, table);
        assert_eq!(json!(legacy.source_id), inspect["result"]["source_id"]);
    }
    let authored = children(&library, author, AUTHORED_RELATION).await;
    let files = children(&library, &work, WORK_FILE_RELATION).await;
    assert_eq!((authored.len(), files.len()), (2, 2));
    assert!(authored.contains(&old_authored[0]) && files.contains(&old_files[0]));
    assert!(files.iter().all(|edge| edge.child == file));
    assert!(authored.iter().all(|edge| edge.child == work));
    owner
        .storage(move |store| {
            Box::pin(async move {
                let jobs = JobStore::new(store);
                assert_eq!(
                    jobs.target(&job, &target)
                        .await
                        .unwrap()
                        .publication
                        .as_ref(),
                    Some(&receipt)
                );
                assert_eq!(
                    jobs.publication_object(&receipt.object.reference)
                        .await
                        .unwrap(),
                    Some(receipt.object)
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap(), final_state);
    let summary = json!({"interrupted":interrupted,"source_rows":result["tables"].as_object().unwrap().values().map(|v|v["selected"].as_u64().unwrap()).sum::<u64>(),"before_items":before.item_count,"before_edges":before.edge_count,"after_items":final_state.item_count,"after_edges":final_state.edge_count,"schema_added":1,"entities_created":3,"entities_bound":3,"edges_created":4,"ready_files":1,"replay_writes":0,"recovered_duplicates":u64::from(lost),"rejected_stale":u64::from(stale)});
    println!("candidate counts {summary}");
    if !interrupted {
        // Model the verified local fact supplied by the separate byte-adoption consumer.
        // The importer must neither set this fact nor bind future audits to its first value.
        let old_bytes = b"another revision";
        let hash = blake3::hash(old_bytes).to_hex().to_string();
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::FileHash {
                        value: hash.clone(),
                        prefix: false,
                    },
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        let id = page.entries[0].item.id.clone();
        let space = library.space();
        owner
            .storage(move |store| {
                Box::pin(async move {
                    use weft_storage::items::{LocalFileFact, LocalFileStatus};
                    assert!(
                        store
                            .item_local_file(&space, &id)
                            .await
                            .unwrap()
                            .is_none_or(|old| old.status == LocalFileStatus::Missing)
                    );
                    let fact = LocalFileFact {
                        hash,
                        size: old_bytes.len() as u64,
                        status: LocalFileStatus::Ready,
                        verified_bytes: old_bytes.len() as u64,
                    };
                    let (saved, changed) = store
                        .item_record_file_fact(&space, &id, &fact, false)
                        .await
                        .unwrap();
                    assert!(changed);
                    assert_eq!(saved.unwrap().status, LocalFileStatus::Ready);
                    Ok(())
                })
            })
            .await
            .unwrap();
        let ready_state = library.state().await.unwrap();
        for op in ["import", "audit", "reopen"] {
            let out = cli(&fixture, op, Some(&root), Some(&descriptor));
            passed(&out);
            assert_eq!(
                out["result"]["audit"]["candidate_baseline"]["ready_files"],
                1
            );
            assert_eq!(out["result"]["audit"]["ready_files_before"], 2);
            assert_eq!(out["result"]["audit"]["ready_files"], 2);
            assert_eq!(out["result"]["metrics"]["normal"]["apply_calls"], 0);
            assert_eq!(library.state().await.unwrap(), ready_state);
        }
        println!("candidate ready history 1 2 2");
        // A later, distinct File can have the same revision. Check the whole
        // state, including the conflicting File, before and after rejection.
        library
            .apply(
                "another-file".into(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "other".into(),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: "Distinct file".into(),
                    properties: Default::default(),
                    file: before_items[2].summary.file.clone(),
                }],
            )
            .await
            .unwrap();
        let competing = library.state().await.unwrap();
        assert_eq!(
            cli(&fixture, "import", Some(&root), Some(&descriptor))["operation"]["error"],
            "candidate_ambiguous_file_hash"
        );
        assert_eq!(library.state().await.unwrap(), competing);
    }
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL URL file and the metadata_import binary"]
async fn candidate_postgres_frozen_import_replay_reopen_and_conflicts() {
    let url_file = PathBuf::from(
        std::env::var_os("TROVE_METADATA_TEST_POSTGRES_URL_FILE")
            .expect("disposable database URL file required"),
    );
    let url = candidate::database_url(&url_file).unwrap();
    Owner::migrate(&url)
        .await
        .unwrap_or_else(|_| panic!("provision disposable fixture"));
    let file = ItemFile {
        hash: blake3::hash(BYTES).to_hex().to_string(),
        size: BYTES.len() as u64,
        media_type: "application/x-fixture".into(),
    };
    for stop in [Stop::None, Stop::Receipt, Stop::Apply] {
        exercise(&url_file, &url, stop, file.clone(), None).await;
    }
}

#[test]
fn candidate_url_requires_one_private_postgres_line() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("url");
    for ending in ["", "\n", "\r\n"] {
        private(
            &path,
            format!("postgres://localhost/test{ending}").as_bytes(),
        );
        assert_eq!(
            candidate::database_url(&path).unwrap(),
            "postgres://localhost/test"
        );
    }
    for invalid in [
        "sqlite:test",
        "postgres://localhost/test\nextra",
        "postgres://localhost/test\0",
    ] {
        private(&path, invalid.as_bytes());
        assert!(candidate::database_url(&path).is_err());
    }
    private(&path, b"postgresql://localhost/test");
    let link = temp.path().join("link");
    symlink(&path, &link).unwrap();
    assert!(candidate::database_url(&link).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(candidate::database_url(&path).is_err());
}

fn fixture_path(name: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var_os(name).expect("isolated fixture path required"));
    assert!(path.is_absolute());
    path
}

#[tokio::test]
#[ignore = "provisions a new isolated fixture from an explicitly supplied frozen file"]
async fn candidate_fixture_prepare() {
    prepare_fixture().await;
}

async fn prepare_fixture() {
    use std::os::unix::fs::DirBuilderExt;
    let dir = fixture_path("TROVE_METADATA_FIXTURE_DIR");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&dir)
        .expect("a fresh fixture directory is required");
    let bytes = fixture_path("TROVE_METADATA_FIXTURE_BYTES");
    let mut source = fs::File::open(bytes).unwrap();
    let mut hash = blake3::Hasher::new();
    let size = std::io::copy(&mut source, &mut hash).unwrap();
    let file = ItemFile {
        hash: hash.finalize().to_hex().to_string(),
        size,
        media_type: "application/octet-stream".into(),
    };
    let path = fixture_path("TROVE_METADATA_TEST_POSTGRES_URL_FILE");
    let url = candidate::database_url(&path).unwrap();
    Owner::migrate(&url)
        .await
        .unwrap_or_else(|_| panic!("isolated fixture database"));
    exercise(&path, &url, Stop::None, file, Some(&dir)).await;
}

#[tokio::test]
#[ignore = "reads a retained candidate fixture before or after its actual import"]
async fn candidate_fixture_verify() {
    let dir = fixture_path("TROVE_METADATA_FIXTURE_DIR");
    let phase = std::env::var("TROVE_METADATA_FIXTURE_PHASE").unwrap();
    assert!(matches!(phase.as_str(), "before" | "after"));
    let seed: Value = serde_json::from_slice(&fs::read(dir.join("seed.json")).unwrap()).unwrap();
    let field = |key: &str| seed[key].as_str().unwrap();
    let url =
        candidate::database_url(&fixture_path("TROVE_METADATA_TEST_POSTGRES_URL_FILE")).unwrap();
    let owner = Owner::open_existing(&url)
        .await
        .unwrap_or_else(|_| panic!("existing fixture database"));
    assert_eq!(owner.identity(), field("owner_id"));
    let library = Library::local(owner.clone(), field("workspace_id"));
    let before = library.state().await.unwrap();
    let wanted: PublicationReceipt = serde_json::from_value(seed["receipt"].clone()).unwrap();
    let key: JobKey = serde_json::from_value(seed["job_key"].clone()).unwrap();
    let target = field("target_key").to_owned();
    let receipt = owner
        .storage(move |store| {
            Box::pin(async move {
                let jobs = JobStore::new(store);
                let receipt = jobs
                    .target(&key, &target)
                    .await
                    .unwrap()
                    .publication
                    .unwrap();
                assert_eq!(
                    jobs.publication_object(&receipt.object.reference)
                        .await
                        .unwrap()
                        .as_ref(),
                    Some(&receipt.object)
                );
                Ok(receipt)
            })
        })
        .await
        .unwrap();
    assert_eq!(receipt, wanted);
    let item = library.get(receipt.object.item_id.clone()).await.unwrap();
    assert_eq!(item.summary.file, receipt.object.file);
    let file = item.summary.file.as_ref().unwrap();
    assert_eq!(item.summary.id, field("file_id"));
    assert_eq!(file.hash, field("hash"));
    assert_eq!(file.size, seed["size"].as_u64().unwrap());
    assert!(item.summary.alive);
    let subscription: SubscriptionItem =
        serde_json::from_value(seed["subscription"].clone()).unwrap();
    assert_eq!(
        library
            .catalog()
            .subscription(subscription.item_id.clone())
            .await
            .unwrap(),
        subscription
    );
    let work = field("work_id");
    let authored = children(&library, &subscription.item_id, AUTHORED_RELATION).await;
    let files = children(&library, work, WORK_FILE_RELATION).await;
    let count = if phase == "after" { 2 } else { 1 };
    assert_eq!((authored.len(), files.len()), (count, count));
    assert!(authored.iter().all(|edge| edge.child == work));
    assert!(files.iter().all(|edge| edge.child == item.summary.id));
    assert!(authored.contains(&serde_json::from_value(seed["authored_edge"].clone()).unwrap()));
    assert!(files.contains(&serde_json::from_value(seed["file_edge"].clone()).unwrap()));
    if phase == "after" {
        let legacy = source_records::resolve(&library, &item.properties)
            .await
            .unwrap();
        assert_eq!(legacy.table, "blobs");
        assert_eq!(legacy.key, serde_json::to_string(&[&file.hash]).unwrap());
        assert_eq!(legacy.source_id, field("source_id"));
    } else {
        assert!(!item.properties.contains_key(source_records::ROW_KEY));
    }
    assert_eq!(before, library.state().await.unwrap());
    let evidence = json!({"status":"passed","phase":phase,"workspace_id":field("workspace_id"),"file_id":item.summary.id,"hash":file.hash,"size":file.size,"job_command_id":field("job_command_id"),"publication_revision":receipt.object.revision,"source_version":receipt.object.source_version,"items":before.item_count,"edges":before.edge_count,"authored_edges":authored.len(),"work_file_edges":files.len(),"change_head":before.change_head});
    drop(library);
    owner.close().await.unwrap();
    private(
        &dir.join(format!("verify-{phase}.json")),
        &serde_json::to_vec(&evidence).unwrap(),
    );
}

#[path = "candidate_batch_tests.rs"]
mod batch_capacity;

#[path = "candidate_ready_tests.rs"]
mod ready_files;
