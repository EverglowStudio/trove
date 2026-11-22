//! Real-storage contracts. Registered as crate unit tests for private transaction seams.
//! SQLite and isolated PostgreSQL share the same scenario, not a mock connection.
use super::{entities::*, *};
use crate::api;
use uuid::Uuid;
use weft_storage::Store;

fn format() -> Format {
    Format {
        name: "contract.scan".into(),
        version: 1,
    }
}
fn descriptor() -> Descriptor {
    Descriptor {
        version: VERSION,
        provider: ProviderIdentity {
            provider_id: "scan-contract".into(),
            artifact: "v1".into(),
        },
        identity_format: format(),
        account_format: format(),
        capabilities: vec![CapabilitySpec::Scan {
            version: 1,
            mode: ScanMode::Incremental,
            formats: vec![format()],
        }],
    }
}
struct Db {
    root: tempfile::TempDir,
    platform: Store,
    store: ManagementStore,
    request: PrepareScan,
    owner: String,
    url: String,
}
impl Db {
    async fn open(database: Option<String>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let url =
            database.unwrap_or_else(|| format!("sqlite:{}", root.path().join("scan.db").display()));
        let platform = Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let source = Uuid::now_v7();
        let account = Uuid::now_v7();
        for value in [
            api::record::Value::Account(
                api::Account {
                    id: account.to_string(),
                    provider: "scan-contract".into(),
                    remote_id: account.to_string(),
                    label: "contract".into(),
                    enabled: true,
                    ..Default::default()
                }
                .into(),
            ),
            api::record::Value::Source(
                api::Source {
                    id: source.to_string(),
                    provider: "scan-contract".into(),
                    workspace_id: "contract-space".into(),
                    remote_id: "root".into(),
                    label: "contract".into(),
                    entry_name: "root".into(),
                    enabled: true,
                    execution_node_id: store.node_id.clone(),
                    ..Default::default()
                }
                .into(),
            ),
        ] {
            store
                .mutate(api::Mutation {
                    command_id: Uuid::now_v7().to_string(),
                    record: Some(api::Record {
                        value: Some(value),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        store
            .put_credential(
                &account.to_string(),
                0,
                b"{}".to_vec(),
                &::uuid::Uuid::now_v7().to_string(),
            )
            .await
            .unwrap();
        let binding = FrozenBinding {
            workspace_id: "contract-space".into(),
            node_id: store.node_id.clone(),
            provider: descriptor().provider,
            source: RecordRef {
                id: source,
                revision: 1,
            },
            account: RecordRef {
                id: account,
                revision: 1,
            },
            remote_account: None,
            credential_revision: 1,
            subscription: None,
            association: None,
            selection_digest: digest_bytes(b"all"),
            identity_format: format(),
            capability: Capability::Scan,
            capability_version: 1,
            state_format: format(),
        };
        let scope = binding_digest(&binding).unwrap();
        let request = PrepareScan {
            command_id: Uuid::now_v7(),
            scope_id: Uuid::now_v7(),
            execution: protocol::Execution {
                binding,
                source: StatePart::new(format(), scope, b"root".to_vec()).unwrap(),
                selection: StatePart::new(format(), scope, b"all".to_vec()).unwrap(),
            },
            heads: vec![
                HeadPin {
                    slot: 0,
                    scope_id: Uuid::now_v7(),
                    old_revision: 0,
                },
                HeadPin {
                    slot: 1,
                    scope_id: Uuid::now_v7(),
                    old_revision: 0,
                },
            ],
            max_file_bytes: 1024 * 1024,
            run_input: None,
        };
        Self {
            root,
            platform,
            store,
            request,
            owner: Uuid::now_v7().to_string(),
            url,
        }
    }
    async fn begin(&self) {
        self.store
            .begin_scan(&self.request, &descriptor(), &self.owner)
            .await
            .unwrap();
    }
    async fn input(&self) -> ScanStepRequest {
        self.store
            .scan_step_request(self.request.command_id, &self.owner)
            .await
            .unwrap()
    }
    async fn close(self) {
        drop(self.store);
        self.platform.close().await.unwrap();
        drop(self.root);
    }
}
fn response(input: &ScanStepRequest) -> ScanStepResponse {
    ScanStepResponse {
        run_id: input.run.run_id,
        binding_digest: input.run.binding_digest,
        step: input.step,
        previous_digest: input.previous_digest,
        page_part: None,
        seal_page: None,
        records: vec![],
        decisions: vec![],
        candidate_entries: vec![],
        candidate_headers: vec![],
        continuation: None,
        next: ScanNext::Continue,
    }
}
fn row(input: &ScanStepRequest, ordinal: u64, bytes: usize) -> RecordRow {
    RecordRow {
        ordinal,
        page: PageKey {
            lane: "forward".into(),
            number: 0,
        },
        position: ordinal as u32,
        source_key: format!("object-{ordinal}"),
        source_version: "observed-v1".into(),
        metadata: StatePart::new(format(), run_scope(&input.run).unwrap(), vec![1; bytes]).unwrap(),
    }
}
fn seal(rows: &[RecordRow]) -> PageSeal {
    let key = rows.first().map(|r| r.page.clone()).unwrap_or(PageKey {
        lane: "forward".into(),
        number: 0,
    });
    let mut fold = PageDigest::new(key, 0).unwrap();
    for row in rows {
        fold.push_record(row).unwrap();
    }
    fold.seal().unwrap()
}
fn prepared(
    records: &[RecordRow],
    decisions: &[Decision],
    candidates: Vec<CandidateSeal>,
) -> ScanNext {
    let mut fold = PreparedDigest::new().unwrap();
    for (r, d) in records.iter().zip(decisions) {
        fold.push(r, d).unwrap();
    }
    ScanNext::Prepared {
        seal: PreparedSeal {
            page_count: 1,
            record_count: records.len() as u64,
            records_and_decisions_digest: fold.finish().unwrap(),
            candidates,
        },
    }
}
async fn prepare_empty(db: &Db, candidate: bool) {
    let input = db.input().await;
    let mut output = response(&input);
    output.seal_page = Some(seal(&[]));
    let candidates = if candidate {
        vec![
            CandidateDigest::new(0)
                .unwrap()
                .seal(
                    StatePart::new(
                        format(),
                        head_scope(&db.request.heads[0]).unwrap(),
                        b"head".to_vec(),
                    )
                    .unwrap(),
                )
                .unwrap(),
        ]
    } else {
        vec![]
    };
    output.next = prepared(&[], &[], candidates);
    assert_eq!(
        db.store
            .accept_scan_step(&db.owner, &input, &output)
            .await
            .unwrap()
            .state,
        ScanState::Prepared
    );
}

#[tokio::test]
async fn sqlite_atomic_step_immutable_page_and_exact_replay() {
    let db = Db::open(None).await;
    db.begin().await;
    let input = db.input().await;
    let mut output = response(&input);
    output.records = vec![row(&input, 0, 16)];
    output.seal_page = Some(seal(&output.records));
    let accepted = db
        .store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    assert_eq!(
        db.store
            .accept_scan_step(&db.owner, &input, &output)
            .await
            .unwrap(),
        accepted
    );
    let mut changed = output.clone();
    changed.records[0].source_version = "changed".into();
    assert!(matches!(
        db.store.accept_scan_step(&db.owner, &input, &changed).await,
        Err(Error::Conflict)
    ));
    let next = db.input().await;
    let mut bad = response(&next);
    bad.records = vec![row(&next, 1, 16)];
    assert!(
        db.store
            .accept_scan_step(&db.owner, &next, &bad)
            .await
            .is_err()
    );
    assert_eq!(
        db.store.scan(db.request.command_id).await.unwrap().records,
        1
    );
    let stored = record::Entity::find_by_id((db.request.command_id.to_string(), 0))
        .one(&db.store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        decode::<RecordRow>(&stored.observation).unwrap(),
        output.records[0]
    );
    db.close().await;
}

#[tokio::test]
async fn sqlite_pending_read_is_exact_next_step_and_record_digest_is_full_row() {
    let db = Db::open(None).await;
    db.begin().await;
    let input = db.input().await;
    let mut output = response(&input);
    output.records = vec![row(&input, 0, 16)];
    output.seal_page = Some(seal(&output.records));
    output.next = ScanNext::ReadEvidence {
        request: EvidenceRequest {
            run_id: input.run.run_id,
            binding_digest: input.run.binding_digest,
            pending_step: input.step,
            read: EvidenceRead::RunRecord {
                read: RecordRead::OnPage {
                    page: output.records[0].page.clone(),
                    after: None,
                    limit: 128,
                },
            },
        },
    };
    db.store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    let next = db.input().await;
    assert_eq!(
        next.evidence.as_ref().unwrap().request.pending_step + 1,
        next.step
    );
    let decision = Decision {
        record: 0,
        outcome: PreparedOutcome::MetadataOnly {
            evidence: EvidenceRef::Record {
                ordinal: 0,
                digest: protocol::digest(&output.records[0]).unwrap(),
            },
        },
    };
    let mut finish = response(&next);
    finish.decisions = vec![decision.clone()];
    finish.next = prepared(&output.records, &[decision], vec![]);
    let mut unsolicited = next.clone();
    unsolicited.evidence = None;
    assert!(
        db.store
            .accept_scan_step(&db.owner, &unsolicited, &finish)
            .await
            .is_err()
    );
    let mut wrong = finish.clone();
    let PreparedOutcome::MetadataOnly {
        evidence: EvidenceRef::Record { digest, .. },
    } = &mut wrong.decisions[0].outcome
    else {
        unreachable!()
    };
    *digest = output.records[0].metadata.digest;
    assert!(
        db.store
            .accept_scan_step(&db.owner, &next, &wrong)
            .await
            .is_err()
    );
    assert_eq!(
        db.store
            .accept_scan_step(&db.owner, &next, &finish)
            .await
            .unwrap()
            .state,
        ScanState::Prepared
    );
    assert!(
        record::Entity::find_by_id((db.request.command_id.to_string(), 0))
            .one(&db.store.connection)
            .await
            .unwrap()
            .unwrap()
            .job_request
            .is_none()
    );
    let publication = db
        .store
        .scan_publication(db.request.command_id, 0)
        .await
        .unwrap();
    assert_eq!(publication.scan.state, ScanState::Prepared);
    assert!(publication.request.is_none());
    assert!(publication.request_digest.is_none());
    assert!(!publication.submission_recorded);
    assert!(publication.job.is_none());
    assert!(publication.targets.is_none());
    db.close().await;
}

async fn prepare_publication_query(db: &Db) -> record::Model {
    let input = db.input().await;
    let observed = row(&input, 0, 8);
    let mut output = response(&input);
    output.records = vec![observed.clone()];
    output.seal_page = Some(seal(&output.records));
    output.decisions = vec![Decision {
        record: 0,
        outcome: PreparedOutcome::Publish {
            target: weft_plugin_sdk::Target {
                id: observed.source_key.clone(),
                display_name: "root".into(),
                directory: true,
                ..Default::default()
            },
        },
    }];
    output.next = prepared(&[observed], &output.decisions, vec![]);
    db.store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    record::Entity::find_by_id((db.request.command_id.to_string(), 0))
        .one(&db.store.connection)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn sqlite_scan_publication_unsubmitted_absence_and_broken_references() {
    let db = Db::open(None).await;
    db.begin().await;
    let original = prepare_publication_query(&db).await;
    let id = db.request.command_id;
    let request: weft_storage::jobs::SubmitJob =
        decode(original.job_request.as_deref().unwrap()).unwrap();
    let before = load_run(&db.store.connection, &id.to_string())
        .await
        .unwrap();
    let publication = db.store.scan_publication(id, 0).await.unwrap();
    assert_eq!(publication.request.as_ref(), Some(&request));
    assert_eq!(publication.request_digest, original.job_request_digest);
    assert_eq!(publication.record_ordinal, 0);
    assert!(!publication.submission_recorded);
    assert!(publication.job.is_none());
    assert!(publication.targets.is_none());
    assert_ne!(request.key.command_id, id.to_string());
    assert!(matches!(
        db.store.scan_publication(Uuid::now_v7(), 0).await,
        Err(Error::NotFound)
    ));
    for ordinal in [1, u64::MAX] {
        assert!(matches!(
            db.store.scan_publication(id, ordinal).await,
            Err(Error::NotFound)
        ));
    }

    // Historical inspection must survive both source and credential revisions.
    let mut source = db
        .store
        .get(api::Key {
            kind: "source".into(),
            id: db.request.execution.binding.source.id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let Some(api::record::Value::Source(value)) = &mut source.value else {
        unreachable!()
    };
    value.label = "updated after prepare".into();
    db.store
        .mutate(api::Mutation {
            command_id: Uuid::now_v7().to_string(),
            expected_revision: 1,
            record: Some(source).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    db.store
        .put_credential(
            &db.request.execution.binding.account.id.to_string(),
            1,
            br#"{"updated":true}"#.to_vec(),
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    assert_eq!(db.store.scan_publication(id, 0).await.unwrap(), publication);
    assert_eq!(
        load_run(&db.store.connection, &id.to_string())
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        record::Entity::find_by_id((id.to_string(), 0))
            .one(&db.store.connection)
            .await
            .unwrap()
            .unwrap(),
        original
    );

    for variant in 0..5 {
        let mut bad = original.clone().into_active_model();
        match variant {
            0 => bad.job_submitted = Set(true),
            1 => bad.job_command_id = Set(Some(Uuid::now_v7().to_string())),
            2 => bad.job_request_digest = Set(Some("0".repeat(64))),
            3 => bad.job_request = Set(None),
            4 => bad.decision_kind = Set(Some("metadata_only".into())),
            _ => unreachable!(),
        }
        bad.update(&db.store.connection).await.unwrap();
        assert!(matches!(
            db.store.scan_publication(id, 0).await,
            Err(Error::Schema)
        ));
        original
            .clone()
            .into_active_model()
            .reset_all()
            .update(&db.store.connection)
            .await
            .unwrap();
    }

    // A missing Job with either retained outcome or target proof is corrupt,
    // even before the acceptance marker. Only existence keys need to be read.
    outcome::ActiveModel {
        scan_id: Set(id.to_string()),
        ordinal: Set(0),
        kind: Set("published".into()),
        job_command_id: Set(Some(request.key.command_id.clone())),
        request_digest: Set(original.job_request_digest.clone()),
        target_key: Set(None),
        digest: Set(String::new()),
        proof: Set(vec![]),
    }
    .insert(&db.store.connection)
    .await
    .unwrap();
    assert!(matches!(
        db.store.scan_publication(id, 0).await,
        Err(Error::Schema)
    ));
    outcome::Entity::delete_by_id((id.to_string(), 0))
        .exec(&db.store.connection)
        .await
        .unwrap();
    target_proof::ActiveModel {
        scan_id: Set(id.to_string()),
        ordinal: Set(0),
        target_key: Set("proof".into()),
        job_command_id: Set(request.key.command_id),
        digest: Set(String::new()),
        proof: Set(vec![]),
    }
    .insert(&db.store.connection)
    .await
    .unwrap();
    assert!(matches!(
        db.store.scan_publication(id, 0).await,
        Err(Error::Schema)
    ));
    target_proof::Entity::delete_by_id((id.to_string(), 0, "proof".to_owned()))
        .exec(&db.store.connection)
        .await
        .unwrap();

    for details in ["archiving", "archived"] {
        let mut unavailable = before.clone().into_active_model();
        unavailable.details = Set(details.into());
        unavailable.update(&db.store.connection).await.unwrap();
        assert!(matches!(
            db.store.scan_publication(id, 0).await,
            Err(Error::Invalid("scan details are archiving or archived"))
        ));
    }
    before
        .into_active_model()
        .reset_all()
        .update(&db.store.connection)
        .await
        .unwrap();
    assert_eq!(db.store.scan_publication(id, 0).await.unwrap(), publication);
    db.close().await;
}

#[tokio::test]
async fn sqlite_scan_publication_marker_window_and_failed_full_are_read_only() {
    use weft_storage::jobs::{FailureKind, JobFailure, JobRecord, JobState, JobStore, SubmitJob};
    let db = Db::open(None).await;
    db.begin().await;
    let original = prepare_publication_query(&db).await;
    let id = db.request.command_id;
    db.store
        .begin_scan_publication(id, &db.owner)
        .await
        .unwrap();
    let request: SubmitJob = decode(original.job_request.as_deref().unwrap()).unwrap();
    let jobs = JobStore::new(&db.platform);
    let accepted = jobs.submit(request.clone()).await.unwrap();
    let before = db.store.scan(id).await.unwrap();
    let publication = db.store.scan_publication(id, 0).await.unwrap();
    assert!(!publication.submission_recorded);
    assert_eq!(publication.job, Some(accepted.clone()));
    assert_eq!(publication.scan, before);
    assert_eq!(jobs.query(&request.key).await.unwrap(), accepted);

    let claim = jobs
        .claim(&request.key, &db.store.node_id, "publication-query", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(&claim, request.expected_root.clone().unwrap())
        .await
        .unwrap();
    let failure = JobFailure {
        kind: FailureKind::Capacity,
        operation: "record_page".into(),
        detail: "job.capacity".into(),
    };
    let failed = jobs.fail(&claim, failure.clone()).await.unwrap();
    let mut marked = original.into_active_model();
    marked.job_submitted = Set(true);
    let recorded = marked.update(&db.store.connection).await.unwrap();
    let publication = db.store.scan_publication(id, 0).await.unwrap();
    assert!(publication.submission_recorded);
    assert_eq!(publication.scan, before);
    assert_eq!(publication.request.as_ref(), Some(&request));
    assert_eq!(
        publication.job,
        Some(JobRecord::Full(Box::new(failed.clone())))
    );
    assert_eq!(failed.state, JobState::Failed);
    assert_eq!(failed.failure, Some(failure));
    assert!(publication.targets.is_none());
    assert!(encode(&publication).is_ok());
    assert_eq!(
        jobs.query(&request.key).await.unwrap(),
        publication.job.unwrap()
    );
    assert_eq!(
        jobs.target(&request.key, &target.key).await.unwrap(),
        target
    );
    assert_eq!(db.store.scan(id).await.unwrap(), before);
    assert_eq!(
        record::Entity::find_by_id((id.to_string(), 0))
            .one(&db.store.connection)
            .await
            .unwrap()
            .unwrap(),
        recorded
    );
    assert_eq!(
        db.store
            .checkpoint(db.request.heads[0].scope_id)
            .await
            .unwrap()
            .revision,
        0
    );

    // A different frozen request may not borrow the actual job's result.
    let mut changed = request;
    changed.name = "different request".into();
    let mut bad = recorded.into_active_model();
    bad.job_request = Set(Some(encode(&changed).unwrap()));
    bad.job_request_digest = Set(Some(changed.digest().unwrap()));
    bad.update(&db.store.connection).await.unwrap();
    assert!(matches!(
        db.store.scan_publication(id, 0).await,
        Err(Error::Schema)
    ));
    db.close().await;
}

#[test]
fn scan_publication_target_page_uses_original_bounds() {
    for (after, limit) in [
        (String::new(), 0),
        (String::new(), 129),
        ("a".repeat(65), 128),
        ("\0".into(), 1),
    ] {
        assert!(
            ScanPublicationTargetPage { after, limit }
                .validate()
                .is_err()
        );
    }
    assert!(
        ScanPublicationTargetPage {
            after: "a".repeat(64),
            limit: 128
        }
        .validate()
        .is_ok()
    );
    assert!(
        ScanPublicationTargetPage::try_from(api::ScanPublicationTargetPage {
            limit: u32::MAX,
            ..Default::default()
        })
        .is_err()
    );
}

#[tokio::test]
async fn sqlite_observation_version_does_not_replace_later_publish_pin() {
    let db = Db::open(None).await;
    db.begin().await;
    let input = db.input().await;
    let observed = row(&input, 0, 8);
    let mut output = response(&input);
    output.records = vec![observed.clone()];
    output.seal_page = Some(seal(&output.records));
    db.store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    let input = db.input().await;
    let mut output = response(&input);
    let target = weft_plugin_sdk::Target {
        id: observed.source_key.clone(),
        display_name: "post".into(),
        directory: true,
        version: String::new(),
        ..Default::default()
    };
    output.decisions = vec![Decision {
        record: 0,
        outcome: PreparedOutcome::Publish { target },
    }];
    output.next = prepared(std::slice::from_ref(&observed), &output.decisions, vec![]);
    let mut wrong = output.clone();
    let PreparedOutcome::Publish { target } = &mut wrong.decisions[0].outcome else {
        unreachable!()
    };
    target.id = "other".into();
    assert!(
        db.store
            .accept_scan_step(&db.owner, &input, &wrong)
            .await
            .is_err()
    );
    db.store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    let stored = record::Entity::find_by_id((db.request.command_id.to_string(), 0))
        .one(&db.store.connection)
        .await
        .unwrap()
        .unwrap();
    let job: weft_storage::jobs::SubmitJob =
        decode(stored.job_request.as_deref().unwrap()).unwrap();
    assert!(job.expected_root.unwrap().version.is_empty());
    assert_eq!(decode::<RecordRow>(&stored.observation).unwrap(), observed);
    assert!(matches!(
        weft_storage::jobs::JobStore::new(&db.platform)
            .query(&weft_storage::jobs::JobKey {
                namespace: "trove".into(),
                command_id: stored.job_command_id.unwrap()
            })
            .await,
        Err(weft_storage::jobs::JobError::NotFound)
    ));
    db.close().await;
}

async fn head_subset_contract(database: Option<String>) {
    let db = Db::open(database).await;
    db.begin().await;
    prepare_empty(&db, true).await;
    let mut second = db.request.clone();
    second.command_id = Uuid::now_v7();
    let owner = Uuid::now_v7().to_string();
    db.store
        .begin_scan(&second, &descriptor(), &owner)
        .await
        .unwrap();
    let input = db
        .store
        .scan_step_request(second.command_id, &owner)
        .await
        .unwrap();
    let mut out = response(&input);
    out.seal_page = Some(seal(&[]));
    out.next = prepared(&[], &[], vec![]);
    db.store
        .accept_scan_step(&owner, &input, &out)
        .await
        .unwrap();
    db.store
        .begin_scan_publication(db.request.command_id, &db.owner)
        .await
        .unwrap();
    let committed = db
        .store
        .commit_scan_heads(db.request.command_id, &db.owner)
        .await
        .unwrap();
    assert_eq!(
        committed
            .committed_heads
            .iter()
            .map(|h| h.revision)
            .collect::<Vec<_>>(),
        vec![1, 0]
    );
    assert!(matches!(
        db.store
            .begin_scan_publication(second.command_id, &owner)
            .await,
        Err(Error::Conflict)
    ));
    let untouched = db
        .store
        .checkpoint(db.request.heads[1].scope_id)
        .await
        .unwrap();
    assert_eq!(untouched.revision, 0);
    assert!(untouched.header.is_none());
    db.store
        .archive_scan_details(db.request.command_id)
        .await
        .unwrap();
    assert_eq!(
        db.store
            .checkpoint(db.request.heads[0].scope_id)
            .await
            .unwrap()
            .revision,
        1
    );
    let replay = db
        .store
        .begin_scan(&db.request, &descriptor(), &db.owner)
        .await
        .unwrap();
    assert_eq!(replay.details, ScanDetails::Archived);
    assert_eq!(replay.request_digest, committed.request_digest);
    assert_eq!(replay.committed_heads, committed.committed_heads);
    check_offline(&db.store.connection).await.unwrap();
    db.close().await;
}
#[tokio::test]
async fn sqlite_subset_and_empty_preserve_all_old_head_cas_and_archive_idempotence() {
    head_subset_contract(None).await;
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a new isolated PostgreSQL database from the central queue"]
async fn postgres_subset_and_empty_preserve_all_old_head_cas_and_archive_idempotence() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated database URL");
    Store::migrate(&url).await.unwrap();
    head_subset_contract(Some(url)).await;
}

#[tokio::test]
async fn sqlite_credential_aba_and_foreign_owner_are_rejected() {
    let db = Db::open(None).await;
    db.begin().await;
    assert!(check_offline(&db.store.connection).await.is_err());
    assert!(
        check_recoverable(&db.store.connection, "owner-other")
            .await
            .is_err()
    );
    check_recoverable(&db.store.connection, &db.store.node_id)
        .await
        .unwrap();
    let account = db.request.execution.binding.account.id.to_string();
    db.store
        .delete_credential(&account, 1, &::uuid::Uuid::now_v7().to_string())
        .await
        .unwrap();
    db.store
        .restore_credential(
            &account,
            2,
            b"{}".to_vec(),
            &::uuid::Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    assert!(matches!(
        db.store
            .scan_step_request(db.request.command_id, &db.owner)
            .await,
        Err(Error::Conflict)
    ));
    let tx = db.store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    assert_eq!(
        recover_in_transaction(&tx, &db.store.node_id)
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
    assert_eq!(
        db.store.scan(db.request.command_id).await.unwrap().state,
        ScanState::Interrupted
    );
    check_offline(&db.store.connection).await.unwrap();
    db.close().await;
}

#[tokio::test]
async fn sqlite_publishing_recovery_retains_original_intent_and_requires_explicit_commit() {
    let mut db = Db::open(None).await;
    set_run_input(&mut db.request, b"upper-100".to_vec());
    db.begin().await;
    let input = db.input().await;
    let observed = row(&input, 0, 8);
    let mut output = response(&input);
    output.records = vec![observed.clone()];
    output.seal_page = Some(seal(&output.records));
    output.decisions = vec![Decision {
        record: 0,
        outcome: PreparedOutcome::Publish {
            target: weft_plugin_sdk::Target {
                id: observed.source_key.clone(),
                display_name: "root".into(),
                directory: true,
                ..Default::default()
            },
        },
    }];
    output.next = prepared(&[observed], &output.decisions, vec![]);
    db.store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    let before_intent = record::Entity::find_by_id((db.request.command_id.to_string(), 0))
        .one(&db.store.connection)
        .await
        .unwrap()
        .unwrap();
    assert!(before_intent.job_request.is_some());
    assert!(!before_intent.job_submitted);
    db.store
        .begin_scan_publication(db.request.command_id, &db.owner)
        .await
        .unwrap();
    let before = load_run(&db.store.connection, &db.request.command_id.to_string())
        .await
        .unwrap();
    let tx = db.store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    assert_eq!(
        recover_in_transaction(&tx, &db.store.node_id)
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
    let after = load_run(&db.store.connection, &db.request.command_id.to_string())
        .await
        .unwrap();
    assert_eq!(after.state, "prepared");
    assert_eq!(after.request, before.request);
    assert_eq!(after.previous_digest, before.previous_digest);
    assert_eq!(after.outcomes, before.outcomes);
    assert!(after.owner.is_none());
    assert_eq!(after.prepared_seal, before.prepared_seal);
    assert_eq!(
        record::Entity::find_by_id((db.request.command_id.to_string(), 0))
            .one(&db.store.connection)
            .await
            .unwrap()
            .unwrap(),
        before_intent
    );
    check_offline(&db.store.connection).await.unwrap();
    // NotFound is legitimate for an unsubmitted plan. A retained acceptance
    // marker makes the missing original job a broken reference, not a retry.
    let tx = db.store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let mut accepted = before_intent.into_active_model();
    accepted.job_submitted = Set(true);
    accepted.update(&tx).await.unwrap();
    assert!(matches!(
        check_recoverable(&tx, &db.store.node_id).await,
        Err(Error::Schema)
    ));
    tx.rollback().await.unwrap();
    assert_eq!(
        db.store
            .checkpoint(db.request.heads[0].scope_id)
            .await
            .unwrap()
            .revision,
        0
    );
    db.close().await;
}

#[tokio::test]
async fn sqlite_oldhead_revision_and_material_share_locked_transaction() {
    let db = Db::open(None).await;
    db.begin().await;
    prepare_empty(&db, true).await;
    db.store
        .begin_scan_publication(db.request.command_id, &db.owner)
        .await
        .unwrap();
    db.store
        .commit_scan_heads(db.request.command_id, &db.owner)
        .await
        .unwrap();
    let second = Store::open(&db.url).await.unwrap();
    let reader = ManagementStore::open(&second).await.unwrap();
    let tx = db.store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let mut read = Box::pin(reader.checkpoint_entries(
        HeadPin {
            old_revision: 1,
            ..db.request.heads[0].clone()
        },
        StateRead::Header,
    ));
    assert!(futures::poll!(read.as_mut()).is_pending());
    head::Entity::update_many()
        .col_expr(head::Column::Revision, Expr::val(2_i64))
        .filter(head::Column::ScopeId.eq(db.request.heads[0].scope_id.to_string()))
        .exec(&tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(matches!(read.await, Err(Error::Conflict)));
    drop(reader);
    second.close().await.unwrap();
    db.close().await;
}

#[tokio::test]
async fn sqlite_evidence_pages_apply_byte_and_row_bounds_without_losing_occurrences() {
    let mut db = Db::open(None).await;
    set_run_input(&mut db.request, vec![1; MAX_STATE_BYTES]);
    db.begin().await;
    let mut rows = vec![];
    for ordinal in 0..8 {
        let input = db.input().await;
        let mut out = response(&input);
        let mut r = row(&input, ordinal, MAX_STATE_BYTES);
        r.source_key = "same-object".into();
        rows.push(r.clone());
        out.records = vec![r];
        if ordinal == 7 {
            out.seal_page = Some(seal(&rows));
        }
        db.store
            .accept_scan_step(&db.owner, &input, &out)
            .await
            .unwrap();
    }
    let input = db.input().await;
    let mut out = response(&input);
    out.next = ScanNext::ReadEvidence {
        request: EvidenceRequest {
            run_id: input.run.run_id,
            binding_digest: input.run.binding_digest,
            pending_step: input.step,
            read: EvidenceRead::RunRecord {
                read: RecordRead::SourceKey {
                    key: "same-object".into(),
                    after: None,
                    limit: 128,
                },
            },
        },
    };
    db.store
        .accept_scan_step(&db.owner, &input, &out)
        .await
        .unwrap();
    let input = db.input().await;
    assert_eq!(input.run_input, db.request.run_input);
    assert!(protocol::encode_bounded(&Request::ScanStep(input.clone()), MAX_PAYLOAD_BYTES).is_ok());
    let EvidenceResult::Page {
        rows: first,
        end: PageEnd::More { after },
    } = input.evidence.unwrap().result
    else {
        panic!("must produce a byte-limited continuation")
    };
    assert!(!first.is_empty());
    assert!(first.len() < 8);
    assert_eq!(after as usize + 1, first.len());
    assert_eq!(
        db.store.scan(db.request.command_id).await.unwrap().records,
        8
    );
    db.close().await;
}

#[tokio::test]
async fn sqlite_candidate_sets_page_by_key_and_rollback_duplicate_identity() {
    let db = Db::open(None).await;
    db.begin().await;
    for ordinal in 0..129 {
        let input = db.input().await;
        let mut out = response(&input);
        out.candidate_entries = vec![StateEntry {
            head: 0,
            set: "ties".into(),
            ordinal,
            key: format!("id-{ordinal:04}"),
            value: StatePart::new(
                format(),
                head_scope(&db.request.heads[0]).unwrap(),
                vec![ordinal as u8],
            )
            .unwrap(),
        }];
        db.store
            .accept_scan_step(&db.owner, &input, &out)
            .await
            .unwrap();
    }
    let input = db.input().await;
    let mut duplicate = response(&input);
    duplicate.candidate_entries = vec![StateEntry {
        head: 0,
        set: "ties".into(),
        ordinal: 129,
        key: "id-0000".into(),
        value: StatePart::new(format(), head_scope(&db.request.heads[0]).unwrap(), vec![0])
            .unwrap(),
    }];
    assert!(matches!(
        db.store
            .accept_scan_step(&db.owner, &input, &duplicate)
            .await,
        Err(Error::Conflict)
    ));
    let mut out = response(&input);
    out.next = ScanNext::ReadEvidence {
        request: EvidenceRequest {
            run_id: input.run.run_id,
            binding_digest: input.run.binding_digest,
            pending_step: input.step,
            read: EvidenceRead::RunRecord {
                read: RecordRead::Candidate {
                    head: 0,
                    read: StateRead::KeysetPage {
                        set: "ties".into(),
                        after: None,
                        limit: 128,
                    },
                },
            },
        },
    };
    db.store
        .accept_scan_step(&db.owner, &input, &out)
        .await
        .unwrap();
    let next = db.input().await;
    let EvidenceResult::Page {
        rows,
        end: PageEnd::More { after },
    } = next.evidence.unwrap().result
    else {
        panic!("explicit More required")
    };
    assert_eq!(rows.len(), 128);
    assert_eq!(after, 127);
    db.store
        .release_scan(&db.request.command_id.to_string(), &db.owner, false)
        .await
        .unwrap();
    let before = db.store.scan(db.request.command_id).await.unwrap();
    let archived = db
        .store
        .archive_scan_details(db.request.command_id)
        .await
        .unwrap();
    assert_eq!(archived.state, ScanState::Interrupted);
    assert_eq!(archived.details, ScanDetails::Archived);
    assert_eq!(archived.request_digest, before.request_digest);
    assert!(
        state_set::Entity::find()
            .all(&db.store.connection)
            .await
            .unwrap()
            .is_empty()
    );
    check_offline(&db.store.connection).await.unwrap();
    db.close().await;
}

fn set_run_input(request: &mut PrepareScan, bytes: Vec<u8>) {
    let pin = RunPin {
        run_id: request.command_id,
        binding_digest: binding_digest(&request.execution.binding).unwrap(),
        heads: request.heads.clone(),
    };
    request.run_input = Some(StatePart::new(format(), run_scope(&pin).unwrap(), bytes).unwrap());
}

async fn frozen_run_input_contract(database: Option<String>) {
    let mut db = Db::open(database).await;
    set_run_input(&mut db.request, b"upper-100".to_vec());
    db.begin().await;
    let before = db.store.scan(db.request.command_id).await.unwrap();
    assert_eq!(before.request_digest, digest(&db.request).unwrap());
    let mut changed = db.request.clone();
    set_run_input(&mut changed, b"upper-101".to_vec());
    assert_eq!(
        ScopeIdentity::from_execution(&changed.execution),
        ScopeIdentity::from_execution(&db.request.execution)
    );
    assert_eq!(
        publication_scope(&changed.execution).unwrap(),
        publication_scope(&db.request.execution).unwrap()
    );
    assert!(matches!(
        db.store
            .begin_scan(&changed, &descriptor(), &db.owner)
            .await,
        Err(Error::Conflict)
    ));
    let mut another_run = db.request.clone();
    another_run.command_id = Uuid::now_v7();
    assert!(
        db.store
            .begin_scan(&another_run, &descriptor(), &db.owner)
            .await
            .is_err()
    );
    let input = db.input().await;
    assert_eq!(input.run_input, db.request.run_input);
    let mut output = response(&input);
    output.next = ScanNext::ReadEvidence {
        request: EvidenceRequest {
            run_id: input.run.run_id,
            binding_digest: input.run.binding_digest,
            pending_step: input.step,
            read: EvidenceRead::OldCheckpoint {
                head: input.run.heads[0].clone(),
                read: StateRead::Header,
            },
        },
    };
    let accepted = db
        .store
        .accept_scan_step(&db.owner, &input, &output)
        .await
        .unwrap();
    assert_eq!(
        db.store
            .accept_scan_step(&db.owner, &input, &output)
            .await
            .unwrap(),
        accepted
    );
    let mut replay = input.clone();
    replay.run_input = changed.run_input.clone();
    assert!(matches!(
        db.store.accept_scan_step(&db.owner, &replay, &output).await,
        Err(Error::Conflict)
    ));
    let next = db.input().await;
    assert_eq!(next.run_input, db.request.run_input);
    assert!(matches!(
        next.evidence.as_ref().unwrap().result,
        EvidenceResult::Missing
    ));
    for replacement in [None, changed.run_input.clone()] {
        let mut swapped = next.clone();
        swapped.run_input = replacement;
        assert!(matches!(
            db.store
                .accept_scan_step(&db.owner, &swapped, &response(&swapped))
                .await,
            Err(Error::Evidence(_))
        ));
    }
    assert_eq!(
        db.store.scan(db.request.command_id).await.unwrap(),
        accepted
    );
    let frozen = load_run(&db.store.connection, &db.request.command_id.to_string())
        .await
        .unwrap();
    let tx = db.store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    assert_eq!(
        recover_in_transaction(&tx, &db.store.node_id)
            .await
            .unwrap(),
        1
    );
    tx.commit().await.unwrap();
    let recovered = load_run(&db.store.connection, &db.request.command_id.to_string())
        .await
        .unwrap();
    assert_eq!(recovered.state, "interrupted");
    assert_eq!(recovered.request, frozen.request);
    assert_eq!(recovered.request_digest, frozen.request_digest);
    assert!(recovered.owner.is_none());
    check_offline(&db.store.connection).await.unwrap();
    let cancelled = db
        .store
        .cancel_idle_scan(db.request.command_id)
        .await
        .unwrap();
    assert_eq!(cancelled.state, ScanState::Cancelled);
    assert_eq!(cancelled.request_digest, before.request_digest);
    for pin in &db.request.heads {
        let checkpoint = db.store.checkpoint(pin.scope_id).await.unwrap();
        assert_eq!(checkpoint.revision, 0);
        assert!(checkpoint.header.is_none());
    }
    check_offline(&db.store.connection).await.unwrap();
    let reopened = ManagementStore::open(&db.platform).await.unwrap();
    assert_eq!(
        reopened.scan(db.request.command_id).await.unwrap(),
        cancelled
    );
    assert_eq!(
        reopened
            .begin_scan(&db.request, &descriptor(), &db.owner)
            .await
            .unwrap(),
        cancelled
    );
    drop(reopened);

    // Old JSON and a structurally invalid part must fail offline even when the
    // row's command digest is recomputed. Never repair or backfill the blob.
    for variant in 0..4 {
        let mut bad = db.request.clone();
        match variant {
            1 => bad.run_input.as_mut().unwrap().scope = Digest::default(),
            2 => bad.run_input.as_mut().unwrap().format.name = "undeclared".into(),
            3 => bad.run_input.as_mut().unwrap().bytes.push(1),
            _ => (),
        }
        let mut json = serde_json::to_value(&bad).unwrap();
        if variant == 0 {
            json.as_object_mut().unwrap().remove("run_input");
        }
        let bytes = serde_json::to_vec(&json).unwrap();
        let tx = db.store.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        let mut active = load_run(&tx, &db.request.command_id.to_string())
            .await
            .unwrap()
            .into_active_model();
        active.request = Set(bytes.clone());
        active.request_digest = Set(digest(&bad).unwrap());
        active.update(&tx).await.unwrap();
        assert!(check_offline(&tx).await.is_err());
        assert_eq!(
            load_run(&tx, &db.request.command_id.to_string())
                .await
                .unwrap()
                .request,
            bytes
        );
        tx.rollback().await.unwrap();
    }
    check_offline(&db.store.connection).await.unwrap();
    db.close().await;
}

#[tokio::test]
async fn sqlite_run_input_freeze_recovery_cancel_and_strict_offline_contract() {
    frozen_run_input_contract(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a new isolated PostgreSQL database from the central queue"]
async fn postgres_run_input_freeze_recovery_cancel_and_strict_offline_contract() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated database URL");
    Store::migrate(&url).await.unwrap();
    frozen_run_input_contract(Some(url)).await;
}

#[tokio::test]
async fn prepare_run_input_required_nullable_and_connect_binary_json_projection() {
    use buffa::Message;
    let mut db = Db::open(None).await;
    for present in [false, true] {
        if present {
            set_run_input(&mut db.request, b"upper-100".to_vec());
        }
        let json = serde_json::to_value(&db.request).unwrap();
        assert_eq!(json["run_input"].is_null(), !present);
        assert_eq!(
            serde_json::from_value::<PrepareScan>(json.clone()).unwrap(),
            db.request
        );
        for missing in [true, false] {
            let mut bad = json.clone();
            if missing {
                bad.as_object_mut().unwrap().remove("run_input");
            } else {
                bad["unknown"] = serde_json::json!(true);
            }
            assert!(serde_json::from_value::<PrepareScan>(bad).is_err());
        }
        let wire = api::ScanPrepare {
            command_id: db.request.command_id.to_string(),
            scope_id: db.request.scope_id.to_string(),
            execution: Some(db.request.execution.clone().into()).into(),
            heads: db
                .request
                .heads
                .iter()
                .map(|h| api::ScanHeadPin {
                    slot: u32::from(h.slot),
                    scope_id: h.scope_id.to_string(),
                    old_revision: h.old_revision,
                    ..Default::default()
                })
                .collect(),
            max_file_bytes: db.request.max_file_bytes,
            call: Some(api::ScanCallOptions {
                route: Some(api::RouteChoice {
                    selection: Some(api::route_choice::Selection::Direct(true)),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .into(),
            run_input: db.request.run_input.clone().map(Into::into).into(),
            ..Default::default()
        };
        let json = serde_json::to_vec(&wire).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&json).unwrap();
        if present {
            assert!(value["runInput"]["value"].is_string());
            assert!(value["runInput"].get("bytes").is_none());
        }
        let decoded: api::ScanPrepare = serde_json::from_slice(&json).unwrap();
        assert_eq!(wire::prepare(decoded).unwrap().0, db.request);
        let decoded = api::ScanPrepare::decode_from_slice(&wire.encode_to_vec()).unwrap();
        assert_eq!(wire::prepare(decoded).unwrap().0, db.request);
    }
    db.close().await;
}

#[tokio::test]
async fn management_current_version_is_explicit_and_previous_schema_is_not_repaired() {
    use crate::store::entities::metadata;
    let db = Db::open(None).await;
    let current = metadata::Entity::find_by_id(1)
        .one(&db.store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.schema_version, 8);
    for previous in [1, 2, 3, 4, 5, 6, 7, 9] {
        let mut old = current.clone().into_active_model();
        old.schema_version = Set(previous);
        old.update(&db.store.connection).await.unwrap();
        assert!(matches!(
            ManagementStore::open(&db.platform).await,
            Err(Error::Schema)
        ));
        assert_eq!(
            metadata::Entity::find_by_id(1)
                .one(&db.store.connection)
                .await
                .unwrap()
                .unwrap()
                .schema_version,
            previous
        );
    }
    db.close().await;
}
