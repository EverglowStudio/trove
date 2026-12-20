use super::*;
use serde_json::json;
use trove_core::library::{ItemMutation, ItemRef};
use weft_core::{files::FileStore, service::Owner};

const PROVIDER: &str = "trove.fixture";
const WORK: &str = "book-18";
const URL: &str = "https://example.test/books/18";

struct Fixture {
    library: Library,
    store: ManagementStore,
    owner: std::sync::Arc<Owner>,
    platform: weft_storage::Store,
    dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = format!("sqlite:{}", dir.path().join("library.db").display());
        let owner = Owner::open(&db).await.unwrap();
        owner
            .attach_files(FileStore::open(dir.path().join("cas")).unwrap())
            .unwrap();
        let platform = weft_storage::Store::open(&db).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let library = Library::local(owner.clone(), "inventory");
        library.catalog().initialize().await.unwrap();
        Self {
            library,
            store,
            owner,
            platform,
            dir,
        }
    }

    async fn file(&self, bytes: &[u8]) -> ItemFile {
        let path = self.dir.path().join("input.jpg");
        std::fs::write(&path, bytes).unwrap();
        let manifest = self.owner.files().unwrap().import_file(path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "image/jpeg".into(),
        }
    }

    async fn publish(&self, bytes: &[u8], envelope: Value) -> String {
        let file = self.file(bytes).await;
        let id = self
            .library
            .apply(
                uuid::Uuid::now_v7().to_string(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![],
                    title: "page.jpg".into(),
                    file: Some(file),
                    properties: Default::default(),
                }],
            )
            .await
            .unwrap()
            .created_items["file"]
            .clone();
        self.project(&id, &envelope).await;
        id
    }

    async fn project(&self, id: &str, envelope: &Value) {
        self.library
            .catalog()
            .project_publication(PROVIDER, id, &serde_json::to_vec(envelope).unwrap())
            .await
            .unwrap();
    }

    async fn scan(&self, evidence: &Evidence) -> Page {
        scan(&self.library, &self.store, PROVIDER, "", 128, evidence)
            .await
            .unwrap()
    }

    async fn current(&self, candidate: &Candidate, evidence: &Evidence) -> bool {
        recheck(&self.library, &self.store, candidate, evidence)
            .await
            .unwrap()
    }
}

fn page(ordinal: u64) -> Value {
    json!({
        "work": {"external_id": external(PROVIDER, WORK).unwrap(), "title": "Example", "source_url": URL},
        "media": {"external_id": external(PROVIDER, &format!("{WORK}:page:{ordinal}")).unwrap(),
            "kind": "image", "name": "page.jpg", "page_ordinal": ordinal}
    })
}

fn direct(ordinal: u64) -> Value {
    let mut envelope = page(ordinal);
    envelope["media"]["variant_key"] = "resized".into();
    envelope["media"]["ext"] = json!({"quality":"direct", "quality_revision":"r1"});
    envelope
}

#[tokio::test]
async fn pages_live_members_and_rechecks_same_hash_verification_and_deletion() {
    let f = Fixture::new().await;
    let empty = Evidence::default();
    let id = f.publish(b"page 23", direct(23)).await;
    let other = f.publish(b"page 34", direct(34)).await;
    let first = scan(&f.library, &f.store, PROVIDER, "", 1, &empty)
        .await
        .unwrap();
    assert_eq!(first.candidates.len(), 1);
    let second = scan(
        &f.library,
        &f.store,
        PROVIDER,
        first.next.as_deref().unwrap(),
        1,
        &empty,
    )
    .await
    .unwrap();
    assert!(second.next.is_none());
    let candidates: Vec<_> = first
        .candidates
        .into_iter()
        .chain(second.candidates)
        .collect();
    assert_eq!(candidates.len(), 2);
    let one = candidates.iter().find(|c| c.file_id == id).unwrap();
    let two = candidates.iter().find(|c| c.file_id == other).unwrap();
    assert_eq!(
        (&*one.work_key, &*one.member_key, &*one.source_url),
        (WORK, "book-18:page:23", URL)
    );
    assert_eq!(one.revision.as_deref(), Some("r1"));
    assert!(f.current(one, &empty).await);
    let mut verified = direct(23);
    verified["media"]["ext"]["quality"] = "verified".into();
    // Ordinary reprojection cannot authorize a quality change.
    f.project(&id, &verified).await;
    assert!(f.current(one, &empty).await);
    verified["media"]["variant_key"] = "source".into();
    verified["media"]["is_preferred"] = true.into();
    use trove_core::library::catalog::projection::{PublicationMetadata, PublishedFile};
    f.library
        .catalog()
        .project_quality_upgrade(
            PROVIDER,
            PublishedFile {
                item_id: &id,
                file: Some(&one.file),
                ..Default::default()
            },
            &PublicationMetadata::parse(&serde_json::to_vec(&verified).unwrap()).unwrap(),
            &id,
            &one.file,
            "r1",
        )
        .await
        .unwrap();
    assert!(!f.current(one, &empty).await);
    assert!(f.current(two, &empty).await);
    f.library
        .apply(
            "delete".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(other),
            }],
        )
        .await
        .unwrap();
    assert!(!f.current(two, &empty).await);
    let result = f.scan(&empty).await;
    assert_eq!(result.verified, 1);
    assert!(result.candidates.is_empty());
}

fn row(ordinal: u64, bytes: &[u8], origin: &str) -> EvidenceRow {
    serde_json::from_value(json!({
        "provider": "fixture", "work_key": WORK, "member_key": format!("{WORK}:page:{ordinal}"),
        "blake3": blake3::hash(bytes).to_hex().to_string(), "origin": origin,
    }))
    .unwrap()
}

#[tokio::test]
async fn original_is_not_proof_and_reconciliation_is_bound_to_the_exact_page_and_hash() {
    let f = Fixture::new().await;
    f.publish(b"same bytes", page(5)).await;
    f.publish(b"same bytes", page(6)).await;
    let mut mismatch = direct(47);
    mismatch["media"]["page_ordinal"] = json!(1);
    f.publish(b"volume", mismatch).await;
    assert_eq!(f.scan(&Evidence::default()).await.unknown, 3);
    let eligible = row(5, b"same bytes", "direct");
    let wrong = row(6, b"stale", "direct");
    let proof = [eligible.clone(), wrong].into_iter().collect();
    let result = f.scan(&proof).await;
    assert_eq!(result.unknown, 2);
    let [candidate] = result.candidates.as_slice() else {
        panic!("{result:?}")
    };
    assert_eq!(candidate.member_key, "book-18:page:5");
    assert!(f.current(candidate, &proof).await);
    let archive = row(5, b"same bytes", "archive");
    for rows in [[archive.clone(), eligible.clone()], [eligible, archive]] {
        let proof = rows.into_iter().collect();
        assert!(!f.current(candidate, &proof).await);
        assert_eq!(f.scan(&proof).await.satisfied, 1);
    }
}

#[tokio::test]
async fn legacy_receipt_proves_only_the_projected_file_and_archive_wins_across_versions() {
    use weft_ingest::jobs::{JobStore, SourceTarget, SubmitJob, publish_job_target};

    let f = Fixture::new().await;
    let empty = Evidence::default();
    let jobs = JobStore::new(&f.platform);
    let file = f.file(b"legacy direct").await;
    let request = SubmitJob {
        key: store::job_key(&uuid::Uuid::now_v7().to_string()).unwrap(),
        publication_scope: "single-page".into(),
        target_node: f.platform.identity().await.unwrap(),
        plugin_id: PROVIDER.into(),
        artifact: "v1".into(),
        space: f.library.space(),
        parent_item_id: None,
        source: WORK.into(),
        incremental: None,
        expected_root: None,
        name: "page.jpg".into(),
        max_file_bytes: 1024,
    };
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "fixture", 60_000)
        .await
        .unwrap();
    let envelope = page(7);
    let key = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "selected-page".into(),
                name: request.name.clone(),
                version: "v1".into(),
                size: Some(file.size),
                directory: false,
                public_metadata: serde_json::to_vec(&envelope).unwrap(),
            },
        )
        .await
        .unwrap()
        .key;
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.pin_publication(&claim, &key).await.unwrap();
    jobs.start_staging(&claim, &key, &stage).await.unwrap();
    jobs.progress(&claim, &key, &stage, file.size)
        .await
        .unwrap();
    jobs.prepare(&claim, &key, Some(file.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &key, &file.hash, file.size)
        .await
        .unwrap();
    let receipt = publish_job_target(&f.platform, &claim, &key).await.unwrap();
    jobs.complete(&claim).await.unwrap();
    f.project(&receipt.object.item_id, &envelope).await;
    jobs.mark_projected(&request.key, &key).await.unwrap();
    f.publish(b"legacy direct", page(8)).await;
    let page = f.scan(&empty).await;
    assert_eq!(page.unknown, 1);
    let [candidate] = page.candidates.as_slice() else {
        panic!("{page:?}")
    };
    assert_eq!(candidate.file_id, receipt.object.item_id);
    assert_eq!(candidate.revision, None);
    assert_eq!(candidate.member_key, "book-18:page:7");
    assert!(f.current(candidate, &empty).await);

    let mut archive = envelope;
    archive["media"]["variant_key"] = "alternate".into();
    archive["media"]["is_preferred"] = false.into();
    f.publish(b"local archive", archive).await;
    let proof = [row(7, b"local archive", "archive")].into_iter().collect();
    let page = f.scan(&proof).await;
    assert_eq!(page.satisfied, 1);
    assert!(page.candidates.is_empty());
    assert!(!f.current(candidate, &proof).await);
}
