use super::*;
use std::io::Read;
use weft_core::{
    files::{CHUNK_SIZE, FileRemote, Manifest},
    items::{GetItem, LocalFileStatus},
};

pub(super) async fn logical(host: &TroveHost, file: &PublishedFile) -> TestResult<()> {
    let item = host
        .files()
        .owner()
        .item_get(GetItem {
            space: file.space().clone(),
            item_id: file.item_id.clone(),
        })
        .await?;
    assert!(item.summary.alive);
    assert_eq!(item.summary.file.as_ref(), Some(&file.file));
    Ok(())
}

pub(super) async fn local(host: &TroveHost, file: &PublishedFile) -> TestResult<()> {
    logical(host, file).await?;
    let owner = host.files().owner();
    let local = owner
        .item_file_state(file.space().clone(), file.item_id.clone())
        .await?;
    assert_eq!(local.status, LocalFileStatus::Ready);
    assert!(!local.selected);
    let files = host.files().files();
    // Keep same-CAS shared use across all direct fixture reads. It ends before
    // release; a returned ready_path alone is not a lease.
    let _file_use = files.acquire_use().await?;
    let path = files.ready_path(&file.file.hash).await?;
    let mut input = std::fs::File::open(path)?;
    let mut block = vec![0_u8; CHUNK_SIZE];
    let mut total = 0_u64;
    let mut whole = blake3::Hasher::new();
    loop {
        let count = input.read(&mut block)?;
        if count == 0 {
            break;
        }
        total += count as u64;
        assert!(total <= file.file.size);
        whole.update(&block[..count]);
    }
    assert_eq!(total, file.file.size);
    assert_eq!(whole.finalize().to_hex().as_str(), file.file.hash);
    Ok(())
}

pub(super) async fn missing(host: &TroveHost, file: &PublishedFile) -> TestResult<()> {
    logical(host, file).await?;
    let local = host
        .files()
        .owner()
        .item_file_state(file.space().clone(), file.item_id.clone())
        .await?;
    assert_eq!(local.status, LocalFileStatus::Missing);
    assert_eq!(local.verified_bytes, 0);
    assert!(!local.selected);
    let _file_use = host.files().files().acquire_use().await?;
    for kind in ["objects", "manifests"] {
        let path = host
            .files()
            .cas_root()
            .join(kind)
            .join(&file.file.hash[..2])
            .join(&file.file.hash[2..4])
            .join(&file.file.hash);
        match std::fs::symlink_metadata(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => return Err(Box::new(Check("released canonical name still exists"))),
        }
    }
    Ok(())
}

pub(super) async fn full_remote(
    remote: Arc<dyn FileRemote>,
    expected: &Manifest,
) -> TestResult<()> {
    let manifest = remote.manifest(&expected.hash).await?;
    assert_eq!(&manifest, expected);
    let mut whole = blake3::Hasher::new();
    let mut total = 0_u64;
    let mut next = 0_u64;
    loop {
        let page = remote.manifest_page(&expected.hash, next).await?;
        page.validate(expected, next)?;
        for (offset, hash) in page.chunk_hashes.iter().enumerate() {
            let index = page.start + offset as u64;
            let chunk = remote.chunk(&expected.hash, index).await?;
            assert_eq!(chunk.len(), expected.chunk_len(index)?);
            assert!(chunk.len() <= CHUNK_SIZE);
            assert_eq!(blake3::hash(&chunk).as_bytes(), hash);
            total += chunk.len() as u64;
            whole.update(&chunk);
        }
        next += page.chunk_hashes.len() as u64;
        if next == expected.chunk_count() {
            break;
        }
        assert!(!page.chunk_hashes.is_empty());
    }
    assert_eq!(total, expected.size);
    assert_eq!(whole.finalize().to_hex().as_str(), expected.hash);
    eprintln!("composed phase=pair_read chunks={next} bytes={total}");
    Ok(())
}

pub(super) async fn publications(
    host: &TroveHost,
    artifact: &FixedArtifact,
) -> TestResult<[weft_ingest::JobRecord; 2]> {
    let mut records = Vec::with_capacity(2);
    for published in [&artifact.original, &artifact.output] {
        let ingest = host.files().ingest();
        let jobs = ingest.jobs();
        let record = jobs.query(&published.publication.key).await?;
        let weft_ingest::JobRecord::Full(job) = &record else {
            return Err(Box::new(Check(
                "full original and derived ingest rows required",
            )));
        };
        assert_eq!(job.state, weft_ingest::JobState::Completed);
        assert_eq!(job.request, published.publication);
        let targets = jobs.targets(&published.publication.key, "", 2).await?;
        assert_eq!(targets.len(), 1);
        let target = &targets[0];
        assert_eq!(target.key, published.target_key);
        assert_eq!(target.source, published.target);
        assert_eq!(target.item_id.as_deref(), Some(published.item_id.as_str()));
        assert_eq!(
            target.publication.as_ref().unwrap().object.file.as_ref(),
            Some(&published.file)
        );
        logical(host, published).await?;
        records.push(record);
    }
    Ok(records.try_into().expect("two actual ingest records"))
}

impl Fixture {
    pub(super) fn provider_counts(&self) -> [usize; 3] {
        let h = self.h.as_ref().unwrap();
        [h.count("resolve"), h.count("read"), h.count("finish")]
    }

    pub(super) fn route_counts(&self, ensures: usize) {
        for route in &self.routes {
            assert_eq!(
                route.counts(),
                (ensures, 0),
                "history Get cannot replace Ensure"
            );
        }
    }

    pub(super) async fn retentions(
        &self,
        snapshot: &PlacementSnapshot,
    ) -> TestResult<Vec<RetentionRecord>> {
        let mut records = Vec::new();
        for save in &snapshot.saves {
            assert_eq!(save.state, SaveState::Retained);
            assert!(save.first_error.is_none());
            let node = self
                .nodes
                .iter()
                .find(|node| node.id == save.node_id)
                .unwrap();
            // Direct durable observation is separate from the measured target
            // adapter; it cannot satisfy the release worker's fresh Ensure.
            let record = node
                .host
                .management()
                .store
                .retention(&RetentionKey {
                    placement: snapshot.intent.key.clone(),
                    target_node_id: node.id.clone(),
                })
                .await?;
            assert_eq!(record.phase, RetentionPhase::Retained);
            assert!(record.first_error.is_none());
            assert_eq!(record.request.artifact, *snapshot.artifact().unwrap());
            assert_eq!(record.request.save_node_ids, snapshot.intent.save_node_ids);
            assert_eq!(record.request.target_node_id, save.node_id);
            record.current_receipt()?.validate(&record.request)?;
            assert_eq!(save.receipt.as_ref(), Some(record.current_receipt()?));
            local(&node.host, &record.request.artifact.output).await?;
            logical(&node.host, &record.request.artifact.original).await?;
            records.push(record);
        }
        Ok(records)
    }
}
