use super::*;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io::Read;
use weft_core::{
    files::{CHUNK_SIZE, FileRemote, Manifest},
    items::{GetItem, LocalFileStatus},
};

#[derive(Clone, PartialEq, Eq, Serialize)]
pub(super) struct ReadReceipt {
    bytes: u64,
    chunks: u64,
    blake3: String,
    sha256: String,
}
#[derive(Clone, PartialEq, Eq)]
pub(super) struct Reads {
    pub original_nas: ReadReceipt,
    pub output_nas: ReadReceipt,
    pub output_local: ReadReceipt,
}

pub(super) async fn verify(
    fixture: &Fixture,
    nas: &Connected,
    snapshot: &control::Snapshot,
) -> TestResult<(RetentionRecord, String, Reads)> {
    let placement = &snapshot.placement;
    let intent = fixture.intent(nas)?;
    require(
        placement.intent == intent
            && snapshot.execution_failure.is_none()
            && snapshot.job.command_id == intent.key.job.command_id
            && snapshot.job.source_id == intent.source_id
            && snapshot.job.state == "completed"
            && snapshot.job.failure_kind.is_none()
            && snapshot.job.error_id.is_none(),
        "actual completed NAS command required",
    )?;
    require(
        placement.release == ReleaseState::Pending && placement.saves.len() == 2,
        "two output targets and unreleased NAS source required",
    )?;
    let artifact = placement
        .artifact()
        .ok_or(Check("fixed NAS remux artifact required"))?;
    artifact.validate()?;
    require(
        artifact.key == intent.key
            && artifact.original.item_id != artifact.output.item_id
            && artifact.original.publication.key != artifact.output.publication.key
            && artifact.original.publication.target_node == fixture.nas_node
            && artifact.output.publication.target_node == fixture.nas_node
            && artifact.original.target == intent.expected_root
            && artifact.original.file.size == fixture.bootstrap.media.bytes
            && artifact.original.space() == &network::space()
            && artifact.output.space() == &network::space(),
        "original and derived publications must belong to the real NAS",
    )?;
    let remux = artifact
        .remux
        .as_ref()
        .ok_or(Check("actual NAS remux result required"))?;
    require(
        remux.output_item_id == artifact.output.item_id
            && remux.published_file == artifact.output.file
            && remux.publication_command_id == artifact.output.publication.key.command_id
            && remux.streams == [0, 1]
            && !remux.reused
            && artifact.output.publication.key.namespace == weft_media_derive::PLUGIN_ID,
        "fresh actual NAS stream-copy result required",
    )?;
    let epoch = bounded("nas_epoch", nas.client.item_state(network::space()))
        .await?
        .epoch;
    let local_node = &fixture.nodes[0].id;
    let mut expected_nodes = vec![fixture.nas_node.clone(), local_node.clone()];
    expected_nodes.sort();
    require(
        placement.intent.save_node_ids == expected_nodes
            && placement
                .saves
                .iter()
                .map(|s| s.node_id.clone())
                .collect::<Vec<_>>()
                == expected_nodes,
        "output save set must be exactly NAS and local",
    )?;
    for save in &placement.saves {
        let request = RetentionRequest {
            artifact: artifact.clone(),
            save_node_ids: expected_nodes.clone(),
            target_node_id: save.node_id.clone(),
            space_epoch: epoch.clone(),
        };
        save.validate(&request)?;
        require(
            save.state == SaveState::Retained && save.first_error.is_none(),
            "actual output retention commit required at both nodes",
        )?;
        save.receipt
            .as_ref()
            .ok_or(Check("output retention receipt missing"))?
            .validate(&request)?;
    }
    let local = bounded(
        "local_retention",
        fixture.servers[0].receiver.get_retention(&RetentionKey {
            placement: intent.key.clone(),
            target_node_id: local_node.clone(),
        }),
    )
    .await?;
    require(
        local.phase == RetentionPhase::Retained
            && local.first_error.is_none()
            && local.request.artifact == *artifact
            && local.request.space_epoch == epoch
            && local.request.save_node_ids == expected_nodes
            && local.request.target_node_id == *local_node,
        "original local receiver must hold the exact NAS output obligation",
    )?;
    let receipt = local.current_receipt()?;
    let local_save = placement
        .saves
        .iter()
        .find(|s| s.node_id == *local_node)
        .ok_or(Check("local output save missing"))?;
    require(
        local_save.receipt.as_ref() == Some(receipt)
            && local_save.request_digest.as_deref() == Some(local.request_digest.as_str()),
        "NAS returned receipt differs from local durable retention",
    )?;
    // Original is checked only on N. The retention product saves output on N+L;
    // observing synchronized original Item metadata on L is not an original save.
    let original_nas = remote(&nas.client, &artifact.original).await?;
    require(
        original_nas.sha256 == fixture.bootstrap.media.sha256,
        "NAS fixture bytes differ from the fixed selected media",
    )?;
    let output_nas = remote(&nas.client, &artifact.output).await?;
    let output_local = local_read(&fixture.nodes[0].host, &artifact.output).await?;
    require(
        output_nas == output_local,
        "NAS and local output bytes differ",
    )?;
    Ok((
        local,
        epoch,
        Reads {
            original_nas,
            output_nas,
            output_local,
        },
    ))
}

async fn remote(client: &Client, file: &PublishedFile) -> TestResult<ReadReceipt> {
    let request = || GetItem {
        space: file.space().clone(),
        item_id: file.item_id.clone(),
    };
    let item = bounded("nas_item", client.item_get(request())).await?;
    require(
        item.summary.alive && item.summary.file.as_ref() == Some(&file.file),
        "NAS original Item publication changed",
    )?;
    let local = bounded("nas_file_state", client.item_file_state(request())).await?;
    require(
        local.status == LocalFileStatus::Ready && !local.selected,
        "NAS publication must remain locally ready and unselected",
    )?;
    let expected = Manifest {
        hash: file.file.hash.clone(),
        size: file.file.size,
    };
    let remote = weft_core::files::fixed_file_remote(client.clone(), expected.clone())?;
    let (result, late) = drain("nas_full_read", full_remote(remote, &expected)).await;
    if late {
        return Err(Box::new(lifecycle::Deadline {
            stage: "nas_full_read",
            outcome: result.err(),
        }));
    }
    result
}

// Original full_remote page/chunk validation, with receipt/SHA256 accumulation
// in the same pass. No extra download or unbounded response buffer is introduced.
async fn full_remote(remote: Arc<dyn FileRemote>, expected: &Manifest) -> TestResult<ReadReceipt> {
    let manifest = remote.manifest(&expected.hash).await?;
    assert_eq!(&manifest, expected);
    let mut whole = blake3::Hasher::new();
    let mut sha256 = Sha256::new();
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
            sha256.update(&chunk);
        }
        next += page.chunk_hashes.len() as u64;
        if next == expected.chunk_count() {
            break;
        }
        assert!(!page.chunk_hashes.is_empty());
    }
    assert_eq!(total, expected.size);
    let blake3 = whole.finalize().to_hex().to_string();
    assert_eq!(blake3, expected.hash);
    Ok(ReadReceipt {
        bytes: total,
        chunks: next,
        blake3,
        sha256: format!("{:x}", sha256.finalize()),
    })
}

async fn local_read(host: &TroveHost, file: &PublishedFile) -> TestResult<ReadReceipt> {
    let owner = host.files().owner();
    let item = bounded(
        "local_item",
        owner.item_get(GetItem {
            space: file.space().clone(),
            item_id: file.item_id.clone(),
        }),
    )
    .await?;
    require(
        item.summary.alive && item.summary.file.as_ref() == Some(&file.file),
        "local output Item publication changed",
    )?;
    let local = bounded(
        "local_file_state",
        owner.item_file_state(file.space().clone(), file.item_id.clone()),
    )
    .await?;
    require(
        local.status == LocalFileStatus::Ready && !local.selected,
        "local output must be ready and unselected",
    )?;
    let (result, late) = drain("local_full_read", async {
        let files = host.files().files();
        // Same-CAS use remains owned through the complete original local read.
        let _file_use = files.acquire_use().await?;
        let path = files.ready_path(&file.file.hash).await?;
        let mut input = std::fs::File::open(path)?;
        let mut block = vec![0_u8; CHUNK_SIZE];
        let mut total = 0_u64;
        let mut whole = blake3::Hasher::new();
        let mut sha256 = Sha256::new();
        loop {
            let count = input.read(&mut block)?;
            if count == 0 {
                break;
            }
            total += count as u64;
            assert!(total <= file.file.size);
            whole.update(&block[..count]);
            sha256.update(&block[..count]);
        }
        assert_eq!(total, file.file.size);
        let blake3 = whole.finalize().to_hex().to_string();
        assert_eq!(blake3, file.file.hash);
        let expected = Manifest {
            hash: file.file.hash.clone(),
            size: file.file.size,
        };
        Ok::<_, BoxError>(ReadReceipt {
            bytes: total,
            chunks: expected.chunk_count(),
            blake3,
            sha256: format!("{:x}", sha256.finalize()),
        })
    })
    .await;
    if late {
        return Err(Box::new(lifecycle::Deadline {
            stage: "local_full_read",
            outcome: result.err(),
        }));
    }
    result
}

pub(super) fn events(bytes: &[u8]) -> TestResult<()> {
    require(
        !bytes.is_empty() && bytes.len() as u64 <= inputs::JSON_LIMIT,
        "bounded original NAS event bytes required",
    )?;
    let text = std::str::from_utf8(bytes).map_err(|_| Check("NAS events must be UTF-8"))?;
    require(text.ends_with('\n'), "partial NAS event line")?;
    let mut counts = [0_usize; 3];
    for (index, line) in text.lines().enumerate() {
        require(
            index < 128 && line.len() < 256,
            "NAS events exceed fixed bounds",
        )?;
        match line {
            "resolve" => counts[0] += 1,
            "read" => counts[1] += 1,
            "finish" => counts[2] += 1,
            _ => {
                let fields = line.split(' ').collect::<Vec<_>>();
                require(fields.len() == 3, "unexpected NAS fixture event")?;
                require(
                    fields[1]
                        .strip_prefix("lease=")
                        .is_some_and(|v| v.parse::<u64>().is_ok_and(|id| id.to_string() == v)),
                    "invalid fixture lease diagnostic",
                )?;
                require(
                    matches!(
                        (fields[0], fields[2]),
                        ("diag_read", "target=other")
                            | ("diag_finish", "cancelled=false" | "cancelled=true")
                    ),
                    "unexpected NAS fixture invocation",
                )?;
            }
        }
    }
    require(
        counts[0] > 0 && counts[1] == 1 && counts[2] > 0,
        "one actual NAS fixture read and completed SDK calls required",
    )
}
