use super::*;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use trove_core::library::remux::*;
use trove_host::TroveHost;
use weft_media_derive::{
    CasSource, Container, DerivationRequest, Operation, ToolFingerprint, ToolIdentity,
};

// These independent cases share the process-wide single media-worker permit.
pub static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub fn path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central media contract requires {name}"))
}

pub fn sample() -> Vec<u8> {
    let root = path("WEFT_M10_CORPUS");
    let manifest = std::fs::read(root.join("manifest.json")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7"
    );
    let manifest: serde_json::Value = serde_json::from_slice(&manifest).unwrap();
    let sample = manifest["samples"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["identity"] == "video-1080p")
        .unwrap();
    let bytes = std::fs::read(root.join(sample["path"].as_str().unwrap())).unwrap();
    assert_eq!(bytes.len() as u64, sample["bytes"].as_u64().unwrap());
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        sample["sha256"].as_str().unwrap()
    );
    bytes
}

pub async fn tools(host: &TroveHost) -> Arc<trove_host::remote_remux::RemoteRemux> {
    host.enable_remote_remux(trove_host::remote_remux::TrustedVideoTools {
        worker_executable: path("WEFT_M12_DERIVE_EXECUTABLE"),
        ffmpeg: path("WEFT_M10_FFMPEG"),
        ffprobe: path("WEFT_M10_FFPROBE"),
        video_hwaccel: weft_media_derive::VideoHwAccel::None,
    })
    .await
    .unwrap()
}

pub fn recipe(request: &RemuxRequest) -> DerivationRequest {
    let tool = |value: &trove_core::library::remux::ToolFingerprint| ToolFingerprint {
        version: value.version.clone(),
        executable_blake3: value.executable_blake3.clone(),
        version_output_blake3: value.version_output_blake3.clone(),
    };
    DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: CasSource {
            hash: request.source.expected.hash.clone(),
            version: request.source.expected.hash.clone(),
            size: request.source.expected.size,
        },
        operation: Operation::Remux {
            container: Container::Mp4,
            streams: request.streams.clone(),
        },
        tools: ToolIdentity::Ffmpeg {
            ffmpeg: tool(&request.expected_producer.tools.ffmpeg),
            ffprobe: tool(&request.expected_producer.tools.ffprobe),
        },
    }
}

/// Direct actual weft-ingest/Owner evidence for the test-owned response-loss boundary.
/// No job state, target, Item or Ready fact is fabricated or written with SQL.
pub async fn original(host: &TroveHost, key: &PlacementKey) -> PublishedFile {
    let weft_ingest::JobRecord::Full(job) =
        host.files().ingest().jobs().query(&key.job).await.unwrap()
    else {
        panic!("full ingest required");
    };
    assert_eq!(job.state, weft_ingest::JobState::Completed);
    let targets = host
        .files()
        .ingest()
        .jobs()
        .targets(&key.job, "", 2)
        .await
        .unwrap();
    assert_eq!(targets.len(), 1);
    let target = &targets[0];
    let file = target.intent.as_ref().unwrap().file.clone().unwrap();
    let item_id = target.item_id.clone().unwrap();
    assert_eq!(
        target.publication.as_ref().unwrap().object.file.as_ref(),
        Some(&file)
    );
    let owner = host.files().owner();
    assert_eq!(
        owner
            .item_get_file_meta(weft_core::items::GetItem {
                space: job.request.space.clone(),
                item_id: item_id.clone()
            })
            .await
            .unwrap(),
        file
    );
    host.files().files().ready_path(&file.hash).await.unwrap();
    let required_applied = owner
        .item_state(job.request.space.clone())
        .await
        .unwrap()
        .applied_version;
    PublishedFile {
        publication: job.request,
        target_key: target.key.clone(),
        target: target.source.clone(),
        item_id,
        file,
        required_applied,
    }
}
