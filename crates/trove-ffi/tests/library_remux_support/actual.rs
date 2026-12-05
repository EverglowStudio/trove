//! Fixed-source central Host consumer. No fixture generation or automatic tool discovery.
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::{Path, PathBuf},
};
use trove_host::remote_remux::TrustedVideoTools;

pub fn tools() -> TrustedVideoTools {
    TrustedVideoTools {
        worker_executable: path("WEFT_M12_DERIVE_EXECUTABLE"),
        ffmpeg: path("WEFT_M10_FFMPEG"),
        ffprobe: path("WEFT_M10_FFPROBE"),
        video_hwaccel: weft_media_derive::VideoHwAccel::None,
    }
}

fn path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central remux consumer requires {name}; no install or fallback"))
}

fn digest(path: &Path) -> String {
    let mut file = std::fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    format!("{:x}", hash.finalize())
}

pub fn sample() -> PathBuf {
    // Same immutable media corpus row/hash used by the frozen Host remux contract.
    let root = path("WEFT_M10_CORPUS");
    let manifest = root.join("manifest.json");
    assert_eq!(
        digest(&manifest),
        "13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7"
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap();
    let row = manifest["samples"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["identity"] == "video-1080p")
        .unwrap();
    let file = root.join(row["path"].as_str().unwrap());
    assert_eq!(digest(&file), row["sha256"].as_str().unwrap());
    assert_eq!(
        file.metadata().unwrap().len(),
        row["bytes"].as_u64().unwrap()
    );
    file
}
