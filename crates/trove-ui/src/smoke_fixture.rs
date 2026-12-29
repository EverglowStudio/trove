//! Isolated executable UI smoke fixtures for all 6 cross-platform scenarios.
//! No external downloads, real accounts, site names, or digital rights management.

use crate::smoke::SmokeScenario;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            DURATION_MS, HEIGHT, IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PAGE_ORDINAL,
            RATING100, SOURCE_PROVIDER, TimeField, WIDTH,
        },
    },
    views::presets::app_builtin_views,
};
use weft_core::items::{DIRECTORY_RELATION, DIRECTORY_TYPE};

/// Deterministic synthetic 32x32 Constrained Baseline H.264 (`avc1.42c01e`, 10fps, 1.5s) +
/// AAC-LC (`mp4a.40.2`, 44.1kHz mono, 1.5s) `-movflags +faststart` MP4 encoded strictly from
/// lavfi color + 440Hz sine tone with zero external media or metadata.
const SYNTHETIC_MP4_BASE64: &str = concat!(
    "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",
    "KAAAACwAAAApAAAAKgAAACoAAAArAAAALAAAACoAAAAqAAAAUHN0Y28AAAAAAAAAEAAAB6IAAApr",
    "AAALfAAADDUAAAzxAAAN3wAADqMAAA9ZAAAQOgAAEOoAABGdAAAShwAAE0UAABP7AAAUrwAAFYoA",
    "AAAac2dwZAEAAAByb2xsAAAAAgAAAAH//wAAABxzYmdwAAAAAHJvbGwAAAABAAAAQgAAAAEAAAA9",
    "dWR0YQAAADVtZXRhAAAAAAAAACFoZGxyAAAAAAAAAABtZGlyYXBwbAAAAAAAAAAAAAAAAAhpbHN0",
    "AAAACGZyZWUAAA6bbWRhdAE0SqFkpfPP5ffx8XCSSSQbrg/y/rwtzdZsF7h39Xo1nhKRKJSJF8vl",
    "x48fl8pssXHjx45ZpoouNUURcAAAAm8GBf//a9xF6b3m2Ui3lizYINkj7u94MjY0IC0gY29yZSAx",
    "NjUgcjMyMjIgYjM1NjA1YSAtIEguMjY0L01QRUctNCBBVkMgY29kZWMgLSBDb3B5bGVmdCAyMDAz",
    "LTIwMjUgLSBodHRwOi8vd3d3LnZpZGVvbGFuLm9yZy94MjY0Lmh0bWwgLSBvcHRpb25zOiBjYWJh",
    "Yz0wIHJlZj0xNiBkZWJsb2NrPTE6MDowIGFuYWx5c2U9MHgxOjB4MTMxIG1lPXVtaCBzdWJtZT0x",
    "MCBwc3k9MSBwc3lfcmQ9MS4wMDowLjAwIG1peGVkX3JlZj0xIG1lX3JhbmdlPTI0IGNocm9tYV9t",
    "ZT0xIHRyZWxsaXM9MiA4eDhkY3Q9MCBjcW09MCBkZWFkem9uZT0yMSwxMSBmYXN0X3Bza2lwPTEg",
    "Y2hyb21hX3FwX29mZnNldD0tMiB0aHJlYWRzPTEgbG9va2FoZWFkX3RocmVhZHM9MSBzbGljZWRf",
    "dGhyZWFkcz0wIG5yPTAgZGVjaW1hdGU9MSBpbnRlcmxhY2VkPTAgYmx1cmF5X2NvbXBhdD0wIGNv",
    "bnN0cmFpbmVkX2ludHJhPTAgYmZyYW1lcz0wIHdlaWdodHA9MCBrZXlpbnQ9NSBrZXlpbnRfbWlu",
    "PTEgc2NlbmVjdXQ9NDAgaW50cmFfcmVmcmVzaD0wIHJjX2xvb2thaGVhZD01IHJjPWNyZiBtYnRy",
    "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"
);

/// Deterministic real media blob ready for native CAS import or isolated Web OPFS serving.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixtureMediaBlob {
    pub filename: String,
    pub media_type: String,
    pub bytes: Vec<u8>,
    pub hash: String,
    pub size: u64,
}

/// Verified PNG decode metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PngInspection {
    pub width: u32,
    pub height: u32,
    pub decoded_bytes: usize,
}

/// Verified ISO BMFF MP4 container inspection proving real video (`avc1`) + audio (`mp4a`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mp4Inspection {
    pub total_bytes: usize,
    pub moov_before_mdat: bool,
    pub duration_ms: u64,
    pub video_sample_count: u32,
    pub audio_sample_count: u32,
}

fn decode_base64(input: &str) -> Vec<u8> {
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    for chunk in bytes.chunks_exact(4) {
        let a = val(chunk[0]).expect("valid embedded base64") as u32;
        let b = val(chunk[1]).expect("valid embedded base64") as u32;
        let pad_c = chunk[2] == b'=';
        let pad_d = chunk[3] == b'=';
        let c = if pad_c {
            0
        } else {
            val(chunk[2]).expect("valid embedded base64") as u32
        };
        let d = if pad_d {
            0
        } else {
            val(chunk[3]).expect("valid embedded base64") as u32
        };
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push(((n >> 16) & 0xff) as u8);
        if !pad_c {
            out.push(((n >> 8) & 0xff) as u8);
        }
        if !pad_d {
            out.push((n & 0xff) as u8);
        }
    }
    out
}

/// Encode a real, decodable 32x32 RGB PNG with a deterministic pattern keyed by `tag` and `rgb`.
pub fn fixture_png_bytes(tag: &str, rgb: [u8; 3]) -> Result<Vec<u8>, String> {
    const W: u32 = 32;
    const H: u32 = 32;
    let digest = blake3::hash(tag.as_bytes());
    let seed = digest.as_bytes();
    let mut pixels = Vec::with_capacity((W * H * 3) as usize);
    for y in 0..H {
        for x in 0..W {
            let accent = seed[((x + y * 3) as usize) % seed.len()];
            let checker = (((x / 4) + (y / 4)) % 2) as u8;
            let r = rgb[0]
                .wrapping_add(checker * 28)
                .wrapping_add(accent & 0x0f);
            let g = rgb[1]
                .wrapping_add(((x * 4) as u8) & 0x1f)
                .wrapping_add((accent >> 4) & 0x0f);
            let b = rgb[2].wrapping_add(((y * 4) as u8) & 0x1f);
            pixels.extend_from_slice(&[r, g, b]);
        }
    }
    let mut out = Vec::new();
    {
        let mut encoder = png::Encoder::new(&mut out, W, H);
        encoder.set_color(png::ColorType::Rgb);
        encoder.set_depth(png::BitDepth::Eight);
        let mut writer = encoder
            .write_header()
            .map_err(|e| format!("png header encode failed: {e}"))?;
        writer
            .write_image_data(&pixels)
            .map_err(|e| format!("png pixel encode failed: {e}"))?;
        writer
            .finish()
            .map_err(|e| format!("png finish failed: {e}"))?;
    }
    Ok(out)
}

/// Decode and validate real PNG bytes using `png::Decoder`.
pub fn verify_png_decodable(bytes: &[u8]) -> Result<PngInspection, String> {
    let decoder = png::Decoder::new(std::io::Cursor::new(bytes));
    let mut reader = decoder
        .read_info()
        .map_err(|e| format!("invalid PNG header: {e}"))?;
    let buf_size = reader
        .output_buffer_size()
        .ok_or("PNG output buffer size overflow")?;
    let mut buf = vec![0u8; buf_size];
    let info = reader
        .next_frame(&mut buf)
        .map_err(|e| format!("invalid PNG frame: {e}"))?;
    if info.width == 0 || info.height == 0 || info.buffer_size() == 0 {
        return Err("PNG decoded empty image".into());
    }
    Ok(PngInspection {
        width: info.width,
        height: info.height,
        decoded_bytes: info.buffer_size(),
    })
}

/// Build a real, decodable faststart MP4 with H.264 (`avc1`) video + AAC (`mp4a`) audio tracks.
/// Appends a valid trailing ISO BMFF `free` box tagged with `tag` so each clip has a distinct
/// BLAKE3 hash and byte size while keeping all `stco` chunk offsets intact.
pub fn fixture_mp4_bytes(tag: &str) -> Vec<u8> {
    let mut bytes = decode_base64(SYNTHETIC_MP4_BASE64);
    let payload = format!("trove-ui-smoke:{tag}");
    let box_len = (8 + payload.len()) as u32;
    bytes.extend_from_slice(&box_len.to_be_bytes());
    bytes.extend_from_slice(b"free");
    bytes.extend_from_slice(payload.as_bytes());
    bytes
}

fn iter_mp4_boxes(buf: &[u8]) -> Result<Vec<([u8; 4], usize, usize)>, String> {
    let mut boxes = Vec::new();
    let mut pos = 0usize;
    while pos < buf.len() {
        if pos + 8 > buf.len() {
            return Err(format!("truncated MP4 box header at offset {pos}"));
        }
        let size32 = u32::from_be_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
        let box_type: [u8; 4] = buf[pos + 4..pos + 8].try_into().unwrap();
        let (header_len, total_len) = if size32 == 1 {
            if pos + 16 > buf.len() {
                return Err(format!("truncated extended MP4 box at offset {pos}"));
            }
            let size64 = u64::from_be_bytes(buf[pos + 8..pos + 16].try_into().unwrap());
            let total = usize::try_from(size64).map_err(|_| "MP4 box size overflow")?;
            (16, total)
        } else if size32 == 0 {
            (8, buf.len() - pos)
        } else {
            (8, size32)
        };
        if total_len < header_len || pos + total_len > buf.len() {
            return Err(format!("invalid MP4 box bounds at offset {pos}"));
        }
        boxes.push((box_type, pos + header_len, pos + total_len));
        pos += total_len;
    }
    Ok(boxes)
}

/// Strictly parse ISO BMFF boxes and verify a faststart MP4 containing BOTH an H.264 (`avc1`)
/// video track AND an AAC (`mp4a`) audio track with samples inside `mdat`.
pub fn verify_mp4_has_video_and_audio(bytes: &[u8]) -> Result<Mp4Inspection, String> {
    let top = iter_mp4_boxes(bytes)?;
    if !top.iter().any(|(t, _, _)| t == b"ftyp") {
        return Err("MP4 missing ftyp box".into());
    }
    let (_, moov_start, moov_end) = top
        .iter()
        .find(|(t, _, _)| t == b"moov")
        .copied()
        .ok_or("MP4 missing moov box")?;
    let (_, mdat_start, mdat_end) = top
        .iter()
        .find(|(t, _, _)| t == b"mdat")
        .copied()
        .ok_or("MP4 missing mdat box")?;
    if mdat_end <= mdat_start {
        return Err("MP4 mdat box is empty".into());
    }
    let moov_before_mdat = moov_start < mdat_start;

    let moov_children = iter_mp4_boxes(&bytes[moov_start..moov_end])?;
    let (_, mvhd_s, mvhd_e) = moov_children
        .iter()
        .find(|(t, _, _)| t == b"mvhd")
        .copied()
        .ok_or("MP4 moov missing mvhd")?;
    let mvhd = &bytes[moov_start + mvhd_s..moov_start + mvhd_e];
    if mvhd.len() < 20 {
        return Err("MP4 mvhd too short".into());
    }
    let (timescale, duration) = if mvhd[0] == 1 {
        if mvhd.len() < 32 {
            return Err("MP4 mvhd v1 too short".into());
        }
        (
            u32::from_be_bytes(mvhd[20..24].try_into().unwrap()) as u64,
            u64::from_be_bytes(mvhd[24..32].try_into().unwrap()),
        )
    } else {
        (
            u32::from_be_bytes(mvhd[12..16].try_into().unwrap()) as u64,
            u32::from_be_bytes(mvhd[16..20].try_into().unwrap()) as u64,
        )
    };
    if timescale == 0 || duration == 0 {
        return Err("MP4 mvhd missing positive duration".into());
    }
    let duration_ms = duration.saturating_mul(1_000) / timescale;

    let mut video_samples = 0u32;
    let mut audio_samples = 0u32;

    for (box_type, rel_s, rel_e) in moov_children {
        if &box_type != b"trak" {
            continue;
        }
        let trak = &bytes[moov_start + rel_s..moov_start + rel_e];
        let trak_boxes = iter_mp4_boxes(trak)?;
        let Some((_, mdia_s, mdia_e)) = trak_boxes.iter().find(|(t, _, _)| t == b"mdia").copied()
        else {
            continue;
        };
        let mdia = &trak[mdia_s..mdia_e];
        let mdia_boxes = iter_mp4_boxes(mdia)?;
        let Some((_, hdlr_s, hdlr_e)) = mdia_boxes.iter().find(|(t, _, _)| t == b"hdlr").copied()
        else {
            continue;
        };
        let hdlr = &mdia[hdlr_s..hdlr_e];
        if hdlr.len() < 12 {
            continue;
        }
        let handler = &hdlr[8..12];
        if handler != b"vide" && handler != b"soun" {
            continue;
        }
        let (_, minf_s, minf_e) = mdia_boxes
            .iter()
            .find(|(t, _, _)| t == b"minf")
            .copied()
            .ok_or("MP4 track missing minf")?;
        let minf = &mdia[minf_s..minf_e];
        let (_, stbl_s, stbl_e) = iter_mp4_boxes(minf)?
            .into_iter()
            .find(|(t, _, _)| t == b"stbl")
            .ok_or("MP4 track missing stbl")?;
        let stbl = &minf[stbl_s..stbl_e];
        let stbl_boxes = iter_mp4_boxes(stbl)?;

        let (_, stsd_s, stsd_e) = stbl_boxes
            .iter()
            .find(|(t, _, _)| t == b"stsd")
            .copied()
            .ok_or("MP4 track missing stsd")?;
        let stsd = &stbl[stsd_s..stsd_e];
        let (_, stsz_s, stsz_e) = stbl_boxes
            .iter()
            .find(|(t, _, _)| t == b"stsz")
            .copied()
            .ok_or("MP4 track missing stsz")?;
        let stsz = &stbl[stsz_s..stsz_e];
        if stsz.len() < 12 {
            return Err("MP4 stsz too short".into());
        }
        let sample_count = u32::from_be_bytes(stsz[8..12].try_into().unwrap());

        // Check stco chunk offsets point inside mdat.
        if let Some((_, stco_s, stco_e)) = stbl_boxes.iter().find(|(t, _, _)| t == b"stco").copied()
        {
            let stco = &stbl[stco_s..stco_e];
            if stco.len() < 8 {
                return Err("MP4 stco too short".into());
            }
            let count = u32::from_be_bytes(stco[4..8].try_into().unwrap()) as usize;
            if count == 0 || stco.len() < 8 + count * 4 {
                return Err("MP4 stco invalid chunk table".into());
            }
            for i in 0..count {
                let offset =
                    u32::from_be_bytes(stco[8 + i * 4..12 + i * 4].try_into().unwrap()) as usize;
                if offset < mdat_start || offset >= mdat_end {
                    return Err("MP4 chunk offset outside mdat".into());
                }
            }
        }

        if handler == b"vide" {
            if !stsd.windows(4).any(|w| w == b"avc1") {
                return Err("MP4 video track missing avc1 codec declaration".into());
            }
            video_samples = video_samples.saturating_add(sample_count);
        } else if handler == b"soun" {
            if !stsd.windows(4).any(|w| w == b"mp4a") {
                return Err("MP4 audio track missing mp4a codec declaration".into());
            }
            audio_samples = audio_samples.saturating_add(sample_count);
        }
    }

    if video_samples == 0 {
        return Err("MP4 missing playable video track samples".into());
    }
    if audio_samples == 0 {
        return Err("MP4 missing playable audio track samples".into());
    }
    Ok(Mp4Inspection {
        total_bytes: bytes.len(),
        moov_before_mdat,
        duration_ms,
        video_sample_count: video_samples,
        audio_sample_count: audio_samples,
    })
}

fn png_blob(filename: &str, tag: &str, rgb: [u8; 3]) -> Result<FixtureMediaBlob, String> {
    let bytes = fixture_png_bytes(tag, rgb)?;
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let size = bytes.len() as u64;
    Ok(FixtureMediaBlob {
        filename: filename.to_owned(),
        media_type: "image/png".to_owned(),
        bytes,
        hash,
        size,
    })
}

fn mp4_blob(filename: &str, tag: &str) -> FixtureMediaBlob {
    let bytes = fixture_mp4_bytes(tag);
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let size = bytes.len() as u64;
    FixtureMediaBlob {
        filename: filename.to_owned(),
        media_type: "video/mp4".to_owned(),
        bytes,
        hash,
        size,
    }
}

/// Deterministic real media blobs required for one smoke scenario (used for both native CAS
/// import and isolated Web OPFS serving).
pub fn scenario_media_blobs(scenario: SmokeScenario) -> Result<Vec<FixtureMediaBlob>, String> {
    match scenario {
        SmokeScenario::SearchAndRate => Ok(Vec::new()),
        SmokeScenario::PublishAndMedia => Ok(vec![
            png_blob("album-page-01.png", "s2-album-01", [210, 90, 60])?,
            png_blob("album-page-02.png", "s2-album-02", [60, 170, 120])?,
            png_blob("album-page-03.png", "s2-album-03", [70, 110, 210])?,
            png_blob("still-ref-01.png", "s2-still-01", [180, 150, 70])?,
            mp4_blob("clip-a.mp4", "s2-clip-a"),
            mp4_blob("clip-b.mp4", "s2-clip-b"),
        ]),
        SmokeScenario::SplitAndClose => Ok(vec![
            mp4_blob("split-clip-01.mp4", "s3-clip-01"),
            mp4_blob("split-clip-02.mp4", "s3-clip-02"),
            png_blob("split-poster-01.png", "s3-poster-01", [200, 80, 90])?,
            png_blob("split-poster-02.png", "s3-poster-02", [80, 180, 100])?,
            png_blob("split-poster-03.png", "s3-poster-03", [90, 100, 200])?,
            png_blob("split-poster-04.png", "s3-poster-04", [190, 140, 80])?,
        ]),
        SmokeScenario::RateUndoSaveAs => Ok(vec![
            png_blob("rate-target-01.png", "s4-target-01", [180, 70, 90])?,
            png_blob("rate-target-02.png", "s4-target-02", [70, 160, 130])?,
            mp4_blob("rate-clip-03.mp4", "s4-clip-03"),
            png_blob("rate-control-01.png", "s4-control-01", [110, 110, 160])?,
        ]),
        SmokeScenario::ManagementObserveCancel => Ok(vec![
            png_blob("mgmt-fixture-01.png", "s5-mgmt-01", [95, 135, 195])?,
            png_blob("mgmt-fixture-02.png", "s5-mgmt-02", [135, 165, 115])?,
        ]),
        SmokeScenario::ListAndInteractions => Ok(vec![
            png_blob("list-still-a.png", "s6-still-a", [205, 110, 75])?,
            png_blob("list-still-b.png", "s6-still-b", [75, 165, 145])?,
            png_blob("list-still-c.png", "s6-still-c", [95, 115, 205])?,
            mp4_blob("list-video-a.mp4", "s6-video-a"),
            mp4_blob("list-video-b.mp4", "s6-video-b"),
        ]),
    }
}

/// Resolve and verify an isolated smoke media blob strictly by exact `(hash, size, media_type)`.
pub fn resolve_smoke_media_blob(
    hash: &str,
    size: u64,
    media_type: &str,
) -> Option<FixtureMediaBlob> {
    for scenario in SmokeScenario::ALL {
        let Ok(blobs) = scenario_media_blobs(scenario) else {
            continue;
        };
        if let Some(blob) = blobs
            .into_iter()
            .find(|b| b.hash == hash && b.size == size && b.media_type == media_type)
            && blake3::hash(&blob.bytes).to_hex().as_str() == hash
            && blob.bytes.len() as u64 == size
        {
            return Some(blob);
        }
    }
    None
}

/// Canonical sorted work titles seeded by each smoke scenario for provenance verification.
pub fn scenario_expected_work_titles(scenario: SmokeScenario) -> Vec<String> {
    let mut titles: Vec<String> = match scenario {
        SmokeScenario::SearchAndRate => ["Forest 01", "Sunset 01", "Sunset 02", "Sunset 03"]
            .into_iter()
            .map(String::from)
            .collect(),
        SmokeScenario::PublishAndMedia => [
            "Gallery Album 01",
            "Playable Clip A",
            "Playable Clip B",
            "Still Reference 01",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        SmokeScenario::SplitAndClose => [
            "Split Clip 01",
            "Split Clip 02",
            "Split Poster 01",
            "Split Poster 02",
            "Split Poster 03",
            "Split Poster 04",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        SmokeScenario::RateUndoSaveAs => [
            "Rate Control 01",
            "Rate Target 01",
            "Rate Target 02",
            "Rate Target 03",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        SmokeScenario::ManagementObserveCancel => ["Mgmt Fixture 01", "Mgmt Fixture 02"]
            .into_iter()
            .map(String::from)
            .collect(),
        SmokeScenario::ListAndInteractions => (1..=36)
            .map(|idx| format!("Catalog Entry {idx:02}"))
            .collect(),
    };
    titles.sort();
    titles
}

/// Seed Scenario 1 (`search_and_rate`) with 100% backward-compatible JSON output `{"works": {...}}`.
pub async fn seed(library: &Library) -> Result<String, String> {
    let mut works = BTreeMap::new();
    for (i, title) in ["Sunset 01", "Sunset 02", "Sunset 03", "Forest 01"]
        .into_iter()
        .enumerate()
    {
        let mut muts = vec![ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: title.to_owned(),
            properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
            file: None,
        }];
        let fname = format!("sol-{i:03}.jpg");
        let hash = blake3::hash(fname.as_bytes()).to_hex().to_string();
        muts.push(ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: fname.clone(),
            properties: [
                (MEDIA_KIND.into(), "image".into()),
                (MEDIA_MIME.into(), "image/jpeg".into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (
                    TimeField::LatestImport.property().into(),
                    (1_760_000_000_000i64 + i as i64).into(),
                ),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: fname,
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size: 2048,
                media_type: "image/jpeg".into(),
            }),
        });
        muts.push(ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp("a".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
            order: ItemOrderTarget::End,
        });
        muts.push(ItemMutation::Link {
            temp_id: "af".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("f".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (CONFIRMED_PROPERTY.into(), true.into()),
                (IS_PREFERRED.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
        let res = library
            .apply(uuid::Uuid::now_v7().to_string(), None, muts)
            .await
            .map_err(|e| e.to_string())?;
        if !res.receipt.applied || !res.receipt.durable {
            return Err("fixture write was not durable".into());
        }
        works.insert(
            title,
            res.created_items
                .get("w")
                .ok_or("missing fixture id")?
                .clone(),
        );
    }
    library
        .catalog()
        .warm_search()
        .await
        .map_err(|e| e.to_string())?;
    Ok(serde_json::json!({"works": works}).to_string())
}

struct SeedArtifactSpec<'a> {
    blob: &'a FixtureMediaBlob,
    media_kind: &'static str,
    width: i64,
    height: i64,
    duration_ms: Option<i64>,
    page_ordinal: Option<i64>,
    import_ts_ms: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SeededFileRecord {
    pub work_title: String,
    pub work_id: String,
    pub file_item_id: String,
    pub filename: String,
    pub hash: String,
    pub size: u64,
    pub media_type: String,
}

async fn create_fixture_work(
    library: &Library,
    title: &str,
    rating100: Option<i64>,
    artifacts: &[SeedArtifactSpec<'_>],
) -> Result<(String, Vec<SeededFileRecord>), String> {
    let mut work_props: BTreeMap<String, serde_json::Value> =
        [(SOURCE_PROVIDER.into(), "fixture".into())].into();
    if let Some(rating) = rating100 {
        work_props.insert(RATING100.into(), rating.into());
    }
    let mut muts = vec![ItemMutation::Create {
        temp_id: "w".into(),
        kind: ItemContentKind::Metadata,
        types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
        title: title.to_owned(),
        properties: work_props,
        file: None,
    }];

    for (idx, art) in artifacts.iter().enumerate() {
        let a_id = format!("a-{idx}");
        let f_id = format!("f-{idx}");
        let mut a_props: BTreeMap<String, serde_json::Value> = [
            (MEDIA_KIND.into(), art.media_kind.into()),
            (MEDIA_MIME.into(), art.blob.media_type.clone().into()),
            (
                MEDIA_ROLE.into(),
                if idx == 0 { "primary" } else { "member" }.into(),
            ),
            (WIDTH.into(), art.width.into()),
            (HEIGHT.into(), art.height.into()),
            (
                TimeField::LatestImport.property().into(),
                art.import_ts_ms.into(),
            ),
        ]
        .into();
        if let Some(duration) = art.duration_ms {
            a_props.insert(DURATION_MS.into(), duration.into());
        }
        if let Some(ordinal) = art.page_ordinal {
            a_props.insert(PAGE_ORDINAL.into(), ordinal.into());
        }
        muts.push(ItemMutation::Create {
            temp_id: a_id.clone(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: art.blob.filename.clone(),
            properties: a_props,
            file: None,
        });
        muts.push(ItemMutation::Create {
            temp_id: f_id.clone(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: art.blob.filename.clone(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: art.blob.hash.clone(),
                size: art.blob.size,
                media_type: art.blob.media_type.clone(),
            }),
        });
        muts.push(ItemMutation::Link {
            temp_id: format!("wa-{idx}"),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp(a_id.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [(CONFIRMED_PROPERTY.into(), true.into())].into(),
            order: ItemOrderTarget::End,
        });
        muts.push(ItemMutation::Link {
            temp_id: format!("af-{idx}"),
            parent: ItemRef::Temp(a_id),
            child: ItemRef::Temp(f_id),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (CONFIRMED_PROPERTY.into(), true.into()),
                (IS_PREFERRED.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        });
    }

    let res = library
        .apply(uuid::Uuid::now_v7().to_string(), None, muts)
        .await
        .map_err(|e| e.to_string())?;
    if !res.receipt.applied || !res.receipt.durable {
        return Err("fixture write was not durable".into());
    }
    let work_id = res
        .created_items
        .get("w")
        .ok_or("missing created work id")?
        .clone();
    let mut files = Vec::with_capacity(artifacts.len());
    for (idx, art) in artifacts.iter().enumerate() {
        let file_item_id = res
            .created_items
            .get(&format!("f-{idx}"))
            .ok_or("missing created file item id")?
            .clone();
        files.push(SeededFileRecord {
            work_title: title.to_owned(),
            work_id: work_id.clone(),
            file_item_id,
            filename: art.blob.filename.clone(),
            hash: art.blob.hash.clone(),
            size: art.blob.size,
            media_type: art.blob.media_type.clone(),
        });
    }
    Ok((work_id, files))
}

fn find_blob<'a>(
    blobs: &'a [FixtureMediaBlob],
    filename: &str,
) -> Result<&'a FixtureMediaBlob, String> {
    blobs
        .iter()
        .find(|b| b.filename == filename)
        .ok_or_else(|| format!("missing fixture blob `{filename}`"))
}

/// Seed any of the 6 cross-platform executable smoke scenarios into an isolated library.
pub async fn seed_scenario(library: &Library, scenario: SmokeScenario) -> Result<String, String> {
    if scenario == SmokeScenario::SearchAndRate {
        return seed(library).await;
    }
    let blobs = scenario_media_blobs(scenario)?;
    let mut works: BTreeMap<String, String> = BTreeMap::new();
    let mut files: Vec<SeededFileRecord> = Vec::new();
    let mut directories: Vec<serde_json::Value> = Vec::new();
    let mut saved_views: BTreeMap<String, String> = BTreeMap::new();
    let base_ts: i64 = 1_760_000_000_000;

    match scenario {
        SmokeScenario::SearchAndRate => unreachable!(),
        SmokeScenario::PublishAndMedia => {
            let album_pages = [
                ("album-page-01.png", 1i64),
                ("album-page-02.png", 2),
                ("album-page-03.png", 3),
            ];
            let album_specs: Vec<SeedArtifactSpec<'_>> = album_pages
                .iter()
                .map(|(name, ord)| {
                    Ok::<_, String>(SeedArtifactSpec {
                        blob: find_blob(&blobs, name)?,
                        media_kind: "image",
                        width: 32,
                        height: 32,
                        duration_ms: None,
                        page_ordinal: Some(*ord),
                        import_ts_ms: base_ts + *ord,
                    })
                })
                .collect::<Result<_, _>>()?;
            let (id, f) =
                create_fixture_work(library, "Gallery Album 01", None, &album_specs).await?;
            works.insert("Gallery Album 01".into(), id);
            files.extend(f);

            for (idx, (title, fname)) in [
                ("Playable Clip A", "clip-a.mp4"),
                ("Playable Clip B", "clip-b.mp4"),
            ]
            .into_iter()
            .enumerate()
            {
                let spec = [SeedArtifactSpec {
                    blob: find_blob(&blobs, fname)?,
                    media_kind: "video",
                    width: 32,
                    height: 32,
                    duration_ms: Some(1_500),
                    page_ordinal: None,
                    import_ts_ms: base_ts + 10 + idx as i64,
                }];
                let (id, f) = create_fixture_work(library, title, None, &spec).await?;
                works.insert(title.into(), id);
                files.extend(f);
            }

            let still_spec = [SeedArtifactSpec {
                blob: find_blob(&blobs, "still-ref-01.png")?,
                media_kind: "image",
                width: 32,
                height: 32,
                duration_ms: None,
                page_ordinal: Some(1),
                import_ts_ms: base_ts + 20,
            }];
            let (id, f) =
                create_fixture_work(library, "Still Reference 01", None, &still_spec).await?;
            works.insert("Still Reference 01".into(), id);
            files.extend(f);
        }
        SmokeScenario::SplitAndClose => {
            for (idx, (title, fname)) in [
                ("Split Clip 01", "split-clip-01.mp4"),
                ("Split Clip 02", "split-clip-02.mp4"),
            ]
            .into_iter()
            .enumerate()
            {
                let spec = [SeedArtifactSpec {
                    blob: find_blob(&blobs, fname)?,
                    media_kind: "video",
                    width: 32,
                    height: 32,
                    duration_ms: Some(1_500),
                    page_ordinal: None,
                    import_ts_ms: base_ts + idx as i64,
                }];
                let (id, f) = create_fixture_work(library, title, None, &spec).await?;
                works.insert(title.into(), id);
                files.extend(f);
            }
            for (idx, (title, fname)) in [
                ("Split Poster 01", "split-poster-01.png"),
                ("Split Poster 02", "split-poster-02.png"),
                ("Split Poster 03", "split-poster-03.png"),
                ("Split Poster 04", "split-poster-04.png"),
            ]
            .into_iter()
            .enumerate()
            {
                let spec = [SeedArtifactSpec {
                    blob: find_blob(&blobs, fname)?,
                    media_kind: "image",
                    width: 32,
                    height: 32,
                    duration_ms: None,
                    page_ordinal: Some(1),
                    import_ts_ms: base_ts + 10 + idx as i64,
                }];
                let (id, f) = create_fixture_work(library, title, None, &spec).await?;
                works.insert(title.into(), id);
                files.extend(f);
            }
        }
        SmokeScenario::RateUndoSaveAs => {
            let specs: [(&str, &str, &str, Option<i64>, Option<i64>); 4] = [
                ("Rate Target 01", "rate-target-01.png", "image", None, None),
                (
                    "Rate Target 02",
                    "rate-target-02.png",
                    "image",
                    Some(60),
                    None,
                ),
                (
                    "Rate Target 03",
                    "rate-clip-03.mp4",
                    "video",
                    Some(100),
                    Some(1_500),
                ),
                (
                    "Rate Control 01",
                    "rate-control-01.png",
                    "image",
                    None,
                    None,
                ),
            ];
            for (idx, (title, fname, kind, rating, duration)) in specs.into_iter().enumerate() {
                let art = [SeedArtifactSpec {
                    blob: find_blob(&blobs, fname)?,
                    media_kind: kind,
                    width: 32,
                    height: 32,
                    duration_ms: duration,
                    page_ordinal: (kind == "image").then_some(1),
                    import_ts_ms: base_ts + idx as i64,
                }];
                let (id, f) = create_fixture_work(library, title, rating, &art).await?;
                works.insert(title.into(), id);
                files.extend(f);
            }
            // Persist a real saved view so View Editor Save-As conflict checks hit a live collision.
            let mut view_spec = app_builtin_views()
                .into_iter()
                .find(|p| p.id == "recent_imports")
                .ok_or("missing recent_imports builtin preset")?
                .spec;
            view_spec.name = "Existing Saved View".into();
            view_spec.mount = None;
            let view_res = library
                .view_store()
                .create(uuid::Uuid::now_v7().to_string(), None, view_spec, true)
                .await
                .map_err(|e| format!("failed to seed conflict saved view: {e}"))?;
            if let Some(view_id) = view_res.created_items.values().next() {
                saved_views.insert("Existing Saved View".into(), view_id.clone());
            }
        }
        SmokeScenario::ManagementObserveCancel => {
            for (idx, (title, fname)) in [
                ("Mgmt Fixture 01", "mgmt-fixture-01.png"),
                ("Mgmt Fixture 02", "mgmt-fixture-02.png"),
            ]
            .into_iter()
            .enumerate()
            {
                let spec = [SeedArtifactSpec {
                    blob: find_blob(&blobs, fname)?,
                    media_kind: "image",
                    width: 32,
                    height: 32,
                    duration_ms: None,
                    page_ordinal: Some(1),
                    import_ts_ms: base_ts + idx as i64,
                }];
                let (id, f) = create_fixture_work(library, title, None, &spec).await?;
                works.insert(title.into(), id);
                files.extend(f);
            }
        }
        SmokeScenario::ListAndInteractions => {
            // 36 works across 3 distinct calendar days (86_400_000 ms apart) with mixed
            // media kinds, video durations, multi-member counts, and pre-existing ratings.
            let day_ms: i64 = 86_400_000;
            let day_bases = [base_ts, base_ts + day_ms, base_ts + 2 * day_ms];
            let still_a = find_blob(&blobs, "list-still-a.png")?;
            let still_b = find_blob(&blobs, "list-still-b.png")?;
            let still_c = find_blob(&blobs, "list-still-c.png")?;
            let video_a = find_blob(&blobs, "list-video-a.mp4")?;
            let video_b = find_blob(&blobs, "list-video-b.mp4")?;

            for idx in 1..=36usize {
                let title = format!("Catalog Entry {idx:02}");
                let day_ts = day_bases[(idx - 1) / 12] + ((idx as i64) * 1_000);
                let rating = match idx % 4 {
                    0 => Some(100),
                    1 => None,
                    2 => Some(80),
                    _ => Some(60),
                };
                let arts: Vec<SeedArtifactSpec<'_>> = if idx % 3 == 0 {
                    let duration = match (idx / 3) % 3 {
                        0 => 1_500,
                        1 => 45_000,
                        _ => 125_000,
                    };
                    vec![SeedArtifactSpec {
                        blob: if idx % 2 == 0 { video_a } else { video_b },
                        media_kind: "video",
                        width: 32,
                        height: 32,
                        duration_ms: Some(duration),
                        page_ordinal: None,
                        import_ts_ms: day_ts,
                    }]
                } else if idx % 5 == 0 {
                    // Multi-member gallery work (3 members)
                    vec![
                        SeedArtifactSpec {
                            blob: still_a,
                            media_kind: "image",
                            width: 32,
                            height: 32,
                            duration_ms: None,
                            page_ordinal: Some(1),
                            import_ts_ms: day_ts,
                        },
                        SeedArtifactSpec {
                            blob: still_b,
                            media_kind: "image",
                            width: 32,
                            height: 32,
                            duration_ms: None,
                            page_ordinal: Some(2),
                            import_ts_ms: day_ts + 1,
                        },
                        SeedArtifactSpec {
                            blob: still_c,
                            media_kind: "image",
                            width: 32,
                            height: 32,
                            duration_ms: None,
                            page_ordinal: Some(3),
                            import_ts_ms: day_ts + 2,
                        },
                    ]
                } else {
                    let blob = match idx % 3 {
                        1 => still_a,
                        _ => still_b,
                    };
                    vec![SeedArtifactSpec {
                        blob,
                        media_kind: "image",
                        width: 32,
                        height: 32,
                        duration_ms: None,
                        page_ordinal: Some(1),
                        import_ts_ms: day_ts,
                    }]
                };
                let (id, f) = create_fixture_work(library, &title, rating, &arts).await?;
                works.insert(title, id);
                files.extend(f);
            }

            // Build a 4-level nested directory hierarchy for deep-directory bounded restore:
            // Archive Root -> 2025 Trips -> Coastal -> Dusk Frames -> leaf file.
            let dir_names = ["Archive Root", "2025 Trips", "Coastal", "Dusk Frames"];
            let mut dir_muts = Vec::new();
            for (i, name) in dir_names.iter().enumerate() {
                let tid = format!("dir-{i}");
                dir_muts.push(ItemMutation::Create {
                    temp_id: tid.clone(),
                    kind: ItemContentKind::Metadata,
                    types: vec![DIRECTORY_TYPE.into()],
                    title: (*name).to_owned(),
                    properties: [(SOURCE_PROVIDER.into(), "fixture".into())].into(),
                    file: None,
                });
                if i > 0 {
                    dir_muts.push(ItemMutation::Link {
                        temp_id: format!("dir-link-{i}"),
                        parent: ItemRef::Temp(format!("dir-{}", i - 1)),
                        child: ItemRef::Temp(tid),
                        relation: DIRECTORY_RELATION.into(),
                        types: Vec::new(),
                        name: (*name).to_owned(),
                        properties: Default::default(),
                        order: ItemOrderTarget::End,
                    });
                }
            }
            if let Some(leaf_file) = files.first() {
                dir_muts.push(ItemMutation::Link {
                    temp_id: "dir-leaf-file".into(),
                    parent: ItemRef::Temp("dir-3".into()),
                    child: ItemRef::Id(leaf_file.file_item_id.clone()),
                    relation: DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    name: leaf_file.filename.clone(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                });
            }
            let dir_res = library
                .apply(uuid::Uuid::now_v7().to_string(), None, dir_muts)
                .await
                .map_err(|e| e.to_string())?;
            if !dir_res.receipt.applied || !dir_res.receipt.durable {
                return Err("directory fixture write was not durable".into());
            }
            for (i, name) in dir_names.iter().enumerate() {
                let id = dir_res
                    .created_items
                    .get(&format!("dir-{i}"))
                    .ok_or("missing seeded directory id")?
                    .clone();
                directories.push(serde_json::json!({
                    "depth": i,
                    "name": name,
                    "item_id": id,
                }));
            }
        }
    }

    library
        .catalog()
        .warm_search()
        .await
        .map_err(|e| e.to_string())?;

    Ok(serde_json::json!({
        "scenario": scenario.as_str(),
        "works": works,
        "files": files,
        "directories": directories,
        "saved_views": saved_views,
    })
    .to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scenario2_media_blobs_are_real_decodable_png_and_mp4_with_video_and_audio() {
        let blobs = scenario_media_blobs(SmokeScenario::PublishAndMedia).unwrap();
        assert_eq!(blobs.len(), 6);
        let mut seen_hashes = std::collections::BTreeSet::new();
        let mut png_count = 0usize;
        let mut mp4_count = 0usize;
        for blob in &blobs {
            assert!(
                seen_hashes.insert(blob.hash.clone()),
                "distinct fixture media blobs must have unique BLAKE3 hashes"
            );
            assert_eq!(blob.bytes.len() as u64, blob.size);
            assert_eq!(
                blake3::hash(&blob.bytes).to_hex().as_str(),
                blob.hash.as_str()
            );
            assert!(resolve_smoke_media_blob(&blob.hash, blob.size, &blob.media_type).is_some());
            match blob.media_type.as_str() {
                "image/png" => {
                    let info = verify_png_decodable(&blob.bytes).expect("valid decodable PNG");
                    assert_eq!(info.width, 32);
                    assert_eq!(info.height, 32);
                    png_count += 1;
                }
                "video/mp4" => {
                    let info = verify_mp4_has_video_and_audio(&blob.bytes)
                        .expect("valid MP4 with video + audio");
                    assert!(info.moov_before_mdat, "MP4 must be faststart");
                    assert!(info.duration_ms >= 1_000);
                    assert!(info.video_sample_count > 0);
                    assert!(info.audio_sample_count > 0);
                    mp4_count += 1;
                }
                other => panic!("unexpected media type: {other}"),
            }
        }
        assert_eq!(png_count, 4);
        assert_eq!(mp4_count, 2);
        // Unknown hash / tampered size must NEVER resolve.
        assert!(resolve_smoke_media_blob(&"0".repeat(64), 100, "image/png").is_none());
        assert!(resolve_smoke_media_blob(&blobs[0].hash, blobs[0].size + 1, "image/png").is_none());
    }
}
