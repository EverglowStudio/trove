//! Fast VA-API / CPU FFmpeg + ffprobe single-pass media extractor for videos and images.
//!
//! - Video Pass 1: single FFmpeg process piping raw 128x128 8-bit grayscale frames
//!   (VA-API decode when configured & available, automatic CPU fallback) -> PDQ +
//!   `flip_y` + quality filtering + adaptive duplicate pruning.
//! - Video Pass 2: single FFmpeg process with up to 6 fast `-ss` seeks piping native-res
//!   (width capped at 2560px only if >4K) grayscale frames -> `cropdetect` + `clarity`.
//! - Image path: native pure-Rust decoding via `image` crate with FFmpeg fallback.
//! - Every subprocess enforces a strict wall-clock timeout and `.kill_on_drop(true)`.

use crate::{
    clarity::{ClarityReport, MediaTechMeta, OwnedGrayFrame, normalize_codec, score_frames},
    contract::{ANALYSIS_VERSION, MAX_VPDQ_SUMMARY_BYTES, MAX_VPDQ_SUMMARY_FRAMES, MediaKind},
    pdq::{PdqHash, PdqHasher},
};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use thiserror::Error;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

const VPDQ_BLOB_MAGIC: &[u8; 6] = b"TVPDQ1";
const VPDQ_FRAME_BYTES: usize = 4 + 1 + 32 + 32;
const MAX_VPDQ_FRAMES: usize = 192;
const PASS1_DIM: usize = 128;
const PASS1_FRAME_BYTES: usize = PASS1_DIM * PASS1_DIM;
const PASS1_MAX_RAW_FRAMES: u64 = 100_000;
const PASS2_MAX_WIDTH: u32 = 2560;
const PASS2_MAX_HEIGHT: u32 = 1440;
const PASS2_MAX_PIXELS: usize = (PASS2_MAX_WIDTH as usize) * (PASS2_MAX_HEIGHT as usize);
const PASS2_MAX_SAMPLES: usize = 6;
const MAX_FFPROBE_STDOUT_BYTES: u64 = 4 * 1024 * 1024;
const MAX_SUBPROCESS_STDERR_BYTES: u64 = 256 * 1024;
const MIN_QUALITY_THRESHOLD: u8 = 50;
const DEFAULT_PRUNE_DIST: u32 = 12;

/// Extraction configuration shared across worker tasks.
#[derive(Clone, Debug)]
pub struct ExtractConfig {
    pub vaapi_device: Option<PathBuf>,
    pub ffmpeg_bin: PathBuf,
    pub ffprobe_bin: PathBuf,
    pub timeout_secs: u64,
    pub cpu_threads: u32,
}

impl Default for ExtractConfig {
    fn default() -> Self {
        Self {
            vaapi_device: None,
            ffmpeg_bin: PathBuf::from("ffmpeg"),
            ffprobe_bin: PathBuf::from("ffprobe"),
            timeout_secs: 240,
            cpu_threads: 2,
        }
    }
}

/// Errors produced during probing, decoding, or fingerprinting.
#[derive(Debug, Error)]
pub enum ExtractError {
    #[error("file not found: {0}")]
    MissingFile(PathBuf),
    #[error("subprocess timed out after {0}s")]
    Timeout(u64),
    #[error("ffprobe failed: {0}")]
    ProbeFailed(String),
    #[error("no decodable video stream found")]
    NoVideoStream,
    #[error("ffmpeg decode failed: {0}")]
    DecodeFailed(String),
    #[error("image decode failed: {0}")]
    ImageDecodeFailed(String),
    #[error("invalid fingerprint blob: {0}")]
    InvalidBlob(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

impl ExtractError {
    /// Whether this failure is transient (missing CAS object, subprocess timeout,
    /// or IO error) and should be retried with exponential backoff.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::MissingFile(_) | Self::Timeout(_) | Self::Io(_))
    }
}

/// Single keyframe entry in a canonical VPDQ track.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VpdqFrame {
    /// Timestamp in hundredths of a second (`t_hs`).
    pub t_hs: u32,
    /// Meta PDQ gradient quality (`0..=100`).
    pub quality: u8,
    /// Original orientation 256-bit PDQ hash.
    pub hash: PdqHash,
    /// Horizontal-mirror (`flip_y`) 256-bit PDQ hash.
    pub flip_y: PdqHash,
}

/// Decoded full VPDQ track stored in SQLite (`vpdq_blob`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VpdqTrack {
    pub media_kind: MediaKind,
    pub duration_ms: u64,
    pub crop: [u8; 4],
    pub frames: Vec<VpdqFrame>,
}

/// Complete analysis output for one CAS file (video or image).
#[derive(Clone, Debug)]
pub struct AnalyzedMedia {
    pub media_kind: MediaKind,
    pub analysis_version: i64,
    pub fp_algo: String,
    pub fp_digest: String,
    pub pdq_hex: String,
    pub duration_ms: u64,
    pub width: u32,
    pub height: u32,
    pub effective_resolution: i64,
    pub codec: String,
    pub bitrate_bps: u64,
    pub fps_milli: u32,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub clarity_flags: i64,
    pub crop: [u8; 4],
    pub vpdq_blob: Vec<u8>,
    pub vpdq_summary_json: String,
    pub frames: Vec<VpdqFrame>,
}

/// Technical probe result from `ffprobe`.
#[derive(Clone, Debug)]
pub struct VideoProbe {
    /// Container stream index of the selected non-cover video stream (`-map 0:<index>`).
    pub stream_index: usize,
    pub duration_ms: u64,
    pub width: u32,
    pub height: u32,
    pub codec: String,
    pub bitrate_bps: u64,
    pub fps_milli: u32,
    pub bit_depth: u8,
    pub file_size: u64,
}

/// Encode a `VpdqTrack` into canonical little-endian binary bytes.
pub fn encode_vpdq_blob(track: &VpdqTrack) -> Vec<u8> {
    let count = track.frames.len().min(u16::MAX as usize);
    let mut out = Vec::with_capacity(6 + 1 + 8 + 4 + 2 + count * VPDQ_FRAME_BYTES);
    out.extend_from_slice(VPDQ_BLOB_MAGIC);
    out.push(match track.media_kind {
        MediaKind::Video => 1,
        MediaKind::Image => 2,
    });
    out.extend_from_slice(&track.duration_ms.to_le_bytes());
    out.extend_from_slice(&track.crop);
    out.extend_from_slice(&(count as u16).to_le_bytes());
    for frame in track.frames.iter().take(count) {
        out.extend_from_slice(&frame.t_hs.to_le_bytes());
        out.push(frame.quality);
        out.extend_from_slice(frame.hash.as_bytes());
        out.extend_from_slice(frame.flip_y.as_bytes());
    }
    out
}

/// Decode a `VpdqTrack` from canonical binary bytes stored in SQLite.
pub fn decode_vpdq_blob(bytes: &[u8]) -> Result<VpdqTrack, ExtractError> {
    if bytes.len() < 21 || &bytes[0..6] != VPDQ_BLOB_MAGIC {
        return Err(ExtractError::InvalidBlob(
            "bad magic or truncated header".into(),
        ));
    }
    let media_kind = match bytes[6] {
        1 => MediaKind::Video,
        2 => MediaKind::Image,
        other => {
            return Err(ExtractError::InvalidBlob(format!(
                "unknown media_kind tag {other}"
            )));
        }
    };
    let duration_ms = u64::from_le_bytes(bytes[7..15].try_into().unwrap());
    let crop = [bytes[15], bytes[16], bytes[17], bytes[18]];
    let count = usize::from(u16::from_le_bytes(bytes[19..21].try_into().unwrap()));
    let expected = 21 + count * VPDQ_FRAME_BYTES;
    if bytes.len() != expected {
        return Err(ExtractError::InvalidBlob(format!(
            "length mismatch: expected {expected}, got {}",
            bytes.len()
        )));
    }
    let mut frames = Vec::with_capacity(count);
    let mut offset = 21;
    for _ in 0..count {
        let t_hs = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap());
        let quality = bytes[offset + 4];
        let mut h_bytes = [0u8; 32];
        let mut f_bytes = [0u8; 32];
        h_bytes.copy_from_slice(&bytes[offset + 5..offset + 37]);
        f_bytes.copy_from_slice(&bytes[offset + 37..offset + 69]);
        frames.push(VpdqFrame {
            t_hs,
            quality,
            hash: PdqHash::from_bytes(h_bytes),
            flip_y: PdqHash::from_bytes(f_bytes),
        });
        offset += VPDQ_FRAME_BYTES;
    }
    Ok(VpdqTrack {
        media_kind,
        duration_ms,
        crop,
        frames,
    })
}

/// Build the compact CRDT `trove:media:vpdq_summary` JSON string guaranteed `<= 2048` bytes.
pub fn build_vpdq_summary_json(track: &VpdqTrack) -> String {
    let dur_ds = (track.duration_ms / 100).min(u64::from(u32::MAX)) as u32;
    let mut limit = MAX_VPDQ_SUMMARY_FRAMES.min(track.frames.len());
    loop {
        let selected = select_evenly_spaced_high_quality(&track.frames, limit);
        let frames_json: Vec<serde_json::Value> = selected
            .iter()
            .map(|f| serde_json::json!([f.t_hs, f.quality, f.hash.to_hex()]))
            .collect();
        let val = serde_json::json!({
            "v": 1,
            "kind": track.media_kind.as_str(),
            "dur_ds": dur_ds,
            "crop": track.crop,
            "frames": frames_json,
        });
        let encoded = serde_json::to_string(&val).expect("vpdq summary JSON serialization");
        if encoded.len() <= MAX_VPDQ_SUMMARY_BYTES || limit == 0 {
            return encoded;
        }
        limit -= 1;
    }
}

fn select_evenly_spaced_high_quality(frames: &[VpdqFrame], max_count: usize) -> Vec<VpdqFrame> {
    if max_count == 0 || frames.is_empty() {
        return Vec::new();
    }
    if frames.len() <= max_count {
        return frames.to_vec();
    }
    let mut out = Vec::with_capacity(max_count);
    for bucket in 0..max_count {
        let start = (bucket * frames.len()) / max_count;
        let end = (((bucket + 1) * frames.len()) / max_count)
            .max(start + 1)
            .min(frames.len());
        let best = frames[start..end]
            .iter()
            .max_by_key(|f| f.quality)
            .copied()
            .unwrap();
        out.push(best);
    }
    out
}

/// Pick the representative PDQ hash: highest-quality frame, breaking ties by
/// proximity to the middle of the timeline.
pub fn pick_representative_hash(frames: &[VpdqFrame], duration_ms: u64) -> PdqHash {
    let mid_hs = (duration_ms / 20).min(u64::from(u32::MAX)) as u32;
    frames
        .iter()
        .max_by(|a, b| {
            a.quality
                .cmp(&b.quality)
                .then_with(|| b.t_hs.abs_diff(mid_hs).cmp(&a.t_hs.abs_diff(mid_hs)))
        })
        .map(|f| f.hash)
        .unwrap_or(PdqHash::ZERO)
}

/// Analyze either a video or image file according to `media_kind`.
pub async fn analyze_media(
    path: &Path,
    media_kind: MediaKind,
    config: &ExtractConfig,
) -> Result<AnalyzedMedia, ExtractError> {
    if !path.exists() {
        return Err(ExtractError::MissingFile(path.to_path_buf()));
    }
    match media_kind {
        MediaKind::Video => analyze_video(path, config).await,
        MediaKind::Image => analyze_image(path, config).await,
    }
}

/// Analyze a video file: ffprobe -> Pass 1 VPDQ keyframes -> Pass 2 clarity scoring.
pub async fn analyze_video(
    path: &Path,
    config: &ExtractConfig,
) -> Result<AnalyzedMedia, ExtractError> {
    let probe = probe_video(path, config).await?;
    let frames = extract_video_vpdq(path, &probe, config).await?;
    let clarity_frames = extract_video_clarity_frames(path, &probe, &frames, config).await?;

    let borrowed: Vec<_> = clarity_frames.iter().map(OwnedGrayFrame::as_ref).collect();
    let tech = MediaTechMeta {
        media_kind: MediaKind::Video,
        orig_width: probe.width,
        orig_height: probe.height,
        codec: probe.codec.clone(),
        bitrate_bps: probe.bitrate_bps,
        fps_milli: probe.fps_milli,
        bit_depth: probe.bit_depth,
        file_size: probe.file_size,
    };
    let clarity = score_frames(&borrowed, &tech);

    Ok(assemble_analyzed_media(
        MediaKind::Video,
        probe.duration_ms,
        probe.width,
        probe.height,
        probe.codec,
        probe.bitrate_bps,
        probe.fps_milli,
        frames,
        clarity,
    ))
}

/// Analyze a still image file via `image` crate (with FFmpeg fallback for exotic formats).
pub async fn analyze_image(
    path: &Path,
    config: &ExtractConfig,
) -> Result<AnalyzedMedia, ExtractError> {
    let path_owned = path.to_path_buf();
    let native_res = tokio::task::spawn_blocking(move || decode_image_native(&path_owned))
        .await
        .map_err(|e| ExtractError::ImageDecodeFailed(e.to_string()))?;

    match native_res {
        Ok(decoded) => Ok(decoded),
        Err(native_err) => {
            tracing::debug!(
                path = %path.display(),
                error = %native_err,
                "native image decode failed, falling back to ffmpeg"
            );
            analyze_image_ffmpeg_fallback(path, config).await
        }
    }
}

fn decode_image_native(path: &Path) -> Result<AnalyzedMedia, ExtractError> {
    let file_size = std::fs::metadata(path)?.len();
    let reader = image::ImageReader::open(path)
        .map_err(|e| ExtractError::ImageDecodeFailed(e.to_string()))?
        .with_guessed_format()
        .map_err(|e| ExtractError::ImageDecodeFailed(e.to_string()))?;
    let codec = match reader.format() {
        Some(image::ImageFormat::Jpeg) => "jpeg",
        Some(image::ImageFormat::Png) => "png",
        Some(image::ImageFormat::WebP) => "webp",
        Some(image::ImageFormat::Gif) => "gif",
        Some(image::ImageFormat::Bmp) => "bmp",
        Some(image::ImageFormat::Tiff) => "tiff",
        Some(image::ImageFormat::Avif) => "avif",
        _ => "unknown",
    }
    .to_owned();
    let dyn_img = reader
        .decode()
        .map_err(|e| ExtractError::ImageDecodeFailed(e.to_string()))?;
    let rgb = dyn_img.to_rgb8();
    let width = rgb.width();
    let height = rgb.height();
    let raw_rgb = rgb.as_raw();

    let mut hasher = PdqHasher::new();
    let pdq = hasher
        .hash_rgb_u8(raw_rgb, width as usize, height as usize)
        .map_err(|e| ExtractError::ImageDecodeFailed(e.to_string()))?;

    // Build exact BT.601 luma plane for clarity scoring.
    let mut luma = Vec::with_capacity((width as usize) * (height as usize));
    for px in raw_rgb.as_chunks::<3>().0 {
        let y = 0.299 * f32::from(px[0]) + 0.587 * f32::from(px[1]) + 0.114 * f32::from(px[2]);
        luma.push(y.round().clamp(0.0, 255.0) as u8);
    }
    let frame = OwnedGrayFrame {
        width: width as usize,
        height: height as usize,
        data: luma,
    };
    let tech = MediaTechMeta {
        media_kind: MediaKind::Image,
        orig_width: width,
        orig_height: height,
        codec: codec.clone(),
        bitrate_bps: 0,
        fps_milli: 0,
        bit_depth: 8,
        file_size,
    };
    let clarity = score_frames(&[frame.as_ref()], &tech);
    let frames = vec![VpdqFrame {
        t_hs: 0,
        quality: pdq.quality,
        hash: pdq.hash,
        flip_y: pdq.flip_y,
    }];

    Ok(assemble_analyzed_media(
        MediaKind::Image,
        0,
        width,
        height,
        codec,
        0,
        0,
        frames,
        clarity,
    ))
}

async fn analyze_image_ffmpeg_fallback(
    path: &Path,
    config: &ExtractConfig,
) -> Result<AnalyzedMedia, ExtractError> {
    let probe = probe_video(path, config).await?;
    let (sample_w, sample_h) = compute_pass2_dims(probe.width, probe.height);
    let stream_map = format!("0:{}", probe.stream_index);
    let mut args = vec![
        "-v".into(),
        "error".into(),
        "-nostdin".into(),
        "-noautorotate".into(),
        "-i".into(),
        path.to_string_lossy().into_owned(),
        "-map".into(),
        stream_map,
        "-frames:v".into(),
        "1".into(),
    ];
    let vf = if sample_w != probe.width || sample_h != probe.height {
        format!("scale={sample_w}:{sample_h}:flags=area,format=gray")
    } else {
        "format=gray".into()
    };
    args.extend([
        "-vf".into(),
        vf,
        "-f".into(),
        "rawvideo".into(),
        "-pix_fmt".into(),
        "gray".into(),
        "pipe:1".into(),
    ]);
    let frame_bytes = (sample_w as usize) * (sample_h as usize);
    let raw = run_ffmpeg_stdout_bounded(
        &config.ffmpeg_bin,
        &args,
        frame_bytes as u64,
        config.timeout_secs,
    )
    .await?;
    if raw.len() < frame_bytes {
        return Err(ExtractError::ImageDecodeFailed(
            "ffmpeg fallback produced truncated image frame".into(),
        ));
    }
    let data = raw[..frame_bytes].to_vec();
    let mut hasher = PdqHasher::new();
    let pdq = hasher
        .hash_luma_u8(&data, sample_w as usize, sample_h as usize)
        .map_err(|e| ExtractError::ImageDecodeFailed(e.to_string()))?;
    let frame = OwnedGrayFrame {
        width: sample_w as usize,
        height: sample_h as usize,
        data,
    };
    let tech = MediaTechMeta {
        media_kind: MediaKind::Image,
        orig_width: probe.width,
        orig_height: probe.height,
        codec: probe.codec.clone(),
        bitrate_bps: 0,
        fps_milli: 0,
        bit_depth: probe.bit_depth,
        file_size: probe.file_size,
    };
    let clarity = score_frames(&[frame.as_ref()], &tech);
    let frames = vec![VpdqFrame {
        t_hs: 0,
        quality: pdq.quality,
        hash: pdq.hash,
        flip_y: pdq.flip_y,
    }];

    Ok(assemble_analyzed_media(
        MediaKind::Image,
        0,
        probe.width,
        probe.height,
        probe.codec,
        0,
        0,
        frames,
        clarity,
    ))
}

#[allow(clippy::too_many_arguments)]
fn assemble_analyzed_media(
    media_kind: MediaKind,
    duration_ms: u64,
    width: u32,
    height: u32,
    codec: String,
    bitrate_bps: u64,
    fps_milli: u32,
    frames: Vec<VpdqFrame>,
    clarity: ClarityReport,
) -> AnalyzedMedia {
    let pdq_hex = pick_representative_hash(&frames, duration_ms).to_hex();
    let track = VpdqTrack {
        media_kind,
        duration_ms,
        crop: clarity.crop_normalized,
        frames,
    };
    let vpdq_blob = encode_vpdq_blob(&track);
    let fp_digest = blake3::hash(&vpdq_blob).to_hex().to_string();
    let vpdq_summary_json = build_vpdq_summary_json(&track);

    AnalyzedMedia {
        media_kind,
        analysis_version: ANALYSIS_VERSION,
        fp_algo: media_kind.fp_algo().to_owned(),
        fp_digest,
        pdq_hex,
        duration_ms,
        width,
        height,
        effective_resolution: clarity.effective_resolution,
        codec: normalize_codec(&codec),
        bitrate_bps,
        fps_milli,
        clarity_score: clarity.clarity_score,
        clarity_grade: clarity.clarity_grade.to_owned(),
        clarity_flags: clarity.clarity_flags,
        crop: clarity.crop_normalized,
        vpdq_blob,
        vpdq_summary_json,
        frames: track.frames,
    }
}

#[derive(Debug, Deserialize)]
struct FfprobeOutput {
    #[serde(default)]
    streams: Vec<FfprobeStream>,
    #[serde(default)]
    format: Option<FfprobeFormat>,
}

#[derive(Debug, Deserialize)]
struct FfprobeStream {
    index: Option<usize>,
    codec_type: Option<String>,
    codec_name: Option<String>,
    width: Option<u32>,
    height: Option<u32>,
    duration: Option<String>,
    bit_rate: Option<String>,
    avg_frame_rate: Option<String>,
    r_frame_rate: Option<String>,
    pix_fmt: Option<String>,
    bits_per_raw_sample: Option<String>,
    #[serde(default)]
    disposition: Option<FfprobeDisposition>,
}

#[derive(Debug, Deserialize)]
struct FfprobeDisposition {
    #[serde(default)]
    attached_pic: i32,
}

#[derive(Debug, Deserialize)]
struct FfprobeFormat {
    duration: Option<String>,
    bit_rate: Option<String>,
    size: Option<String>,
}

/// Probe stream metadata using `ffprobe` with strict timeout and bounded stdout/stderr.
pub async fn probe_video(path: &Path, config: &ExtractConfig) -> Result<VideoProbe, ExtractError> {
    let timeout_secs = config.timeout_secs.clamp(5, 30);
    let mut cmd = Command::new(&config.ffprobe_bin);
    cmd.args([
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
    ])
    .arg(path)
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    let (status, stdout, stdout_truncated, stderr) = run_command_bounded(
        cmd,
        MAX_FFPROBE_STDOUT_BYTES,
        MAX_SUBPROCESS_STDERR_BYTES,
        timeout_secs,
    )
    .await?;

    if stdout_truncated {
        return Err(ExtractError::ProbeFailed(format!(
            "ffprobe output exceeded {MAX_FFPROBE_STDOUT_BYTES} byte limit"
        )));
    }
    if !status.success() {
        let stderr_text = String::from_utf8_lossy(&stderr);
        return Err(ExtractError::ProbeFailed(stderr_text.trim().to_owned()));
    }

    let parsed: FfprobeOutput = serde_json::from_slice(&stdout)
        .map_err(|e| ExtractError::ProbeFailed(format!("invalid ffprobe json: {e}")))?;

    let (fallback_pos, stream) = parsed
        .streams
        .iter()
        .enumerate()
        .find(|(_, s)| {
            s.codec_type.as_deref() == Some("video")
                && s.disposition.as_ref().is_none_or(|d| d.attached_pic == 0)
        })
        .or_else(|| {
            parsed
                .streams
                .iter()
                .enumerate()
                .find(|(_, s)| s.codec_type.as_deref() == Some("video"))
        })
        .ok_or(ExtractError::NoVideoStream)?;

    let stream_index = stream.index.unwrap_or(fallback_pos);
    let width = stream.width.unwrap_or(0);
    let height = stream.height.unwrap_or(0);
    if width == 0 || height == 0 {
        return Err(ExtractError::NoVideoStream);
    }

    let file_size = parsed
        .format
        .as_ref()
        .and_then(|f| f.size.as_deref())
        .and_then(|s| s.parse::<u64>().ok())
        .or_else(|| std::fs::metadata(path).ok().map(|m| m.len()))
        .unwrap_or(0);

    let duration_secs = stream
        .duration
        .as_deref()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|d| d.is_finite() && *d > 0.0)
        .or_else(|| {
            parsed
                .format
                .as_ref()
                .and_then(|f| f.duration.as_deref())
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|d| d.is_finite() && *d > 0.0)
        })
        .unwrap_or(0.0);
    let duration_ms = (duration_secs * 1000.0).round().max(0.0) as u64;

    let bitrate_bps = stream
        .bit_rate
        .as_deref()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&b| b > 0)
        .or_else(|| {
            parsed
                .format
                .as_ref()
                .and_then(|f| f.bit_rate.as_deref())
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&b| b > 0)
        })
        .unwrap_or_else(|| {
            if duration_ms > 0 && file_size > 0 {
                file_size.saturating_mul(8000) / duration_ms
            } else {
                0
            }
        });

    let fps_milli = stream
        .avg_frame_rate
        .as_deref()
        .and_then(parse_rational_milli)
        .filter(|&f| f > 0)
        .or_else(|| {
            stream
                .r_frame_rate
                .as_deref()
                .and_then(parse_rational_milli)
        })
        .unwrap_or(0);

    let bit_depth = stream
        .bits_per_raw_sample
        .as_deref()
        .and_then(|s| s.parse::<u8>().ok())
        .filter(|&b| b >= 8)
        .unwrap_or_else(|| infer_bit_depth(stream.pix_fmt.as_deref()));

    let codec = normalize_codec(stream.codec_name.as_deref().unwrap_or("unknown"));

    Ok(VideoProbe {
        stream_index,
        duration_ms,
        width,
        height,
        codec,
        bitrate_bps,
        fps_milli,
        bit_depth,
        file_size,
    })
}

fn parse_rational_milli(raw: &str) -> Option<u32> {
    let (num_s, den_s) = raw.split_once('/')?;
    let num: f64 = num_s.parse().ok()?;
    let den: f64 = den_s.parse().ok()?;
    if !num.is_finite() || !den.is_finite() || den <= 0.0 || num <= 0.0 {
        return None;
    }
    let milli = (num * 1000.0 / den).round();
    if milli > f64::from(u32::MAX) {
        None
    } else {
        Some(milli as u32)
    }
}

fn infer_bit_depth(pix_fmt: Option<&str>) -> u8 {
    let Some(pf) = pix_fmt else {
        return 8;
    };
    let lower = pf.to_ascii_lowercase();
    if lower.contains("12le") || lower.contains("12be") || lower.contains("p012") {
        12
    } else if lower.contains("10le") || lower.contains("10be") || lower.contains("p010") {
        10
    } else {
        8
    }
}

fn adaptive_fps_filter(duration_ms: u64) -> (&'static str, u64) {
    if duration_ms <= 90_000 {
        ("fps=1", 1000)
    } else if duration_ms <= 1_800_000 {
        ("fps=1/2", 2000)
    } else {
        ("fps=1/4", 4000)
    }
}

/// Video Pass 1: stream 128x128 grayscale keyframes over stdout -> VPDQ frames.
async fn extract_video_vpdq(
    path: &Path,
    probe: &VideoProbe,
    config: &ExtractConfig,
) -> Result<Vec<VpdqFrame>, ExtractError> {
    let (fps_expr, step_ms) = adaptive_fps_filter(probe.duration_ms);
    let vf = format!("{fps_expr},scale={PASS1_DIM}:{PASS1_DIM}:flags=area,format=gray");

    let use_vaapi = config.vaapi_device.as_ref().is_some_and(|dev| dev.exists());

    let mut frames = if use_vaapi {
        let dev = config.vaapi_device.as_ref().unwrap();
        match run_pass1_stream(
            path,
            probe.stream_index,
            &vf,
            step_ms,
            true,
            Some(dev),
            config,
        )
        .await
        {
            Ok(f) if !f.is_empty() => f,
            Ok(_) => {
                tracing::debug!(
                    path = %path.display(),
                    "VA-API pass 1 returned 0 frames; falling back to CPU decode"
                );
                run_pass1_stream(path, probe.stream_index, &vf, step_ms, true, None, config).await?
            }
            Err(err) => {
                tracing::debug!(
                    path = %path.display(),
                    error = %err,
                    "VA-API pass 1 failed; falling back to CPU decode"
                );
                run_pass1_stream(path, probe.stream_index, &vf, step_ms, true, None, config).await?
            }
        }
    } else {
        run_pass1_stream(path, probe.stream_index, &vf, step_ms, true, None, config).await?
    };

    // If a video has very sparse GOP keyframes (e.g. 1 I-frame every 10s on a short clip),
    // re-run lightweight 128x128 CPU pass without `-skip_frame nokey` so we get dense frames.
    if frames.len() < 3
        && probe.duration_ms >= 3000
        && let Ok(dense) =
            run_pass1_stream(path, probe.stream_index, &vf, step_ms, false, None, config).await
        && dense.len() > frames.len()
    {
        frames = dense;
    }

    if frames.is_empty() {
        return Err(ExtractError::DecodeFailed(
            "no decodable frames produced in Pass 1".into(),
        ));
    }

    Ok(frames)
}

async fn run_pass1_stream(
    path: &Path,
    stream_index: usize,
    vf: &str,
    step_ms: u64,
    skip_nokey: bool,
    vaapi_device: Option<&Path>,
    config: &ExtractConfig,
) -> Result<Vec<VpdqFrame>, ExtractError> {
    let mut cmd = Command::new(&config.ffmpeg_bin);
    cmd.args(["-v", "error", "-nostdin"]);
    if let Some(dev) = vaapi_device {
        cmd.args(["-hwaccel", "vaapi", "-hwaccel_device"]).arg(dev);
    } else {
        cmd.args(["-threads", &config.cpu_threads.to_string()]);
    }
    if skip_nokey {
        cmd.args(["-skip_frame", "nokey"]);
    }
    let stream_map = format!("0:{stream_index}");
    cmd.arg("-i")
        .arg(path)
        .args([
            "-map",
            &stream_map,
            "-an",
            "-sn",
            "-dn",
            "-vf",
            vf,
            "-f",
            "rawvideo",
            "-pix_fmt",
            "gray",
            "pipe:1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd.spawn()?;
    let mut stdout = child.stdout.take().expect("stdout piped");
    let stderr = child.stderr.take().expect("stderr piped");

    let stderr_task = tokio::spawn(async move {
        read_bounded_async(stderr, MAX_SUBPROCESS_STDERR_BYTES)
            .await
            .map(|(b, _)| b)
            .unwrap_or_default()
    });

    let read_future = async {
        let mut hasher = PdqHasher::new();
        let mut frame_buf = vec![0u8; PASS1_FRAME_BYTES];
        let mut raw_frames: Vec<VpdqFrame> = Vec::new();
        let mut frame_idx = 0u64;

        while frame_idx < PASS1_MAX_RAW_FRAMES {
            let mut filled = 0usize;
            while filled < PASS1_FRAME_BYTES {
                let n = stdout.read(&mut frame_buf[filled..]).await?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled < PASS1_FRAME_BYTES {
                break;
            }
            let pdq = hasher
                .hash_luma_u8(&frame_buf, PASS1_DIM, PASS1_DIM)
                .map_err(|e| ExtractError::DecodeFailed(e.to_string()))?;
            let t_hs = ((frame_idx * step_ms) / 10).min(u64::from(u32::MAX)) as u32;
            raw_frames.push(VpdqFrame {
                t_hs,
                quality: pdq.quality,
                hash: pdq.hash,
                flip_y: pdq.flip_y,
            });
            frame_idx += 1;
        }
        if frame_idx >= PASS1_MAX_RAW_FRAMES {
            let _ = child.kill().await;
        }

        let status = child.wait().await?;
        let stderr_bytes = stderr_task.await.unwrap_or_default();
        if !status.success() && raw_frames.is_empty() {
            return Err(ExtractError::DecodeFailed(
                String::from_utf8_lossy(&stderr_bytes).trim().to_owned(),
            ));
        }
        Ok(prune_vpdq_frames(raw_frames))
    };

    tokio::time::timeout(Duration::from_secs(config.timeout_secs), read_future)
        .await
        .map_err(|_| ExtractError::Timeout(config.timeout_secs))?
}

/// Filter low-quality frames (`q < 50`, with dark-video fallback) and prune
/// consecutive duplicates (`D_prune = 12`, adaptively raised if `> 192` frames).
pub fn prune_vpdq_frames(raw_frames: Vec<VpdqFrame>) -> Vec<VpdqFrame> {
    if raw_frames.is_empty() {
        return Vec::new();
    }
    let mut qualified: Vec<VpdqFrame> = raw_frames
        .iter()
        .copied()
        .filter(|f| f.quality >= MIN_QUALITY_THRESHOLD)
        .collect();

    if qualified.is_empty() {
        // Fallback for very low-contrast/dark clips: keep >=10 quality or single sharpest frame.
        qualified = raw_frames
            .iter()
            .copied()
            .filter(|f| f.quality >= 10)
            .collect();
        if qualified.is_empty()
            && let Some(best) = raw_frames.iter().max_by_key(|f| f.quality).copied()
        {
            qualified.push(best);
        }
    }

    let mut kept = prune_consecutive(&qualified, DEFAULT_PRUNE_DIST);
    for d in [16u32, 20, 24, 28, 32] {
        if kept.len() <= MAX_VPDQ_FRAMES {
            break;
        }
        kept = prune_consecutive(&kept, d);
    }
    if kept.len() > MAX_VPDQ_FRAMES {
        kept = select_evenly_spaced_high_quality(&kept, MAX_VPDQ_FRAMES);
    }
    kept
}

fn prune_consecutive(frames: &[VpdqFrame], min_hamming: u32) -> Vec<VpdqFrame> {
    let mut out: Vec<VpdqFrame> = Vec::with_capacity(frames.len().min(MAX_VPDQ_FRAMES));
    for &frame in frames {
        if let Some(prev) = out.last()
            && prev.hash.hamming_distance(&frame.hash) <= min_hamming
        {
            continue;
        }
        out.push(frame);
    }
    out
}

/// Compute bounded Pass 2 clarity sampling dimensions capping BOTH width (`<= 2560`)
/// and height (`<= 1440`) while preserving aspect ratio and enforcing a hard pixel cap
/// (`<= 2560 * 1440` per frame) so malformed tall/wide videos can never OOM.
pub fn compute_pass2_dims(width: u32, height: u32) -> (u32, u32) {
    let w = width.max(1);
    let h = height.max(1);
    if w <= PASS2_MAX_WIDTH
        && h <= PASS2_MAX_HEIGHT
        && (w as usize).saturating_mul(h as usize) <= PASS2_MAX_PIXELS
    {
        return (w, h);
    }

    let scale_w = f64::from(PASS2_MAX_WIDTH) / f64::from(w);
    let scale_h = f64::from(PASS2_MAX_HEIGHT) / f64::from(h);
    let scale = scale_w.min(scale_h).min(1.0);

    let mut out_w = ((f64::from(w) * scale).floor() as u32).clamp(2, PASS2_MAX_WIDTH);
    let mut out_h = ((f64::from(h) * scale).floor() as u32).clamp(2, PASS2_MAX_HEIGHT);
    if out_w > 2 {
        out_w &= !1;
    }
    if out_h > 2 {
        out_h &= !1;
    }
    while (out_w as usize).saturating_mul(out_h as usize) > PASS2_MAX_PIXELS {
        if out_w >= out_h && out_w > 2 {
            out_w = (out_w - 2).max(2);
        } else if out_h > 2 {
            out_h = (out_h - 2).max(2);
        } else {
            break;
        }
    }
    (out_w, out_h)
}

fn choose_clarity_timestamps_ms(duration_ms: u64, vpdq_frames: &[VpdqFrame]) -> Vec<u64> {
    if duration_ms < 1500 {
        return vec![0];
    }
    let max_seek = duration_ms.saturating_sub(400);
    let fractions: &[f64] = if duration_ms < 5_000 {
        &[0.20, 0.50, 0.80]
    } else {
        &[0.12, 0.28, 0.44, 0.60, 0.76, 0.90]
    };

    let mut targets = Vec::with_capacity(PASS2_MAX_SAMPLES);
    for &frac in fractions {
        let nominal = ((duration_ms as f64) * frac).round() as u64;
        // Prefer a nearby high-PDQ-quality keyframe timestamp within +-4s.
        let snapped = vpdq_frames
            .iter()
            .filter(|f| f.quality >= 60)
            .map(|f| u64::from(f.t_hs) * 10)
            .filter(|&t| t <= max_seek && t.abs_diff(nominal) <= 4_000)
            .min_by_key(|&t| t.abs_diff(nominal))
            .unwrap_or_else(|| nominal.min(max_seek));
        if targets
            .last()
            .is_none_or(|&prev| snapped.abs_diff(prev) >= 300)
        {
            targets.push(snapped);
        }
    }
    if targets.is_empty() {
        targets.push(0);
    }
    targets
}

/// Video Pass 2: single FFmpeg process grabbing up to 6 bounded full-res grayscale frames
/// from the exact probed video stream (`probe.stream_index`).
async fn extract_video_clarity_frames(
    path: &Path,
    probe: &VideoProbe,
    vpdq_frames: &[VpdqFrame],
    config: &ExtractConfig,
) -> Result<Vec<OwnedGrayFrame>, ExtractError> {
    let timestamps = choose_clarity_timestamps_ms(probe.duration_ms, vpdq_frames);
    let (sample_w, sample_h) = compute_pass2_dims(probe.width, probe.height);
    let frame_bytes = (sample_w as usize) * (sample_h as usize);
    let max_stdout_bytes = (timestamps.len() * frame_bytes) as u64;
    let stream_idx = probe.stream_index;
    let stream_map = format!("0:{stream_idx}");

    let mut args = vec![
        "-v".into(),
        "error".into(),
        "-nostdin".into(),
        "-threads".into(),
        config.cpu_threads.to_string(),
    ];

    let scale_prefix = if sample_w != probe.width || sample_h != probe.height {
        format!("scale={sample_w}:{sample_h}:flags=area,")
    } else {
        String::new()
    };

    if timestamps.len() == 1 {
        args.extend([
            "-noautorotate".into(),
            "-ss".into(),
            format!("{:.3}", timestamps[0] as f64 / 1000.0),
            "-i".into(),
            path.to_string_lossy().into_owned(),
            "-map".into(),
            stream_map.clone(),
            "-an".into(),
            "-sn".into(),
            "-dn".into(),
            "-frames:v".into(),
            "1".into(),
            "-vf".into(),
            format!("{scale_prefix}format=gray"),
            "-f".into(),
            "rawvideo".into(),
            "-pix_fmt".into(),
            "gray".into(),
            "pipe:1".into(),
        ]);
    } else {
        for &ts in &timestamps {
            args.extend([
                "-noautorotate".into(),
                "-ss".into(),
                format!("{:.3}", ts as f64 / 1000.0),
                "-i".into(),
                path.to_string_lossy().into_owned(),
            ]);
        }
        let mut fc = String::new();
        let mut concat_inputs = String::new();
        for idx in 0..timestamps.len() {
            fc.push_str(&format!(
                "[{idx}:{stream_idx}]trim=start_frame=0:end_frame=1,setpts=PTS-STARTPTS,{scale_prefix}format=gray[v{idx}];"
            ));
            concat_inputs.push_str(&format!("[v{idx}]"));
        }
        fc.push_str(&format!(
            "{concat_inputs}concat=n={}:v=1:a=0[out]",
            timestamps.len()
        ));
        args.extend([
            "-filter_complex".into(),
            fc,
            "-map".into(),
            "[out]".into(),
            "-an".into(),
            "-sn".into(),
            "-dn".into(),
            "-f".into(),
            "rawvideo".into(),
            "-pix_fmt".into(),
            "gray".into(),
            "pipe:1".into(),
        ]);
    }

    let raw = match run_ffmpeg_stdout_bounded(
        &config.ffmpeg_bin,
        &args,
        max_stdout_bytes,
        config.timeout_secs,
    )
    .await
    {
        Ok(bytes) if bytes.len() >= frame_bytes => bytes,
        _ => {
            // Clean single-frame fallback from t=0 if a multi-seek hit container quirks.
            let fallback_args = vec![
                "-v".into(),
                "error".into(),
                "-nostdin".into(),
                "-threads".into(),
                config.cpu_threads.to_string(),
                "-noautorotate".into(),
                "-i".into(),
                path.to_string_lossy().into_owned(),
                "-map".into(),
                stream_map,
                "-an".into(),
                "-sn".into(),
                "-dn".into(),
                "-frames:v".into(),
                "1".into(),
                "-vf".into(),
                format!("{scale_prefix}format=gray"),
                "-f".into(),
                "rawvideo".into(),
                "-pix_fmt".into(),
                "gray".into(),
                "pipe:1".into(),
            ];
            run_ffmpeg_stdout_bounded(
                &config.ffmpeg_bin,
                &fallback_args,
                frame_bytes as u64,
                config.timeout_secs,
            )
            .await?
        }
    };

    let count = (raw.len() / frame_bytes).min(timestamps.len());
    let mut frames = Vec::with_capacity(count);
    for idx in 0..count {
        let start = idx * frame_bytes;
        frames.push(OwnedGrayFrame {
            width: sample_w as usize,
            height: sample_h as usize,
            data: raw[start..start + frame_bytes].to_vec(),
        });
    }
    if frames.is_empty() {
        return Err(ExtractError::DecodeFailed(
            "no full-res clarity frames decoded in Pass 2".into(),
        ));
    }
    Ok(frames)
}

async fn run_ffmpeg_stdout_bounded(
    ffmpeg_bin: &Path,
    args: &[String],
    max_stdout_bytes: u64,
    timeout_secs: u64,
) -> Result<Vec<u8>, ExtractError> {
    let mut cmd = Command::new(ffmpeg_bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let (status, stdout, _, stderr) = run_command_bounded(
        cmd,
        max_stdout_bytes,
        MAX_SUBPROCESS_STDERR_BYTES,
        timeout_secs,
    )
    .await?;

    if !status.success() && stdout.is_empty() {
        let stderr_text = String::from_utf8_lossy(&stderr);
        return Err(ExtractError::DecodeFailed(stderr_text.trim().to_owned()));
    }
    Ok(stdout)
}

/// Spawn a subprocess and drain stdout/stderr concurrently with hard memory caps
/// and wall-clock timeout.
async fn run_command_bounded(
    mut cmd: Command,
    max_stdout_bytes: u64,
    max_stderr_bytes: u64,
    timeout_secs: u64,
) -> Result<(std::process::ExitStatus, Vec<u8>, bool, Vec<u8>), ExtractError> {
    let mut child = cmd.spawn()?;
    let stdout = child.stdout.take().expect("stdout piped");
    let stderr = child.stderr.take().expect("stderr piped");

    let run = async {
        let (out_res, err_res) = tokio::join!(
            read_bounded_async(stdout, max_stdout_bytes),
            read_bounded_async(stderr, max_stderr_bytes),
        );
        let (out_bytes, out_truncated) = out_res?;
        let (err_bytes, _) = err_res?;
        let status = child.wait().await?;
        Ok::<_, ExtractError>((status, out_bytes, out_truncated, err_bytes))
    };

    tokio::time::timeout(Duration::from_secs(timeout_secs), run)
        .await
        .map_err(|_| ExtractError::Timeout(timeout_secs))?
}

/// Read up to `limit` bytes from `reader`, draining any excess bytes into a small
/// fixed scratch buffer so the child never stalls on a full pipe while keeping RAM bounded.
async fn read_bounded_async<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    limit: u64,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut out = Vec::with_capacity((limit.min(65536)) as usize);
    let mut limited = (&mut reader).take(limit.saturating_add(1));
    limited.read_to_end(&mut out).await?;
    let truncated = (out.len() as u64) > limit;
    if truncated {
        out.truncate(limit as usize);
        let mut sink = [0u8; 8192];
        loop {
            let n = reader.read(&mut sink).await?;
            if n == 0 {
                break;
            }
        }
    }
    Ok((out, truncated))
}
