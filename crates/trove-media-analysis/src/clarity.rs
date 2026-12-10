//! Human perceptual visual clarity scorer (`Q00..Q99`) operating on full-res
//! 8-bit grayscale (`Y`) frames.
//!
//! Combines:
//! - Pure-Rust conservative letterbox `cropdetect`
//! - 1D Hann-windowed FFT Nyquist cutoff estimation (`H_eff`) via `rustfft`
//! - Block-wise Immerkaer (1996) noise estimator (`sigma_noise`)
//! - Wang-Bovik (2002) 8x8 macroblock boundary discontinuity (`block_ratio`) +
//!   flat-block quantization dead-zone (`z_flat`)
//! - Noise-compensated canonical-scale Sobel/Tenengrad edge sharpness
//! - Sub-linear codec-normalized bitrate headroom (`BPPF_norm`) + bit depth + FPS
//! - Layer-2 aligned intra-cluster tie-breaker (`compare_aligned_clarity`)

use crate::contract::{
    CLARITY_FLAG_HEAVILY_BLOCKED, CLARITY_FLAG_HIGH_NOISE, CLARITY_FLAG_SOFT_BLURRED,
    CLARITY_FLAG_UPSCALE_SUSPECTED, MediaKind, clarity_grade,
};
use rustfft::{FftPlanner, num_complex::Complex};
use std::f64::consts::PI;

/// Borrowed row-major 8-bit grayscale (`Y`) frame.
#[derive(Clone, Copy, Debug)]
pub struct GrayFrame<'a> {
    pub width: usize,
    pub height: usize,
    pub data: &'a [u8],
}

impl<'a> GrayFrame<'a> {
    pub fn new(width: usize, height: usize, data: &'a [u8]) -> Option<Self> {
        if width == 0 || height == 0 || data.len() < width.saturating_mul(height) {
            return None;
        }
        Some(Self {
            width,
            height,
            data,
        })
    }

    #[inline]
    pub fn pixel(&self, x: usize, y: usize) -> u8 {
        self.data[y * self.width + x]
    }
}

/// Owned 8-bit grayscale frame.
#[derive(Clone, Debug)]
pub struct OwnedGrayFrame {
    pub width: usize,
    pub height: usize,
    pub data: Vec<u8>,
}

impl OwnedGrayFrame {
    pub fn as_ref(&self) -> GrayFrame<'_> {
        GrayFrame {
            width: self.width,
            height: self.height,
            data: &self.data,
        }
    }
}

/// Technical stream metadata used for codec-normalized bitrate headroom and scaling.
#[derive(Clone, Debug)]
pub struct MediaTechMeta {
    pub media_kind: MediaKind,
    /// Original full display width in pixels.
    pub orig_width: u32,
    /// Original full display height in pixels.
    pub orig_height: u32,
    /// Canonical lowercase codec name (`av1`, `hevc`, `vp9`, `h264`, `jpeg`, ...).
    pub codec: String,
    /// Bitrate in bits/sec (0 if unavailable).
    pub bitrate_bps: u64,
    /// Frame rate in milli-fps (e.g. 29970 for 29.97fps; 0 for images).
    pub fps_milli: u32,
    /// Luma bit depth (typically 8, 10, or 12).
    pub bit_depth: u8,
    /// File byte size on disk.
    pub file_size: u64,
}

/// Detected active (non-letterboxed) content region plus normalized borders `[t, b, l, r]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CropRect {
    pub x: usize,
    pub y: usize,
    pub width: usize,
    pub height: usize,
    /// Normalized `[top, bottom, left, right]` border fractions in `0..=255`.
    pub normalized: [u8; 4],
}

impl CropRect {
    pub fn full(width: usize, height: usize) -> Self {
        Self {
            x: 0,
            y: 0,
            width,
            height,
            normalized: [0, 0, 0, 0],
        }
    }
}

/// Detailed per-frame clarity diagnostics.
#[derive(Clone, Copy, Debug)]
pub struct FrameClarityMetrics {
    pub raw_q: f64,
    pub effective_height: f64,
    pub bandwidth_ratio: f64,
    pub noise_sigma: f64,
    pub block_ratio: f64,
    pub z_flat: f64,
    pub sharpness: f64,
    pub flags: i64,
}

/// Final aggregated perceptual clarity report for a video or image.
#[derive(Clone, Copy, Debug)]
pub struct ClarityReport {
    /// Integer clarity score `0..=99`.
    pub clarity_q: u8,
    /// Contract clarity score `0..=9900` (`clarity_q * 100`).
    pub clarity_score: i64,
    /// Letter grade `"S"`, `"A"`, `"B"`, `"C"`, or `"D"`.
    pub clarity_grade: &'static str,
    /// Bitmask of `CLARITY_FLAG_*` warnings.
    pub clarity_flags: i64,
    /// Estimated effective vertical spatial resolution in pixels.
    pub effective_resolution: i64,
    /// Conservative letterbox crop `[top, bottom, left, right]` in `0..=255`.
    pub crop_normalized: [u8; 4],
    pub noise_sigma: f64,
    pub block_ratio: f64,
    pub z_flat: f64,
    pub bandwidth_ratio: f64,
    pub sharpness: f64,
}

/// Normalize codec strings reported by `ffprobe` or image headers into canonical names.
pub fn normalize_codec(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "av1" | "av01" | "libaom-av1" | "libdav1d" | "svtav1" => "av1".into(),
        "hevc" | "h265" | "h.265" | "x265" | "hev1" | "hvc1" => "hevc".into(),
        "vp9" | "vp09" => "vp9".into(),
        "h264" | "h.264" | "avc" | "avc1" | "x264" => "h264".into(),
        "mpeg4" | "mp4v" | "xvid" | "divx" => "mpeg4".into(),
        "vp8" => "vp8".into(),
        "mpeg2video" | "mpeg2" | "mp2v" => "mpeg2".into(),
        "prores" => "prores".into(),
        "ffv1" | "huffyuv" | "utvideo" => "lossless".into(),
        "mjpeg" | "jpeg" | "jpg" => "jpeg".into(),
        "png" => "png".into(),
        "webp" => "webp".into(),
        "avif" => "avif".into(),
        "gif" => "gif".into(),
        "bmp" => "bmp".into(),
        "tiff" | "tif" => "tiff".into(),
        other if !other.is_empty() => other.to_owned(),
        _ => "unknown".into(),
    }
}

/// Codec compression efficiency multiplier for bitrate headroom normalization.
pub fn codec_efficiency_multiplier(codec: &str) -> f64 {
    match normalize_codec(codec).as_str() {
        "av1" | "avif" => 1.65,
        "hevc" | "webp" => 1.45,
        "vp9" => 1.35,
        "h264" | "jpeg" => 1.00,
        "mpeg4" | "vp8" | "gif" => 0.65,
        "mpeg2" => 0.45,
        "prores" | "lossless" | "png" | "bmp" | "tiff" => 2.50,
        _ => 1.00,
    }
}

/// Pure-Rust conservative letterbox `cropdetect` across one or more sampled frames.
///
/// A border row/column is classified as dark letterbox when its modal luma is `<= 32`
/// and `>= 90%` of sampled pixels lie within `+-16` of the mode. Taking the minimum
/// border width across non-blank frames guarantees real content is never cropped away.
pub fn detect_crop(frames: &[GrayFrame<'_>]) -> CropRect {
    let Some(first) = frames.first() else {
        return CropRect::full(0, 0);
    };
    let width = first.width;
    let height = first.height;
    if width < 16 || height < 16 {
        return CropRect::full(width, height);
    }

    let mut min_top = usize::MAX;
    let mut min_bottom = usize::MAX;
    let mut min_left = usize::MAX;
    let mut min_right = usize::MAX;
    let mut valid_frames = 0usize;

    for frame in frames {
        if frame.width != width || frame.height != height {
            continue;
        }
        let max_v = height / 3;
        let max_h = width / 3;

        let mut top = 0usize;
        while top < max_v && is_dark_border_row(frame, top) {
            top += 1;
        }
        let mut bottom = 0usize;
        while bottom < max_v && is_dark_border_row(frame, height - 1 - bottom) {
            bottom += 1;
        }
        let mut left = 0usize;
        while left < max_h && is_dark_border_col(frame, left) {
            left += 1;
        }
        let mut right = 0usize;
        while right < max_h && is_dark_border_col(frame, width - 1 - right) {
            right += 1;
        }

        let rem_w = width.saturating_sub(left + right);
        let rem_h = height.saturating_sub(top + bottom);
        // Skip near-all-black frames so fade-ins cannot over-crop.
        if rem_w * 100 < width * 35 || rem_h * 100 < height * 35 {
            continue;
        }
        // Also ensure interior actually has some non-dark signal.
        if is_dark_border_row(frame, height / 2) && is_dark_border_col(frame, width / 2) {
            continue;
        }

        min_top = min_top.min(top);
        min_bottom = min_bottom.min(bottom);
        min_left = min_left.min(left);
        min_right = min_right.min(right);
        valid_frames += 1;
    }

    if valid_frames == 0 {
        return CropRect::full(width, height);
    }

    // Ignore tiny 1-2px edge noise.
    let top = if min_top >= 4 { min_top } else { 0 };
    let bottom = if min_bottom >= 4 { min_bottom } else { 0 };
    let left = if min_left >= 4 { min_left } else { 0 };
    let right = if min_right >= 4 { min_right } else { 0 };

    let crop_w = width.saturating_sub(left + right).max(16).min(width);
    let crop_h = height.saturating_sub(top + bottom).max(16).min(height);
    let norm = [
        ((top * 255) / height).min(255) as u8,
        ((bottom * 255) / height).min(255) as u8,
        ((left * 255) / width).min(255) as u8,
        ((right * 255) / width).min(255) as u8,
    ];

    CropRect {
        x: left,
        y: top,
        width: crop_w,
        height: crop_h,
        normalized: norm,
    }
}

fn is_dark_border_row(frame: &GrayFrame<'_>, y: usize) -> bool {
    let stride = (frame.width / 128).max(1);
    let mut hist = [0u16; 256];
    let mut count = 0usize;
    let row = &frame.data[y * frame.width..(y + 1) * frame.width];
    let mut x = 0;
    while x < frame.width {
        hist[usize::from(row[x])] += 1;
        count += 1;
        x += stride;
    }
    check_dark_modal_line(&hist, count)
}

fn is_dark_border_col(frame: &GrayFrame<'_>, x: usize) -> bool {
    let stride = (frame.height / 128).max(1);
    let mut hist = [0u16; 256];
    let mut count = 0usize;
    let mut y = 0;
    while y < frame.height {
        hist[usize::from(frame.pixel(x, y))] += 1;
        count += 1;
        y += stride;
    }
    check_dark_modal_line(&hist, count)
}

fn check_dark_modal_line(hist: &[u16; 256], count: usize) -> bool {
    if count == 0 {
        return false;
    }
    let mut mode = 0usize;
    let mut mode_cnt = 0u16;
    for (val, &c) in hist.iter().enumerate() {
        if c > mode_cnt {
            mode_cnt = c;
            mode = val;
        }
    }
    if mode > 32 {
        return false;
    }
    let lo = mode.saturating_sub(16);
    let hi = (mode + 16).min(255);
    let mut within = 0usize;
    for &c in &hist[lo..=hi] {
        within += usize::from(c);
    }
    within * 10 >= count * 9
}

/// Score a set of sampled full-res grayscale frames and aggregate via 75th percentile.
pub fn score_frames(frames: &[GrayFrame<'_>], meta: &MediaTechMeta) -> ClarityReport {
    if frames.is_empty() {
        return ClarityReport {
            clarity_q: 0,
            clarity_score: 0,
            clarity_grade: clarity_grade(0),
            clarity_flags: 0,
            effective_resolution: i64::from(meta.orig_height),
            crop_normalized: [0, 0, 0, 0],
            noise_sigma: 0.0,
            block_ratio: 1.0,
            z_flat: 0.0,
            bandwidth_ratio: 0.0,
            sharpness: 0.0,
        };
    }

    let crop = detect_crop(frames);
    let mut planner = FftPlanner::<f64>::new();
    let mut per_frame = Vec::with_capacity(frames.len());
    for frame in frames {
        let local_crop = if frame.width == frames[0].width && frame.height == frames[0].height {
            crop
        } else {
            detect_crop(&[*frame])
        };
        per_frame.push(score_single_frame(frame, local_crop, meta, &mut planner));
    }

    let mut q_vals: Vec<f64> = per_frame.iter().map(|m| m.raw_q).collect();
    let mut eff_vals: Vec<f64> = per_frame.iter().map(|m| m.effective_height).collect();
    let mut bw_vals: Vec<f64> = per_frame.iter().map(|m| m.bandwidth_ratio).collect();
    let mut noise_vals: Vec<f64> = per_frame.iter().map(|m| m.noise_sigma).collect();
    let mut block_vals: Vec<f64> = per_frame.iter().map(|m| m.block_ratio).collect();
    let mut zflat_vals: Vec<f64> = per_frame.iter().map(|m| m.z_flat).collect();
    let mut sharp_vals: Vec<f64> = per_frame.iter().map(|m| m.sharpness).collect();

    let agg_q = percentile(&mut q_vals, 0.75);
    let agg_eff = percentile(&mut eff_vals, 0.75);
    let agg_bw = percentile(&mut bw_vals, 0.75);
    let agg_noise = percentile(&mut noise_vals, 0.50);
    let agg_block = percentile(&mut block_vals, 0.50);
    let agg_zflat = percentile(&mut zflat_vals, 0.50);
    let agg_sharp = percentile(&mut sharp_vals, 0.75);

    let mut flags = 0i64;
    let threshold = per_frame.len().div_ceil(2);
    for bit in [
        CLARITY_FLAG_UPSCALE_SUSPECTED,
        CLARITY_FLAG_HEAVILY_BLOCKED,
        CLARITY_FLAG_SOFT_BLURRED,
        CLARITY_FLAG_HIGH_NOISE,
    ] {
        let hits = per_frame.iter().filter(|m| (m.flags & bit) != 0).count();
        if hits >= threshold {
            flags |= bit;
        }
    }

    let clarity_q = agg_q.round().clamp(0.0, 99.0) as u8;
    let clarity_score = i64::from(clarity_q) * 100;
    let effective_resolution = agg_eff.round().clamp(16.0, 16384.0) as i64;

    ClarityReport {
        clarity_q,
        clarity_score,
        clarity_grade: clarity_grade(clarity_score),
        clarity_flags: flags,
        effective_resolution,
        crop_normalized: crop.normalized,
        noise_sigma: agg_noise,
        block_ratio: agg_block,
        z_flat: agg_zflat,
        bandwidth_ratio: agg_bw,
        sharpness: agg_sharp,
    }
}

/// Score a single frame given its active crop and technical stream metadata.
pub fn score_single_frame(
    frame: &GrayFrame<'_>,
    crop: CropRect,
    meta: &MediaTechMeta,
    planner: &mut FftPlanner<f64>,
) -> FrameClarityMetrics {
    let noise_sigma = estimate_noise_sigma(frame, crop);
    let bw_ratio = estimate_effective_bandwidth(frame, crop, noise_sigma, planner);
    let (block_ratio, z_flat) = compute_blocking_metrics(frame, crop);
    let tenengrad_clean = compute_tenengrad_sharpness(frame, crop, noise_sigma);

    // Map sampled-frame crop height back to original source display height.
    let active_frac_h = (crop.height as f64) / (frame.height.max(1) as f64);
    let active_frac_w = (crop.width as f64) / (frame.width.max(1) as f64);
    let active_orig_h = (f64::from(meta.orig_height.max(frame.height as u32)) * active_frac_h)
        .max(crop.height as f64);
    let active_orig_w =
        (f64::from(meta.orig_width.max(frame.width as u32)) * active_frac_w).max(crop.width as f64);
    let sampled_active_h = crop.height as f64;

    // If Pass 2 capped width at 2560 (e.g. for 4K), only allow scaling above the
    // sampled Nyquist ceiling when the sampled frame is genuinely sharp near Nyquist.
    let effective_height = if active_orig_h > sampled_active_h * 1.05 {
        if bw_ratio < 0.85 {
            (bw_ratio * sampled_active_h).min(active_orig_h)
        } else {
            let excess = ((bw_ratio - 0.85) / 0.15).clamp(0.0, 1.0);
            sampled_active_h * 0.85 + excess * (active_orig_h - sampled_active_h * 0.85)
        }
    } else {
        (bw_ratio * active_orig_h).min(active_orig_h)
    };

    let eff_ratio_vs_nom = (effective_height / active_orig_h.max(1.0)).clamp(0.0, 1.0);
    let upscale_suspected = active_orig_h >= 720.0 && eff_ratio_vs_nom < 0.72;
    let heavily_blocked = block_ratio > 1.35 || z_flat > 0.25;
    let high_noise = noise_sigma > 8.0;

    // Normalized sub-scores in [0.0, 1.0].
    let r_score =
        ((effective_height.max(120.0) / 240.0).ln() / (2160.0_f64 / 240.0).ln()).clamp(0.0, 1.0);
    let s_ten = (tenengrad_clean / (tenengrad_clean + 24.0)).clamp(0.0, 1.0);
    let s_detail = (0.55 * s_ten + 0.45 * bw_ratio.clamp(0.0, 1.0)).clamp(0.0, 1.0);
    let soft_blurred = s_detail < 0.28 || bw_ratio < 0.45;

    let headroom = compute_bitrate_headroom(meta, active_orig_w, active_orig_h);

    // Perceptual artifact penalties.
    let p_block = ((block_ratio - 1.12).max(0.0) * 0.50).min(0.34) + (z_flat * 0.50).min(0.20);
    let p_noise = ((noise_sigma - 2.5).max(0.0) * 0.024).min(0.28);
    let p_upscale = if upscale_suspected {
        ((0.72 - eff_ratio_vs_nom) * 0.35).min(0.15)
    } else {
        0.0
    };
    let p_artifact = (p_block + p_noise + p_upscale).min(0.62);

    let base = 0.46 * r_score + 0.34 * s_detail + 0.20 * headroom;
    let raw_q = ((base - p_artifact).clamp(0.0, 0.99)) * 100.0;

    let mut flags = 0i64;
    if upscale_suspected {
        flags |= CLARITY_FLAG_UPSCALE_SUSPECTED;
    }
    if heavily_blocked {
        flags |= CLARITY_FLAG_HEAVILY_BLOCKED;
    }
    if soft_blurred {
        flags |= CLARITY_FLAG_SOFT_BLURRED;
    }
    if high_noise {
        flags |= CLARITY_FLAG_HIGH_NOISE;
    }

    FrameClarityMetrics {
        raw_q,
        effective_height,
        bandwidth_ratio: bw_ratio,
        noise_sigma,
        block_ratio,
        z_flat,
        sharpness: s_detail,
        flags,
    }
}

/// Block-wise Immerkaer (1996) noise standard deviation estimator (`sigma_noise`).
///
/// Uses the zero-mean 3x3 mask `[[1,-2,1],[-2,4,-2],[1,-2,1]]` on non-constant
/// 16x16 blocks and returns the 20th percentile so sharp structural edges do not
/// inflate the noise estimate while additive sensor/film grain is accurately captured.
pub fn estimate_noise_sigma(frame: &GrayFrame<'_>, crop: CropRect) -> f64 {
    if crop.width < 18 || crop.height < 18 {
        return 0.0;
    }
    let bx_count = ((crop.width - 2) / 16).max(1);
    let by_count = ((crop.height - 2) / 16).max(1);
    let step_x = (bx_count / 20).max(1);
    let step_y = (by_count / 20).max(1);
    let scale = (PI / 2.0).sqrt() / 6.0;

    let mut sigmas = Vec::with_capacity(400);
    let mut by = 0usize;
    while by < by_count {
        let y_start = crop.y + 1 + by * 16;
        let y_end = (y_start + 16).min(crop.y + crop.height - 1);
        let mut bx = 0usize;
        while bx < bx_count {
            let x_start = crop.x + 1 + bx * 16;
            let x_end = (x_start + 16).min(crop.x + crop.width - 1);
            let mut sum_abs = 0i64;
            let mut cnt = 0usize;
            let mut min_p = 255u8;
            let mut max_p = 0u8;

            for y in y_start..y_end {
                let row_prev = (y - 1) * frame.width;
                let row_curr = y * frame.width;
                let row_next = (y + 1) * frame.width;
                for x in x_start..x_end {
                    let c = frame.data[row_curr + x];
                    if c < min_p {
                        min_p = c;
                    }
                    if c > max_p {
                        max_p = c;
                    }
                    let conv = i32::from(frame.data[row_prev + x - 1])
                        - 2 * i32::from(frame.data[row_prev + x])
                        + i32::from(frame.data[row_prev + x + 1])
                        - 2 * i32::from(frame.data[row_curr + x - 1])
                        + 4 * i32::from(c)
                        - 2 * i32::from(frame.data[row_curr + x + 1])
                        + i32::from(frame.data[row_next + x - 1])
                        - 2 * i32::from(frame.data[row_next + x])
                        + i32::from(frame.data[row_next + x + 1]);
                    sum_abs += i64::from(conv.abs());
                    cnt += 1;
                }
            }

            if cnt > 0 && max_p > min_p {
                sigmas.push(scale * (sum_abs as f64) / (cnt as f64));
            }
            bx += step_x;
        }
        by += step_y;
    }

    if sigmas.is_empty() {
        return 0.0;
    }
    percentile(&mut sigmas, 0.20)
}

/// Estimate effective spatial bandwidth ratio (`0.0..=1.0` of Nyquist) via
/// 1D Hann-windowed FFT on center-70% horizontal and vertical scanlines.
pub fn estimate_effective_bandwidth(
    frame: &GrayFrame<'_>,
    crop: CropRect,
    noise_sigma: f64,
    planner: &mut FftPlanner<f64>,
) -> f64 {
    let cx0 = crop.x + (crop.width * 15) / 100;
    let cw = ((crop.width * 70) / 100).max(32).min(crop.width);
    let cy0 = crop.y + (crop.height * 15) / 100;
    let ch = ((crop.height * 70) / 100).max(32).min(crop.height);

    let bw_h = axis_bandwidth_ratio_horiz(frame, cx0, cw, cy0, ch, noise_sigma, planner);
    let bw_v = axis_bandwidth_ratio_vert(frame, cx0, cw, cy0, ch, noise_sigma, planner);
    (bw_h * bw_v).sqrt().clamp(0.08, 1.0)
}

fn largest_pow2_le(len: usize, cap: usize) -> usize {
    let clamped = len.min(cap);
    if clamped < 2 {
        return 0;
    }
    1usize << (usize::BITS - 1 - clamped.leading_zeros())
}

fn axis_bandwidth_ratio_horiz(
    frame: &GrayFrame<'_>,
    cx0: usize,
    cw: usize,
    cy0: usize,
    ch: usize,
    noise_sigma: f64,
    planner: &mut FftPlanner<f64>,
) -> f64 {
    let n = largest_pow2_le(cw, 2048);
    if n < 32 {
        return 1.0;
    }
    let x_start = cx0 + (cw - n) / 2;
    let num_lines = ch.clamp(1, 32);
    let (hann, w2_sum) = hann_window(n);
    let fft = planner.plan_fft_forward(n);
    let half = n / 2;
    let mut power = vec![0.0f64; half + 1];
    let mut buf = vec![Complex::new(0.0, 0.0); n];

    for line_idx in 0..num_lines {
        let y = cy0 + ((line_idx * ch) / num_lines).min(ch - 1);
        let row = &frame.data[y * frame.width + x_start..y * frame.width + x_start + n];
        let mean: f64 = row.iter().map(|&v| f64::from(v)).sum::<f64>() / (n as f64);
        for i in 0..n {
            buf[i] = Complex::new((f64::from(row[i]) - mean) * hann[i], 0.0);
        }
        fft.process(&mut buf);
        for k in 1..=half {
            power[k] += buf[k].norm_sqr();
        }
    }

    nyquist_cutoff_from_power(&power, num_lines, w2_sum, noise_sigma)
}

fn axis_bandwidth_ratio_vert(
    frame: &GrayFrame<'_>,
    cx0: usize,
    cw: usize,
    cy0: usize,
    ch: usize,
    noise_sigma: f64,
    planner: &mut FftPlanner<f64>,
) -> f64 {
    let n = largest_pow2_le(ch, 2048);
    if n < 32 {
        return 1.0;
    }
    let y_start = cy0 + (ch - n) / 2;
    let num_lines = cw.clamp(1, 32);
    let (hann, w2_sum) = hann_window(n);
    let fft = planner.plan_fft_forward(n);
    let half = n / 2;
    let mut power = vec![0.0f64; half + 1];
    let mut buf = vec![Complex::new(0.0, 0.0); n];

    for line_idx in 0..num_lines {
        let x = cx0 + ((line_idx * cw) / num_lines).min(cw - 1);
        let mut sum = 0.0;
        for i in 0..n {
            sum += f64::from(frame.pixel(x, y_start + i));
        }
        let mean = sum / (n as f64);
        for i in 0..n {
            let v = f64::from(frame.pixel(x, y_start + i));
            buf[i] = Complex::new((v - mean) * hann[i], 0.0);
        }
        fft.process(&mut buf);
        for k in 1..=half {
            power[k] += buf[k].norm_sqr();
        }
    }

    nyquist_cutoff_from_power(&power, num_lines, w2_sum, noise_sigma)
}

fn hann_window(n: usize) -> (Vec<f64>, f64) {
    let denom = (n - 1) as f64;
    let mut w = Vec::with_capacity(n);
    let mut w2 = 0.0;
    for i in 0..n {
        let val = 0.5 * (1.0 - (2.0 * PI * (i as f64) / denom).cos());
        w2 += val * val;
        w.push(val);
    }
    (w, w2)
}

fn nyquist_cutoff_from_power(
    power_sum: &[f64],
    num_lines: usize,
    w2_sum: f64,
    noise_sigma: f64,
) -> f64 {
    let half = power_sum.len() - 1;
    if half < 16 || num_lines == 0 {
        return 1.0;
    }
    // Subtract both estimated additive noise power and the 8-bit u8 quantization
    // floor (variance 1/12 with headroom) so quantization noise never creates fake HF energy.
    let noise_floor = w2_sum * (2.0 * noise_sigma * noise_sigma + 0.35);
    let inv_half = 1.0 / (half as f64);

    // Aggregate derivative power spectrum `f^2 * P_clean(f)` into 32 linear frequency bands.
    const BANDS: usize = 32;
    let mut band_sum = [0.0f64; BANDS];
    let mut band_cnt = [0usize; BANDS];
    for (k, &p_sum) in power_sum.iter().enumerate().take(half + 1).skip(1) {
        let avg_p = p_sum / (num_lines as f64);
        let clean_p = (avg_p - noise_floor).max(0.0);
        let freq = (k as f64) * inv_half;
        let g = freq * freq * clean_p;
        let b = (((k - 1) * BANDS) / half).min(BANDS - 1);
        band_sum[b] += g;
        band_cnt[b] += 1;
    }

    let mut band_g = [0.0f64; BANDS];
    for b in 0..BANDS {
        if band_cnt[b] > 0 {
            band_g[b] = band_sum[b] / (band_cnt[b] as f64);
        }
    }

    // Smooth lightly with a [0.25, 0.50, 0.25] kernel to suppress isolated harmonic notches.
    let mut smooth = [0.0f64; BANDS];
    for b in 0..BANDS {
        let prev = band_g[b.saturating_sub(1)];
        let next = band_g[(b + 1).min(BANDS - 1)];
        smooth[b] = 0.25 * prev + 0.50 * band_g[b] + 0.25 * next;
    }

    // Low-mid reference passband `f in [0.0625..0.21875]` (`bands 2..=6`).
    let mut ref_vals = smooth[2..=6].to_vec();
    let mut ref_g = percentile(&mut ref_vals, 0.50);
    if ref_g <= 1e-6 {
        ref_g = smooth[1..=6].iter().copied().fold(0.0f64, f64::max);
    }
    if ref_g <= 1e-6 {
        return 0.15;
    }

    // Empirical MTF^2 cutoff knee: first point above the reference band where
    // `smooth[b] / ref_g` falls below 0.10 (-10 dB) for two consecutive bands.
    let threshold = ref_g * 0.10;
    let mut cutoff_band = BANDS;
    let mut low_streak = 0usize;
    for (b, &val) in smooth.iter().enumerate().skip(7) {
        if val < threshold {
            low_streak += 1;
            if low_streak >= 2 {
                cutoff_band = b - 1;
                break;
            }
        } else {
            low_streak = 0;
        }
    }

    ((cutoff_band as f64) / (BANDS as f64)).clamp(0.10, 1.0)
}

/// Wang-Bovik (2002) 8x8 macroblock boundary discontinuity ratio + quantized flat-block ratio.
///
/// Preserves original codec `(x, y)` coordinates modulo 8 inside the active crop region.
pub fn compute_blocking_metrics(frame: &GrayFrame<'_>, crop: CropRect) -> (f64, f64) {
    if crop.width < 24 || crop.height < 24 {
        return (1.0, 0.0);
    }

    let x0 = crop.x;
    let y0 = crop.y;
    let x1 = crop.x + crop.width;
    let y1 = crop.y + crop.height;

    let mut b_h_sum = 0u64;
    let mut b_h_cnt = 0u64;
    let mut a_h_sum = 0u64;
    let mut a_h_cnt = 0u64;

    let mut b_v_sum = 0u64;
    let mut b_v_cnt = 0u64;
    let mut a_v_sum = 0u64;
    let mut a_v_cnt = 0u64;

    // Sample every 2nd row/col for 4K speed while preserving exact mod-8 boundary alignment.
    let y_step = if crop.height > 1080 { 2 } else { 1 };
    let x_step = if crop.width > 1920 { 2 } else { 1 };

    let mut y = y0;
    while y < y1 {
        let row = y * frame.width;
        for x in x0..(x1 - 1) {
            let diff = u64::from(frame.data[row + x].abs_diff(frame.data[row + x + 1]));
            if (x & 7) == 7 {
                b_h_sum += diff;
                b_h_cnt += 1;
            } else {
                a_h_sum += diff;
                a_h_cnt += 1;
            }
        }
        y += y_step;
    }

    let mut x = x0;
    while x < x1 {
        for y in y0..(y1 - 1) {
            let diff = u64::from(frame.pixel(x, y).abs_diff(frame.pixel(x, y + 1)));
            if (y & 7) == 7 {
                b_v_sum += diff;
                b_v_cnt += 1;
            } else {
                a_v_sum += diff;
                a_v_cnt += 1;
            }
        }
        x += x_step;
    }

    let bh = if b_h_cnt > 0 {
        b_h_sum as f64 / b_h_cnt as f64
    } else {
        0.0
    };
    let ah = if a_h_cnt > 0 {
        a_h_sum as f64 / a_h_cnt as f64
    } else {
        0.0
    };
    let bv = if b_v_cnt > 0 {
        b_v_sum as f64 / b_v_cnt as f64
    } else {
        0.0
    };
    let av = if a_v_cnt > 0 {
        a_v_sum as f64 / a_v_cnt as f64
    } else {
        0.0
    };

    let block_ratio = 0.5 * (bh / (ah + 0.5) + bv / (av + 0.5));

    // Quantized flat-block dead-zone (8x8 aligned grid).
    let bx0 = x0.div_ceil(8);
    let by0 = y0.div_ceil(8);
    let bx1 = x1 / 8;
    let by1 = y1 / 8;
    if bx1 <= bx0 + 1 || by1 <= by0 + 1 {
        return (block_ratio, 0.0);
    }

    let gw = bx1 - bx0;
    let gh = by1 - by0;
    let mut means = vec![0.0f32; gw * gh];
    let mut is_flat = vec![false; gw * gh];
    let mut non_clipped = vec![false; gw * gh];

    for gy in 0..gh {
        let py0 = (by0 + gy) * 8;
        for gx in 0..gw {
            let px0 = (bx0 + gx) * 8;
            let mut sum = 0u32;
            let mut min_p = 255u8;
            let mut max_p = 0u8;
            let mut int_diff = 0u32;
            for dy in 0..8 {
                let row = (py0 + dy) * frame.width + px0;
                for dx in 0..8 {
                    let v = frame.data[row + dx];
                    sum += u32::from(v);
                    if v < min_p {
                        min_p = v;
                    }
                    if v > max_p {
                        max_p = v;
                    }
                    if dx < 7 {
                        int_diff += u32::from(v.abs_diff(frame.data[row + dx + 1]));
                    }
                }
            }
            let idx = gy * gw + gx;
            let mean = (sum as f32) / 64.0;
            means[idx] = mean;
            if mean > 14.0 && mean < 242.0 {
                non_clipped[idx] = true;
                if (max_p - min_p) <= 2 && (int_diff as f32 / 56.0) < 0.5 {
                    is_flat[idx] = true;
                }
            }
        }
    }

    let mut flat_step_blocks = 0usize;
    let mut valid_blocks = 0usize;
    for gy in 0..gh {
        for gx in 0..gw {
            let idx = gy * gw + gx;
            if !non_clipped[idx] {
                continue;
            }
            valid_blocks += 1;
            if !is_flat[idx] {
                continue;
            }
            let m = means[idx];
            let stepped = (gx > 0 && (means[idx - 1] - m).abs() >= 3.0)
                || (gx + 1 < gw && (means[idx + 1] - m).abs() >= 3.0)
                || (gy > 0 && (means[idx - gw] - m).abs() >= 3.0)
                || (gy + 1 < gh && (means[idx + gw] - m).abs() >= 3.0);
            if stepped {
                flat_step_blocks += 1;
            }
        }
    }

    let z_flat = if valid_blocks > 0 {
        flat_step_blocks as f64 / valid_blocks as f64
    } else {
        0.0
    };

    (block_ratio, z_flat)
}

/// Noise-compensated Sobel / Tenengrad sharpness at canonical 360p height.
pub fn compute_tenengrad_sharpness(frame: &GrayFrame<'_>, crop: CropRect, noise_sigma: f64) -> f64 {
    if crop.width < 8 || crop.height < 8 {
        return 0.0;
    }
    let target_h = crop.height.min(360);
    let target_w = ((crop.width * target_h) / crop.height).clamp(8, 640);
    let scale = (crop.height as f64) / (target_h as f64);
    let small = area_downsample_crop(frame, crop, target_w, target_h);

    let mut g2_vals = Vec::with_capacity((target_w - 2) * (target_h - 2));
    for y in 1..(target_h - 1) {
        let r0 = (y - 1) * target_w;
        let r1 = y * target_w;
        let r2 = (y + 1) * target_w;
        for x in 1..(target_w - 1) {
            let gx = -small[r0 + x - 1] + small[r0 + x + 1] - 2.0 * small[r1 + x - 1]
                + 2.0 * small[r1 + x + 1]
                - small[r2 + x - 1]
                + small[r2 + x + 1];
            let gy = -small[r0 + x - 1] - 2.0 * small[r0 + x] - small[r0 + x + 1]
                + small[r2 + x - 1]
                + 2.0 * small[r2 + x]
                + small[r2 + x + 1];
            g2_vals.push(gx * gx + gy * gy);
        }
    }

    if g2_vals.is_empty() {
        return 0.0;
    }

    // Use mean of top 30% edges so in-focus crisp subjects with bokeh score accurately.
    g2_vals.sort_by(f64::total_cmp);
    let start = (g2_vals.len() * 70) / 100;
    let top_slice = &g2_vals[start..];
    let top_mean = top_slice.iter().sum::<f64>() / (top_slice.len().max(1) as f64);

    // For additive Gaussian noise of std sigma_c at canonical scale, E[gx^2+gy^2] = 24*sigma_c^2
    // and top-30% tail mean of chi^2_2 is ~2.2 * mean = ~52.8 * sigma_c^2.
    let sigma_c = noise_sigma / scale.max(1.0);
    let noise_g2 = 54.0 * sigma_c * sigma_c;
    // Divide by 4.0 to normalize Sobel gain into pixel-difference units.
    ((top_mean - noise_g2).max(0.0).sqrt()) * 0.25
}

fn area_downsample_crop(
    frame: &GrayFrame<'_>,
    crop: CropRect,
    dst_w: usize,
    dst_h: usize,
) -> Vec<f64> {
    let mut out = vec![0.0f64; dst_w * dst_h];
    for dy in 0..dst_h {
        let sy0 = crop.y + (dy * crop.height) / dst_h;
        let sy1 = (crop.y + ((dy + 1) * crop.height) / dst_h)
            .max(sy0 + 1)
            .min(crop.y + crop.height);
        for dx in 0..dst_w {
            let sx0 = crop.x + (dx * crop.width) / dst_w;
            let sx1 = (crop.x + ((dx + 1) * crop.width) / dst_w)
                .max(sx0 + 1)
                .min(crop.x + crop.width);
            let mut sum = 0u64;
            let mut cnt = 0u64;
            for sy in sy0..sy1 {
                let row = sy * frame.width;
                for sx in sx0..sx1 {
                    sum += u64::from(frame.data[row + sx]);
                    cnt += 1;
                }
            }
            out[dy * dst_w + dx] = (sum as f64) / (cnt.max(1) as f64);
        }
    }
    out
}

fn compute_bitrate_headroom(meta: &MediaTechMeta, active_w: f64, active_h: f64) -> f64 {
    let mult = codec_efficiency_multiplier(&meta.codec);
    let pixels = (active_w * active_h).max(1.0);

    let mut headroom = match meta.media_kind {
        MediaKind::Video => {
            if meta.bitrate_bps == 0 {
                0.65
            } else {
                let fps = if meta.fps_milli > 0 {
                    (f64::from(meta.fps_milli) / 1000.0).clamp(1.0, 240.0)
                } else {
                    24.0
                };
                let bppf = (meta.bitrate_bps as f64) / (pixels * fps);
                let bppf_norm = bppf * mult;
                (bppf_norm / (bppf_norm + 0.06)).powf(0.55)
            }
        }
        MediaKind::Image => {
            let codec = normalize_codec(&meta.codec);
            if matches!(codec.as_str(), "png" | "bmp" | "tiff" | "lossless") {
                0.95
            } else if meta.file_size == 0 {
                0.70
            } else {
                let bpp = ((meta.file_size as f64) * 8.0) / pixels;
                let bpp_norm = bpp * mult;
                (bpp_norm / (bpp_norm + 0.80)).powf(0.50)
            }
        }
    };

    if meta.bit_depth >= 12 {
        headroom += 0.03;
    } else if meta.bit_depth >= 10 {
        headroom += 0.02;
    }
    if meta.media_kind == MediaKind::Video && meta.fps_milli >= 50_000 {
        headroom += 0.02;
    }
    headroom.clamp(0.0, 1.0)
}

/// Layer-2 intra-cluster tie-breaker comparing clean high-frequency energy on
/// two aligned full-res frames when `|Q_A - Q_B| <= 5`.
///
/// Returns positive if `frame_a` is visibly clearer/sharper than `frame_b`,
/// negative if `frame_b` is clearer, and near `0.0` if indistinguishable.
pub fn compare_aligned_clarity(frame_a: &GrayFrame<'_>, frame_b: &GrayFrame<'_>) -> f64 {
    let mut planner = FftPlanner::<f64>::new();
    let score_a = aligned_hf_clean_energy(frame_a, &mut planner);
    let score_b = aligned_hf_clean_energy(frame_b, &mut planner);
    ((score_a + 1e-6) / (score_b + 1e-6)).ln()
}

fn aligned_hf_clean_energy(frame: &GrayFrame<'_>, planner: &mut FftPlanner<f64>) -> f64 {
    let crop = detect_crop(&[*frame]);
    let noise = estimate_noise_sigma(frame, crop);
    let bw = estimate_effective_bandwidth(frame, crop, noise, planner);
    let (block_ratio, z_flat) = compute_blocking_metrics(frame, crop);
    let tenengrad = compute_tenengrad_sharpness(frame, crop, noise);

    let eff_h = bw * (crop.height as f64);
    let block_damp = 1.0 / (1.0 + 1.5 * (block_ratio - 1.05).max(0.0) + 2.0 * z_flat);
    let noise_damp = 1.0 / (1.0 + 0.12 * (noise - 2.0).max(0.0));
    (eff_h * (tenengrad + 1.0) * block_damp * noise_damp).max(0.0)
}

fn percentile(vals: &mut [f64], p: f64) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    vals.sort_by(f64::total_cmp);
    let idx = ((vals.len() - 1) as f64 * p.clamp(0.0, 1.0)).round() as usize;
    vals[idx.min(vals.len() - 1)]
}
