//! Comprehensive unit and integration tests for `trove-media-analysis`.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;
use tokio::sync::watch;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemRef, ItemScalar,
    Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, EXTERNAL_ID_PROPERTY, ExternalId,
        FILE_TYPE, SOURCE_PROPERTY, facts::MEDIA_KIND,
    },
};
use trove_media_analysis::{
    clarity::{GrayFrame, MediaTechMeta, compare_aligned_clarity, detect_crop, score_frames},
    cluster::{
        ClusterInputItem, ComputedCluster, RankedClusterMember, build_byte_exact_clusters,
        build_clusters,
    },
    contract::{
        ALGO_VERSION, ANALYSIS_VERSION, CLARITY_FLAG_HEAVILY_BLOCKED, CLARITY_FLAG_HIGH_NOISE,
        CLARITY_FLAG_UPSCALE_SUSPECTED, EMPTY_BLAKE3_HASH, MAX_VPDQ_SUMMARY_BYTES,
        MEDIA_SIMILARITY_SCHEMA_ID, MEDIA_SIMILARITY_SCHEMA_V2_ID, MediaKind,
        PROP_MEDIA_ANALYSIS_VERSION, PROP_MEDIA_ANALYZED_HASH, PROP_MEDIA_BITRATE_BPS,
        PROP_MEDIA_CLARITY_FLAGS, PROP_MEDIA_CLARITY_GRADE, PROP_MEDIA_CLARITY_SCORE,
        PROP_MEDIA_CODEC, PROP_MEDIA_EFFECTIVE_RESOLUTION, PROP_MEDIA_FP_ALGO,
        PROP_MEDIA_FP_DIGEST, PROP_MEDIA_FPS_MILLI, PROP_MEDIA_PDQ_HEX, PROP_MEDIA_VPDQ_SUMMARY,
        PROP_SIM_ALGO_VERSION, PROP_SIM_CLARITY_GRADE, PROP_SIM_CLARITY_SCORE,
        PROP_SIM_CLUSTER_KEY, PROP_SIM_CLUSTER_NUM, PROP_SIM_EFFECTIVE_RESOLUTION,
        PROP_SIM_MATCH_NOTE, PROP_SIM_MEDIA_KIND, PROP_SIM_MEMBER_COUNT, PROP_SIM_OVERLAP_MS,
        PROP_SIM_RANK, PROP_SIM_SIMILARITY_BPS, PROP_SIM_SORT_ORDINAL, PROP_SIM_TIER,
        SIM_CLUSTER_NUM, SIMILARITY_CLUSTER_EXT_NS, SIMILARITY_CLUSTER_TYPE,
        SIMILARITY_MEMBER_RELATION, SIMILARITY_SOURCE, SimilarityTier, clarity_grade,
        ensure_similarity_schema, format_cluster_key, is_empty_media_file, media_similarity_schema,
        media_similarity_schema_v2, similarity_cluster_types, sort_ordinal,
    },
    extract::{
        AnalyzedMedia, ExtractConfig, VpdqFrame, VpdqTrack, analyze_video, build_vpdq_summary_json,
        compute_pass2_dims, decode_vpdq_blob, encode_vpdq_blob, probe_video,
    },
    index::{IndexedMedia, MIH_MAX_HAMMING, MihConfig, MihIndex, PairMatch},
    pdq::{PdqHash, hash_luma_u8, hash_rgb_u8},
    state::{
        DiscoveredFile, HydratedCrdtCluster, MAX_EXTRACTION_RETRIES, StateDb, StateError,
        StoredClusterMember,
    },
    sync::{
        AdaptivePacer, AnalyzerConfig, MediaKindFilter, SyncError, backfill_existing_cluster_nums,
        deterministic_command_id, discover_files, flush_lane1_files, flush_lane2_clusters,
        resolve_cas_path, run_analysis_cycle, run_bounded_worker_pool, validate_cas_object_path,
    },
};
use weft_core::{
    items::{
        ItemPropertyDefinition, ItemSchemaCardinality, ItemSchemaValueType, ItemSpaceKey,
        PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
    },
    service::Owner,
};

// ---------------------------------------------------------------------------
// Deterministic synthetic image / signal helpers
// ---------------------------------------------------------------------------

struct Lcg(u64);
impl Lcg {
    fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0
    }
    fn next_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }
    fn next_normal(&mut self) -> f64 {
        let u1 = self.next_f64().max(1e-12);
        let u2 = self.next_f64();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

/// Generate a crisp natural-like synthetic grayscale scene containing sharp step
/// edges, fine high-frequency detail, and smooth background surfaces.
fn make_crisp_scene(width: usize, height: usize) -> Vec<u8> {
    let mut img = vec![0u8; width * height];
    for y in 0..height {
        let fy = (y as f64) / (height as f64);
        for x in 0..width {
            let fx = (x as f64) / (width as f64);
            // Smooth sky/background gradient.
            let mut val = 55.0 + 95.0 * fy + 35.0 * fx;
            // Crisp geometric buildings / blocks with pixel-sharp edges.
            let cell_x = (x * 16) / width;
            let cell_y = (y * 12) / height;
            if (2..14).contains(&cell_x) && (2..10).contains(&cell_y) {
                // Fine sharp window slats & edges right up to native pixel grid.
                if ((x % 7) < 2 && (y % 9) < 3) || ((x + y) % 13 == 0) {
                    val = 235.0;
                } else if (x % 11) == 0 || (y % 11) == 0 {
                    val = 25.0;
                } else if ((cell_x + cell_y) & 1) == 0 {
                    val = 180.0;
                } else {
                    val = 70.0;
                }
            }
            // Add a crisp diagonal razor-sharp step edge.
            if (x as isize - (y as isize * width as isize / height as isize)).abs() < 3 {
                val = 245.0;
            }
            img[y * width + x] = val.round().clamp(0.0, 255.0) as u8;
        }
    }
    img
}

/// Bilinear resize helper for creating fake upscales (e.g. 540p -> 2160p).
fn bilinear_resize(src: &[u8], sw: usize, sh: usize, dw: usize, dh: usize) -> Vec<u8> {
    let mut dst = vec![0u8; dw * dh];
    for dy in 0..dh {
        let sy = ((dy as f64 + 0.5) * (sh as f64) / (dh as f64) - 0.5).clamp(0.0, (sh - 1) as f64);
        let y0 = sy.floor() as usize;
        let y1 = (y0 + 1).min(sh - 1);
        let wy = sy - (y0 as f64);
        for dx in 0..dw {
            let sx =
                ((dx as f64 + 0.5) * (sw as f64) / (dw as f64) - 0.5).clamp(0.0, (sw - 1) as f64);
            let x0 = sx.floor() as usize;
            let x1 = (x0 + 1).min(sw - 1);
            let wx = sx - (x0 as f64);

            let p00 = f64::from(src[y0 * sw + x0]);
            let p10 = f64::from(src[y0 * sw + x1]);
            let p01 = f64::from(src[y1 * sw + x0]);
            let p11 = f64::from(src[y1 * sw + x1]);
            let top = p00 * (1.0 - wx) + p10 * wx;
            let bot = p01 * (1.0 - wx) + p11 * wx;
            dst[dy * dw + dx] = (top * (1.0 - wy) + bot * wy).round().clamp(0.0, 255.0) as u8;
        }
    }
    dst
}

/// Simulate severe low-bitrate 8x8 macroblocking + coarse DCT quantization.
fn make_heavily_macroblocked(src: &[u8], width: usize, height: usize) -> Vec<u8> {
    let mut out = src.to_vec();
    for by in (0..height).step_by(8) {
        for bx in (0..width).step_by(8) {
            let mut sum = 0u32;
            let mut cnt = 0u32;
            for dy in 0..8 {
                if by + dy >= height {
                    break;
                }
                for dx in 0..8 {
                    if bx + dx >= width {
                        break;
                    }
                    sum += u32::from(src[(by + dy) * width + (bx + dx)]);
                    cnt += 1;
                }
            }
            let mean = (sum / cnt.max(1)) as i32;
            // Quantize aggressively to multiples of 24 so 8x8 blocks step starkly.
            let q = ((mean / 24) * 24).clamp(16, 236) as u8;
            for dy in 0..8 {
                if by + dy >= height {
                    break;
                }
                for dx in 0..8 {
                    if bx + dx >= width {
                        break;
                    }
                    out[(by + dy) * width + (bx + dx)] = q;
                }
            }
        }
    }
    out
}

/// Add zero-mean Gaussian sensor/film grain to a frame.
fn add_gaussian_noise(src: &[u8], sigma: f64, seed: u64) -> Vec<u8> {
    let mut rng = Lcg(seed);
    src.iter()
        .map(|&p| {
            (f64::from(p) + rng.next_normal() * sigma)
                .round()
                .clamp(0.0, 255.0) as u8
        })
        .collect()
}

fn flip_horizontal(src: &[u8], width: usize, height: usize) -> Vec<u8> {
    let mut out = vec![0u8; width * height];
    for y in 0..height {
        for x in 0..width {
            out[y * width + (width - 1 - x)] = src[y * width + x];
        }
    }
    out
}

fn random_hash(rng: &mut Lcg) -> PdqHash {
    let mut bytes = [0u8; 32];
    for chunk in bytes.as_chunks_mut::<8>().0 {
        *chunk = rng.next_u64().to_le_bytes();
    }
    PdqHash::from_bytes(bytes)
}

fn flip_n_bits(base: PdqHash, n: usize, rng: &mut Lcg) -> PdqHash {
    let mut bytes = *base.as_bytes();
    let mut chosen = BTreeSet::new();
    while chosen.len() < n {
        let bit = (rng.next_u64() as usize) % 256;
        chosen.insert(bit);
    }
    for bit in chosen {
        bytes[bit >> 3] ^= 1u8 << (bit & 7);
    }
    PdqHash::from_bytes(bytes)
}

// ---------------------------------------------------------------------------
// 1. PDQ tests (including ThreatExchange parity check when reference files exist)
// ---------------------------------------------------------------------------

#[test]
fn pdq_hex_roundtrip_hamming_and_mirror_flip_y() {
    // 1. Exact 0-bit parity on 64x64 asymmetric luma (direct DCT space, zero Jarosz phase shift).
    let w64 = 64;
    let h64 = 64;
    let mut scene64 = vec![0u8; w64 * h64];
    for y in 0..h64 {
        for x in 0..w64 {
            let fx = x as f64 / 64.0;
            let fy = y as f64 / 64.0;
            let v = 128.0
                + 60.0 * (fx * 5.0 + fy * 2.0).sin()
                + 40.0 * (fx * 11.0 - fy * 7.0).cos()
                + if x > 20 && x < 48 && y > 12 && y < 44 {
                    55.0
                } else {
                    -30.0
                };
            scene64[y * w64 + x] = v.round().clamp(0.0, 255.0) as u8;
        }
    }
    let mir64 = flip_horizontal(&scene64, w64, h64);
    let orig64 = hash_luma_u8(&scene64, w64, h64).unwrap();
    let res_mir64 = hash_luma_u8(&mir64, w64, h64).unwrap();
    assert!(orig64.quality >= 80);
    assert_eq!(
        PdqHash::from_hex(&orig64.hash.to_hex()).unwrap(),
        orig64.hash
    );
    assert_eq!(orig64.hash.hamming_distance(&orig64.hash), 0);
    assert_eq!(
        orig64.flip_y.hamming_distance(&res_mir64.hash),
        0,
        "exact DCT flip_y must match horizontally-mirrored 64x64 frame with 0-bit distance"
    );
    assert!(orig64.hash.hamming_distance(&res_mir64.hash) > 60);

    // 2. Smooth multi-scale 256x192 scene: verify 0-bit EXACT parity with Meta ThreatExchange
    //    C++ `pdqDihedralHash256esFromFloatLuma` (`orig`, `flip_y`, and `mir`, `q == 100`)!
    let w = 256;
    let h = 192;
    let mut scene = vec![0u8; w * h];
    for y in 0..h {
        let fy = y as f64 / h as f64;
        for x in 0..w {
            let fx = x as f64 / w as f64;
            let v = 115.0
                + 55.0 * (fx * 6.5 + fy * 3.1).sin()
                + 35.0 * (fx * 13.0 - fy * 9.0).cos()
                + if fx > 0.25 && fx < 0.72 && fy > 0.18 && fy < 0.78 {
                    45.0 * ((fx - 0.25) * 2.0)
                } else {
                    -25.0 * fy
                };
            scene[y * w + x] = v.round().clamp(0.0, 255.0) as u8;
        }
    }
    let mirrored = flip_horizontal(&scene, w, h);
    let orig = hash_luma_u8(&scene, w, h).unwrap();
    let mir = hash_luma_u8(&mirrored, w, h).unwrap();

    // Verified bit-for-bit against Meta ThreatExchange C++ `pdqhashing.cpp`.
    let cpp_orig =
        PdqHash::from_hex("697096d3b6d0b6db96d2696c97d0692c6970969a6d7096dbd7d0555a928d0a23")
            .unwrap();
    let cpp_flipy =
        PdqHash::from_hex("3c25c386e387e78ec3873c79ea853c793c25c3cf3c25c38e8285000fc7d85f76")
            .unwrap();
    let cpp_mir =
        PdqHash::from_hex("3c25c786c785e78ec7873c79c28578793825c78e3825c78e8285000fc7d8fff6")
            .unwrap();
    assert_eq!(orig.quality, 100);
    assert_eq!(
        orig.hash.hamming_distance(&cpp_orig),
        0,
        "must match Meta C++ orig bit-for-bit"
    );
    assert_eq!(
        orig.flip_y.hamming_distance(&cpp_flipy),
        0,
        "must match Meta C++ flip_y bit-for-bit"
    );
    assert_eq!(
        mir.hash.hamming_distance(&cpp_mir),
        0,
        "must match Meta C++ mirrored bit-for-bit"
    );
    assert_eq!(orig.flip_y.hamming_distance(&mir.hash), 18);

    // Flat blank image has quality 0.
    let blank = vec![128u8; 64 * 64];
    let blank_res = hash_luma_u8(&blank, 64, 64).unwrap();
    assert_eq!(blank_res.quality, 0);
}

#[test]
fn pdq_threatexchange_reference_parity_when_present() {
    let Some(fixtures) = std::env::var_os("TROVE_PDQ_FIXTURES") else {
        return;
    };
    let dir = Path::new(&fixtures);
    let ref_path = dir.join("bridge-1-original.jpg");
    let ref_flipy_path = dir.join("bridge-6-flipy.jpg");
    // Meta's `pdq-photo-hasher` (`pdqio.cpp`) resizes >512px images to 512x512 before Jarosz.
    // Slight 2-4 bit difference is solely from `zune-jpeg` vs `libjpeg` + `CImg` rounding.
    let img = image::ImageReader::open(ref_path)
        .unwrap()
        .decode()
        .unwrap();
    let img_512 = img
        .resize_exact(512, 512, image::imageops::FilterType::Nearest)
        .to_rgb8();
    let res = hash_rgb_u8(img_512.as_raw(), 512, 512).unwrap();

    // Official ThreatExchange `cpp/reg_test/expected/out` values for `bridge-1-original.jpg`.
    let expected_orig =
        PdqHash::from_hex("d8f8f0cee0f4a84f0637022a078f67f0b36e2ed596621e1d33e6339c4e9c9b22")
            .unwrap();
    let expected_flipy =
        PdqHash::from_hex("8dada49991a1bd1a5362577742da32a5e63b7b80c2364b4866b346c91bc9ce77")
            .unwrap();

    let orig_dist = res.hash.hamming_distance(&expected_orig);
    let flipy_dist = res.flip_y.hamming_distance(&expected_flipy);
    assert_eq!(res.quality, 100);
    assert!(
        orig_dist <= 4,
        "ThreatExchange bridge-1-original parity exceeded 4 bits: got {orig_dist} (ours={}, ref={})",
        res.hash,
        expected_orig
    );
    assert!(
        flipy_dist <= 4,
        "ThreatExchange bridge-1 flip_y parity exceeded 4 bits: got {flipy_dist} (ours={}, ref={})",
        res.flip_y,
        expected_flipy
    );

    // Also verify full-res bridge-1 `flip_y` directly matches full-res bridge-6-flipy!
    let full_orig = img.to_rgb8();
    let full_flipy = image::ImageReader::open(ref_flipy_path)
        .unwrap()
        .decode()
        .unwrap()
        .to_rgb8();
    let r_orig = hash_rgb_u8(
        full_orig.as_raw(),
        full_orig.width() as usize,
        full_orig.height() as usize,
    )
    .unwrap();
    let r_flipy = hash_rgb_u8(
        full_flipy.as_raw(),
        full_flipy.width() as usize,
        full_flipy.height() as usize,
    )
    .unwrap();
    let cross_dist = r_orig.flip_y.hamming_distance(&r_flipy.hash);
    assert!(
        cross_dist <= 16,
        "bridge-1 flip_y must tightly match bridge-6-flipy, got {cross_dist}"
    );
}

// ---------------------------------------------------------------------------
// 2. Perceptual visual clarity tests
// ---------------------------------------------------------------------------

#[test]
fn clarity_native_1080p_beats_fake_upscaled_4k() {
    let native_1080 = make_crisp_scene(1920, 1080);
    // Fake 4K: 480p source upscaled to 3840x2160 (then sampled at Pass-2 cap 2560x1440).
    let low_src = make_crisp_scene(854, 480);
    let fake_4k_sampled = bilinear_resize(&low_src, 854, 480, 2560, 1440);

    let meta_1080 = MediaTechMeta {
        media_kind: MediaKind::Video,
        orig_width: 1920,
        orig_height: 1080,
        codec: "hevc".into(),
        bitrate_bps: 6_000_000,
        fps_milli: 30_000,
        bit_depth: 8,
        file_size: 45_000_000,
    };
    let meta_fake_4k = MediaTechMeta {
        media_kind: MediaKind::Video,
        orig_width: 3840,
        orig_height: 2160,
        codec: "hevc".into(),
        bitrate_bps: 18_000_000,
        fps_milli: 30_000,
        bit_depth: 8,
        file_size: 135_000_000,
    };

    let rep_1080 = score_frames(
        &[GrayFrame::new(1920, 1080, &native_1080).unwrap()],
        &meta_1080,
    );
    let rep_fake4k = score_frames(
        &[GrayFrame::new(2560, 1440, &fake_4k_sampled).unwrap()],
        &meta_fake_4k,
    );

    assert!(
        rep_1080.clarity_score > rep_fake4k.clarity_score + 1000,
        "crisp native 1080p ({}) must clearly beat fake upscaled 4K ({}); eff_res 1080={}, fake4k={}",
        rep_1080.clarity_score,
        rep_fake4k.clarity_score,
        rep_1080.effective_resolution,
        rep_fake4k.effective_resolution,
    );
    assert_ne!(
        rep_fake4k.clarity_flags & CLARITY_FLAG_UPSCALE_SUSPECTED,
        0,
        "fake 4K must trigger upscale_suspected flag"
    );
    assert_eq!(
        rep_1080.clarity_flags & CLARITY_FLAG_UPSCALE_SUSPECTED,
        0,
        "native 1080p must not trigger upscale_suspected flag"
    );
}

#[test]
fn clarity_crisp_720p_beats_heavily_macroblocked_1080p() {
    let crisp_720 = make_crisp_scene(1280, 720);
    let base_1080 = make_crisp_scene(1920, 1080);
    let blocked_1080 = make_heavily_macroblocked(&base_1080, 1920, 1080);

    let meta_720 = MediaTechMeta {
        media_kind: MediaKind::Video,
        orig_width: 1280,
        orig_height: 720,
        codec: "h264".into(),
        bitrate_bps: 4_500_000,
        fps_milli: 30_000,
        bit_depth: 8,
        file_size: 30_000_000,
    };
    let meta_blocked_1080 = MediaTechMeta {
        media_kind: MediaKind::Video,
        orig_width: 1920,
        orig_height: 1080,
        codec: "h264".into(),
        bitrate_bps: 650_000,
        fps_milli: 30_000,
        bit_depth: 8,
        file_size: 5_000_000,
    };

    let rep_720 = score_frames(&[GrayFrame::new(1280, 720, &crisp_720).unwrap()], &meta_720);
    let rep_blocked = score_frames(
        &[GrayFrame::new(1920, 1080, &blocked_1080).unwrap()],
        &meta_blocked_1080,
    );

    assert!(
        rep_720.clarity_score > rep_blocked.clarity_score + 1000,
        "crisp 720p ({}) must beat heavily macroblocked low-bitrate 1080p ({}) [block_ratio={:.2}, z_flat={:.2}]",
        rep_720.clarity_score,
        rep_blocked.clarity_score,
        rep_blocked.block_ratio,
        rep_blocked.z_flat,
    );
    assert_ne!(
        rep_blocked.clarity_flags & CLARITY_FLAG_HEAVILY_BLOCKED,
        0,
        "macroblocked 1080p must set heavily_blocked flag"
    );
}

#[test]
fn clarity_clean_sharp_beats_noisy_grain() {
    let clean = make_crisp_scene(1280, 720);
    let noisy = add_gaussian_noise(&clean, 22.0, 0xC0FFEE);

    let meta = MediaTechMeta {
        media_kind: MediaKind::Video,
        orig_width: 1280,
        orig_height: 720,
        codec: "h264".into(),
        bitrate_bps: 4_000_000,
        fps_milli: 30_000,
        bit_depth: 8,
        file_size: 25_000_000,
    };

    let rep_clean = score_frames(&[GrayFrame::new(1280, 720, &clean).unwrap()], &meta);
    let rep_noisy = score_frames(&[GrayFrame::new(1280, 720, &noisy).unwrap()], &meta);

    assert!(
        rep_clean.clarity_score > rep_noisy.clarity_score + 1000,
        "clean sharp frame ({}) must beat noisy grainy frame ({}) [noise_sigma={:.2}]",
        rep_clean.clarity_score,
        rep_noisy.clarity_score,
        rep_noisy.noise_sigma,
    );
    assert_ne!(
        rep_noisy.clarity_flags & CLARITY_FLAG_HIGH_NOISE,
        0,
        "noisy frame must trigger high_noise flag"
    );
    assert_eq!(rep_clean.clarity_flags & CLARITY_FLAG_HIGH_NOISE, 0);

    // Layer-2 aligned tie-breaker also favors clean sharp over blurred/noisy.
    let small = bilinear_resize(&clean, 1280, 720, 640, 360);
    let soft = bilinear_resize(&small, 640, 360, 1280, 720);
    let diff = compare_aligned_clarity(
        &GrayFrame::new(1280, 720, &clean).unwrap(),
        &GrayFrame::new(1280, 720, &soft).unwrap(),
    );
    assert!(
        diff > 0.25,
        "Layer-2 tie-breaker must favor sharp over soft: diff={diff}"
    );
}

#[test]
fn clarity_cropdetect_detects_letterbox_conservatively() {
    let w = 320;
    let h = 240;
    let mut frame1 = vec![8u8; w * h];
    let mut frame2 = vec![8u8; w * h];
    // Frame 1 has 40px top/bottom bars, frame 2 has 32px top/bottom bars -> conservative union = 32px!
    for y in 40..(h - 40) {
        for x in 0..w {
            frame1[y * w + x] = ((x * 3 + y * 5) % 200 + 40) as u8;
        }
    }
    for y in 32..(h - 32) {
        for x in 0..w {
            frame2[y * w + x] = ((x * 7 + y * 3) % 200 + 40) as u8;
        }
    }
    let crop = detect_crop(&[
        GrayFrame::new(w, h, &frame1).unwrap(),
        GrayFrame::new(w, h, &frame2).unwrap(),
    ]);
    assert_eq!(crop.y, 32);
    assert_eq!(crop.height, h - 64);
    assert_eq!(crop.x, 0);
    assert_eq!(crop.width, w);
    assert!(crop.normalized[0] >= 30 && crop.normalized[1] >= 30);
    assert_eq!(crop.normalized[2], 0);
    assert_eq!(crop.normalized[3], 0);
}

// ---------------------------------------------------------------------------
// 3. MIH exact recall, Hough/clip/edit matching, stop-frame & anti-daisy-chain tests
// ---------------------------------------------------------------------------

#[test]
fn mih_16x16_exact_100_percent_recall_up_to_distance_31() {
    let mut rng = Lcg(0x1234_5678_9ABC_DEF0);
    let mut base_hashes = Vec::new();
    for _ in 0..200 {
        base_hashes.push(random_hash(&mut rng));
    }
    // Insert queries at exact Hamming distances 0, 15, 16, 30, 31, and 32 (outside).
    let target = base_hashes[42];
    let mut media: Vec<IndexedMedia> = base_hashes
        .iter()
        .enumerate()
        .map(|(i, &h)| IndexedMedia {
            id: format!("m{i}"),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [0; 4],
            frames: vec![VpdqFrame {
                t_hs: 0,
                quality: 90,
                hash: h,
                flip_y: flip_n_bits(h, 128, &mut rng),
            }],
        })
        .collect();

    for d in [0usize, 15, 16, 30, 31] {
        let mut h = flip_n_bits(target, d, &mut rng);
        while h.hamming_distance(&target) != d as u32 {
            h = flip_n_bits(target, d, &mut rng);
        }
        media.push(IndexedMedia {
            id: format!("near_{d}"),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [0; 4],
            frames: vec![VpdqFrame {
                t_hs: 0,
                quality: 90,
                hash: h,
                flip_y: flip_n_bits(h, 128, &mut rng),
            }],
        });
    }

    let mih = MihIndex::build(&media, &MihConfig::default());
    let mut seen = vec![0u32; mih.entry_count()];
    let mut hits = Vec::new();
    mih.query_hash(target, MIH_MAX_HAMMING, &mut seen, 1, &mut hits);

    // Brute-force ground truth for d <= 31.
    let brute: BTreeSet<usize> = media
        .iter()
        .enumerate()
        .filter(|(_, m)| m.frames[0].hash.hamming_distance(&target) <= MIH_MAX_HAMMING)
        .map(|(idx, _)| idx)
        .collect();
    let got: BTreeSet<usize> = hits.iter().map(|&(e_idx, _)| e_idx).collect();
    assert_eq!(
        got, brute,
        "MIH 16x16 must achieve exact 100% recall for d <= 31"
    );
    assert!(got.len() >= 6);
}

#[test]
fn video_matching_exact_flip_subclip_reedit_and_stop_frame_suppression() {
    let mut rng = Lcg(0xCAFE_BABE_1122_3344);

    // Generate 150 distinct 2s keyframes (300s = 5m00s source video).
    let mut source_frames = Vec::with_capacity(150);
    for i in 0..150u32 {
        let h = random_hash(&mut rng);
        let flip = random_hash(&mut rng);
        source_frames.push(VpdqFrame {
            t_hs: i * 200,
            quality: 92,
            hash: h,
            flip_y: flip,
        });
    }

    // 1. Exact perceptual duplicate (minor 6-bit re-encode drift).
    let exact_dup_frames: Vec<VpdqFrame> = source_frames
        .iter()
        .map(|f| VpdqFrame {
            t_hs: f.t_hs,
            quality: 88,
            hash: flip_n_bits(f.hash, 6, &mut rng),
            flip_y: flip_n_bits(f.flip_y, 6, &mut rng),
        })
        .collect();

    // 2. Mirror-flipped copy (hash <-> flip_y swapped + 5-bit drift).
    let flipped_frames: Vec<VpdqFrame> = source_frames
        .iter()
        .map(|f| VpdqFrame {
            t_hs: f.t_hs,
            quality: 89,
            hash: flip_n_bits(f.flip_y, 5, &mut rng),
            flip_y: flip_n_bits(f.hash, 5, &mut rng),
        })
        .collect();

    // 3. Sub-clip extracted starting at 04m12s (252s -> frame index 126..136, 20s clip).
    let subclip_frames: Vec<VpdqFrame> = source_frames[126..136]
        .iter()
        .enumerate()
        .map(|(k, f)| VpdqFrame {
            t_hs: (k as u32) * 200,
            quality: 90,
            hash: flip_n_bits(f.hash, 8, &mut rng),
            flip_y: flip_n_bits(f.flip_y, 8, &mut rng),
        })
        .collect();

    // 4. Compilation re-edit splicing 2 disjoint 12s segments from source + unrelated filler.
    let mut reedit_frames = Vec::new();
    for k in 0..6u32 {
        let f = source_frames[10 + k as usize];
        reedit_frames.push(VpdqFrame {
            t_hs: k * 200,
            quality: 90,
            hash: flip_n_bits(f.hash, 7, &mut rng),
            flip_y: flip_n_bits(f.flip_y, 7, &mut rng),
        });
    }
    for k in 6..16u32 {
        reedit_frames.push(VpdqFrame {
            t_hs: k * 200,
            quality: 85,
            hash: random_hash(&mut rng),
            flip_y: random_hash(&mut rng),
        });
    }
    for k in 0..6u32 {
        let f = source_frames[80 + k as usize];
        reedit_frames.push(VpdqFrame {
            t_hs: (16 + k) * 200,
            quality: 90,
            hash: flip_n_bits(f.hash, 7, &mut rng),
            flip_y: flip_n_bits(f.flip_y, 7, &mut rng),
        });
    }

    let media = vec![
        IndexedMedia {
            id: "source".into(),
            media_kind: MediaKind::Video,
            duration_ms: 300_000,
            crop: [0; 4],
            frames: source_frames,
        },
        IndexedMedia {
            id: "exact_dup".into(),
            media_kind: MediaKind::Video,
            duration_ms: 300_000,
            crop: [0; 4],
            frames: exact_dup_frames,
        },
        IndexedMedia {
            id: "flipped".into(),
            media_kind: MediaKind::Video,
            duration_ms: 300_000,
            crop: [0; 4],
            frames: flipped_frames,
        },
        IndexedMedia {
            id: "subclip".into(),
            media_kind: MediaKind::Video,
            duration_ms: 20_000,
            crop: [0; 4],
            frames: subclip_frames,
        },
        IndexedMedia {
            id: "reedit".into(),
            media_kind: MediaKind::Video,
            duration_ms: 44_000,
            crop: [0; 4],
            frames: reedit_frames,
        },
    ];

    let mih = MihIndex::build(&media, &MihConfig::default());
    let matches = mih.find_all_matches(&media);

    let find_pair = |a: &str, b: &str| {
        matches
            .iter()
            .find(|m| (m.id_a == a && m.id_b == b) || (m.id_a == b && m.id_b == a))
    };

    let m_exact = find_pair("source", "exact_dup").expect("source <-> exact_dup match");
    assert_eq!(m_exact.tier, SimilarityTier::Exact);

    let m_flip = find_pair("source", "flipped").expect("source <-> flipped match");
    assert_eq!(m_flip.tier, SimilarityTier::HighSimilar);
    assert!(m_flip.flipped);
    assert_eq!(m_flip.match_note.as_deref(), Some("FLIP"));

    let m_clip = find_pair("source", "subclip").expect("source <-> subclip match");
    assert_eq!(m_clip.tier, SimilarityTier::ClipOverlap);
    assert_eq!(m_clip.match_note.as_deref(), Some("CLIP@04m12s"));
    assert!(m_clip.a_is_longer_hub);

    let m_edit = find_pair("source", "reedit").expect("source <-> reedit match");
    assert_eq!(m_edit.tier, SimilarityTier::EditMatch);
    assert_eq!(m_edit.match_note.as_deref(), Some("EDITx2"));

    // Stop-frame suppression: 60 unrelated videos sharing the exact same 6 intro frames
    // must produce ZERO false matches!
    let shared_intro: Vec<VpdqFrame> = (0..6u32)
        .map(|k| VpdqFrame {
            t_hs: k * 200,
            quality: 90,
            hash: random_hash(&mut rng),
            flip_y: random_hash(&mut rng),
        })
        .collect();
    let mut stop_media = Vec::with_capacity(60);
    for i in 0..60 {
        let mut frames = shared_intro.clone();
        for k in 6..20u32 {
            frames.push(VpdqFrame {
                t_hs: k * 200,
                quality: 90,
                hash: random_hash(&mut rng),
                flip_y: random_hash(&mut rng),
            });
        }
        stop_media.push(IndexedMedia {
            id: format!("vid_{i}"),
            media_kind: MediaKind::Video,
            duration_ms: 40_000,
            crop: [0; 4],
            frames,
        });
    }
    let stop_mih = MihIndex::build(&stop_media, &MihConfig::default());
    let stop_matches = stop_mih.find_all_matches(&stop_media);
    assert!(
        stop_matches.is_empty(),
        "stop-frame suppression must eliminate shared intro false matches, got {}",
        stop_matches.len()
    );
}

#[test]
fn anti_daisy_chain_splits_bridged_dumbbell_and_ranks_by_clarity() {
    let make_item = |id: &str, clarity: i64, eff_res: i64, br: u64| ClusterInputItem {
        file_item_id: id.into(),
        cas_hash: format!("cas_{id}"),
        media_kind: MediaKind::Video,
        file_size: 10_000_000,
        duration_ms: 60_000,
        clarity_score: clarity,
        clarity_grade: clarity_grade(clarity).into(),
        clarity_flags: 0,
        effective_resolution: eff_res,
        bitrate_bps: br,
    };

    let items = vec![
        make_item("a1", 8600, 1080, 8_000_000),
        make_item("a2", 7200, 900, 4_000_000),
        make_item("a3", 6100, 720, 2_000_000),
        make_item("b1", 9100, 2160, 15_000_000),
        make_item("b2", 7500, 1080, 5_000_000),
        make_item("b3", 5000, 720, 1_500_000),
    ];

    let mk_pair = |ia: usize, ib: usize, sim: i64| trove_media_analysis::index::PairMatch {
        idx_a: ia,
        idx_b: ib,
        id_a: items[ia].cas_hash.clone(),
        id_b: items[ib].cas_hash.clone(),
        tier: SimilarityTier::HighSimilar,
        media_kind: MediaKind::Video,
        similarity_bps: sim,
        overlap_ms: Some(60_000),
        match_note: None,
        a_is_longer_hub: true,
        flipped: false,
        mean_hamming_x10: 150,
    };

    // Two dense triangles {a1,a2,a3} and {b1,b2,b3} joined by a single weak bridge a3--b1.
    let pairs = vec![
        mk_pair(0, 1, 9200),
        mk_pair(0, 2, 9100),
        mk_pair(1, 2, 9000),
        mk_pair(3, 4, 9300),
        mk_pair(3, 5, 9100),
        mk_pair(4, 5, 9000),
        mk_pair(2, 3, 7200), // weak bridge
    ];

    let clusters = build_clusters(&items, &pairs);
    assert_eq!(
        clusters.len(),
        2,
        "bridged dumbbell must split cleanly into 2 clusters, got {clusters:?}"
    );
    let member_sets: BTreeSet<Vec<String>> = clusters
        .iter()
        .map(|c| c.members.iter().map(|m| m.file_item_id.clone()).collect())
        .collect();
    assert!(member_sets.contains(&vec!["a1".into(), "a2".into(), "a3".into()]));
    assert!(member_sets.contains(&vec!["b1".into(), "b2".into(), "b3".into()]));

    // Verify clarity ranking within each cluster (rank 1 = highest clarity_score).
    for c in &clusters {
        assert_eq!(c.members[0].rank, 1);
        assert_eq!(c.members[1].rank, 2);
        assert_eq!(c.members[2].rank, 3);
        assert!(c.members[0].clarity_score >= c.members[1].clarity_score);
        assert!(c.members[1].clarity_score >= c.members[2].clarity_score);
    }
}

// ---------------------------------------------------------------------------
// 4. SQLite state monotonic cluster_key stability & vpdq summary size tests
// ---------------------------------------------------------------------------

#[test]
fn state_monotonic_cluster_keys_never_renumber_and_vpdq_summary_stays_bounded() {
    let mut state = StateDb::open_in_memory().unwrap();

    let mk_cluster = |tier: SimilarityTier, ids: &[&str]| {
        let members: Vec<RankedClusterMember> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| RankedClusterMember {
                file_item_id: (*id).into(),
                rank: (i + 1) as i64,
                clarity_score: 8000 - (i as i64) * 500,
                clarity_grade: "A".into(),
                effective_resolution: 1080,
                similarity_bps: 9800,
                overlap_ms: Some(30_000),
                match_note: None,
            })
            .collect();
        ComputedCluster {
            tier,
            media_kind: MediaKind::Video,
            signature: trove_media_analysis::cluster::compute_cluster_signature(
                tier,
                MediaKind::Video,
                ids.iter().copied(),
            ),
            members,
        }
    };

    // Round 1: create G00001 {f1, f2} and G00002 {f3, f4}.
    let r1 = state
        .reconcile_clusters(
            &[
                mk_cluster(SimilarityTier::Exact, &["f1", "f2"]),
                mk_cluster(SimilarityTier::Exact, &["f3", "f4"]),
            ],
            &[MediaKind::Video],
            true,
        )
        .unwrap();
    assert_eq!(r1.created, 2);
    let m1 = state.active_cluster_map().unwrap();
    assert_eq!(m1["G00001"].1, vec!["f1", "f2"]);
    assert_eq!(m1["G00002"].1, vec!["f3", "f4"]);
    for c in state.list_dirty_clusters().unwrap() {
        state
            .mark_cluster_synced(
                c.cluster_num,
                Some(&format!("item-{}", c.cluster_num)),
                Some(&c.desired_digest),
            )
            .unwrap();
    }

    // Round 2: G00001 dissolves, G00002 grows to {f3, f4, f5}, and a brand-new cluster {f6, f7} appears!
    // G00002 MUST keep key G00002 (NOT renumbered to G00001!), and {f6, f7} MUST get G00003!
    let r2 = state
        .reconcile_clusters(
            &[
                mk_cluster(SimilarityTier::Exact, &["f3", "f4", "f5"]),
                mk_cluster(SimilarityTier::Exact, &["f6", "f7"]),
            ],
            &[MediaKind::Video],
            true,
        )
        .unwrap();
    assert_eq!(r2.overlap_reused, 1);
    assert_eq!(r2.created, 1);
    assert_eq!(r2.dissolved, 1);

    let m2 = state.active_cluster_map().unwrap();
    assert!(!m2.contains_key("G00001"));
    assert_eq!(m2["G00002"].1, vec!["f3", "f4", "f5"]);
    assert_eq!(m2["G00003"].1, vec!["f6", "f7"]);

    // Verify sort_ordinal formula `(cluster_num << 16) | rank`.
    let active = state.list_active_clusters().unwrap();
    let g2 = active.iter().find(|c| c.cluster_key == "G00002").unwrap();
    assert_eq!(g2.members[0].sort_ordinal, sort_ordinal(2, 1));
    assert_eq!(g2.members[2].sort_ordinal, sort_ordinal(2, 3));

    // Verify vpdq_blob roundtrip + vpdq_summary compact JSON <= 2048 bytes for a 192-frame 3-hour track.
    let mut rng = Lcg(42);
    let big_track = VpdqTrack {
        media_kind: MediaKind::Video,
        duration_ms: 10_800_000,
        crop: [12, 12, 0, 0],
        frames: (0..192u32)
            .map(|i| VpdqFrame {
                t_hs: i * 5600,
                quality: 85 + (i % 15) as u8,
                hash: random_hash(&mut rng),
                flip_y: random_hash(&mut rng),
            })
            .collect(),
    };
    let blob = encode_vpdq_blob(&big_track);
    let decoded = decode_vpdq_blob(&blob).unwrap();
    assert_eq!(decoded, big_track);

    let summary_json = build_vpdq_summary_json(&big_track);
    assert!(
        summary_json.len() <= MAX_VPDQ_SUMMARY_BYTES,
        "vpdq_summary JSON ({} bytes) exceeded 2048-byte budget",
        summary_json.len()
    );
    let parsed: serde_json::Value = serde_json::from_str(&summary_json).unwrap();
    assert_eq!(parsed["v"], 1);
    assert_eq!(parsed["kind"], "video");
    assert_eq!(parsed["frames"].as_array().unwrap().len(), 24);
}

// ---------------------------------------------------------------------------
// 5. End-to-end synthetic FFmpeg + real Weft CRDT integration test
// ---------------------------------------------------------------------------

fn ffmpeg_available() -> bool {
    Command::new("ffmpeg")
        .arg("-version")
        .output()
        .is_ok_and(|o| o.status.success())
        && Command::new("ffprobe")
            .arg("-version")
            .output()
            .is_ok_and(|o| o.status.success())
}

fn write_cas_object(cas_root: &Path, src: &Path) -> (String, u64) {
    let bytes = std::fs::read(src).unwrap();
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let dst = resolve_cas_path(cas_root, &hash).unwrap();
    std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
    std::fs::write(&dst, &bytes).unwrap();
    (hash, bytes.len() as u64)
}

/// Append Catalog v4 mutations creating an `Artifact`, a `File`, and the visible
/// `Artifact --trove:representation--> File` edge.
fn push_represented_file(
    out: &mut Vec<ItemMutation>,
    file_temp_id: &str,
    title: &str,
    hash: &str,
    size: u64,
    media_kind: &str,
    media_type: &str,
) {
    let art_temp_id = format!("art_{file_temp_id}");
    out.push(ItemMutation::Create {
        temp_id: art_temp_id.clone(),
        kind: ItemContentKind::Metadata,
        types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
        title: format!("artifact:{title}"),
        properties: ItemProperties::new(),
        file: None,
    });
    let mut props = ItemProperties::new();
    props.insert(MEDIA_KIND.into(), media_kind.into());
    out.push(ItemMutation::Create {
        temp_id: file_temp_id.into(),
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: title.into(),
        properties: props,
        file: Some(ItemFile {
            hash: hash.into(),
            size,
            media_type: media_type.into(),
        }),
    });
    let mut edge_props = ItemProperties::new();
    edge_props.insert(MEDIA_KIND.into(), media_kind.into());
    out.push(ItemMutation::Link {
        temp_id: format!("rep_{file_temp_id}"),
        parent: ItemRef::Temp(art_temp_id),
        child: ItemRef::Temp(file_temp_id.into()),
        relation: ARTIFACT_FILE_RELATION.into(),
        types: Vec::new(),
        name: title.into(),
        order: ItemOrderTarget::End,
        properties: edge_props,
    });
}

#[tokio::test]
async fn end_to_end_synthetic_ffmpeg_and_weft_crdt_sync() {
    if !ffmpeg_available() {
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Generate a 14-second richly textured moving synthetic 1280x720 video (`testsrc2`).
    let vid_orig = tmp.path().join("orig_720p.mp4");
    let status = Command::new("ffmpeg")
        .args([
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=1280x720:rate=24:duration=14",
            "-g",
            "24",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-crf",
            "18",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&vid_orig)
        .status()
        .unwrap();
    assert!(status.success(), "failed to generate synthetic orig video");

    // Re-encoded lower-resolution / heavier-compression duplicate of `vid_orig`.
    let vid_reenc = tmp.path().join("reenc_360p.mp4");
    let status = Command::new("ffmpeg")
        .args(["-y", "-v", "error", "-i"])
        .arg(&vid_orig)
        .args([
            "-vf",
            "scale=640:360",
            "-g",
            "24",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-b:v",
            "280k",
            "-maxrate",
            "280k",
            "-bufsize",
            "280k",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&vid_reenc)
        .status()
        .unwrap();
    assert!(status.success(), "failed to re-encode synthetic video");

    // Trimmed 6-second sub-clip starting at t=5s of `vid_orig`.
    let vid_clip = tmp.path().join("clip_5s_to_11s.mp4");
    let status = Command::new("ffmpeg")
        .args(["-y", "-v", "error", "-ss", "5", "-i"])
        .arg(&vid_orig)
        .args([
            "-t",
            "6",
            "-g",
            "24",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-crf",
            "22",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&vid_clip)
        .status()
        .unwrap();
    assert!(status.success(), "failed to create trimmed clip");

    // Unrelated synthetic video (`smptehdbars` with slow horizontal scroll).
    let vid_other = tmp.path().join("other.mp4");
    let status = Command::new("ffmpeg")
        .args([
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "smptehdbars=size=640x360:rate=24:duration=8",
            "-g",
            "24",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-crf",
            "23",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&vid_other)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "failed to create unrelated synthetic video"
    );

    // Quick direct extractor sanity check: 720p crisp beats 360p low-bitrate re-encode!
    let extract_cfg = ExtractConfig::default();
    let a_orig = analyze_video(&vid_orig, &extract_cfg).await.unwrap();
    let a_reenc = analyze_video(&vid_reenc, &extract_cfg).await.unwrap();
    assert!(
        a_orig.clarity_score > a_reenc.clarity_score,
        "crisp 720p ({}) must score higher clarity than 360p 280k re-encode ({})",
        a_orig.clarity_score,
        a_reenc.clarity_score
    );
    assert!(a_orig.vpdq_summary_json.len() <= MAX_VPDQ_SUMMARY_BYTES);

    // Stage all files in CAS (including a byte-identical second file item for `vid_orig`).
    let (hash_orig, size_orig) = write_cas_object(&cas_root, &vid_orig);
    let (hash_reenc, size_reenc) = write_cas_object(&cas_root, &vid_reenc);
    let (hash_clip, size_clip) = write_cas_object(&cas_root, &vid_clip);
    let (hash_other, size_other) = write_cas_object(&cas_root, &vid_other);

    // Boot real Weft Owner + Catalog v4 + install additive similarity SchemaSet.
    let db_url = format!("sqlite:{}", tmp.path().join("weft.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "media-sim-test");
    library.catalog().initialize().await.unwrap();
    // Ensure additive media similarity schemas (v1 + v2 `trove:sim:cluster_num`) are installed,
    // and verify a second call is a 100% idempotent no-op.
    ensure_similarity_schema(&library).await.unwrap();
    assert!(!ensure_similarity_schema(&library).await.unwrap());

    // Create 5 represented `trove:file` items in the Weft CRDT graph.
    let mut seed_muts = Vec::new();
    push_represented_file(
        &mut seed_muts,
        "f_orig_1",
        "orig_1.mp4",
        &hash_orig,
        size_orig,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed_muts,
        "f_orig_2",
        "orig_2_byte_dup.mp4",
        &hash_orig,
        size_orig,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed_muts,
        "f_reenc",
        "reenc_360p.mp4",
        &hash_reenc,
        size_reenc,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed_muts,
        "f_clip",
        "clip_5s.mp4",
        &hash_clip,
        size_clip,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed_muts,
        "f_other",
        "other.mp4",
        &hash_other,
        size_other,
        "video",
        "video/mp4",
    );

    let created = library
        .apply("seed-test-videos".into(), None, seed_muts)
        .await
        .unwrap();

    let id_orig_1 = created.created_items["f_orig_1"].clone();
    let id_orig_2 = created.created_items["f_orig_2"].clone();
    let id_reenc = created.created_items["f_reenc"].clone();
    let id_clip = created.created_items["f_clip"].clone();
    let id_other = created.created_items["f_other"].clone();

    let mut state = StateDb::open(&tmp.path().join("media_analysis.sqlite")).unwrap();
    let cfg = AnalyzerConfig {
        cas_root,
        media_kind_filter: MediaKindFilter::Video,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: extract_cfg,
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);

    let report = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(report.discovered_files, 5);
    assert!(
        report.phase0_clusters_flushed >= 1,
        "Phase 0 must flush byte-exact cluster immediately"
    );
    assert_eq!(report.analyzed_ok, 4);
    assert_eq!(report.analyzed_errors, 0);
    assert_eq!(report.lane1_files_flushed, 5);

    // Verify ZERO schema issues across the entire Weft workspace!
    let issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert!(
        issues.entries.is_empty(),
        "expected zero Weft schema issues, got {:?}",
        issues.entries
    );

    // Verify Lane 1 per-file CRDT properties on `f_orig_1`.
    let orig_item = library.get(id_orig_1.clone()).await.unwrap();
    assert_eq!(
        orig_item
            .properties
            .get(PROP_MEDIA_ANALYZED_HASH)
            .and_then(|v| v.as_str()),
        Some(hash_orig.as_str())
    );
    assert_eq!(
        orig_item
            .properties
            .get(PROP_MEDIA_ANALYSIS_VERSION)
            .and_then(|v| v.as_i64()),
        Some(ANALYSIS_VERSION)
    );
    assert_eq!(
        orig_item
            .properties
            .get(PROP_MEDIA_FP_ALGO)
            .and_then(|v| v.as_str()),
        Some("vpdq-v1")
    );
    assert_eq!(
        orig_item
            .properties
            .get(PROP_MEDIA_CODEC)
            .and_then(|v| v.as_str()),
        Some("h264")
    );
    assert_eq!(
        orig_item
            .properties
            .get(PROP_MEDIA_FP_DIGEST)
            .and_then(|v| v.as_str())
            .map(str::len),
        Some(64)
    );
    assert_eq!(
        orig_item
            .properties
            .get(PROP_MEDIA_PDQ_HEX)
            .and_then(|v| v.as_str())
            .map(str::len),
        Some(64)
    );
    assert!(
        orig_item
            .properties
            .get(PROP_MEDIA_VPDQ_SUMMARY)
            .is_some_and(|v| v.is_object())
    );
    let orig_clarity = orig_item
        .properties
        .get(PROP_MEDIA_CLARITY_SCORE)
        .and_then(|v| v.as_i64())
        .unwrap();
    assert!(orig_clarity > 0);
    assert!(
        orig_item
            .properties
            .get(PROP_MEDIA_CLARITY_GRADE)
            .and_then(|v| v.as_str())
            .is_some()
    );
    assert!(
        orig_item
            .properties
            .get(PROP_MEDIA_EFFECTIVE_RESOLUTION)
            .and_then(|v| v.as_i64())
            .unwrap()
            > 300
    );

    // Verify Lane 2 CRDT clusters (`01-exact` containing orig_1, orig_2, reenc; `03-clip-overlap` containing clip).
    let cluster_list = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            64,
        )
        .await
        .unwrap();

    let mut found_exact_with_reenc = false;
    let mut found_clip_overlap = false;
    let mut other_in_any_cluster = false;

    for entry in &cluster_list.entries {
        let cluster_item = library.get(entry.item.id.clone()).await.unwrap();
        let tier = cluster_item.properties[PROP_SIM_TIER].as_str().unwrap();
        assert_eq!(
            cluster_item.properties[PROP_SIM_MEDIA_KIND].as_str(),
            Some("video")
        );
        assert_eq!(
            cluster_item.properties[PROP_SIM_ALGO_VERSION].as_i64(),
            Some(1)
        );
        let cluster_key = cluster_item.properties[PROP_SIM_CLUSTER_KEY]
            .as_str()
            .unwrap();
        let expected_num: i64 = cluster_key.strip_prefix('G').unwrap().parse().unwrap();
        assert_eq!(
            cluster_item.properties[PROP_SIM_CLUSTER_NUM].as_i64(),
            Some(expected_num),
            "every created cluster must set trove:sim:cluster_num matching trove:sim:cluster_key"
        );
        let member_count = cluster_item.properties[PROP_SIM_MEMBER_COUNT]
            .as_i64()
            .unwrap();

        let children = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: entry.item.id.clone(),
                        relation: SIMILARITY_MEMBER_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                String::new(),
                64,
            )
            .await
            .unwrap();
        assert_eq!(children.entries.len() as i64, member_count);

        let mut members_by_rank: Vec<(i64, String, i64, Option<String>)> = Vec::new();
        for ch in &children.entries {
            let edge = ch.edge.as_ref().unwrap();
            assert_eq!(
                edge.properties[SOURCE_PROPERTY].as_str(),
                Some(SIMILARITY_SOURCE)
            );
            assert_eq!(
                edge.properties[PROP_SIM_CLUSTER_KEY].as_str(),
                Some(cluster_key)
            );
            assert!(edge.properties[PROP_SIM_SORT_ORDINAL].as_i64().unwrap() > 0);
            assert!(edge.properties[PROP_SIM_SIMILARITY_BPS].as_i64().unwrap() > 0);
            let rank = edge.properties[PROP_SIM_RANK].as_i64().unwrap();
            let cs = edge.properties[PROP_SIM_CLARITY_SCORE].as_i64().unwrap();
            let note = edge
                .properties
                .get(PROP_SIM_MATCH_NOTE)
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            if ch.item.id == id_other {
                other_in_any_cluster = true;
            }
            members_by_rank.push((rank, ch.item.id.clone(), cs, note));
        }
        members_by_rank.sort_by_key(|t| t.0);

        let ids: BTreeSet<String> = members_by_rank.iter().map(|t| t.1.clone()).collect();
        if tier == "01-exact"
            && ids.contains(&id_orig_1)
            && ids.contains(&id_orig_2)
            && ids.contains(&id_reenc)
        {
            found_exact_with_reenc = true;
            // Rank 1 and Rank 2 must be the crisp 720p originals, Rank 3 the 360p re-encode!
            assert_eq!(members_by_rank[2].1, id_reenc);
            assert!(members_by_rank[0].2 > members_by_rank[2].2);
        }
        if tier == "03-clip-overlap" && ids.contains(&id_clip) {
            found_clip_overlap = true;
            let clip_row = members_by_rank.iter().find(|t| t.1 == id_clip).unwrap();
            assert!(
                clip_row
                    .3
                    .as_deref()
                    .is_some_and(|n| n.starts_with("CLIP@")),
                "expected CLIP@MMmSSs match_note on trimmed clip, got {:?}",
                clip_row.3
            );
        }
    }

    assert!(
        found_exact_with_reenc,
        "expected orig_1, orig_2, and reenc_360p matched into 01-exact cluster"
    );
    assert!(
        found_clip_overlap,
        "expected trimmed 5s..11s clip matched into 03-clip-overlap cluster"
    );
    assert!(
        !other_in_any_cluster,
        "unrelated video must not appear in any cluster"
    );

    // Re-running a second cycle MUST be a 100% idempotent no-op!
    let report2 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(report2.analyzed_ok, 0);
    assert_eq!(report2.lane1_files_flushed, 0);
    assert_eq!(report2.lane2_clusters_flushed, 0);

    // Verify deleting one member updates and dissolves clusters cleanly in CRDT!
    library
        .apply(
            "delete-clip".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(id_clip.clone()),
            }],
        )
        .await
        .unwrap();
    let report3 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert!(
        report3.lane2_clusters_flushed >= 1,
        "dissolved 03-clip-overlap cluster must flush deletion to CRDT"
    );
    let post_issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert!(post_issues.entries.is_empty());

    // Silence unused import warning for ItemOrderTarget/ItemRef if not directly referenced.
    let _ = (ItemOrderTarget::End, ItemRef::Id(String::new()));

    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn video_matching_speed_shifted_variant_classifies_high_similar() {
    let mut rng = Lcg(0x9988_7766_5544_3322);
    let source_frames: Vec<VpdqFrame> = (0..40u32)
        .map(|i| VpdqFrame {
            t_hs: i * 200, // 80s total
            quality: 90,
            hash: random_hash(&mut rng),
            flip_y: random_hash(&mut rng),
        })
        .collect();
    // 1.12x speed-shifted copy (~71.4s duration, timestamps compressed by /1.12).
    let sped_frames: Vec<VpdqFrame> = source_frames
        .iter()
        .map(|f| VpdqFrame {
            t_hs: ((f64::from(f.t_hs)) / 1.12).round() as u32,
            quality: 90,
            hash: flip_n_bits(f.hash, 6, &mut rng),
            flip_y: flip_n_bits(f.flip_y, 6, &mut rng),
        })
        .collect();
    let media = vec![
        IndexedMedia {
            id: "orig".into(),
            media_kind: MediaKind::Video,
            duration_ms: 80_000,
            crop: [0; 4],
            frames: source_frames,
        },
        IndexedMedia {
            id: "sped".into(),
            media_kind: MediaKind::Video,
            duration_ms: 71_400,
            crop: [0; 4],
            frames: sped_frames,
        },
    ];
    let mih = MihIndex::build(&media, &MihConfig::default());
    let matches = mih.find_all_matches(&media);
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].tier, SimilarityTier::HighSimilar);
    assert_eq!(matches[0].match_note.as_deref(), Some("SPEED"));
}

// ---------------------------------------------------------------------------
// 6. Codex P1 Regression Tests (covering all 12 P1 fixes)
// ---------------------------------------------------------------------------

/// P1 #1: Reconciliation-scoped command IDs prevent A->B->A->B oscillation collisions.
#[tokio::test]
async fn p1_01_reconciliation_scoped_command_ids_survive_oscillation_80_90_80_90() {
    let tmp = tempfile::tempdir().unwrap();
    let db_url = format!("sqlite:{}", tmp.path().join("osc.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "osc-test");
    library.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&library).await.unwrap();

    let hash_a = "a".repeat(64);
    let hash_b = "b".repeat(64);
    let mk_file = |tid: &str, h: &str| ItemMutation::Create {
        temp_id: tid.into(),
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: format!("{tid}.mp4"),
        properties: [(MEDIA_KIND.into(), "video".into())].into(),
        file: Some(ItemFile {
            hash: h.into(),
            size: 1024,
            media_type: "video/mp4".into(),
        }),
    };
    let seeded = library
        .apply(
            "seed-osc-files".into(),
            None,
            vec![mk_file("f1", &hash_a), mk_file("f2", &hash_b)],
        )
        .await
        .unwrap();
    let id1 = seeded.created_items["f1"].clone();
    let id2 = seeded.created_items["f2"].clone();

    let mut state = StateDb::open_in_memory().unwrap();
    state
        .upsert_discovered_files(
            &[
                DiscoveredFile {
                    file_item_id: id1.clone(),
                    cas_hash: hash_a.clone(),
                    file_size: 1024,
                    media_kind: MediaKind::Video,
                    title: "f1.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: id2.clone(),
                    cas_hash: hash_b.clone(),
                    file_size: 1024,
                    media_kind: MediaKind::Video,
                    title: "f2.mp4".into(),
                    observed_synced_version: 0,
                },
            ],
            &[MediaKind::Video],
        )
        .unwrap();

    let mk_analyzed = |score: i64| AnalyzedMedia {
        media_kind: MediaKind::Video,
        analysis_version: ANALYSIS_VERSION,
        fp_algo: "vpdq-v1".into(),
        fp_digest: "c".repeat(64),
        pdq_hex: "d".repeat(64),
        duration_ms: 10_000,
        width: 1920,
        height: 1080,
        effective_resolution: 1080,
        codec: "h264".into(),
        bitrate_bps: 5_000_000,
        fps_milli: 30_000,
        clarity_score: score,
        clarity_grade: clarity_grade(score).into(),
        clarity_flags: 0,
        crop: [0; 4],
        vpdq_blob: Vec::new(),
        vpdq_summary_json: r#"{"v":1,"kind":"video","dur_ds":100,"crop":[0,0,0,0],"frames":[]}"#
            .into(),
        frames: Vec::new(),
    };

    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);
    let mut seen_cmd_ids = BTreeSet::new();

    // Drive score 8000 -> 9000 -> 8000 -> 9000 across BOTH Lane 1 (file) AND Lane 2 (cluster)!
    for score in [8000i64, 9000, 8000, 9000] {
        state
            .record_cas_success(&hash_a, &mk_analyzed(score))
            .unwrap();
        let pending_l1 = state
            .list_pending_lane1_files(Some(MediaKind::Video))
            .unwrap();
        assert_eq!(pending_l1.len(), 1);
        let l1_cmd = deterministic_command_id(
            "trove:media-analysis:file-v1",
            &[(
                pending_l1[0].file_item_id.as_str(),
                pending_l1[0].sync_revision,
            )],
            &[],
        )
        .unwrap();
        assert!(
            seen_cmd_ids.insert(l1_cmd),
            "Lane 1 command_id collided on score {score} oscillation!"
        );
        let flushed_l1 = flush_lane1_files(
            &library,
            &mut state,
            Some(MediaKind::Video),
            &mut pacer,
            &mut rx,
        )
        .await
        .unwrap();
        assert_eq!(flushed_l1, 1);

        let cluster = ComputedCluster {
            tier: SimilarityTier::Exact,
            media_kind: MediaKind::Video,
            signature: trove_media_analysis::cluster::compute_cluster_signature(
                SimilarityTier::Exact,
                MediaKind::Video,
                [id1.as_str(), id2.as_str()],
            ),
            members: vec![
                RankedClusterMember {
                    file_item_id: id1.clone(),
                    rank: 1,
                    clarity_score: score,
                    clarity_grade: clarity_grade(score).into(),
                    effective_resolution: 1080,
                    similarity_bps: 9900,
                    overlap_ms: Some(10_000),
                    match_note: None,
                },
                RankedClusterMember {
                    file_item_id: id2.clone(),
                    rank: 2,
                    clarity_score: 7000,
                    clarity_grade: "A".into(),
                    effective_resolution: 1080,
                    similarity_bps: 9900,
                    overlap_ms: Some(10_000),
                    match_note: None,
                },
            ],
        };
        state
            .reconcile_clusters(&[cluster], &[MediaKind::Video], true)
            .unwrap();
        let dirty = state.list_dirty_clusters().unwrap();
        assert_eq!(dirty.len(), 1);
        let l2_cmd = deterministic_command_id(
            "trove:media-analysis:cluster-update-v1",
            &[(dirty[0].cluster_key.as_str(), dirty[0].sync_revision)],
            &[],
        )
        .unwrap();
        assert!(
            seen_cmd_ids.insert(l2_cmd),
            "Lane 2 command_id collided on score {score} oscillation!"
        );
        let flushed_l2 = flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
            .await
            .unwrap();
        assert_eq!(flushed_l2, 1);

        // Assert CRDT reflects the exact score at every step of the oscillation!
        let item1 = library.get(id1.clone()).await.unwrap();
        assert_eq!(
            item1.properties[PROP_MEDIA_CLARITY_SCORE].as_i64(),
            Some(score)
        );
        let cluster_id = state.list_active_clusters().unwrap()[0]
            .crdt_item_id
            .clone()
            .unwrap();
        let edges = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: cluster_id,
                        relation: SIMILARITY_MEMBER_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .unwrap();
        let e1 = edges
            .entries
            .iter()
            .find(|e| e.item.id == id1)
            .unwrap()
            .edge
            .as_ref()
            .unwrap();
        assert_eq!(e1.properties[PROP_SIM_CLARITY_SCORE].as_i64(), Some(score));
    }

    drop(library);
    owner.close().await.unwrap();
}

/// P1 #2: Fresh SQLite recovers existing CRDT clusters and advances sequence above max(cluster_num).
#[tokio::test]
async fn p1_02_fresh_sqlite_recovers_existing_crdt_clusters_without_key_collision() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Create 3 distinct tiny PNGs (2 copies each -> 2 initial byte-exact clusters + 1 added later).
    let make_png = |name: &str, seed: u8| {
        let p = tmp.path().join(name);
        let mut buf = vec![0u8; 64 * 64];
        for (i, px) in buf.iter_mut().enumerate() {
            *px = ((i as u32 * 13 + u32::from(seed) * 37) % 240 + 8) as u8;
        }
        image::GrayImage::from_raw(64, 64, buf)
            .unwrap()
            .save(&p)
            .unwrap();
        write_cas_object(&cas_root, &p)
    };
    let (h1, s1) = make_png("p1.png", 1);
    let (h2, s2) = make_png("p2.png", 7);
    let (h3, s3) = make_png("p3.png", 19);

    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("recover_weft.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "recover-test");
    library.catalog().initialize().await.unwrap();

    let mut initial_muts = Vec::new();
    push_represented_file(
        &mut initial_muts,
        "a1",
        "a1.png",
        &h1,
        s1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "a2",
        "a2.png",
        &h1,
        s1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "b1",
        "b1.png",
        &h2,
        s2,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "b2",
        "b2.png",
        &h2,
        s2,
        "image",
        "image/png",
    );
    library
        .apply("seed-initial-pairs".into(), None, initial_muts)
        .await
        .unwrap();

    let cfg = AnalyzerConfig {
        cas_root: cas_root.clone(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);

    // Run 1 with db1.sqlite -> creates G00001 and G00002 in CRDT.
    let db1_path = tmp.path().join("db1.sqlite");
    let mut state1 = StateDb::open(&db1_path).unwrap();
    run_analysis_cycle(&library, &mut state1, &cfg, &mut rx)
        .await
        .unwrap();
    let map1 = state1.active_cluster_map().unwrap();
    assert_eq!(map1.len(), 2);
    assert!(map1.contains_key("G00001"));
    assert!(map1.contains_key("G00002"));
    drop(state1);

    // Add a brand-new duplicate pair {c1, c2} to CRDT, then boot with a FRESH empty db2.sqlite!
    let mut third_muts = Vec::new();
    push_represented_file(
        &mut third_muts,
        "c1",
        "c1.png",
        &h3,
        s3,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut third_muts,
        "c2",
        "c2.png",
        &h3,
        s3,
        "image",
        "image/png",
    );
    library
        .apply("seed-third-pair".into(), None, third_muts)
        .await
        .unwrap();

    let db2_path = tmp.path().join("db2.sqlite");
    let mut state2 = StateDb::open(&db2_path).unwrap();
    let report2 = run_analysis_cycle(&library, &mut state2, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(
        report2.hydrated_clusters, 2,
        "fresh SQLite must hydrate existing G00001 and G00002 from CRDT"
    );

    let map2 = state2.active_cluster_map().unwrap();
    assert_eq!(map2.len(), 3);
    assert_eq!(map2["G00001"], map1["G00001"]);
    assert_eq!(map2["G00002"], map1["G00002"]);
    assert!(
        map2.contains_key("G00003"),
        "new cluster after fresh-SQLite hydration must allocate G00003, never collide with G00001"
    );

    // Also verify direct refusal if an unhydrated state DB tries to flush an unrelated G00001!
    let mut unhydrated = StateDb::open_in_memory().unwrap();
    let unrelated = ComputedCluster {
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Image,
        signature: trove_media_analysis::cluster::compute_cluster_signature(
            SimilarityTier::Exact,
            MediaKind::Image,
            ["unrelated-x", "unrelated-y"],
        ),
        members: vec![
            RankedClusterMember {
                file_item_id: "unrelated-x".into(),
                rank: 1,
                clarity_score: 5000,
                clarity_grade: "C".into(),
                effective_resolution: 64,
                similarity_bps: 10_000,
                overlap_ms: None,
                match_note: Some("BYTE".into()),
            },
            RankedClusterMember {
                file_item_id: "unrelated-y".into(),
                rank: 2,
                clarity_score: 5000,
                clarity_grade: "C".into(),
                effective_resolution: 64,
                similarity_bps: 10_000,
                overlap_ms: None,
                match_note: Some("BYTE".into()),
            },
        ],
    };
    unhydrated
        .reconcile_clusters(&[unrelated], &[MediaKind::Image], true)
        .unwrap();
    let mut pacer = AdaptivePacer::new(0);
    let collision = flush_lane2_clusters(&library, &mut unhydrated, &mut pacer, &mut rx).await;
    assert!(
        matches!(collision, Err(SyncError::ClusterKeyCollision { .. })),
        "must refuse to silently overwrite unrelated CRDT G00001, got {collision:?}"
    );

    drop(state2);
    drop(library);
    owner.close().await.unwrap();
}

/// P1 #3: Exclusive OS file lock prevents a second process/handle from opening the same SQLite DB.
#[test]
fn p1_03_state_db_exclusive_lock_rejects_second_opener_until_dropped() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("media_analysis.sqlite");

    let first = StateDb::open(&db_path).expect("first open must succeed");
    let second_err = StateDb::open(&db_path)
        .err()
        .expect("second concurrent open must fail fast");
    assert!(
        matches!(second_err, StateError::AlreadyLocked(_)),
        "expected StateError::AlreadyLocked, got {second_err:?}"
    );

    drop(first);
    let reopened = StateDb::open(&db_path).expect("reopen after drop must succeed");
    assert!(!reopened.has_any_clusters().unwrap());
}

/// P1 #4: Cancellation with a full bounded worker channel terminates promptly with zero deadlock.
#[tokio::test]
async fn p1_04_worker_pool_cancellation_with_full_channel_never_deadlocks() {
    let (tx, mut rx) = watch::channel(false);
    let items: Vec<usize> = (0..128).collect();
    let mut received = 0usize;

    let res = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        run_bounded_worker_pool(
            items,
            4,
            1, // tiny capacity=1 so workers immediately fill the channel and block in `tx.send()`
            &mut rx,
            |_worker_id, x| async move { x * 2 },
            |_out| {
                received += 1;
                if received == 1 {
                    let _ = tx.send(true);
                }
                Ok(())
            },
        ),
    )
    .await
    .expect("worker pool MUST NOT deadlock on shutdown with a full channel")
    .unwrap();

    assert!(res, "worker pool should report cancelled=true");
}

/// P1 #5: Strict 64-hex CAS hash and symlink-safe path check reject traversal and escapes.
#[test]
fn p1_05_cas_path_rejects_short_hashes_traversal_and_symlinks_outside_root() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Invalid hash formats rejected.
    for bad in [
        "",
        "abcd",
        &"A".repeat(64),
        &"g".repeat(64),
        "../../../../etc/passwd",
        &format!("{}..", "a".repeat(62)),
    ] {
        assert!(
            matches!(
                resolve_cas_path(&cas_root, bad),
                Err(SyncError::InvalidCasHash(_))
            ),
            "expected InvalidCasHash for {bad:?}"
        );
    }

    // Valid 64-hex regular object succeeds.
    let valid_hash = "0123456789abcdef".repeat(4);
    let valid_path = resolve_cas_path(&cas_root, &valid_hash).unwrap();
    // Missing object returns CasObjectMissing (retryable!).
    assert!(matches!(
        validate_cas_object_path(&cas_root, &valid_hash),
        Err(SyncError::CasObjectMissing(_))
    ));
    std::fs::create_dir_all(valid_path.parent().unwrap()).unwrap();
    std::fs::write(&valid_path, b"hello").unwrap();
    assert!(validate_cas_object_path(&cas_root, &valid_hash).is_ok());

    // Symlink leaf pointing outside cas_root is REJECTED.
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside = tmp.path().join("secret.bin");
        std::fs::write(&outside, b"outside").unwrap();

        let sym_leaf_hash = "fedcba9876543210".repeat(4);
        let sym_leaf_path = resolve_cas_path(&cas_root, &sym_leaf_hash).unwrap();
        std::fs::create_dir_all(sym_leaf_path.parent().unwrap()).unwrap();
        symlink(&outside, &sym_leaf_path).unwrap();
        assert!(
            matches!(
                validate_cas_object_path(&cas_root, &sym_leaf_hash),
                Err(SyncError::UnsafeCasPath(_))
            ),
            "symlink leaf escaping cas_root must be rejected"
        );

        // Symlink shard directory pointing outside cas_root is REJECTED.
        let outside_dir = tmp.path().join("outside_dir");
        std::fs::create_dir_all(outside_dir.join("cc")).unwrap();
        let sym_shard_hash = "aacc".to_owned() + &"0".repeat(60);
        std::fs::write(outside_dir.join("cc").join(&sym_shard_hash), b"escaped").unwrap();
        symlink(&outside_dir, cas_root.join("aa")).unwrap();
        assert!(
            matches!(
                validate_cas_object_path(&cas_root, &sym_shard_hash),
                Err(SyncError::UnsafeCasPath(_))
            ),
            "symlink shard directory must be rejected"
        );
    }
}

/// P1 #6 & #8: Pass-2 2D pixel cap handles malformed ultra-tall/wide frames and
/// `probe_video` + `analyze_video` explicitly map the probed non-cover video stream index.
#[tokio::test]
async fn p1_06_08_pass2_pixel_cap_and_probed_stream_index_mapping() {
    for (w, h) in [
        (100, 20_000),
        (20_000, 100),
        (3840, 2160),
        (2160, 3840),
        (7680, 4320),
        (1920, 1080),
        (640, 360),
    ] {
        let (sw, sh) = compute_pass2_dims(w, h);
        assert!(sw <= 2560, "width cap violated for {w}x{h} -> {sw}x{sh}");
        assert!(sh <= 1440, "height cap violated for {w}x{h} -> {sw}x{sh}");
        assert!(
            (sw as usize) * (sh as usize) <= 2560 * 1440,
            "pixel cap violated for {w}x{h} -> {sw}x{sh}"
        );
    }

    if !ffmpeg_available() {
        return;
    }

    // Build an MP4 where stream 0 is audio (`sine`) and stream 1 is the video (`testsrc2`),
    // verifying `probe_video` captures `stream_index == 1` and `analyze_video` decodes `-map 0:1`!
    let tmp = tempfile::tempdir().unwrap();
    let multi_mp4 = tmp.path().join("audio_first_video_second.mp4");
    let status = Command::new("ffmpeg")
        .args([
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=4",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=640x360:rate=24:duration=4",
            "-map",
            "0:a",
            "-map",
            "1:v",
            "-g",
            "24",
            "-c:a",
            "aac",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-pix_fmt",
            "yuv420p",
        ])
        .arg(&multi_mp4)
        .status()
        .unwrap();
    assert!(status.success());

    let cfg = ExtractConfig::default();
    let probe = probe_video(&multi_mp4, &cfg).await.unwrap();
    assert_eq!(probe.stream_index, 1, "expected video stream at index 1");
    let analyzed = analyze_video(&multi_mp4, &cfg).await.unwrap();
    assert!(!analyzed.frames.is_empty());
    assert!(analyzed.clarity_score > 0);
}

/// P1 #7: Transient extraction errors use exponential backoff and retry once due;
/// permanent errors are not retried; retry exhaustion promotes to `permanent_error`.
#[test]
fn p1_07_retryable_transient_errors_backoff_and_recover() {
    let mut state = StateDb::open_in_memory().unwrap();
    let h_transient = "1".repeat(64);
    let h_perm = "2".repeat(64);
    let h_exhaust = "3".repeat(64);

    state
        .upsert_discovered_files(
            &[
                DiscoveredFile {
                    file_item_id: "f1".into(),
                    cas_hash: h_transient.clone(),
                    file_size: 100,
                    media_kind: MediaKind::Video,
                    title: "t.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f2".into(),
                    cas_hash: h_perm.clone(),
                    file_size: 100,
                    media_kind: MediaKind::Video,
                    title: "p.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f3".into(),
                    cas_hash: h_exhaust.clone(),
                    file_size: 100,
                    media_kind: MediaKind::Video,
                    title: "e.mp4".into(),
                    observed_synced_version: 0,
                },
            ],
            &[MediaKind::Video],
        )
        .unwrap();

    let t0 = 1_000_000i64;
    let st1 = state
        .record_cas_error(&h_transient, MediaKind::Video, "file not found", true, t0)
        .unwrap();
    assert_eq!(st1, "retryable_error");
    let (_, retries, next_retry) = state.cas_retry_info(&h_transient).unwrap().unwrap();
    assert_eq!(retries, 1);
    assert!(next_retry > t0);

    let st_perm = state
        .record_cas_error(&h_perm, MediaKind::Video, "corrupt container", false, t0)
        .unwrap();
    assert_eq!(st_perm, "permanent_error");

    // Exhaust retries on `h_exhaust` -> transitions to `permanent_error`.
    let mut last_st = "";
    for attempt in 0..MAX_EXTRACTION_RETRIES {
        last_st = state
            .record_cas_error(
                &h_exhaust,
                MediaKind::Video,
                "timeout",
                true,
                t0 + attempt * 1000,
            )
            .unwrap();
    }
    assert_eq!(last_st, "permanent_error");

    // Before backoff expires, NONE of the 3 are pending.
    let before = state
        .list_pending_cas(Some(MediaKind::Video), next_retry - 1)
        .unwrap();
    assert!(before.is_empty());

    // Once backoff expires, ONLY `h_transient` becomes pending again!
    let due = state
        .list_pending_cas(Some(MediaKind::Video), next_retry)
        .unwrap();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].cas_hash, h_transient);
}

/// P1 #10: 500 byte-identical files sharing one CAS hash cluster in O(N) milliseconds.
#[test]
fn p1_10_cluster_500_byte_identical_files_in_linear_time() {
    let shared_cas = "e".repeat(64);
    let items: Vec<ClusterInputItem> = (0..500usize)
        .map(|i| ClusterInputItem {
            file_item_id: format!("file-{i:04}"),
            cas_hash: shared_cas.clone(),
            media_kind: MediaKind::Video,
            file_size: 50_000_000,
            duration_ms: 60_000,
            clarity_score: 8200,
            clarity_grade: "A".into(),
            clarity_flags: 0,
            effective_resolution: 1080,
            bitrate_bps: 6_000_000,
        })
        .collect();

    let started = std::time::Instant::now();
    let clusters = build_clusters(&items, &[]);
    let elapsed = started.elapsed();

    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].tier, SimilarityTier::Exact);
    assert_eq!(clusters[0].members.len(), 500);
    assert_eq!(clusters[0].members[0].rank, 1);
    assert_eq!(clusters[0].members[499].rank, 500);
    assert_eq!(clusters[0].members[0].similarity_bps, 10_000);
    assert_eq!(clusters[0].members[0].match_note.as_deref(), Some("BYTE"));
    assert!(
        elapsed.as_millis() < 500,
        "500-file byte-exact clustering should finish in milliseconds, took {:?}",
        elapsed
    );
}

/// P1 #11: Swapped halves or reordered segments MUST classify as `04-edit-match`,
/// NEVER `01-exact` or `02-high-similar`!
#[test]
fn p1_11_swapped_halves_and_reordered_segments_classify_as_edit_not_exact() {
    let mut rng = Lcg(0x7777_8888_9999_AAAA);
    // 40 keyframes at 2s intervals (80s total).
    let orig_frames: Vec<VpdqFrame> = (0..40u32)
        .map(|i| VpdqFrame {
            t_hs: i * 200,
            quality: 92,
            hash: random_hash(&mut rng),
            flip_y: random_hash(&mut rng),
        })
        .collect();

    // Swap first half [0..20] and second half [20..40].
    let mut swapped_frames = Vec::with_capacity(40);
    for (dst_idx, src) in orig_frames[20..40]
        .iter()
        .chain(orig_frames[0..20].iter())
        .enumerate()
    {
        swapped_frames.push(VpdqFrame {
            t_hs: (dst_idx as u32) * 200,
            quality: 90,
            hash: flip_n_bits(src.hash, 4, &mut rng),
            flip_y: flip_n_bits(src.flip_y, 4, &mut rng),
        });
    }

    // Reorder 3 segments [0..14, 14..27, 27..40] -> [0..14, 27..40, 14..27].
    let mut reordered_frames = Vec::with_capacity(40);
    for (dst_idx, src) in orig_frames[0..14]
        .iter()
        .chain(orig_frames[27..40].iter())
        .chain(orig_frames[14..27].iter())
        .enumerate()
    {
        reordered_frames.push(VpdqFrame {
            t_hs: (dst_idx as u32) * 200,
            quality: 90,
            hash: flip_n_bits(src.hash, 4, &mut rng),
            flip_y: flip_n_bits(src.flip_y, 4, &mut rng),
        });
    }

    let media = vec![
        IndexedMedia {
            id: "orig".into(),
            media_kind: MediaKind::Video,
            duration_ms: 80_000,
            crop: [0; 4],
            frames: orig_frames,
        },
        IndexedMedia {
            id: "swapped_halves".into(),
            media_kind: MediaKind::Video,
            duration_ms: 80_000,
            crop: [0; 4],
            frames: swapped_frames,
        },
        IndexedMedia {
            id: "reordered_3".into(),
            media_kind: MediaKind::Video,
            duration_ms: 80_000,
            crop: [0; 4],
            frames: reordered_frames,
        },
    ];

    let mih = MihIndex::build(&media, &MihConfig::default());
    let matches = mih.find_all_matches(&media);

    let m_swap = matches
        .iter()
        .find(|m| m.id_a == "orig" && m.id_b == "swapped_halves")
        .expect("orig <-> swapped_halves must match");
    assert_eq!(
        m_swap.tier,
        SimilarityTier::EditMatch,
        "swapped halves MUST classify as 04-edit-match, got {:?}",
        m_swap.tier
    );

    let m_reord = matches
        .iter()
        .find(|m| m.id_a == "orig" && m.id_b == "reordered_3")
        .expect("orig <-> reordered_3 must match");
    assert_eq!(
        m_reord.tier,
        SimilarityTier::EditMatch,
        "reordered 3-segment edit MUST classify as 04-edit-match, got {:?}",
        m_reord.tier
    );
}

#[tokio::test]
async fn image_extract_and_mirror_cluster_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Create two synthetic PNGs: smooth multi-scale scene + horizontally-flipped mirror.
    let w = 256u32;
    let h = 192u32;
    let mut luma = vec![0u8; (w * h) as usize];
    for y in 0..h as usize {
        let fy = y as f64 / h as f64;
        for x in 0..w as usize {
            let fx = x as f64 / w as f64;
            let v = 115.0
                + 55.0 * (fx * 6.5 + fy * 3.1).sin()
                + 35.0 * (fx * 13.0 - fy * 9.0).cos()
                + if fx > 0.25 && fx < 0.72 && fy > 0.18 && fy < 0.78 {
                    45.0 * ((fx - 0.25) * 2.0)
                } else {
                    -25.0 * fy
                };
            luma[y * w as usize + x] = v.round().clamp(0.0, 255.0) as u8;
        }
    }
    let flipped = flip_horizontal(&luma, w as usize, h as usize);

    let img_a_path = tmp.path().join("img_a.png");
    let img_b_path = tmp.path().join("img_b_flip.png");
    image::GrayImage::from_raw(w, h, luma)
        .unwrap()
        .save(&img_a_path)
        .unwrap();
    image::GrayImage::from_raw(w, h, flipped)
        .unwrap()
        .save(&img_b_path)
        .unwrap();

    let (hash_a, size_a) = write_cas_object(&cas_root, &img_a_path);
    let (hash_b, size_b) = write_cas_object(&cas_root, &img_b_path);

    let db_url = format!("sqlite:{}", tmp.path().join("weft_img.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "img-sim-test");
    library.catalog().initialize().await.unwrap();

    let mut img_muts = Vec::new();
    push_represented_file(
        &mut img_muts,
        "ia",
        "a.png",
        &hash_a,
        size_a,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut img_muts,
        "ib",
        "b_flip.png",
        &hash_b,
        size_b,
        "image",
        "image/png",
    );
    library
        .apply("seed-images".into(), None, img_muts)
        .await
        .unwrap();

    let mut state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root,
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);
    let report = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(report.analyzed_ok, 2);
    assert_eq!(report.lane1_files_flushed, 2);
    assert_eq!(report.lane2_clusters_flushed, 1);

    let clusters = state.list_active_clusters().unwrap();
    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].media_kind, MediaKind::Image);
    assert_eq!(clusters[0].tier, SimilarityTier::HighSimilar);
    assert!(
        clusters[0]
            .members
            .iter()
            .any(|m| m.match_note.as_deref() == Some("FLIP"))
    );

    drop(library);
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// 7. Cross-Branch P1 Regression Tests (Schema Parity + Soft-Delete Discovery)
// ---------------------------------------------------------------------------

/// Cross-branch P1 #1: `media_similarity_schema()` MUST match
/// `trove-core/src/library/catalog/schema.rs::media_similarity()` byte-for-byte
/// (specifically `trove:media:pdq_hex` indexed = true and `trove:sim:overlap_ms` indexed = false,
/// plus all 26 properties in exact declaration order).
#[tokio::test]
async fn cross_branch_p1_01_media_similarity_schema_matches_catalog_v4_flags() {
    let expected: [(&str, ItemSchemaValueType, bool); 26] = [
        (PROP_MEDIA_ANALYZED_HASH, ItemSchemaValueType::String, true),
        (
            PROP_MEDIA_ANALYSIS_VERSION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (PROP_MEDIA_FP_ALGO, ItemSchemaValueType::String, true),
        (PROP_MEDIA_FP_DIGEST, ItemSchemaValueType::String, true),
        (PROP_MEDIA_PDQ_HEX, ItemSchemaValueType::String, true),
        (PROP_MEDIA_VPDQ_SUMMARY, ItemSchemaValueType::Object, false),
        (PROP_MEDIA_CLARITY_SCORE, ItemSchemaValueType::Integer, true),
        (PROP_MEDIA_CLARITY_GRADE, ItemSchemaValueType::String, true),
        (PROP_MEDIA_CLARITY_FLAGS, ItemSchemaValueType::Integer, true),
        (
            PROP_MEDIA_EFFECTIVE_RESOLUTION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (PROP_MEDIA_CODEC, ItemSchemaValueType::String, true),
        (PROP_MEDIA_BITRATE_BPS, ItemSchemaValueType::Integer, true),
        (PROP_MEDIA_FPS_MILLI, ItemSchemaValueType::Integer, true),
        (PROP_SIM_TIER, ItemSchemaValueType::String, true),
        (PROP_SIM_MEDIA_KIND, ItemSchemaValueType::String, true),
        (PROP_SIM_CLUSTER_KEY, ItemSchemaValueType::String, true),
        (PROP_SIM_MEMBER_COUNT, ItemSchemaValueType::Integer, true),
        (PROP_SIM_ALGO_VERSION, ItemSchemaValueType::Integer, true),
        (PROP_SIM_RANK, ItemSchemaValueType::Integer, true),
        (PROP_SIM_SORT_ORDINAL, ItemSchemaValueType::Integer, true),
        (PROP_SIM_CLARITY_SCORE, ItemSchemaValueType::Integer, true),
        (PROP_SIM_CLARITY_GRADE, ItemSchemaValueType::String, true),
        (
            PROP_SIM_EFFECTIVE_RESOLUTION,
            ItemSchemaValueType::Integer,
            true,
        ),
        (PROP_SIM_SIMILARITY_BPS, ItemSchemaValueType::Integer, true),
        (PROP_SIM_OVERLAP_MS, ItemSchemaValueType::Integer, false),
        (PROP_SIM_MATCH_NOTE, ItemSchemaValueType::String, false),
    ];

    let mutations = media_similarity_schema().mutations().unwrap();
    let mut actual_props = Vec::new();
    for m in &mutations {
        if let ItemMutation::Create {
            types, properties, ..
        } = m
            && types.iter().any(|t| t == PROPERTY_SCHEMA_TYPE)
        {
            let def: ItemPropertyDefinition =
                serde_json::from_value(properties[SCHEMA_DEFINITION_PROPERTY].clone()).unwrap();
            assert_eq!(
                def.cardinality,
                ItemSchemaCardinality::One,
                "property {} must have cardinality One",
                def.name
            );
            actual_props.push((def.name, def.value_type, def.value_index));
        }
    }

    assert_eq!(actual_props.len(), expected.len());
    for (idx, ((act_name, act_ty, act_idx), (exp_name, exp_ty, exp_idx))) in
        actual_props.iter().zip(expected.iter()).enumerate()
    {
        assert_eq!(
            act_name.as_str(),
            *exp_name,
            "property order mismatch at {idx}"
        );
        assert_eq!(act_ty, exp_ty, "value_type mismatch for {exp_name}");
        assert_eq!(
            act_idx, exp_idx,
            "value_index mismatch for {exp_name}: got {act_idx}, expected {exp_idx}"
        );
    }

    // Verify byte-for-byte mutation identity against `trove-core`'s canonical schema builder,
    // and verify both install orders (`Catalog::initialize` first, and worker first) succeed
    // idempotently without payload conflict!
    assert_eq!(
        mutations,
        trove_core::library::catalog::media_similarity_schema()
            .mutations()
            .unwrap()
    );
    let tmp = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("schema_parity.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "schema-parity-test");
    library.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&library).await.unwrap();
    assert!(!ensure_similarity_schema(&library).await.unwrap());
    let replay = library
        .apply(MEDIA_SIMILARITY_SCHEMA_ID.into(), None, mutations.clone())
        .await
        .unwrap();
    assert!(replay.receipt.applied && replay.receipt.durable);
    let replay_v2 = library
        .apply(
            MEDIA_SIMILARITY_SCHEMA_V2_ID.into(),
            None,
            media_similarity_schema_v2().mutations().unwrap(),
        )
        .await
        .unwrap();
    assert!(replay_v2.receipt.applied && replay_v2.receipt.durable);
    let issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert!(issues.entries.is_empty());

    // Reverse order: worker installs the additive similarity schema BEFORE `Catalog::initialize()`.
    let reverse_library = Library::local(owner.clone(), "schema-parity-reverse-test");
    assert!(ensure_similarity_schema(&reverse_library).await.unwrap());
    reverse_library.catalog().initialize().await.unwrap();
    let reverse_issues = reverse_library
        .schema_issues(String::new(), 128)
        .await
        .unwrap();
    assert!(reverse_issues.entries.is_empty());

    drop(reverse_library);
    drop(library);
    owner.close().await.unwrap();
}

/// Cross-branch P1 #2: `discover_files` and clustering MUST exclude soft-deleted
/// (Recently Deleted) `trove:file` items whose `trove:representation` edge is hidden
/// via `SetManagedEdgeHidden` (as well as unrepresented orphan `trove:file` items),
/// and hiding a previously-clustered member's `trove:representation` edge must cleanly
/// dissolve its cluster on the next cycle.
#[tokio::test]
async fn cross_branch_p1_02_discover_skips_soft_deleted_unrepresented_files() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Create one deterministic PNG in CAS shared across 4 `trove:file` items.
    let img_path = tmp.path().join("shared.png");
    let mut buf = vec![0u8; 64 * 64];
    for (i, px) in buf.iter_mut().enumerate() {
        *px = ((i as u32 * 29 + 17) % 240 + 8) as u8;
    }
    image::GrayImage::from_raw(64, 64, buf)
        .unwrap()
        .save(&img_path)
        .unwrap();
    let (hash, size) = write_cas_object(&cas_root, &img_path);

    let db_url = format!("sqlite:{}", tmp.path().join("soft_del.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "soft-del-test");
    library.catalog().initialize().await.unwrap();

    // Seed 3 represented files (`f_live_1`, `f_live_2`, `f_soft_del`) + 1 orphan `trove:file`
    // (`f_orphan`) with NO incoming `trove:representation` edge.
    let mut seed = Vec::new();
    push_represented_file(
        &mut seed,
        "f_live_1",
        "live_1.png",
        &hash,
        size,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut seed,
        "f_live_2",
        "live_2.png",
        &hash,
        size,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut seed,
        "f_soft_del",
        "soft_del.png",
        &hash,
        size,
        "image",
        "image/png",
    );
    seed.push(ItemMutation::Create {
        temp_id: "f_orphan".into(),
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: "orphan.png".into(),
        properties: [(MEDIA_KIND.into(), "image".into())].into(),
        file: Some(ItemFile {
            hash: hash.clone(),
            size,
            media_type: "image/png".into(),
        }),
    });
    let seeded = library
        .apply("seed-soft-del-files".into(), None, seed)
        .await
        .unwrap();

    let id_live_1 = seeded.created_items["f_live_1"].clone();
    let id_live_2 = seeded.created_items["f_live_2"].clone();
    let id_soft_del = seeded.created_items["f_soft_del"].clone();
    let id_orphan = seeded.created_items["f_orphan"].clone();

    // Helper: find the visible incoming `trove:representation` edge ID for a `trove:file`
    // and hide it using real `ItemMutation::SetManagedEdgeHidden` (mirroring Trove Recently
    // Deleted, which hides the `trove:representation` edge while leaving `trove:file` alive).
    async fn hide_representation_edge(
        owner: &std::sync::Arc<Owner>,
        library: &Library,
        space: ItemSpaceKey,
        file_id: &str,
        trash_tag: &str,
    ) {
        let parents = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: file_id.to_owned(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                String::new(),
                16,
            )
            .await
            .unwrap();
        assert_eq!(parents.entries.len(), 1);
        let edge_id = parents.entries[0].edge.as_ref().unwrap().id.clone();
        let tag = trash_tag.to_owned();
        let cmd_id = format!("hide-rep-{trash_tag}");

        owner
            .storage_changed(move |store| {
                Box::pin(async move {
                    let tx = weft_storage::ledger::begin(store.connection())
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                    let state = weft_storage::Store::item_state_in_transaction(&tx, &space)
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                    let (_res, committed) = store
                        .item_mutate_for_publish(
                            &tx,
                            &space,
                            &cmd_id,
                            &state.applied_version,
                            &[ItemMutation::SetManagedEdgeHidden {
                                edge_id,
                                tag,
                                hidden: true,
                            }],
                        )
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                    tx.commit()
                        .await
                        .map_err(|e| weft_core::ConnectError::internal(e.to_string()))?;
                    store.publish_committed_items(&space, committed);
                    Ok(((), true))
                })
            })
            .await
            .unwrap();
    }

    // Soft-delete `f_soft_del` by hiding its `trove:representation` edge (canonical file stays alive!).
    hide_representation_edge(
        &owner,
        &library,
        library.space(),
        &id_soft_del,
        "00000000-0000-4000-8000-000000000001",
    )
    .await;
    assert!(
        library
            .get(id_soft_del.clone())
            .await
            .unwrap()
            .summary
            .alive,
        "canonical soft-deleted trove:file stays alive in CRDT"
    );

    // 1. `discover_files` MUST return ONLY `f_live_1` and `f_live_2`!
    let discovered = discover_files(&library, MediaKindFilter::Image)
        .await
        .unwrap();
    let discovered_ids: BTreeSet<String> =
        discovered.iter().map(|f| f.file_item_id.clone()).collect();
    assert_eq!(
        discovered_ids,
        BTreeSet::from([id_live_1.clone(), id_live_2.clone()]),
        "soft-deleted (hidden representation) and orphan trove:file items MUST be excluded"
    );
    assert!(!discovered_ids.contains(&id_soft_del));
    assert!(!discovered_ids.contains(&id_orphan));

    // 2. Full cycle clusters ONLY `{f_live_1, f_live_2}` into G00001.
    let mut state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root,
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_tx, mut rx) = watch::channel(false);
    let r1 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r1.discovered_files, 2);
    let map1 = state.active_cluster_map().unwrap();
    assert_eq!(map1.len(), 1);
    assert_eq!(
        map1["G00001"].1.iter().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([id_live_1.clone(), id_live_2.clone()])
    );

    // 3. Soft-delete `f_live_2` by hiding its `trove:representation` edge -> next cycle
    //    excludes `f_live_2` and cleanly dissolves `G00001` in both SQLite and CRDT!
    hide_representation_edge(
        &owner,
        &library,
        library.space(),
        &id_live_2,
        "00000000-0000-4000-8000-000000000002",
    )
    .await;
    assert!(
        library.get(id_live_2.clone()).await.unwrap().summary.alive,
        "canonical soft-deleted trove:file stays alive in CRDT"
    );

    let r2 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.discovered_files, 1);
    assert!(
        state.active_cluster_map().unwrap().is_empty(),
        "G00001 must dissolve once second member is soft-deleted"
    );
    let crdt_clusters = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert!(
        crdt_clusters.entries.is_empty(),
        "dissolved cluster must be deleted from CRDT"
    );

    let issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert!(issues.entries.is_empty());

    drop(library);
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// 8. Zero-Byte / Empty-BLAKE3 Exclusion, G00001 Dissolution, & Phase 1 Priority
// ---------------------------------------------------------------------------

#[tokio::test]
async fn zero_byte_and_empty_blake3_files_are_strictly_excluded_everywhere() {
    assert_eq!(blake3::hash(b"").to_hex().as_str(), EMPTY_BLAKE3_HASH);
    assert_eq!(ExtractConfig::default().timeout_secs, 240);

    let real_hash = "1".repeat(64);
    let other_real_hash = "2".repeat(64);
    let upper_empty_hash = EMPTY_BLAKE3_HASH.to_ascii_uppercase();

    assert!(is_empty_media_file(0, &real_hash));
    assert!(is_empty_media_file(4096, EMPTY_BLAKE3_HASH));
    assert!(is_empty_media_file(4096, &upper_empty_hash));
    assert!(!is_empty_media_file(4096, &real_hash));

    // 1. `build_byte_exact_clusters` and `build_clusters` strictly exclude 0-byte / empty-hash items.
    let mk_input = |id: &str, cas_hash: &str, size: u64| ClusterInputItem {
        file_item_id: id.into(),
        cas_hash: cas_hash.into(),
        media_kind: MediaKind::Video,
        file_size: size,
        duration_ms: 10_000,
        clarity_score: 7000,
        clarity_grade: "A".into(),
        clarity_flags: 0,
        effective_resolution: 1080,
        bitrate_bps: 4_000_000,
    };
    let inputs = vec![
        mk_input("empty_1", EMPTY_BLAKE3_HASH, 0),
        mk_input("empty_2", EMPTY_BLAKE3_HASH, 0),
        mk_input("empty_hash_nonzero_1", EMPTY_BLAKE3_HASH, 1234),
        mk_input("empty_hash_nonzero_2", &upper_empty_hash, 1234),
        mk_input("zero_size_real_hash_1", &real_hash, 0),
        mk_input("zero_size_real_hash_2", &real_hash, 0),
        mk_input("valid_1", &other_real_hash, 5_000_000),
        mk_input("valid_2", &other_real_hash, 5_000_000),
    ];

    let exact_clusters = build_byte_exact_clusters(&inputs);
    assert_eq!(exact_clusters.len(), 1);
    let exact_ids: BTreeSet<&str> = exact_clusters[0]
        .members
        .iter()
        .map(|m| m.file_item_id.as_str())
        .collect();
    assert_eq!(exact_ids, BTreeSet::from(["valid_1", "valid_2"]));

    // Even if `cas_matches` tries to link an empty hash to a real hash, `build_clusters` ignores it.
    let bad_match = PairMatch {
        idx_a: 0,
        idx_b: 1,
        id_a: EMPTY_BLAKE3_HASH.into(),
        id_b: other_real_hash.clone(),
        tier: SimilarityTier::HighSimilar,
        media_kind: MediaKind::Video,
        similarity_bps: 9900,
        overlap_ms: Some(10_000),
        match_note: None,
        a_is_longer_hub: false,
        flipped: false,
        mean_hamming_x10: 50,
    };
    let full_clusters = build_clusters(&inputs, &[bad_match]);
    assert_eq!(full_clusters.len(), 1);
    let full_ids: BTreeSet<&str> = full_clusters[0]
        .members
        .iter()
        .map(|m| m.file_item_id.as_str())
        .collect();
    assert_eq!(full_ids, BTreeSet::from(["valid_1", "valid_2"]));

    // 2. Legacy `discovered_files` rows with `alive = 1` + `file_size = 0` or `EMPTY_BLAKE3_HASH`
    //    are excluded directly by SQL in `load_cluster_inputs` and `list_pending_cas` (Some & None).
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("legacy_empty.sqlite");
    {
        let _init = StateDb::open(&db_path).unwrap();
    }
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        for (id, hash, size, title) in [
            ("legacy_zero_1", EMPTY_BLAKE3_HASH, 0i64, "zero1.mp4"),
            ("legacy_zero_2", EMPTY_BLAKE3_HASH, 0i64, "zero2.mp4"),
            (
                "legacy_empty_hash_upper",
                upper_empty_hash.as_str(),
                2048i64,
                "upper.mp4",
            ),
            ("legacy_zero_size", real_hash.as_str(), 0i64, "zerosize.mp4"),
            (
                "legacy_valid",
                other_real_hash.as_str(),
                10_000_000i64,
                "valid.mp4",
            ),
        ] {
            conn.execute(
                r#"
                INSERT INTO discovered_files (
                    file_item_id, cas_hash, file_size, media_kind, title, alive
                ) VALUES (?1, ?2, ?3, 'video', ?4, 1)
                "#,
                rusqlite::params![id, hash, size, title],
            )
            .unwrap();
        }
    }

    let state = StateDb::open(&db_path).unwrap();
    for filter in [Some(MediaKind::Video), None] {
        let loaded = state.load_cluster_inputs(filter).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].file_item_id, "legacy_valid");

        let pending = state.list_pending_cas(filter, 1_000_000).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].cas_hash, other_real_hash);
    }
    drop(state);

    // 3. `discover_files` skips represented 0-byte & empty-BLAKE3 files in real Weft CRDT.
    let weft_url = format!("sqlite:{}", tmp.path().join("weft_zero.sqlite").display());
    let owner = Owner::open(&weft_url).await.unwrap();
    let library = Library::local(owner.clone(), "zero-byte-test");
    library.catalog().initialize().await.unwrap();

    let mut seed = Vec::new();
    push_represented_file(
        &mut seed,
        "f_empty_1",
        "stub_1.mp4",
        EMPTY_BLAKE3_HASH,
        0,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed,
        "f_empty_2",
        "stub_2.mp4",
        EMPTY_BLAKE3_HASH,
        512,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed,
        "f_zero_size",
        "zero_size.mp4",
        &real_hash,
        0,
        "video",
        "video/mp4",
    );
    push_represented_file(
        &mut seed,
        "f_real",
        "real.mp4",
        &other_real_hash,
        8_000_000,
        "video",
        "video/mp4",
    );
    let seeded = library
        .apply("seed-zero-and-real".into(), None, seed)
        .await
        .unwrap();
    let id_empty_1 = seeded.created_items["f_empty_1"].clone();
    let id_empty_2 = seeded.created_items["f_empty_2"].clone();
    let id_real = seeded.created_items["f_real"].clone();

    let discovered = discover_files(&library, MediaKindFilter::Video)
        .await
        .unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].file_item_id, id_real);

    // 4. End-to-end CRDT remediation: a pre-existing CRDT G00001 cluster of 0-byte files is
    //    hydrated into a fresh StateDb and immediately dissolved & deleted from CRDT in Phase 0.
    let mut legacy_state = StateDb::open_in_memory().unwrap();
    let legacy_g1 = ComputedCluster {
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Video,
        signature: trove_media_analysis::cluster::compute_cluster_signature(
            SimilarityTier::Exact,
            MediaKind::Video,
            [id_empty_1.as_str(), id_empty_2.as_str()],
        ),
        members: vec![
            RankedClusterMember {
                file_item_id: id_empty_1.clone(),
                rank: 1,
                clarity_score: 0,
                clarity_grade: "D".into(),
                effective_resolution: 0,
                similarity_bps: 10_000,
                overlap_ms: None,
                match_note: Some("BYTE".into()),
            },
            RankedClusterMember {
                file_item_id: id_empty_2.clone(),
                rank: 2,
                clarity_score: 0,
                clarity_grade: "D".into(),
                effective_resolution: 0,
                similarity_bps: 10_000,
                overlap_ms: None,
                match_note: Some("BYTE".into()),
            },
        ],
    };
    legacy_state
        .reconcile_clusters(&[legacy_g1], &[MediaKind::Video], true)
        .unwrap();
    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);
    assert_eq!(
        flush_lane2_clusters(&library, &mut legacy_state, &mut pacer, &mut rx)
            .await
            .unwrap(),
        1
    );

    let cas_root = tmp.path().join("cas_empty_remediation");
    std::fs::create_dir_all(&cas_root).unwrap();
    let mut fresh_state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root,
        media_kind_filter: MediaKindFilter::Video,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let report = run_analysis_cycle(&library, &mut fresh_state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(report.hydrated_clusters, 1);
    assert_eq!(report.discovered_files, 1);
    assert_eq!(
        report.phase0_clusters_flushed, 1,
        "pre-existing 0-byte G00001 must dissolve and flush deletion in Phase 0"
    );
    assert!(fresh_state.list_active_clusters().unwrap().is_empty());

    let crdt_clusters = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await
        .unwrap();
    assert!(
        crdt_clusters.entries.is_empty(),
        "dissolved 0-byte G00001 must be removed from CRDT"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn persisted_zero_byte_cluster_dissolves_cleanly_on_reconcile() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("dissolve_g00001.sqlite");
    let valid_hash_a = "a".repeat(64);
    let valid_hash_b = "b".repeat(64);

    // Seed a pre-upgrade SQLite DB with legacy 0-byte `G00001` plus an active valid perceptual
    // cluster `G00002` whose members are real unanalyzed videos.
    let mut state = StateDb::open(&db_path).unwrap();
    let mk_cluster = |tier: SimilarityTier, ids: &[&str]| ComputedCluster {
        tier,
        media_kind: MediaKind::Video,
        signature: trove_media_analysis::cluster::compute_cluster_signature(
            tier,
            MediaKind::Video,
            ids.iter().copied(),
        ),
        members: ids
            .iter()
            .enumerate()
            .map(|(i, id)| RankedClusterMember {
                file_item_id: (*id).into(),
                rank: (i + 1) as i64,
                clarity_score: 5000,
                clarity_grade: "C".into(),
                effective_resolution: 720,
                similarity_bps: 10_000,
                overlap_ms: None,
                match_note: Some("BYTE".into()),
            })
            .collect(),
    };

    state
        .reconcile_clusters(
            &[
                mk_cluster(SimilarityTier::Exact, &["z1", "z2", "z3"]),
                mk_cluster(SimilarityTier::HighSimilar, &["v1", "v2"]),
            ],
            &[MediaKind::Video],
            true,
        )
        .unwrap();
    for c in state.list_dirty_clusters().unwrap() {
        state
            .mark_cluster_synced(
                c.cluster_num,
                Some(&format!("crdt-{}", c.cluster_key)),
                Some(&c.desired_digest),
            )
            .unwrap();
    }
    assert_eq!(state.list_active_clusters().unwrap().len(), 2);
    drop(state);

    // Simulate legacy pre-upgrade `discovered_files` rows containing the 3 0-byte members.
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        for id in ["z1", "z2", "z3"] {
            conn.execute(
                r#"
                INSERT INTO discovered_files (
                    file_item_id, cas_hash, file_size, media_kind, title, alive
                ) VALUES (?1, ?2, 0, 'video', 'stub.mp4', 1)
                "#,
                rusqlite::params![id, EMPTY_BLAKE3_HASH],
            )
            .unwrap();
        }
    }

    let mut state = StateDb::open(&db_path).unwrap();

    // Next run discovers only valid non-empty videos (0-byte files are skipped -> `alive` flips to 0).
    let upserted = state
        .upsert_discovered_files(
            &[
                DiscoveredFile {
                    file_item_id: "v1".into(),
                    cas_hash: valid_hash_a.clone(),
                    file_size: 20_000_000,
                    media_kind: MediaKind::Video,
                    title: "movie_1080p.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "v2".into(),
                    cas_hash: valid_hash_b.clone(),
                    file_size: 12_000_000,
                    media_kind: MediaKind::Video,
                    title: "movie_720p.mp4".into(),
                    observed_synced_version: 0,
                },
                // Even if passed directly, 0-byte files must not be re-activated.
                DiscoveredFile {
                    file_item_id: "z1".into(),
                    cas_hash: EMPTY_BLAKE3_HASH.into(),
                    file_size: 0,
                    media_kind: MediaKind::Video,
                    title: "stub.mp4".into(),
                    observed_synced_version: 0,
                },
            ],
            &[MediaKind::Video],
        )
        .unwrap();
    assert_eq!(upserted, 2);

    let inputs = state.load_cluster_inputs(Some(MediaKind::Video)).unwrap();
    assert_eq!(inputs.len(), 2);
    let phase0_clusters = build_byte_exact_clusters(&inputs);
    assert!(phase0_clusters.is_empty());

    // Partial Phase-0 reconcile (`dissolve_unclaimed = false`):
    // - G00001 (all 0-byte / dead members) MUST dissolve immediately (`active = 0, dirty = 1`)!
    // - G00002 (live valid perceptual members awaiting Phase 1) MUST remain active!
    let stats_phase0 = state
        .reconcile_clusters(&phase0_clusters, &[MediaKind::Video], false)
        .unwrap();
    assert_eq!(stats_phase0.dissolved, 1);

    let dirty = state.list_dirty_clusters().unwrap();
    assert_eq!(dirty.len(), 1);
    assert_eq!(dirty[0].cluster_key, "G00001");
    assert!(!dirty[0].active);
    assert!(dirty[0].dirty);
    assert_eq!(dirty[0].crdt_item_id.as_deref(), Some("crdt-G00001"));

    let active = state.list_active_clusters().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].cluster_key, "G00002");

    // Full reconcile (`dissolve_unclaimed = true`) with no computed clusters also dissolves G00002.
    let stats_full = state
        .reconcile_clusters(&[], &[MediaKind::Video], true)
        .unwrap();
    assert_eq!(stats_full.dissolved, 1);
    assert!(state.list_active_clusters().unwrap().is_empty());
}

#[test]
fn list_pending_cas_prioritizes_small_files_and_adjacent_normalized_titles() {
    let mut state = StateDb::open_in_memory().unwrap();

    // Assign deliberately adversarial `cas_hash` values so alphabetical `cas_hash ASC`
    // would scatter small/large files and similar titles completely out of order.
    let h_large_000 = "0".repeat(64); // > 200 MiB, lowest hash & lowest title
    let h_large_edge = "1".repeat(64); // 200 MiB + 1 byte (> 200 MiB)
    let h_small_edge = "f".repeat(64); // exact 200 MiB (<= 200 MiB)
    let h_concert_1080 = "e".repeat(64); // <= 200 MiB, "  Concert_2024_1080p.mp4 "
    let h_concert_720 = "2".repeat(64); // <= 200 MiB, "concert_2024_720p.mp4"
    let h_clip_big = "3".repeat(64); // <= 200 MiB, same title "clip.mp4", larger size
    let h_clip_small = "d".repeat(64); // <= 200 MiB, same title "clip.mp4", smaller size
    let h_zebra = "4".repeat(64); // <= 200 MiB, "zebra.mp4"
    let h_large_mid = "5".repeat(64); // > 200 MiB, "bbb_4k.mp4"

    let boundary_200_mib: u64 = 209_715_200;

    state
        .upsert_discovered_files(
            &[
                DiscoveredFile {
                    file_item_id: "f_large_000".into(),
                    cas_hash: h_large_000.clone(),
                    file_size: 3_000_000_000,
                    media_kind: MediaKind::Video,
                    title: "000_huge_4k.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_large_edge".into(),
                    cas_hash: h_large_edge.clone(),
                    file_size: boundary_200_mib + 1,
                    media_kind: MediaKind::Video,
                    title: "alpha_over_200mib.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_large_mid".into(),
                    cas_hash: h_large_mid.clone(),
                    file_size: 1_500_000_000,
                    media_kind: MediaKind::Video,
                    title: "bbb_4k.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_small_edge".into(),
                    cas_hash: h_small_edge.clone(),
                    file_size: boundary_200_mib,
                    media_kind: MediaKind::Video,
                    title: "alpha_exact_200mib.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_concert_1080".into(),
                    cas_hash: h_concert_1080.clone(),
                    file_size: 120_000_000,
                    media_kind: MediaKind::Video,
                    title: "  Concert_2024_1080p.mp4 ".into(),
                    observed_synced_version: 0,
                },
                // Duplicate file pointing at the same CAS hash must collapse to one entry.
                DiscoveredFile {
                    file_item_id: "f_concert_1080_dup".into(),
                    cas_hash: h_concert_1080.clone(),
                    file_size: 120_000_000,
                    media_kind: MediaKind::Video,
                    title: "zzz_copy_of_concert.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_concert_720".into(),
                    cas_hash: h_concert_720.clone(),
                    file_size: 40_000_000,
                    media_kind: MediaKind::Video,
                    title: "concert_2024_720p.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_clip_big".into(),
                    cas_hash: h_clip_big.clone(),
                    file_size: 80_000_000,
                    media_kind: MediaKind::Video,
                    title: "clip.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_clip_small".into(),
                    cas_hash: h_clip_small.clone(),
                    file_size: 20_000_000,
                    media_kind: MediaKind::Video,
                    title: "CLIP.MP4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "f_zebra".into(),
                    cas_hash: h_zebra.clone(),
                    file_size: 5_000_000,
                    media_kind: MediaKind::Video,
                    title: "zebra.mp4".into(),
                    observed_synced_version: 0,
                },
            ],
            &[MediaKind::Video],
        )
        .unwrap();

    let expected_order = vec![
        // Bucket 0: <= 200 MiB, ordered by LOWER(TRIM(MIN(title))), MIN(file_size), cas_hash
        h_small_edge.clone(),   // "alpha_exact_200mib.mp4" (exact 200 MiB)
        h_clip_small.clone(), // "clip.mp4" (20 MB, ahead of 80 MB despite hash "ddd..." > "333...")
        h_clip_big.clone(),   // "clip.mp4" (80 MB)
        h_concert_1080.clone(), // "concert_2024_1080p.mp4" (adjacent to concert_720!)
        h_concert_720.clone(), // "concert_2024_720p.mp4" (immediately adjacent!)
        h_zebra.clone(),      // "zebra.mp4"
        // Bucket 1: > 200 MiB, ordered by LOWER(TRIM(MIN(title))), MIN(file_size), cas_hash
        h_large_000.clone(),  // "000_huge_4k.mp4"
        h_large_edge.clone(), // "alpha_over_200mib.mp4" (200 MiB + 1 byte)
        h_large_mid.clone(),  // "bbb_4k.mp4"
    ];

    for filter in [Some(MediaKind::Video), None] {
        let pending = state.list_pending_cas(filter, 1_000_000).unwrap();
        let got: Vec<String> = pending.into_iter().map(|p| p.cas_hash).collect();
        assert_eq!(
            got, expected_order,
            "unexpected list_pending_cas priority order for filter {filter:?}"
        );
    }
}

/// Codex P1 #1: In `All` mode, `discover_files` scans `Video` before `Image` and deduplicates
/// `file_item_id` across kinds, so files with both representations are stored under `video`.
/// Pass D (`dissolve_unclaimed = false`) MUST NOT falsely dissolve a valid `Image` perceptual
/// cluster whose alive non-empty members are stored under `video`.
#[test]
fn pass_d_preserves_mixed_kind_image_cluster_when_members_deduped_as_video() {
    let mut state = StateDb::open_in_memory().unwrap();
    let hash_a = "a".repeat(64);
    let hash_b = "b".repeat(64);

    // Hydrate a valid pre-existing `02-high-similar` Image cluster `G00001`.
    let hydrated = vec![HydratedCrdtCluster {
        cluster_num: 1,
        cluster_key: "G00001".into(),
        crdt_item_id: "crdt-G00001".into(),
        tier: SimilarityTier::HighSimilar,
        media_kind: MediaKind::Image,
        members: vec![
            StoredClusterMember {
                file_item_id: "dual_rep_1".into(),
                rank: 1,
                sort_ordinal: sort_ordinal(1, 1),
                clarity_score: 8200,
                clarity_grade: "A".into(),
                effective_resolution: 1080,
                similarity_bps: 9400,
                overlap_ms: None,
                match_note: None,
            },
            StoredClusterMember {
                file_item_id: "dual_rep_2".into(),
                rank: 2,
                sort_ordinal: sort_ordinal(1, 2),
                clarity_score: 7600,
                clarity_grade: "A".into(),
                effective_resolution: 720,
                similarity_bps: 9400,
                overlap_ms: None,
                match_note: None,
            },
        ],
    }];
    assert_eq!(state.hydrate_crdt_clusters(&hydrated).unwrap(), 1);

    // Simulate `All`-mode discovery where `Video` ran first and claimed `dual_rep_1`/`dual_rep_2`.
    let upserted = state
        .upsert_discovered_files(
            &[
                DiscoveredFile {
                    file_item_id: "dual_rep_1".into(),
                    cas_hash: hash_a,
                    file_size: 4_000_000,
                    media_kind: MediaKind::Video,
                    title: "clip_1.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "dual_rep_2".into(),
                    cas_hash: hash_b,
                    file_size: 3_500_000,
                    media_kind: MediaKind::Video,
                    title: "clip_2.mp4".into(),
                    observed_synced_version: 0,
                },
            ],
            &[MediaKind::Video, MediaKind::Image],
        )
        .unwrap();
    assert_eq!(upserted, 2);

    // Partial Phase-0 reconcile (`dissolve_unclaimed = false`) MUST preserve `G00001`!
    let stats = state
        .reconcile_clusters(&[], &[MediaKind::Video, MediaKind::Image], false)
        .unwrap();
    assert_eq!(
        stats.dissolved, 0,
        "valid Image cluster whose alive non-empty members are deduped under Video must not dissolve"
    );
    let active = state.list_active_clusters().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].cluster_key, "G00001");
    assert!(state.list_dirty_clusters().unwrap().is_empty());
}

/// Codex P1 #2: On a fresh state DB where discovery for a scanned kind finds ONLY 0-byte stubs
/// (inserting 0 rows into `discovered_files` for that kind), Pass D (`dissolve_unclaimed = false`)
/// MUST still dissolve a hydrated legacy 0-byte cluster (`G00001`) immediately in Phase 0.
#[test]
fn pass_d_fresh_state_db_with_only_zero_byte_stubs_dissolves_hydrated_g00001_in_phase0() {
    let mk_hydrated_zero_g1 = || {
        vec![HydratedCrdtCluster {
            cluster_num: 1,
            cluster_key: "G00001".into(),
            crdt_item_id: "crdt-G00001".into(),
            tier: SimilarityTier::Exact,
            media_kind: MediaKind::Video,
            members: vec![
                StoredClusterMember {
                    file_item_id: "stub_1".into(),
                    rank: 1,
                    sort_ordinal: sort_ordinal(1, 1),
                    clarity_score: 0,
                    clarity_grade: "D".into(),
                    effective_resolution: 0,
                    similarity_bps: 10_000,
                    overlap_ms: None,
                    match_note: Some("BYTE".into()),
                },
                StoredClusterMember {
                    file_item_id: "stub_2".into(),
                    rank: 2,
                    sort_ordinal: sort_ordinal(1, 2),
                    clarity_score: 0,
                    clarity_grade: "D".into(),
                    effective_resolution: 0,
                    similarity_bps: 10_000,
                    overlap_ms: None,
                    match_note: Some("BYTE".into()),
                },
            ],
        }]
    };

    // Case A: Video-only scan discovers only 0-byte stubs -> 0 rows in `discovered_files`.
    let mut state_video_only = StateDb::open_in_memory().unwrap();
    assert_eq!(
        state_video_only
            .hydrate_crdt_clusters(&mk_hydrated_zero_g1())
            .unwrap(),
        1
    );
    let upserted = state_video_only
        .upsert_discovered_files(
            &[
                DiscoveredFile {
                    file_item_id: "stub_1".into(),
                    cas_hash: EMPTY_BLAKE3_HASH.into(),
                    file_size: 0,
                    media_kind: MediaKind::Video,
                    title: "stub_1.mp4".into(),
                    observed_synced_version: 0,
                },
                DiscoveredFile {
                    file_item_id: "stub_2".into(),
                    cas_hash: EMPTY_BLAKE3_HASH.into(),
                    file_size: 0,
                    media_kind: MediaKind::Video,
                    title: "stub_2.mp4".into(),
                    observed_synced_version: 0,
                },
            ],
            &[MediaKind::Video],
        )
        .unwrap();
    assert_eq!(upserted, 0);

    let stats_a = state_video_only
        .reconcile_clusters(&[], &[MediaKind::Video], false)
        .unwrap();
    assert_eq!(
        stats_a.dissolved, 1,
        "hydrated 0-byte G00001 must dissolve in Phase 0 even with 0 rows in discovered_files"
    );
    assert!(state_video_only.list_active_clusters().unwrap().is_empty());
    let dirty_a = state_video_only.list_dirty_clusters().unwrap();
    assert_eq!(dirty_a.len(), 1);
    assert_eq!(dirty_a[0].cluster_key, "G00001");
    assert!(!dirty_a[0].active);
    assert!(dirty_a[0].dirty);

    // Case B: `All`-mode scan finds 0 valid videos (only stubs) + 1 valid image -> `discovered_files`
    // has only `image` rows, yet hydrated 0-byte `Video` cluster `G00001` still dissolves in Phase 0!
    let mut state_all = StateDb::open_in_memory().unwrap();
    assert_eq!(
        state_all
            .hydrate_crdt_clusters(&mk_hydrated_zero_g1())
            .unwrap(),
        1
    );
    let upserted_all = state_all
        .upsert_discovered_files(
            &[DiscoveredFile {
                file_item_id: "img_valid".into(),
                cas_hash: "c".repeat(64),
                file_size: 500_000,
                media_kind: MediaKind::Image,
                title: "photo.png".into(),
                observed_synced_version: 0,
            }],
            &[MediaKind::Video, MediaKind::Image],
        )
        .unwrap();
    assert_eq!(upserted_all, 1);

    let stats_b = state_all
        .reconcile_clusters(&[], &[MediaKind::Video, MediaKind::Image], false)
        .unwrap();
    assert_eq!(
        stats_b.dissolved, 1,
        "hydrated 0-byte Video G00001 must dissolve in Phase 0 even when only Image rows exist"
    );
    assert!(state_all.list_active_clusters().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// 9. Indexed Integer `trove:sim:cluster_num` Creation, 6-Digit Keys, & Backfill
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cluster_num_written_on_create_supports_six_digits_and_numeric_range_queries() {
    assert_eq!(PROP_SIM_CLUSTER_NUM, "trove:sim:cluster_num");
    assert_eq!(SIM_CLUSTER_NUM, "trove:sim:cluster_num");

    let tmp = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("cluster_num_create.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "cluster-num-create");
    library.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&library).await.unwrap();

    // Seed 6 dummy represented files so we can build clusters at numbers 1, 10005, and 100010.
    let mut seed = Vec::new();
    for i in 0..6usize {
        push_represented_file(
            &mut seed,
            &format!("f{i}"),
            &format!("f{i}.mp4"),
            &format!("{i:064x}"),
            4_000_000,
            "video",
            "video/mp4",
        );
    }
    let seeded = library
        .apply("seed-cluster-num-files".into(), None, seed)
        .await
        .unwrap();
    let f = |i: usize| seeded.created_items[&format!("f{i}")].clone();

    // Create G00001 via StateDb + flush_lane2_clusters, then advance sqlite_sequence so the next
    // clusters allocate G10005 (5-digit) and G100010 (6-digit)!
    let state_path = tmp.path().join("cluster_num_state.sqlite");
    let mut state = StateDb::open(&state_path).unwrap();
    let mk_cluster = |ids: &[String]| ComputedCluster {
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Video,
        signature: trove_media_analysis::cluster::compute_cluster_signature(
            SimilarityTier::Exact,
            MediaKind::Video,
            ids.iter().map(String::as_str),
        ),
        members: ids
            .iter()
            .enumerate()
            .map(|(idx, id)| RankedClusterMember {
                file_item_id: id.clone(),
                rank: (idx + 1) as i64,
                clarity_score: 8000,
                clarity_grade: "A".into(),
                effective_resolution: 1080,
                similarity_bps: 10_000,
                overlap_ms: None,
                match_note: Some("BYTE".into()),
            })
            .collect(),
    };

    let c1 = mk_cluster(&[f(0), f(1)]);
    state
        .reconcile_clusters(std::slice::from_ref(&c1), &[MediaKind::Video], false)
        .unwrap();
    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);
    assert_eq!(
        flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
            .await
            .unwrap(),
        1
    );
    drop(state);

    // Advance sqlite_sequence to 10004 so the next newly created cluster gets 10005 (`G10005`).
    {
        let conn = rusqlite::Connection::open(&state_path).unwrap();
        conn.execute(
            "UPDATE sqlite_sequence SET seq = 10004 WHERE name = 'clusters'",
            [],
        )
        .unwrap();
    }
    let mut state = StateDb::open(&state_path).unwrap();
    let c2 = mk_cluster(&[f(2), f(3)]);
    state
        .reconcile_clusters(&[c1.clone(), c2.clone()], &[MediaKind::Video], false)
        .unwrap();
    assert_eq!(
        flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
            .await
            .unwrap(),
        1
    );
    drop(state);

    // Advance sqlite_sequence to 100009 so the next newly created cluster gets 100010 (`G100010`).
    {
        let conn = rusqlite::Connection::open(&state_path).unwrap();
        conn.execute(
            "UPDATE sqlite_sequence SET seq = 100009 WHERE name = 'clusters'",
            [],
        )
        .unwrap();
    }
    let mut state = StateDb::open(&state_path).unwrap();
    let c3 = mk_cluster(&[f(4), f(5)]);
    state
        .reconcile_clusters(&[c1, c2, c3], &[MediaKind::Video], false)
        .unwrap();
    assert_eq!(
        flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
            .await
            .unwrap(),
        1
    );

    // Verify all 3 newly created CRDT clusters carry exact matching `cluster_key` & integer `cluster_num`.
    let active = state.list_active_clusters().unwrap();
    assert_eq!(active.len(), 3);
    for (cluster, expected_num, expected_key) in [
        (&active[0], 1i64, "G00001"),
        (&active[1], 10_005i64, "G10005"),
        (&active[2], 100_010i64, "G100010"),
    ] {
        assert_eq!(cluster.cluster_num, expected_num);
        assert_eq!(cluster.cluster_key, expected_key);
        let item = library
            .get(cluster.crdt_item_id.clone().unwrap())
            .await
            .unwrap();
        assert_eq!(
            item.properties[PROP_SIM_CLUSTER_KEY].as_str(),
            Some(expected_key)
        );
        assert_eq!(
            item.properties[PROP_SIM_CLUSTER_NUM].as_i64(),
            Some(expected_num)
        );
    }

    // Verify indexed integer range query `10001..=10100` matches ONLY `G10005` (NOT `G100010`!).
    let bucket_10001 = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    properties: vec![
                        ItemPropertyFilter {
                            path: vec![PROP_SIM_CLUSTER_NUM.into()],
                            operator: ItemPropertyOperator::Gte,
                            value: ItemScalar::Integer(10_001),
                        },
                        ItemPropertyFilter {
                            path: vec![PROP_SIM_CLUSTER_NUM.into()],
                            operator: ItemPropertyOperator::Lte,
                            value: ItemScalar::Integer(10_100),
                        },
                    ],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            32,
        )
        .await
        .unwrap();
    assert_eq!(bucket_10001.entries.len(), 1);
    assert_eq!(bucket_10001.entries[0].item.title, "G10005");

    // Verify indexed integer range query `100001..=100100` matches ONLY `G100010`.
    let bucket_100001 = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                    properties: vec![
                        ItemPropertyFilter {
                            path: vec![PROP_SIM_CLUSTER_NUM.into()],
                            operator: ItemPropertyOperator::Gte,
                            value: ItemScalar::Integer(100_001),
                        },
                        ItemPropertyFilter {
                            path: vec![PROP_SIM_CLUSTER_NUM.into()],
                            operator: ItemPropertyOperator::Lte,
                            value: ItemScalar::Integer(100_100),
                        },
                    ],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            32,
        )
        .await
        .unwrap();
    assert_eq!(bucket_100001.entries.len(), 1);
    assert_eq!(bucket_100001.entries[0].item.title, "G100010");

    let issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert!(
        issues.entries.is_empty(),
        "expected zero Weft schema issues with trove:sim:cluster_num, got {:?}",
        issues.entries
    );

    drop(state);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn legacy_clusters_missing_or_mismatched_cluster_num_backfill_idempotently() {
    let tmp = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("cluster_num_backfill.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "cluster-num-backfill");
    library.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&library).await.unwrap();

    // Seed 4 legacy CRDT `trove:similarity_cluster` items simulating pre-upgrade `trove-prod`:
    // 1. G00001: missing `trove:sim:cluster_num`
    // 2. G00002: mismatched `trove:sim:cluster_num = 999`
    // 3. G100010: 6-digit cluster missing `trove:sim:cluster_num`
    // 4. G00003: already up-to-date (`trove:sim:cluster_num = 3`) -> must not be touched!
    let mk_legacy_cluster = |temp_id: &str, num: i64, wrong_num: Option<i64>| {
        let key = format_cluster_key(num);
        let ext = ExternalId {
            namespace: SIMILARITY_CLUSTER_EXT_NS.into(),
            value: key.clone(),
        };
        let mut props = ItemProperties::new();
        props.insert(EXTERNAL_ID_PROPERTY.into(), ext.key().unwrap().into());
        props.insert(PROP_SIM_TIER.into(), "01-exact".into());
        props.insert(PROP_SIM_MEDIA_KIND.into(), "video".into());
        props.insert(PROP_SIM_CLUSTER_KEY.into(), key.clone().into());
        props.insert(PROP_SIM_MEMBER_COUNT.into(), 2i64.into());
        props.insert(PROP_SIM_ALGO_VERSION.into(), ALGO_VERSION.into());
        if let Some(n) = wrong_num {
            props.insert(PROP_SIM_CLUSTER_NUM.into(), n.into());
        }
        ItemMutation::Create {
            temp_id: temp_id.into(),
            kind: ItemContentKind::Metadata,
            types: similarity_cluster_types(),
            title: key,
            properties: props,
            file: None,
        }
    };

    let seeded = library
        .apply(
            "seed-legacy-clusters".into(),
            None,
            vec![
                mk_legacy_cluster("legacy_1", 1, None),
                mk_legacy_cluster("legacy_2", 2, Some(999)),
                mk_legacy_cluster("legacy_100010", 100_010, None),
                mk_legacy_cluster("current_3", 3, Some(3)),
            ],
        )
        .await
        .unwrap();
    let id_1 = seeded.created_items["legacy_1"].clone();
    let id_2 = seeded.created_items["legacy_2"].clone();
    let id_100010 = seeded.created_items["legacy_100010"].clone();
    let id_3 = seeded.created_items["current_3"].clone();

    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);

    // First backfill pass repairs exactly the 3 missing/mismatched clusters.
    let backfilled_1 = backfill_existing_cluster_nums(&library, &mut pacer, &mut rx)
        .await
        .unwrap();
    assert_eq!(backfilled_1, 3);

    for (id, expected_key, expected_num) in [
        (&id_1, "G00001", 1i64),
        (&id_2, "G00002", 2i64),
        (&id_100010, "G100010", 100_010i64),
        (&id_3, "G00003", 3i64),
    ] {
        let item = library.get(id.clone()).await.unwrap();
        assert_eq!(
            item.properties[PROP_SIM_CLUSTER_KEY].as_str(),
            Some(expected_key)
        );
        assert_eq!(
            item.properties[PROP_SIM_CLUSTER_NUM].as_i64(),
            Some(expected_num)
        );
    }

    // Second backfill pass MUST emit 0 redundant mutations and leave Weft `applied_version` unchanged!
    let version_before = library.state().await.unwrap().applied_version;
    let backfilled_2 = backfill_existing_cluster_nums(&library, &mut pacer, &mut rx)
        .await
        .unwrap();
    assert_eq!(backfilled_2, 0);
    let version_after = library.state().await.unwrap().applied_version;
    assert_eq!(
        version_before, version_after,
        "idempotent second backfill pass must emit zero CRDT mutations"
    );

    let issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert!(issues.entries.is_empty());

    // Also verify end-to-end through `run_analysis_cycle` with an existing `StateDb` whose cluster
    // membership did NOT change (`dirty = 0`), simulating live `trove-prod` after upgrade!
    let cycle_library = Library::local(owner.clone(), "cluster-num-backfill-cycle");
    cycle_library.catalog().initialize().await.unwrap();
    let cas_root = tmp.path().join("cas_backfill_cycle");
    std::fs::create_dir_all(&cas_root).unwrap();
    let img_path = tmp.path().join("dup.png");
    let mut pixels = vec![0u8; 64 * 64];
    for (idx, px) in pixels.iter_mut().enumerate() {
        *px = ((idx as u32 * 17 + 11) % 240 + 8) as u8;
    }
    image::GrayImage::from_raw(64, 64, pixels)
        .unwrap()
        .save(&img_path)
        .unwrap();
    let (img_hash, img_size) = write_cas_object(&cas_root, &img_path);

    let mut img_seed = Vec::new();
    push_represented_file(
        &mut img_seed,
        "bf_1",
        "bf_1.png",
        &img_hash,
        img_size,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut img_seed,
        "bf_2",
        "bf_2.png",
        &img_hash,
        img_size,
        "image",
        "image/png",
    );
    cycle_library
        .apply("seed-bf-images".into(), None, img_seed)
        .await
        .unwrap();

    let mut cycle_state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root,
        media_kind_filter: MediaKindFilter::Image,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let r1 = run_analysis_cycle(&cycle_library, &mut cycle_state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r1.phase0_clusters_flushed, 1);
    assert!(r1.lane2_clusters_flushed >= 1);
    assert_eq!(r1.backfilled_cluster_nums, 0);

    // Strip `trove:sim:cluster_num` from the synced CRDT cluster while `StateDb` stays clean (`dirty = 0`).
    let cluster_crdt_id = cycle_state.list_active_clusters().unwrap()[0]
        .crdt_item_id
        .clone()
        .unwrap();
    cycle_library
        .apply(
            "strip-cluster-num-simulating-legacy".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(cluster_crdt_id.clone()),
                mutations: vec![weft_core::items::ItemPropertyMutation::MapDelete {
                    path: Vec::new(),
                    key: PROP_SIM_CLUSTER_NUM.into(),
                }],
            }],
        )
        .await
        .unwrap();
    assert!(
        !cycle_library
            .get(cluster_crdt_id.clone())
            .await
            .unwrap()
            .properties
            .contains_key(PROP_SIM_CLUSTER_NUM)
    );

    // Next `run_analysis_cycle` backfills `trove:sim:cluster_num = 1` without touching cluster edges!
    let r2 = run_analysis_cycle(&cycle_library, &mut cycle_state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.lane2_clusters_flushed, 0);
    assert_eq!(r2.backfilled_cluster_nums, 1);
    assert_eq!(
        cycle_library.get(cluster_crdt_id).await.unwrap().properties[PROP_SIM_CLUSTER_NUM].as_i64(),
        Some(1)
    );

    // Third cycle is a complete zero-mutation no-op.
    let cycle_version_before = cycle_library.state().await.unwrap().applied_version;
    let r3 = run_analysis_cycle(&cycle_library, &mut cycle_state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r3.backfilled_cluster_nums, 0);
    assert_eq!(r3.lane2_clusters_flushed, 0);
    assert_eq!(
        cycle_library.state().await.unwrap().applied_version,
        cycle_version_before
    );
    assert!(
        cycle_library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(cycle_library);
    drop(library);
    owner.close().await.unwrap();
}

/// Codex P1 regressions for `backfill_existing_cluster_nums`:
/// 1. Deleting/regressing `trove:sim:cluster_num` after an earlier backfill MUST re-apply
///    using a fresh snapshot-version-scoped `command_id` instead of replaying a stale receipt.
/// 2. A malformed `trove:sim:cluster_key` (e.g. `"Gbad"`) MUST fall back to parsing `item.title`
///    (e.g. `"G100010"`) and rewrite BOTH canonical `trove:sim:cluster_key` and `trove:sim:cluster_num`.
#[tokio::test]
async fn backfill_cluster_num_repairs_after_regression_and_malformed_cluster_key() {
    let tmp = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("cluster_num_p1.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "cluster-num-p1");
    library.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&library).await.unwrap();

    // Cluster 1: normal missing `cluster_num`, which we'll repair, then regress back to missing, then re-repair!
    let ext_1 = ExternalId {
        namespace: SIMILARITY_CLUSTER_EXT_NS.into(),
        value: "G00001".into(),
    };
    let mut props_1 = ItemProperties::new();
    props_1.insert(EXTERNAL_ID_PROPERTY.into(), ext_1.key().unwrap().into());
    props_1.insert(PROP_SIM_TIER.into(), "01-exact".into());
    props_1.insert(PROP_SIM_MEDIA_KIND.into(), "video".into());
    props_1.insert(PROP_SIM_CLUSTER_KEY.into(), "G00001".into());
    props_1.insert(PROP_SIM_MEMBER_COUNT.into(), 2i64.into());
    props_1.insert(PROP_SIM_ALGO_VERSION.into(), ALGO_VERSION.into());

    // Cluster 2: malformed `trove:sim:cluster_key = "Gbad"` with valid 6-digit title `"G100010"`.
    let ext_bad = ExternalId {
        namespace: SIMILARITY_CLUSTER_EXT_NS.into(),
        value: "G100010".into(),
    };
    let mut props_bad = ItemProperties::new();
    props_bad.insert(EXTERNAL_ID_PROPERTY.into(), ext_bad.key().unwrap().into());
    props_bad.insert(PROP_SIM_TIER.into(), "01-exact".into());
    props_bad.insert(PROP_SIM_MEDIA_KIND.into(), "video".into());
    props_bad.insert(PROP_SIM_CLUSTER_KEY.into(), "Gbad".into());
    props_bad.insert(PROP_SIM_MEMBER_COUNT.into(), 2i64.into());
    props_bad.insert(PROP_SIM_ALGO_VERSION.into(), ALGO_VERSION.into());

    let seeded = library
        .apply(
            "seed-p1-backfill-cases".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "c1".into(),
                    kind: ItemContentKind::Metadata,
                    types: similarity_cluster_types(),
                    title: "G00001".into(),
                    properties: props_1,
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "c_bad".into(),
                    kind: ItemContentKind::Metadata,
                    types: similarity_cluster_types(),
                    title: "G100010".into(),
                    properties: props_bad,
                    file: None,
                },
            ],
        )
        .await
        .unwrap();
    let id_1 = seeded.created_items["c1"].clone();
    let id_bad = seeded.created_items["c_bad"].clone();

    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);

    // Pass 1 repairs BOTH `c1` (missing cluster_num) and `c_bad` (malformed cluster_key -> title fallback).
    assert_eq!(
        backfill_existing_cluster_nums(&library, &mut pacer, &mut rx)
            .await
            .unwrap(),
        2
    );
    let item_1 = library.get(id_1.clone()).await.unwrap();
    assert_eq!(
        item_1.properties[PROP_SIM_CLUSTER_KEY].as_str(),
        Some("G00001")
    );
    assert_eq!(item_1.properties[PROP_SIM_CLUSTER_NUM].as_i64(), Some(1));

    let item_bad = library.get(id_bad.clone()).await.unwrap();
    assert_eq!(
        item_bad.properties[PROP_SIM_CLUSTER_KEY].as_str(),
        Some("G100010"),
        "malformed cluster_key must fall back to title and be rewritten canonically"
    );
    assert_eq!(
        item_bad.properties[PROP_SIM_CLUSTER_NUM].as_i64(),
        Some(100_010)
    );

    // Regress `c1` back to missing `trove:sim:cluster_num` (identical observed property state as Pass 1!).
    library
        .apply(
            "regress-c1-delete-cluster-num".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(id_1.clone()),
                mutations: vec![weft_core::items::ItemPropertyMutation::MapDelete {
                    path: Vec::new(),
                    key: PROP_SIM_CLUSTER_NUM.into(),
                }],
            }],
        )
        .await
        .unwrap();
    assert!(
        !library
            .get(id_1.clone())
            .await
            .unwrap()
            .properties
            .contains_key(PROP_SIM_CLUSTER_NUM)
    );

    // Pass 2 MUST use a fresh command_id (from the new read version) and actually re-apply `cluster_num = 1`!
    assert_eq!(
        backfill_existing_cluster_nums(&library, &mut pacer, &mut rx)
            .await
            .unwrap(),
        1
    );
    let item_1_repaired = library.get(id_1.clone()).await.unwrap();
    assert_eq!(
        item_1_repaired.properties[PROP_SIM_CLUSTER_NUM].as_i64(),
        Some(1),
        "re-repair after regression must not silently replay the prior durable receipt"
    );

    // Pass 3 is a zero-mutation no-op.
    let ver_before = library.state().await.unwrap().applied_version;
    assert_eq!(
        backfill_existing_cluster_nums(&library, &mut pacer, &mut rx)
            .await
            .unwrap(),
        0
    );
    assert_eq!(library.state().await.unwrap().applied_version, ver_before);
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(library);
    owner.close().await.unwrap();
}
