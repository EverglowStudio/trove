//! Comprehensive unit and integration tests for `trove-media-analysis`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::process::Command;
use tokio::sync::watch;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemRef, ItemScalar,
    Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, EXTERNAL_ID_PROPERTY, ExternalId,
        FILE_TYPE, SOURCE_PROPERTY,
        facts::MEDIA_KIND,
        schema::{
            MEDIA_ANALYSIS_VERSION, MEDIA_ANALYZED_HASH, MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE,
            MEDIA_CODEC, MEDIA_EFFECTIVE_RESOLUTION, MEDIA_FP_ALGO, MEDIA_FP_DIGEST, MEDIA_PDQ_HEX,
            MEDIA_VPDQ_SUMMARY, SIM_ALGO_VERSION, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
            SIM_CLUSTER_NUM, SIM_IGNORE_SIGNATURE, SIM_IGNORED_AT_MS, SIM_MATCH_NOTE,
            SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_2GB_PLUS, SIM_SAVINGS_50MB_200MB, SIM_SAVINGS_200MB_500MB,
            SIM_SAVINGS_500MB_2GB, SIM_SAVINGS_BAND, SIM_SAVINGS_UNDER_50MB, SIM_SIMILARITY_BPS,
            SIM_SORT_ORDINAL, SIM_TIER, SIMILARITY_CLUSTER_TYPE, SIMILARITY_IGNORE_NAMESPACE,
            SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION, ensure_similarity_schema,
            sim_ignore_signature, sim_savings_band,
        },
    },
};
use trove_media_analysis::{
    clarity::{GrayFrame, MediaTechMeta, compare_aligned_clarity, detect_crop, score_frames},
    cluster::{ClusterInputItem, ComputedCluster, RankedClusterMember, build_clusters},
    contract::{
        ANALYSIS_VERSION, CLARITY_FLAG_HEAVILY_BLOCKED, CLARITY_FLAG_HIGH_NOISE,
        CLARITY_FLAG_UPSCALE_SUSPECTED, EMPTY_BLAKE3_HASH, MAX_VPDQ_SUMMARY_BYTES, MediaKind,
        SIMILARITY_SOURCE, SimilarityTier, clarity_grade, is_empty_media_file, sort_ordinal,
    },
    extract::{
        AnalyzedMedia, ExtractConfig, VpdqFrame, VpdqTrack, analyze_video, build_vpdq_summary_json,
        compute_pass2_dims, decode_vpdq_blob, encode_vpdq_blob, probe_video,
    },
    index::{IndexedMedia, MIH_MAX_HAMMING, MihConfig, MihIndex, PairMatch},
    pdq::{PdqHash, hash_luma_u8, hash_rgb_u8},
    state::{
        DiscoveredFile, HydratedCrdtCluster, MAX_EXTRACTION_RETRIES, StateDb, StateError,
        StoredClusterMember, current_epoch_ms,
    },
    sync::{
        AdaptivePacer, AnalyzerConfig, MediaKindFilter, SyncError, deterministic_command_id,
        discover_files, flush_lane1_files, flush_lane2_clusters, is_transient_cutover_error,
        load_ignored_signatures, resolve_cas_path, run_analysis_cycle, run_bounded_worker_pool,
        update_pair_matches_for_kind, validate_cas_object_path,
    },
};
use weft_core::{
    items::{ItemChangeSummary, ItemReadVersion, ItemSpaceKey, MAX_CHANGE_SUMMARY_BYTES},
    service::Owner,
};

// ---------------------------------------------------------------------------
// Deterministic synthetic image / signal helpers
// ---------------------------------------------------------------------------

fn seed_discovered_video(
    conn: &rusqlite::Connection,
    id: &str,
    hash: &str,
    size: i64,
    title: &str,
) {
    let sql = sea_query::Query::insert()
        .into_table("discovered_files")
        .columns([
            "file_item_id",
            "cas_hash",
            "file_size",
            "media_kind",
            "title",
        ])
        .values_panic([
            id.into(),
            hash.into(),
            size.into(),
            "video".into(),
            title.into(),
        ])
        .to_string(sea_query::SqliteQueryBuilder);
    conn.execute(&sql, []).unwrap();
}

fn advance_cluster_sequence(conn: &rusqlite::Connection, seq: i64) {
    use sea_query::{Expr, ExprTrait, Query, SqliteQueryBuilder};
    let sql = Query::update()
        .table("sqlite_sequence")
        .value("seq", seq)
        .and_where(Expr::col("name").eq("clusters"))
        .to_string(SqliteQueryBuilder);
    assert_eq!(conn.execute(&sql, []).unwrap(), 1);
}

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
            reclaimable_bytes: 10_000_000,
            savings_band: SIM_SAVINGS_UNDER_50MB.into(),
            ignore_signature: sim_ignore_signature(tier.as_str(), ids.iter().copied()),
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
    assert_eq!(
        report.phase0_clusters_flushed, 0,
        "Phase 0 must NOT emit pure same-BLAKE3 byte-exact noise clusters"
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
            .get(MEDIA_ANALYZED_HASH)
            .and_then(|v| v.as_str()),
        Some(hash_orig.as_str())
    );
    assert_eq!(
        orig_item
            .properties
            .get(MEDIA_ANALYSIS_VERSION)
            .and_then(|v| v.as_i64()),
        Some(ANALYSIS_VERSION)
    );
    assert_eq!(
        orig_item
            .properties
            .get(MEDIA_FP_ALGO)
            .and_then(|v| v.as_str()),
        Some("vpdq-v1")
    );
    assert_eq!(
        orig_item
            .properties
            .get(MEDIA_CODEC)
            .and_then(|v| v.as_str()),
        Some("h264")
    );
    assert_eq!(
        orig_item
            .properties
            .get(MEDIA_FP_DIGEST)
            .and_then(|v| v.as_str())
            .map(str::len),
        Some(64)
    );
    assert_eq!(
        orig_item
            .properties
            .get(MEDIA_PDQ_HEX)
            .and_then(|v| v.as_str())
            .map(str::len),
        Some(64)
    );
    assert!(
        orig_item
            .properties
            .get(MEDIA_VPDQ_SUMMARY)
            .is_some_and(|v| v.is_object())
    );
    let orig_clarity = orig_item
        .properties
        .get(MEDIA_CLARITY_SCORE)
        .and_then(|v| v.as_i64())
        .unwrap();
    assert!(orig_clarity > 0);
    assert!(
        orig_item
            .properties
            .get(MEDIA_CLARITY_GRADE)
            .and_then(|v| v.as_str())
            .is_some()
    );
    assert!(
        orig_item
            .properties
            .get(MEDIA_EFFECTIVE_RESOLUTION)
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
        let tier = cluster_item.properties[SIM_TIER].as_str().unwrap();
        assert_eq!(
            cluster_item.properties[SIM_MEDIA_KIND].as_str(),
            Some("video")
        );
        assert_eq!(cluster_item.properties[SIM_ALGO_VERSION].as_i64(), Some(1));
        let cluster_key = cluster_item.properties[SIM_CLUSTER_KEY].as_str().unwrap();
        let expected_num: i64 = cluster_key.strip_prefix('G').unwrap().parse().unwrap();
        assert_eq!(
            cluster_item.properties[SIM_CLUSTER_NUM].as_i64(),
            Some(expected_num),
            "every created cluster must set trove:sim:cluster_num matching trove:sim:cluster_key"
        );
        let member_count = cluster_item.properties[SIM_MEMBER_COUNT].as_i64().unwrap();
        let reclaimable_bytes = cluster_item.properties[SIM_RECLAIMABLE_BYTES]
            .as_i64()
            .unwrap();
        let savings_band = cluster_item.properties[SIM_SAVINGS_BAND].as_str().unwrap();
        assert!(reclaimable_bytes > 0);
        assert_eq!(savings_band, sim_savings_band(reclaimable_bytes as u64));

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
            assert_eq!(edge.properties[SIM_CLUSTER_KEY].as_str(), Some(cluster_key));
            assert!(edge.properties[SIM_SORT_ORDINAL].as_i64().unwrap() > 0);
            assert!(edge.properties[SIM_SIMILARITY_BPS].as_i64().unwrap() > 0);
            let rank = edge.properties[SIM_RANK].as_i64().unwrap();
            let cs = edge.properties[SIM_CLARITY_SCORE].as_i64().unwrap();
            let note = edge
                .properties
                .get(SIM_MATCH_NOTE)
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            if ch.item.id == id_other {
                other_in_any_cluster = true;
            }
            members_by_rank.push((rank, ch.item.id.clone(), cs, note));
        }
        members_by_rank.sort_by_key(|t| t.0);

        let ids: BTreeSet<String> = members_by_rank.iter().map(|t| t.1.clone()).collect();
        let canonical_orig = id_orig_1.clone().min(id_orig_2.clone());
        let duplicate_orig = id_orig_1.clone().max(id_orig_2.clone());
        if tier == "01-exact" && ids.contains(&canonical_orig) && ids.contains(&id_reenc) {
            found_exact_with_reenc = true;
            // Exactly 1 canonical representative per unique CAS hash (no duplicate same-BLAKE3 row!).
            assert_eq!(members_by_rank.len(), 2);
            assert!(!ids.contains(&duplicate_orig));
            // Rank 1 must be the crisp 720p original, Rank 2 the 360p re-encode!
            assert_eq!(members_by_rank[0].1, canonical_orig);
            assert_eq!(members_by_rank[1].1, id_reenc);
            assert!(members_by_rank[0].2 > members_by_rank[1].2);
            assert_eq!(reclaimable_bytes as u64, size_reenc);
        }
        if tier == "03-clip-overlap" && ids.contains(&id_clip) {
            found_clip_overlap = true;
            assert_eq!(members_by_rank.len(), 2);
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
            reclaimable_bytes: 2_000_000,
            savings_band: SIM_SAVINGS_UNDER_50MB.into(),
            ignore_signature: sim_ignore_signature("01-exact", ["hash1", "hash2"]),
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
        assert_eq!(item1.properties[MEDIA_CLARITY_SCORE].as_i64(), Some(score));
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
        assert_eq!(e1.properties[SIM_CLARITY_SCORE].as_i64(), Some(score));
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

    // Create 3 distinct textured PNG scenes, each with a perceptually identical second
    // variant (1-pixel +1 delta => distinct BLAKE3 CAS hash, PDQ distance 0 => 01-exact).
    let make_scene_pair = |prefix: &str, freq_x: f64, freq_y: f64| {
        let w = 128usize;
        let h = 128usize;
        let mut buf_a = vec![0u8; w * h];
        for y in 0..h {
            let fy = y as f64 / h as f64;
            for x in 0..w {
                let fx = x as f64 / w as f64;
                let v = 128.0
                    + 60.0 * (fx * freq_x + fy * freq_y).sin()
                    + 40.0 * (fx * (freq_x * 1.7) - fy * (freq_y * 1.3)).cos();
                buf_a[y * w + x] = v.round().clamp(10.0, 245.0) as u8;
            }
        }
        let mut buf_b = buf_a.clone();
        buf_b[0] = buf_b[0].saturating_add(1);
        let pa = tmp.path().join(format!("{prefix}_a.png"));
        let pb = tmp.path().join(format!("{prefix}_b.png"));
        image::GrayImage::from_raw(w as u32, h as u32, buf_a)
            .unwrap()
            .save(&pa)
            .unwrap();
        image::GrayImage::from_raw(w as u32, h as u32, buf_b)
            .unwrap()
            .save(&pb)
            .unwrap();
        (
            write_cas_object(&cas_root, &pa),
            write_cas_object(&cas_root, &pb),
        )
    };
    let ((h1a, s1a), (h1b, s1b)) = make_scene_pair("p1", 5.0, 3.0);
    let ((h2a, s2a), (h2b, s2b)) = make_scene_pair("p2", 11.0, 7.0);
    let ((h3a, s3a), (h3b, s3b)) = make_scene_pair("p3", 17.0, 13.0);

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
        &h1a,
        s1a,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "a2",
        "a2.png",
        &h1b,
        s1b,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "b1",
        "b1.png",
        &h2a,
        s2a,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "b2",
        "b2.png",
        &h2b,
        s2b,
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
        &h3a,
        s3a,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut third_muts,
        "c2",
        "c2.png",
        &h3b,
        s3b,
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
        reclaimable_bytes: 1024,
        savings_band: SIM_SAVINGS_UNDER_50MB.into(),
        ignore_signature: sim_ignore_signature("01-exact", ["ux", "uy"]),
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

#[cfg(unix)]
#[tokio::test]
async fn shutdown_during_discovery_preserves_live_files_and_clusters() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("test.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let client = weft_core::client::Client::unix(socket.to_str().unwrap()).unwrap();
    let library = Library::new(client, "discovery-cancel".to_owned());
    let config = AnalyzerConfig {
        cas_root: tmp.path().to_owned(),
        media_kind_filter: MediaKindFilter::Video,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 1,
        extract: ExtractConfig::default(),
        dry_run: true,
    };
    let mut state = StateDb::open_in_memory().unwrap();
    let files = ["a", "b"].map(|id| DiscoveredFile {
        file_item_id: id.into(),
        cas_hash: id.repeat(64),
        file_size: 1024,
        media_kind: MediaKind::Video,
        title: id.into(),
        observed_synced_version: 0,
    });
    state
        .upsert_discovered_files(&files, config.media_kind_filter.kinds())
        .unwrap();
    state
        .hydrate_crdt_clusters(&[HydratedCrdtCluster {
            cluster_num: 1,
            cluster_key: "G00001".into(),
            crdt_item_id: "cluster".into(),
            tier: SimilarityTier::Exact,
            media_kind: MediaKind::Video,
            reclaimable_bytes: 1024,
            savings_band: SIM_SAVINGS_UNDER_50MB.into(),
            members: [(1, "a"), (2, "b")]
                .map(|(rank, id)| StoredClusterMember {
                    file_item_id: id.into(),
                    rank,
                    sort_ordinal: sort_ordinal(1, rank),
                    clarity_score: 8000,
                    clarity_grade: "A".into(),
                    effective_resolution: 1080,
                    similarity_bps: 10_000,
                    overlap_ms: None,
                    match_note: None,
                })
                .into(),
        }])
        .unwrap();
    let clusters = state.active_cluster_map().unwrap();
    assert_eq!(clusters.len(), 1);

    // Dry run skips schema installation and the existing cluster skips hydration.
    // Discovery is the first await, and the socket never supplies a page.
    let (tx, mut rx) = watch::channel(false);
    {
        let mut cycle = std::pin::pin!(run_analysis_cycle(&library, &mut state, &config, &mut rx));
        assert!(futures::poll!(cycle.as_mut()).is_pending());
        tx.send(true).unwrap();
        assert!(matches!(
            futures::poll!(cycle.as_mut()),
            std::task::Poll::Ready(Err(SyncError::Cancelled))
        ));
    }
    assert_eq!(state.summary_counts().unwrap().0, 2);
    assert_eq!(state.active_cluster_map().unwrap(), clusters);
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

/// P1 #10 (v3): 500 byte-identical files sharing one CAS hash produce ZERO noise clusters,
/// and 500 copies of CAS A + 500 copies of CAS B matched perceptually produce 1 cluster with
/// 2 canonical representatives (1 per unique `CasGroup`) in O(N) milliseconds.
#[test]
fn p1_10_cluster_500_byte_identical_files_in_linear_time() {
    let cas_a = "e".repeat(64);
    let cas_b = "f".repeat(64);
    let single_cas_items: Vec<ClusterInputItem> = (0..500usize)
        .map(|i| ClusterInputItem {
            file_item_id: format!("file-{i:04}"),
            cas_hash: cas_a.clone(),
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
    let single_clusters = build_clusters(&single_cas_items, &[]);
    let elapsed = started.elapsed();

    assert!(
        single_clusters.is_empty(),
        "pure same-BLAKE3 files must never form standalone clusters"
    );
    assert!(
        elapsed.as_millis() < 500,
        "500-file single-CAS grouping should finish in milliseconds, took {:?}",
        elapsed
    );

    // 500 copies of CAS A (1080p, 800 MiB) + 500 copies of CAS B (720p, 350 MiB) matched as Exact:
    // MUST emit exactly 1 cluster with 2 canonical members (best representative per CasGroup)
    // and reclaimable_bytes = 350 MiB (`03-200MB-500MB`).
    const MIB: u64 = 1024 * 1024;
    let mut two_cas_items = Vec::with_capacity(1000);
    for i in 0..500usize {
        two_cas_items.push(ClusterInputItem {
            file_item_id: format!("a-{i:04}"),
            cas_hash: cas_a.clone(),
            media_kind: MediaKind::Video,
            file_size: 800 * MIB,
            duration_ms: 60_000,
            clarity_score: 9100,
            clarity_grade: "S".into(),
            clarity_flags: 0,
            effective_resolution: 1080,
            bitrate_bps: 8_000_000,
        });
        two_cas_items.push(ClusterInputItem {
            file_item_id: format!("b-{i:04}"),
            cas_hash: cas_b.clone(),
            media_kind: MediaKind::Video,
            file_size: 350 * MIB,
            duration_ms: 60_000,
            clarity_score: 7600,
            clarity_grade: "A".into(),
            clarity_flags: 0,
            effective_resolution: 720,
            bitrate_bps: 3_000_000,
        });
    }
    let pm = PairMatch {
        idx_a: 0,
        idx_b: 1,
        id_a: cas_a.clone(),
        id_b: cas_b.clone(),
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Video,
        similarity_bps: 9900,
        overlap_ms: Some(60_000),
        match_note: None,
        a_is_longer_hub: true,
        flipped: false,
        mean_hamming_x10: 20,
    };
    let started2 = std::time::Instant::now();
    let clusters = build_clusters(&two_cas_items, &[pm]);
    assert!(started2.elapsed().as_millis() < 500);
    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].tier, SimilarityTier::Exact);
    assert_eq!(clusters[0].members.len(), 2);
    assert_eq!(clusters[0].members[0].file_item_id, "a-0000");
    assert_eq!(clusters[0].members[0].rank, 1);
    assert_eq!(clusters[0].members[1].file_item_id, "b-0000");
    assert_eq!(clusters[0].members[1].rank, 2);
    assert_eq!(clusters[0].reclaimable_bytes, 350 * MIB);
    assert_eq!(clusters[0].savings_band, SIM_SAVINGS_200MB_500MB);
    assert_eq!(
        clusters[0].ignore_signature,
        sim_ignore_signature("01-exact", [&cas_a, &cas_b])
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

#[tokio::test]
async fn similarity_schema_is_idempotent_in_either_install_order() {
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

#[tokio::test]
async fn similarity_schema_resumes_durable_prefixes_after_reopen() {
    use trove_core::library::catalog::schema::{
        media_similarity, media_similarity_v2, similarity_schema_installed,
    };

    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", tmp.path().join("interrupted.sqlite").display());
    let owner = Owner::open(&url).await.unwrap();
    for (space, count) in [("catalog", 1), ("worker", 2)] {
        let library = Library::local(owner.clone(), space);
        for set in [media_similarity(), media_similarity_v2()]
            .into_iter()
            .take(count)
        {
            let command = set.command(library.space()).unwrap();
            let result = library
                .apply(command.command_id, None, command.mutations)
                .await
                .unwrap();
            assert!(result.receipt.durable && result.receipt.applied);
        }
    }
    owner.close().await.unwrap();

    let owner = Owner::open_existing(&url).await.unwrap();
    for space in ["catalog", "worker"] {
        let library = Library::local(owner.clone(), space);
        assert_eq!(
            similarity_schema_installed(&library)
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::FailedPrecondition
        );
        if space == "worker" {
            assert!(ensure_similarity_schema(&library).await.unwrap());
            assert_eq!(library.state().await.unwrap().head, 3);
        }
        library.catalog().initialize().await.unwrap();
        assert!(similarity_schema_installed(&library).await.unwrap());
        let before = library.state().await.unwrap().applied_version;
        assert!(!ensure_similarity_schema(&library).await.unwrap());
        assert_eq!(library.state().await.unwrap().applied_version, before);
        assert!(
            library
                .schema_issues(String::new(), 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn similarity_schema_rejects_unrelated_or_partial_commands_without_writing() {
    use trove_core::library::catalog::schema::{media_similarity, media_similarity_v2};

    let tmp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", tmp.path().join("unrelated.sqlite").display());
    let owner = Owner::open(&url).await.unwrap();
    for space in ["unrelated", "partial", "reversed"] {
        let library = Library::local(owner.clone(), space);
        let mut command = media_similarity().command(library.space()).unwrap();
        match space {
            "unrelated" => command.command_id = "other-schema-command".into(),
            "partial" => command.mutations.truncate(2),
            _ => {
                let second = media_similarity_v2().command(library.space()).unwrap();
                library
                    .apply(second.command_id, None, second.mutations)
                    .await
                    .unwrap();
            }
        }
        library
            .apply(command.command_id, None, command.mutations)
            .await
            .unwrap();
        let before = library.state().await.unwrap().applied_version;
        assert_eq!(
            ensure_similarity_schema(&library).await.unwrap_err().code,
            connectrpc::ErrorCode::FailedPrecondition
        );
        assert_eq!(
            library.catalog().initialize().await.unwrap_err().code,
            connectrpc::ErrorCode::FailedPrecondition
        );
        assert_eq!(library.state().await.unwrap().applied_version, before);
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn similarity_schema_checks_the_definition_and_index_instead_of_the_title() {
    use trove_core::library::catalog::schema::{media_similarity_v2, similarity_schema_installed};
    use weft_core::items::{ItemPropertyMutation, ItemPropertyValue, SCHEMA_DEFINITION_PROPERTY};

    let tmp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        tmp.path().join("definitions.sqlite").display()
    ))
    .await
    .unwrap();
    let library = Library::local(owner.clone(), "schema-definition-test");
    library.catalog().initialize().await.unwrap();
    let command = media_similarity_v2().command(library.space()).unwrap();
    let result = library
        .apply(command.command_id, None, command.mutations)
        .await
        .unwrap();
    let id = result.created_items.into_values().next().unwrap();
    library
        .apply(
            "rename-similarity-property".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(id.clone()),
                title: "Renamed title".into(),
            }],
        )
        .await
        .unwrap();
    assert!(similarity_schema_installed(&library).await.unwrap());
    let mut definition =
        library.get(id.clone()).await.unwrap().properties[SCHEMA_DEFINITION_PROPERTY].clone();
    definition["value_index"] = false.into();
    library
        .apply(
            "change-similarity-index".into(),
            None,
            vec![
                ItemMutation::SetTitle {
                    item: ItemRef::Id(id.clone()),
                    title: SIM_CLUSTER_NUM.into(),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(id),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: SCHEMA_DEFINITION_PROPERTY.into(),
                        value: ItemPropertyValue::Atomic(definition),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    let before = library.state().await.unwrap().applied_version;
    assert_eq!(
        ensure_similarity_schema(&library).await.unwrap_err().code,
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        library.catalog().initialize().await.unwrap_err().code,
        connectrpc::ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap().applied_version, before);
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

    // Create 3 perceptually identical PNGs with distinct BLAKE3 hashes (1-pixel LSB delta)
    // so live files span `>= 2` distinct CAS hashes while remaining 01-exact perceptual matches.
    let w = 128usize;
    let h = 128usize;
    let mut base_buf = vec![0u8; w * h];
    for y in 0..h {
        let fy = y as f64 / h as f64;
        for x in 0..w {
            let fx = x as f64 / w as f64;
            let v =
                128.0 + 55.0 * (fx * 7.0 + fy * 4.0).sin() + 40.0 * (fx * 11.0 - fy * 6.0).cos();
            base_buf[y * w + x] = v.round().clamp(10.0, 245.0) as u8;
        }
    }
    let write_variant = |name: &str, delta: u8| {
        let mut buf = base_buf.clone();
        buf[0] = buf[0].saturating_add(delta);
        let p = tmp.path().join(name);
        image::GrayImage::from_raw(w as u32, h as u32, buf)
            .unwrap()
            .save(&p)
            .unwrap();
        write_cas_object(&cas_root, &p)
    };
    let (hash_1, size_1) = write_variant("shared_1.png", 0);
    let (hash_2, size_2) = write_variant("shared_2.png", 1);
    let (hash_3, size_3) = write_variant("shared_3.png", 2);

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
        &hash_1,
        size_1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut seed,
        "f_live_2",
        "live_2.png",
        &hash_2,
        size_2,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut seed,
        "f_soft_del",
        "soft_del.png",
        &hash_3,
        size_3,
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
            hash: hash_3.clone(),
            size: size_3,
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

    // 1. `build_clusters` strictly excludes 0-byte / empty-hash items and single-CAS groups.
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
    let third_real_hash = "3".repeat(64);
    let inputs = vec![
        mk_input("empty_1", EMPTY_BLAKE3_HASH, 0),
        mk_input("empty_2", EMPTY_BLAKE3_HASH, 0),
        mk_input("empty_hash_nonzero_1", EMPTY_BLAKE3_HASH, 1234),
        mk_input("empty_hash_nonzero_2", &upper_empty_hash, 1234),
        mk_input("zero_size_real_hash_1", &real_hash, 0),
        mk_input("zero_size_real_hash_2", &real_hash, 0),
        mk_input("valid_1", &other_real_hash, 5_000_000),
        mk_input("valid_2", &other_real_hash, 5_000_000),
        mk_input("valid_3", &third_real_hash, 4_000_000),
    ];

    assert!(
        build_clusters(&inputs, &[]).is_empty(),
        "without cross-CAS matches, pure same-BLAKE3 files must produce 0 clusters"
    );

    // Even if `cas_matches` tries to link an empty hash to a real hash, `build_clusters` ignores it,
    // while a genuine cross-CAS match emits 1 canonical representative per CasGroup!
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
    let good_match = PairMatch {
        idx_a: 1,
        idx_b: 2,
        id_a: other_real_hash.clone(),
        id_b: third_real_hash.clone(),
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Video,
        similarity_bps: 9900,
        overlap_ms: Some(10_000),
        match_note: None,
        a_is_longer_hub: true,
        flipped: false,
        mean_hamming_x10: 20,
    };
    let full_clusters = build_clusters(&inputs, &[bad_match, good_match]);
    assert_eq!(full_clusters.len(), 1);
    let full_ids: BTreeSet<&str> = full_clusters[0]
        .members
        .iter()
        .map(|m| m.file_item_id.as_str())
        .collect();
    assert_eq!(full_ids, BTreeSet::from(["valid_1", "valid_3"]));
    assert_eq!(full_clusters[0].reclaimable_bytes, 4_000_000);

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
            seed_discovered_video(&conn, id, hash, size, title);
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
        reclaimable_bytes: 0,
        savings_band: SIM_SAVINGS_UNDER_50MB.into(),
        ignore_signature: sim_ignore_signature("01-exact", [EMPTY_BLAKE3_HASH]),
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
        reclaimable_bytes: 0,
        savings_band: SIM_SAVINGS_UNDER_50MB.into(),
        ignore_signature: sim_ignore_signature(tier.as_str(), ids.iter().copied()),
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
            seed_discovered_video(&conn, id, EMPTY_BLAKE3_HASH, 0, "stub.mp4");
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
    let phase0_clusters = build_clusters(&inputs, &[]);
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
        reclaimable_bytes: 3_500_000,
        savings_band: SIM_SAVINGS_UNDER_50MB.into(),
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
            reclaimable_bytes: 0,
            savings_band: SIM_SAVINGS_UNDER_50MB.into(),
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
// 9. Indexed Integer `trove:sim:cluster_num` Creation, 6-Digit Keys, & Drift
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cluster_num_written_on_create_supports_six_digits_and_numeric_range_queries() {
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
    let c1 = exact_cluster(&[f(0), f(1)]);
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
        advance_cluster_sequence(&conn, 10004);
    }
    let mut state = StateDb::open(&state_path).unwrap();
    let c2 = exact_cluster(&[f(2), f(3)]);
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
        advance_cluster_sequence(&conn, 100009);
    }
    let mut state = StateDb::open(&state_path).unwrap();
    let c3 = exact_cluster(&[f(4), f(5)]);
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
            item.properties[SIM_CLUSTER_KEY].as_str(),
            Some(expected_key)
        );
        assert_eq!(
            item.properties[SIM_CLUSTER_NUM].as_i64(),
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
                            path: vec![SIM_CLUSTER_NUM.into()],
                            operator: ItemPropertyOperator::Gte,
                            value: ItemScalar::Integer(10_001),
                        },
                        ItemPropertyFilter {
                            path: vec![SIM_CLUSTER_NUM.into()],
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
                            path: vec![SIM_CLUSTER_NUM.into()],
                            operator: ItemPropertyOperator::Gte,
                            value: ItemScalar::Integer(100_001),
                        },
                        ItemPropertyFilter {
                            path: vec![SIM_CLUSTER_NUM.into()],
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
async fn active_cluster_number_drift_is_reconciled_by_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        tmp.path().join("cluster-drift.sqlite").display()
    ))
    .await
    .unwrap();
    let (_tx, mut rx) = watch::channel(false);
    let cycle_library = Library::local(owner.clone(), "cluster-num-drift-cycle");
    cycle_library.catalog().initialize().await.unwrap();
    let cas_root = tmp.path().join("cas_drift_cycle");
    std::fs::create_dir_all(&cas_root).unwrap();
    // Two perceptually identical PNGs with distinct BLAKE3 CAS hashes (`h1 != h2`)
    // so v3 forms 1 `01-exact` cluster during Phase 1 extraction.
    let img_path_a = tmp.path().join("bf_a.png");
    let img_path_b = tmp.path().join("bf_b.png");
    let mut pixels_a = vec![0u8; 64 * 64];
    for (idx, px) in pixels_a.iter_mut().enumerate() {
        *px = ((idx as u32 * 17 + 11) % 240 + 8) as u8;
    }
    let mut pixels_b = pixels_a.clone();
    pixels_b[0] = pixels_b[0].saturating_add(1);
    image::GrayImage::from_raw(64, 64, pixels_a)
        .unwrap()
        .save(&img_path_a)
        .unwrap();
    image::GrayImage::from_raw(64, 64, pixels_b)
        .unwrap()
        .save(&img_path_b)
        .unwrap();
    let (img_hash_a, img_size_a) = write_cas_object(&cas_root, &img_path_a);
    let (img_hash_b, img_size_b) = write_cas_object(&cas_root, &img_path_b);
    assert_ne!(img_hash_a, img_hash_b);

    let mut img_seed = Vec::new();
    push_represented_file(
        &mut img_seed,
        "bf_1",
        "bf_1.png",
        &img_hash_a,
        img_size_a,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut img_seed,
        "bf_2",
        "bf_2.png",
        &img_hash_b,
        img_size_b,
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
    assert_eq!(r1.phase0_clusters_flushed, 0);
    assert_eq!(r1.lane2_clusters_flushed, 1);

    // Strip `trove:sim:cluster_num` from the synced CRDT cluster while `StateDb` stays clean (`dirty = 0`).
    let cluster_crdt_id = cycle_state.list_active_clusters().unwrap()[0]
        .crdt_item_id
        .clone()
        .unwrap();
    cycle_library
        .apply(
            "strip-cluster-num".into(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(cluster_crdt_id.clone()),
                mutations: vec![weft_core::items::ItemPropertyMutation::MapDelete {
                    path: Vec::new(),
                    key: SIM_CLUSTER_NUM.into(),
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
            .contains_key(SIM_CLUSTER_NUM)
    );

    // The next cycle reconciles drift against the existing local cluster.
    let r2 = run_analysis_cycle(&cycle_library, &mut cycle_state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.lane2_clusters_flushed, 1);
    assert_eq!(
        cycle_library.get(cluster_crdt_id).await.unwrap().properties[SIM_CLUSTER_NUM].as_i64(),
        Some(1)
    );

    // Third cycle is a complete zero-mutation no-op.
    let cycle_version_before = cycle_library.state().await.unwrap().applied_version;
    let r3 = run_analysis_cycle(&cycle_library, &mut cycle_state, &cfg, &mut rx)
        .await
        .unwrap();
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
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// 10. v3 Storage-Savings Overhaul, CRDT Ignore Markers & Incremental MIH
// ---------------------------------------------------------------------------

fn make_analyzed_video_stub(
    seed: u64,
    frames: Vec<VpdqFrame>,
    duration_ms: u64,
    clarity_score: i64,
    effective_resolution: i64,
    crop: [u8; 4],
) -> AnalyzedMedia {
    let track = VpdqTrack {
        media_kind: MediaKind::Video,
        duration_ms,
        crop,
        frames: frames.clone(),
    };
    let vpdq_blob = encode_vpdq_blob(&track);
    let fp_digest = blake3::hash(&vpdq_blob).to_hex().to_string();
    let pdq_hex = frames
        .first()
        .map(|f| f.hash.to_hex())
        .unwrap_or_else(|| PdqHash([0u8; 32]).to_hex());
    let summary = build_vpdq_summary_json(&track);
    let _ = seed;
    AnalyzedMedia {
        media_kind: MediaKind::Video,
        analysis_version: ANALYSIS_VERSION,
        fp_algo: "vpdq-pdq256-v1".into(),
        fp_digest,
        pdq_hex,
        duration_ms,
        width: (effective_resolution as u32) * 16 / 9,
        height: effective_resolution as u32,
        effective_resolution,
        codec: "h264".into(),
        bitrate_bps: 4_000_000,
        fps_milli: 24_000,
        clarity_score,
        clarity_grade: clarity_grade(clarity_score).into(),
        clarity_flags: 0,
        crop,
        vpdq_blob,
        vpdq_summary_json: summary,
        frames,
    }
}

/// Involutive synthetic flip_y transform (preserves Hamming distance symmetrically,
/// matching real DCT-space horizontal mirroring of PDQ hashes).
fn involutive_flip_hash(h: PdqHash) -> PdqHash {
    let mut out = h.0;
    for (idx, b) in out.iter_mut().enumerate() {
        *b ^= if idx % 2 == 0 { 0xA5 } else { 0x5A };
    }
    PdqHash(out)
}

#[test]
fn v3_incremental_mih_querying_matches_full_find_all_matches_identically() {
    let mut rng = Lcg(0x5EED_CAFE_2026_0001);
    let stop_hash = random_hash(&mut rng);
    let make_frame = |t_hs: u32, h: PdqHash| VpdqFrame {
        t_hs,
        quality: 90,
        hash: h,
        flip_y: involutive_flip_hash(h),
    };

    // Base 24-frame video (1 frame every 2s -> 48s duration).
    let base_hashes: Vec<PdqHash> = (0..24).map(|_| random_hash(&mut rng)).collect();
    let v0_frames: Vec<VpdqFrame> = base_hashes
        .iter()
        .enumerate()
        .map(|(i, &h)| make_frame((i as u32) * 200, h))
        .collect();

    // v1: exact copy with mild 4-bit encoding drift.
    let v1_frames: Vec<VpdqFrame> = base_hashes
        .iter()
        .enumerate()
        .map(|(i, &h)| make_frame((i as u32) * 200, flip_n_bits(h, 4, &mut rng)))
        .collect();

    // v2: horizontally mirrored variant with 5-bit drift -> 02-high-similar (FLIP).
    let v2_frames: Vec<VpdqFrame> = base_hashes
        .iter()
        .enumerate()
        .map(|(i, &h)| {
            let mirrored = flip_n_bits(involutive_flip_hash(h), 5, &mut rng);
            make_frame((i as u32) * 200, mirrored)
        })
        .collect();

    // v3: cropped variant -> 02-high-similar (CROP).
    let v3_frames: Vec<VpdqFrame> = base_hashes
        .iter()
        .enumerate()
        .map(|(i, &h)| make_frame((i as u32) * 200, flip_n_bits(h, 6, &mut rng)))
        .collect();

    // v4: 10-frame sub-clip from middle of v0 (frames 6..16) -> 03-clip-overlap.
    let v4_frames: Vec<VpdqFrame> = base_hashes[6..16]
        .iter()
        .enumerate()
        .map(|(i, &h)| make_frame((i as u32) * 200, flip_n_bits(h, 5, &mut rng)))
        .collect();

    // v5: 2-segment re-edit (frames 16..22 followed by unrelated bridge followed by frames 1..7) -> 04-edit-match.
    let mut v5_frames = Vec::new();
    for (i, &h) in base_hashes[16..22].iter().enumerate() {
        v5_frames.push(make_frame((i as u32) * 200, flip_n_bits(h, 5, &mut rng)));
    }
    for i in 6..12usize {
        v5_frames.push(make_frame((i as u32) * 200, random_hash(&mut rng)));
    }
    for (j, &h) in base_hashes[1..7].iter().enumerate() {
        v5_frames.push(make_frame(
            ((12 + j) as u32) * 200,
            flip_n_bits(h, 5, &mut rng),
        ));
    }

    let mut videos = vec![
        IndexedMedia {
            id: "v0".into(),
            media_kind: MediaKind::Video,
            duration_ms: 48_000,
            crop: [0; 4],
            frames: v0_frames,
        },
        IndexedMedia {
            id: "v1".into(),
            media_kind: MediaKind::Video,
            duration_ms: 48_000,
            crop: [0; 4],
            frames: v1_frames,
        },
        IndexedMedia {
            id: "v2".into(),
            media_kind: MediaKind::Video,
            duration_ms: 48_000,
            crop: [0; 4],
            frames: v2_frames,
        },
        IndexedMedia {
            id: "v3".into(),
            media_kind: MediaKind::Video,
            duration_ms: 48_000,
            crop: [24, 0, 24, 0],
            frames: v3_frames,
        },
        IndexedMedia {
            id: "v4".into(),
            media_kind: MediaKind::Video,
            duration_ms: 20_000,
            crop: [0; 4],
            frames: v4_frames,
        },
        IndexedMedia {
            id: "v5".into(),
            media_kind: MediaKind::Video,
            duration_ms: 36_000,
            crop: [0; 4],
            frames: v5_frames,
        },
    ];

    // Add 8 unrelated videos sharing exact + near-duplicate stop-frames at t=0..6s (above stop_video_limit=6).
    let near_stop_hash = random_hash(&mut rng);
    for k in 0..8usize {
        let mut frames = Vec::new();
        for t in 0..2u32 {
            frames.push(make_frame(t * 200, stop_hash));
        }
        frames.push(make_frame(400, flip_n_bits(near_stop_hash, 2, &mut rng)));
        for t in 3..12u32 {
            frames.push(make_frame(t * 200, random_hash(&mut rng)));
        }
        videos.push(IndexedMedia {
            id: format!("stop-{k}"),
            media_kind: MediaKind::Video,
            duration_ms: 24_000,
            crop: [0; 4],
            frames,
        });
    }

    let cfg = MihConfig {
        stop_video_limit: Some(6),
    };
    let full_mih = MihIndex::build(&videos, &cfg);
    let expected = full_mih.find_all_matches(&videos);
    assert!(
        expected.iter().any(|m| m.tier == SimilarityTier::Exact),
        "corpus must exercise Exact"
    );
    assert!(
        expected
            .iter()
            .any(|m| m.tier == SimilarityTier::HighSimilar && m.flipped),
        "corpus must exercise flipped HighSimilar"
    );
    assert!(
        expected
            .iter()
            .any(|m| m.tier == SimilarityTier::ClipOverlap),
        "corpus must exercise ClipOverlap"
    );
    assert!(
        expected.iter().any(|m| m.tier == SimilarityTier::EditMatch),
        "corpus must exercise EditMatch"
    );
    assert!(
        expected
            .iter()
            .all(|m| !m.id_a.starts_with("stop-") && !m.id_b.starts_with("stop-")),
        "stop-frame videos must remain suppressed"
    );

    // 1. Disjoint interleaved partitions over the full index must equal `find_all_matches` identically.
    let evens: Vec<usize> = (0..videos.len()).filter(|i| i % 2 == 0).collect();
    let odds: Vec<usize> = (0..videos.len()).filter(|i| i % 2 == 1).collect();
    let mut merged_partition: BTreeMap<(usize, usize), PairMatch> = BTreeMap::new();
    for m in full_mih.find_matches_for_indices(&videos, &evens) {
        merged_partition.insert((m.idx_a, m.idx_b), m);
    }
    for m in full_mih.find_matches_for_indices(&videos, &odds) {
        if let Some(prev) = merged_partition.get(&(m.idx_a, m.idx_b)) {
            assert_eq!(
                prev, &m,
                "overlapping cross-partition pair must be bit-for-bit identical"
            );
        } else {
            merged_partition.insert((m.idx_a, m.idx_b), m);
        }
    }
    let from_partitions: Vec<PairMatch> = merged_partition.into_values().collect();
    assert_eq!(
        from_partitions, expected,
        "disjoint incremental partitions must match find_all_matches identically"
    );

    // 2. Prefix-growth incremental batches (2 videos at a time) over the corpus must equal `find_all_matches`.
    let mut accumulated: BTreeMap<(usize, usize), PairMatch> = BTreeMap::new();
    let mut prev_len = 0usize;
    while prev_len < videos.len() {
        let next_len = (prev_len + 2).min(videos.len());
        let slice = &videos[..next_len];
        let query_batch: Vec<usize> = (prev_len..next_len).collect();
        let batch_mih = MihIndex::build(slice, &cfg);
        for m in batch_mih.find_matches_for_indices(slice, &query_batch) {
            accumulated.insert((m.idx_a, m.idx_b), m);
        }
        prev_len = next_len;
    }
    let from_growth: Vec<PairMatch> = accumulated.into_values().collect();
    assert_eq!(
        from_growth, expected,
        "prefix-growth incremental batches must match find_all_matches identically"
    );

    // 3. Reversed, duplicate, and out-of-bounds indices must produce identical results.
    let mut messy_queries: Vec<usize> = (0..videos.len()).rev().collect();
    messy_queries.extend([0, 2, 2, 999, 5]);
    assert_eq!(
        full_mih.find_matches_for_indices(&videos, &messy_queries),
        expected
    );

    // 4. Image corpus parity (exact, mirror-flipped, cropped, unrelated).
    let img_base = random_hash(&mut rng);
    let images = vec![
        IndexedMedia {
            id: "i0".into(),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [0; 4],
            frames: vec![make_frame(0, img_base)],
        },
        IndexedMedia {
            id: "i1".into(),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [0; 4],
            frames: vec![make_frame(0, flip_n_bits(img_base, 6, &mut rng))],
        },
        IndexedMedia {
            id: "i2".into(),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [0; 4],
            frames: vec![make_frame(
                0,
                flip_n_bits(involutive_flip_hash(img_base), 8, &mut rng),
            )],
        },
        IndexedMedia {
            id: "i3".into(),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [24, 0, 24, 0],
            frames: vec![make_frame(0, flip_n_bits(img_base, 4, &mut rng))],
        },
        IndexedMedia {
            id: "i4".into(),
            media_kind: MediaKind::Image,
            duration_ms: 0,
            crop: [0; 4],
            frames: vec![make_frame(0, random_hash(&mut rng))],
        },
    ];
    let img_mih = MihIndex::build(&images, &MihConfig::default());
    let img_expected = img_mih.find_all_matches(&images);
    let mut img_acc: BTreeMap<(usize, usize), PairMatch> = BTreeMap::new();
    for idx in 0..images.len() {
        for m in img_mih.find_matches_for_indices(&images, &[idx]) {
            img_acc.insert((m.idx_a, m.idx_b), m);
        }
    }
    assert_eq!(
        img_acc.into_values().collect::<Vec<_>>(),
        img_expected,
        "per-image single-index incremental queries must match find_all_matches identically"
    );
}

#[test]
fn v3_state_db_pair_matches_cache_handles_incremental_invalidation_pruning_and_stop_shift() {
    let mut rng = Lcg(0xCAFE_BEEF_9999);
    let make_frame = |t_hs: u32, h: PdqHash| VpdqFrame {
        t_hs,
        quality: 90,
        hash: h,
        flip_y: involutive_flip_hash(h),
    };
    let make_track = |base: &[PdqHash], bits: usize, r: &mut Lcg| -> Vec<VpdqFrame> {
        base.iter()
            .enumerate()
            .map(|(i, &h)| make_frame((i as u32) * 200, flip_n_bits(h, bits, r)))
            .collect()
    };

    let scene_a: Vec<PdqHash> = (0..16).map(|_| random_hash(&mut rng)).collect();
    let scene_b: Vec<PdqHash> = (0..16).map(|_| random_hash(&mut rng)).collect();
    let scene_c: Vec<PdqHash> = (0..16).map(|_| random_hash(&mut rng)).collect();
    let scene_d: Vec<PdqHash> = (0..16).map(|_| random_hash(&mut rng)).collect();

    let h1 = format!("{:064x}", 1u64);
    let h2 = format!("{:064x}", 2u64);
    let h3 = format!("{:064x}", 3u64);
    let h4 = format!("{:064x}", 4u64);
    let h5 = format!("{:064x}", 5u64);
    let h6 = format!("{:064x}", 6u64);
    let h7 = format!("{:064x}", 7u64);

    let mut state = StateDb::open_in_memory().unwrap();
    let mut discovered = vec![
        DiscoveredFile {
            file_item_id: "f1".into(),
            cas_hash: h1.clone(),
            file_size: 10_000,
            media_kind: MediaKind::Video,
            title: "f1.mp4".into(),
            observed_synced_version: 0,
        },
        DiscoveredFile {
            file_item_id: "f2".into(),
            cas_hash: h2.clone(),
            file_size: 8_000,
            media_kind: MediaKind::Video,
            title: "f2.mp4".into(),
            observed_synced_version: 0,
        },
        DiscoveredFile {
            file_item_id: "f3".into(),
            cas_hash: h3.clone(),
            file_size: 12_000,
            media_kind: MediaKind::Video,
            title: "f3.mp4".into(),
            observed_synced_version: 0,
        },
        DiscoveredFile {
            file_item_id: "f4".into(),
            cas_hash: h4.clone(),
            file_size: 9_000,
            media_kind: MediaKind::Video,
            title: "f4.mp4".into(),
            observed_synced_version: 0,
        },
        DiscoveredFile {
            file_item_id: "f5".into(),
            cas_hash: h5.clone(),
            file_size: 7_000,
            media_kind: MediaKind::Video,
            title: "f5.mp4".into(),
            observed_synced_version: 0,
        },
        DiscoveredFile {
            file_item_id: "f6".into(),
            cas_hash: h6.clone(),
            file_size: 6_000,
            media_kind: MediaKind::Video,
            title: "f6.mp4".into(),
            observed_synced_version: 0,
        },
    ];
    state
        .upsert_discovered_files(&discovered, &[MediaKind::Video])
        .unwrap();

    // Pair (h1, h2) on scene_a; pair (h3, h4) on scene_b; h5 on scene_c; h6 on scene_d.
    let tracks = [
        (&h1, make_track(&scene_a, 0, &mut rng)),
        (&h2, make_track(&scene_a, 3, &mut rng)),
        (&h3, make_track(&scene_b, 0, &mut rng)),
        (&h4, make_track(&scene_b, 4, &mut rng)),
        (&h5, make_track(&scene_c, 0, &mut rng)),
        (&h6, make_track(&scene_d, 0, &mut rng)),
    ];
    for (idx, (hash, frames)) in tracks.iter().enumerate() {
        let analyzed =
            make_analyzed_video_stub(idx as u64, frames.clone(), 32_000, 8500, 1080, [0; 4]);
        state.record_cas_success(hash, &analyzed).unwrap();
    }

    let cfg = MihConfig::default();

    // 1. Bootstrap pass: full rebuild over all 6 CAS objects.
    let (m1, s1) = update_pair_matches_for_kind(&mut state, MediaKind::Video, &cfg).unwrap();
    assert!(s1.full_rebuild);
    assert_eq!(s1.indexed_cas, 6);
    assert_eq!(s1.queried_cas, 6);
    assert_eq!(m1.len(), 2);

    // 2. Immediate re-run with no corpus changes: pure cache hit (0 queries, 0 pruned).
    let (m2, s2) = update_pair_matches_for_kind(&mut state, MediaKind::Video, &cfg).unwrap();
    assert!(!s2.full_rebuild);
    assert_eq!(s2.queried_cas, 0);
    assert_eq!(s2.pruned_cas, 0);
    assert_eq!(m2, m1);

    // 3. Add 1 new video `h7` matching `scene_a`: incremental query of ONLY 1 CAS!
    discovered.push(DiscoveredFile {
        file_item_id: "f7".into(),
        cas_hash: h7.clone(),
        file_size: 5_000,
        media_kind: MediaKind::Video,
        title: "f7.mp4".into(),
        observed_synced_version: 0,
    });
    state
        .upsert_discovered_files(&discovered, &[MediaKind::Video])
        .unwrap();
    let analyzed_7 = make_analyzed_video_stub(
        7,
        make_track(&scene_a, 5, &mut rng),
        32_000,
        7200,
        720,
        [0; 4],
    );
    state.record_cas_success(&h7, &analyzed_7).unwrap();

    let (m3, s3) = update_pair_matches_for_kind(&mut state, MediaKind::Video, &cfg).unwrap();
    assert!(!s3.full_rebuild, "1/7 new CAS must use incremental query");
    assert_eq!(s3.indexed_cas, 7);
    assert_eq!(s3.queried_cas, 1);
    assert_eq!(s3.pruned_cas, 0);

    // Cross-check against fresh full `find_all_matches`.
    let full_indexed = state.load_indexed_media(Some(MediaKind::Video)).unwrap();
    let expected_3 = MihIndex::build(&full_indexed, &cfg).find_all_matches(&full_indexed);
    assert_eq!(m3, expected_3);
    assert_eq!(m3.len(), 4); // (h1,h2), (h1,h7), (h2,h7), (h3,h4)

    // 4. Re-analyze `h2` with `scene_c` (changes `analysis_digest`): invalidates old (h1,h2)/(h2,h7)
    //    and incrementally inserts (h2,h5)!
    let analyzed_2_new = make_analyzed_video_stub(
        20,
        make_track(&scene_c, 2, &mut rng),
        32_000,
        8400,
        1080,
        [0; 4],
    );
    state.record_cas_success(&h2, &analyzed_2_new).unwrap();
    let (m4, s4) = update_pair_matches_for_kind(&mut state, MediaKind::Video, &cfg).unwrap();
    assert!(!s4.full_rebuild);
    assert_eq!(s4.queried_cas, 1);
    assert_eq!(s4.pruned_cas, 0); // already invalidated eagerly inside `record_cas_success`
    let full_indexed_4 = state.load_indexed_media(Some(MediaKind::Video)).unwrap();
    let expected_4 = MihIndex::build(&full_indexed_4, &cfg).find_all_matches(&full_indexed_4);
    assert_eq!(m4, expected_4);
    assert!(m4.iter().any(|m| m.id_a == h2 && m.id_b == h5));
    assert!(!m4.iter().any(|m| m.id_a == h1 && m.id_b == h2));

    // 5. Remove `f4` (`h4`) from discovery: prunes `(h3, h4)` without re-querying anything.
    discovered.retain(|f| f.cas_hash != h4);
    state
        .upsert_discovered_files(&discovered, &[MediaKind::Video])
        .unwrap();
    let (m5, s5) = update_pair_matches_for_kind(&mut state, MediaKind::Video, &cfg).unwrap();
    assert!(!s5.full_rebuild);
    assert_eq!(s5.queried_cas, 0);
    assert_eq!(s5.pruned_cas, 1);
    assert!(!m5.iter().any(|m| m.id_a == h4 || m.id_b == h4));
    let full_indexed_5 = state.load_indexed_media(Some(MediaKind::Video)).unwrap();
    let expected_5 = MihIndex::build(&full_indexed_5, &cfg).find_all_matches(&full_indexed_5);
    assert_eq!(m5, expected_5);

    // 6. Material `stop_video_limit` shift (50 -> 60) triggers full rebuild cleanly.
    let shifted_cfg = MihConfig {
        stop_video_limit: Some(60),
    };
    let (m6, s6) =
        update_pair_matches_for_kind(&mut state, MediaKind::Video, &shifted_cfg).unwrap();
    assert!(
        s6.full_rebuild,
        "material stop_video_limit shift must trigger full rebuild"
    );
    assert_eq!(s6.queried_cas, 6);
    assert_eq!(m6, expected_5);
}

#[test]
fn state_db_refuses_unversioned_and_unknown_formats_without_migration() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("old.sqlite");
    let old = sea_query::Table::create()
        .table("clusters")
        .col(
            sea_query::ColumnDef::new("cluster_num")
                .integer()
                .primary_key(),
        )
        .to_string(sea_query::SqliteQueryBuilder);
    for version in [0, 2, 3, 99] {
        let conn = rusqlite::Connection::open(&path).unwrap();
        if version == 0 {
            conn.execute(&old, []).unwrap();
        }
        conn.pragma_update(None, "user_version", version).unwrap();
        drop(conn);
        assert!(matches!(
            StateDb::open(&path),
            Err(StateError::InvalidData(_))
        ));
        let conn = rusqlite::Connection::open(&path).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            version
        );
        assert!(!conn.table_exists(None, "pair_cache_cas").unwrap());
        assert!(
            !conn
                .column_exists(None, "clusters", "reclaimable_bytes")
                .unwrap()
        );
    }
}

#[test]
fn state_db_reopens_current_clusters_and_retains_sync_state() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("current.sqlite");
    let mut state = StateDb::open(&db_path).unwrap();
    const MIB: u64 = 1024 * 1024;
    let v3_cluster = ComputedCluster {
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Video,
        signature: "v3-sig".into(),
        reclaimable_bytes: 600 * MIB,
        savings_band: SIM_SAVINGS_500MB_2GB.into(),
        ignore_signature: sim_ignore_signature("01-exact", ["a".repeat(64), "b".repeat(64)]),
        members: vec![
            RankedClusterMember {
                file_item_id: "f1".into(),
                rank: 1,
                clarity_score: 9000,
                clarity_grade: "S".into(),
                effective_resolution: 1080,
                similarity_bps: 10_000,
                overlap_ms: Some(60_000),
                match_note: None,
            },
            RankedClusterMember {
                file_item_id: "f2".into(),
                rank: 2,
                clarity_score: 7500,
                clarity_grade: "B".into(),
                effective_resolution: 720,
                similarity_bps: 9600,
                overlap_ms: Some(60_000),
                match_note: None,
            },
        ],
    };
    let stats = state
        .reconcile_clusters(&[v3_cluster], &[MediaKind::Video], true)
        .unwrap();
    assert_eq!(stats.marked_dirty, 1);
    assert_eq!(stats.created, 1);
    drop(state);
    let mut state = StateDb::open(&db_path).unwrap();
    let dirty = state.list_dirty_clusters().unwrap();
    assert_eq!(dirty.len(), 1);
    assert_eq!(dirty[0].cluster_key, "G00001");
    assert_eq!(dirty[0].members.len(), 2);
    state
        .mark_cluster_synced(1, Some("cluster-id"), Some(&dirty[0].desired_digest))
        .unwrap();
    drop(state);
    let state = StateDb::open(&db_path).unwrap();
    assert!(state.list_dirty_clusters().unwrap().is_empty());
    assert_eq!(
        state.list_active_clusters().unwrap()[0]
            .crdt_item_id
            .as_deref(),
        Some("cluster-id")
    );
    assert_eq!(dirty[0].reclaimable_bytes, 600 * MIB);
    assert_eq!(dirty[0].savings_band, SIM_SAVINGS_500MB_2GB);
}

#[tokio::test]
async fn v3_crdt_similarity_ignore_dissolves_and_suppresses_cluster_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Two perceptually identical PNGs with distinct BLAKE3 hashes (`h1 != h2`)
    // PLUS a second file referencing `h1` (byte-identical copy -> must NOT become a 3rd member!).
    let w = 128usize;
    let h = 128usize;
    let mut img_a = vec![0u8; w * h];
    for y in 0..h {
        let fy = y as f64 / h as f64;
        for x in 0..w {
            let fx = x as f64 / w as f64;
            let v =
                128.0 + 70.0 * (fx * 9.0 + fy * 5.0).sin() + 35.0 * (fx * 15.0 - fy * 11.0).cos();
            img_a[y * w + x] = v.round().clamp(10.0, 245.0) as u8;
        }
    }
    let mut img_b = img_a.clone();
    img_b[0] = img_b[0].saturating_add(1);
    let path_a = tmp.path().join("scene_a.png");
    let path_b = tmp.path().join("scene_b.png");
    image::GrayImage::from_raw(w as u32, h as u32, img_a)
        .unwrap()
        .save(&path_a)
        .unwrap();
    image::GrayImage::from_raw(w as u32, h as u32, img_b)
        .unwrap()
        .save(&path_b)
        .unwrap();

    let (h1, s1) = write_cas_object(&cas_root, &path_a);
    let (h2, s2) = write_cas_object(&cas_root, &path_b);
    assert_ne!(h1, h2);

    let db_url = format!("sqlite:{}", tmp.path().join("ignore_weft.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "ignore-e2e");
    library.catalog().initialize().await.unwrap();

    let mut muts = Vec::new();
    push_represented_file(
        &mut muts,
        "f1a",
        "a_copy1.png",
        &h1,
        s1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut muts,
        "f1b",
        "a_copy2.png",
        &h1,
        s1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut muts,
        "f2",
        "b_variant.png",
        &h2,
        s2,
        "image",
        "image/png",
    );
    library
        .apply("seed-ignore-e2e".into(), None, muts)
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
    let mut state = StateDb::open(&tmp.path().join("state.sqlite")).unwrap();

    // Run 1: forms G00001 with 2 canonical members (1 per distinct CAS hash) and v3 properties.
    run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty(),
        "SchemaSet v3 must produce zero schema issues"
    );

    let active_1 = state.active_cluster_map().unwrap();
    assert_eq!(active_1.len(), 1);
    assert_eq!(
        active_1["G00001"].1.len(),
        2,
        "must emit exactly 1 canonical representative per unique CasGroup, not 3"
    );

    let g1_page = library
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
    assert_eq!(g1_page.entries.len(), 1);
    let g1_item = library
        .get(g1_page.entries[0].item.id.clone())
        .await
        .unwrap();
    assert_eq!(
        g1_item.properties[SIM_SAVINGS_BAND].as_str(),
        Some(SIM_SAVINGS_UNDER_50MB)
    );
    let reclaimable = g1_item.properties[SIM_RECLAIMABLE_BYTES]
        .as_i64()
        .expect("reclaimable_bytes must be written on cluster");
    assert!(
        reclaimable == s1 as i64 || reclaimable == s2 as i64,
        "reclaimable_bytes must equal non-winning CasGroup size, got {reclaimable} (s1={s1}, s2={s2})"
    );

    // Write a CRDT `trove:similarity_ignore` marker for this cluster's `(tier, unique CAS hashes)`.
    let expected_sig = sim_ignore_signature("01-exact", [&h1, &h2]);
    let ext = ExternalId {
        namespace: SIMILARITY_IGNORE_NAMESPACE.into(),
        value: expected_sig.clone(),
    };
    let mut ignore_props = ItemProperties::new();
    ignore_props.insert(EXTERNAL_ID_PROPERTY.into(), ext.key().unwrap().into());
    ignore_props.insert(SIM_IGNORE_SIGNATURE.into(), expected_sig.clone().into());
    ignore_props.insert(SIM_TIER.into(), "01-exact".into());
    ignore_props.insert(SIM_IGNORED_AT_MS.into(), 1_700_000_000_000i64.into());
    let ignore_res = library
        .apply(
            "create-ignore-marker".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "ign-1".into(),
                kind: ItemContentKind::Metadata,
                types: vec![CATALOG_TYPE.into(), SIMILARITY_IGNORE_TYPE.into()],
                title: expected_sig.clone(),
                properties: ignore_props,
                file: None,
            }],
        )
        .await
        .unwrap();
    let ignore_item_id = ignore_res.created_items["ign-1"].clone();

    let loaded_ignores = load_ignored_signatures(&library).await.unwrap();
    assert!(loaded_ignores.contains(&expected_sig));

    // Run 2: Phase 0 MUST dissolve `G00001` and delete it from CRDT!
    let report2 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(report2.phase0_clusters_flushed, 1);
    assert!(state.active_cluster_map().unwrap().is_empty());
    let crdt_after = library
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
        crdt_after.entries.is_empty(),
        "ignored cluster must be deleted from CRDT"
    );

    // Run 3: cluster remains suppressed with zero writes.
    let report3 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(report3.lane2_clusters_flushed, 0);
    assert!(state.active_cluster_map().unwrap().is_empty());

    // Delete the ignore marker -> Run 4 cleanly reforms the cluster under a fresh monotonic key `G00002`!
    library
        .apply(
            "delete-ignore-marker".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(ignore_item_id),
            }],
        )
        .await
        .unwrap();
    run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    let active_4 = state.active_cluster_map().unwrap();
    assert_eq!(active_4.len(), 1);
    assert!(active_4.contains_key("G00002"));
    assert_eq!(active_4["G00002"].1.len(), 2);
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(state);
    drop(library);
    owner.close().await.unwrap();
}

#[test]
fn v3_reclaimable_bytes_and_savings_bands_across_all_four_tiers() {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    let cas = |n: u64| format!("{n:064x}");
    let item = |id: &str, h: &str, size: u64, dur: u64, clarity: i64, res: i64| ClusterInputItem {
        file_item_id: id.into(),
        cas_hash: h.into(),
        media_kind: MediaKind::Video,
        file_size: size,
        duration_ms: dur,
        clarity_score: clarity,
        clarity_grade: clarity_grade(clarity).into(),
        clarity_flags: 0,
        effective_resolution: res,
        bitrate_bps: 4_000_000,
    };

    // Tier 1 (Exact): 3 distinct CAS (winner 1.5GiB + 1.2GiB + 1.1GiB -> reclaimable 2.3GiB => `01-2GB+`),
    // plus an extra byte-identical copy of the 1.2GiB CAS that must NOT inflate reclaimable_bytes or member count!
    let (e1, e2, e3) = (cas(1), cas(2), cas(3));
    // Tier 2 (HighSimilar): 2 distinct CAS (winner 900MiB + 650MiB -> reclaimable 650MiB => `02-500MB-2GB`).
    let (h1, h2) = (cas(4), cas(5));
    // Tier 3 (ClipOverlap): 2 distinct CAS (hub 1GiB + clip 250MiB -> reclaimable 250MiB => `03-200MB-500MB`).
    let (c1, c2) = (cas(6), cas(7));
    // Tier 4 (EditMatch): 2 distinct CAS (winner 300MiB + 90MiB -> reclaimable 90MiB => `04-50MB-200MB`).
    let (d1, d2) = (cas(8), cas(9));
    // Standalone byte-identical single-CAS group (3 files sharing `cas(10)`): MUST produce ZERO clusters!
    let solo = cas(10);

    let inputs = vec![
        item("e1-best", &e1, 1500 * MIB, 120_000, 9200, 1080),
        item("e2-a", &e2, 1200 * MIB, 120_000, 8100, 1080),
        item("e2-b-dup", &e2, 1200 * MIB, 120_000, 8100, 1080),
        item("e3-a", &e3, 1100 * MIB, 120_000, 7000, 720),
        item("h1-a", &h1, 900 * MIB, 90_000, 8800, 1080),
        item("h2-a", &h2, 650 * MIB, 90_000, 7200, 720),
        item("c1-hub", &c1, GIB, 600_000, 8900, 1080),
        item("c2-clip", &c2, 250 * MIB, 60_000, 8600, 1080),
        item("d1-a", &d1, 300 * MIB, 180_000, 8400, 1080),
        item("d2-a", &d2, 90 * MIB, 120_000, 7600, 720),
        item("solo-1", &solo, 500 * MIB, 60_000, 9000, 1080),
        item("solo-2", &solo, 500 * MIB, 60_000, 9000, 1080),
        item("solo-3", &solo, 500 * MIB, 60_000, 9000, 1080),
    ];

    let mk_pair =
        |id_a: &str, id_b: &str, tier: SimilarityTier, sim: i64, note: Option<&str>| PairMatch {
            idx_a: 0,
            idx_b: 1,
            id_a: id_a.into(),
            id_b: id_b.into(),
            tier,
            media_kind: MediaKind::Video,
            similarity_bps: sim,
            overlap_ms: Some(60_000),
            match_note: note.map(String::from),
            a_is_longer_hub: true,
            flipped: false,
            mean_hamming_x10: 40,
        };

    let pairs = vec![
        mk_pair(&e1, &e2, SimilarityTier::Exact, 9800, None),
        mk_pair(&e1, &e3, SimilarityTier::Exact, 9600, None),
        mk_pair(&e2, &e3, SimilarityTier::Exact, 9500, None),
        mk_pair(&h1, &h2, SimilarityTier::HighSimilar, 9100, Some("FLIP")),
        mk_pair(
            &c1,
            &c2,
            SimilarityTier::ClipOverlap,
            8900,
            Some("CLIP@01m15s"),
        ),
        mk_pair(&d1, &d2, SimilarityTier::EditMatch, 8200, Some("EDITx2")),
    ];

    let clusters = build_clusters(&inputs, &pairs);
    assert_eq!(
        clusters.len(),
        4,
        "expected 1 cluster per tier and 0 for solo single-CAS"
    );

    let by_tier: HashMap<SimilarityTier, &ComputedCluster> =
        clusters.iter().map(|c| (c.tier, c)).collect();

    let exact = by_tier[&SimilarityTier::Exact];
    assert_eq!(
        exact.members.len(),
        3,
        "must emit 1 canonical rep per CasGroup (not 4)"
    );
    assert_eq!(exact.members[0].file_item_id, "e1-best");
    assert_eq!(exact.reclaimable_bytes, 2300 * MIB);
    assert_eq!(exact.savings_band, SIM_SAVINGS_2GB_PLUS);
    assert_eq!(
        exact.ignore_signature,
        sim_ignore_signature("01-exact", [&e1, &e2, &e3])
    );

    let high = by_tier[&SimilarityTier::HighSimilar];
    assert_eq!(high.members.len(), 2);
    assert_eq!(high.reclaimable_bytes, 650 * MIB);
    assert_eq!(high.savings_band, SIM_SAVINGS_500MB_2GB);
    assert_eq!(
        high.ignore_signature,
        sim_ignore_signature("02-high-similar", [&h1, &h2])
    );

    let clip = by_tier[&SimilarityTier::ClipOverlap];
    assert_eq!(clip.members.len(), 2);
    assert_eq!(
        clip.members[0].file_item_id, "c1-hub",
        "longer hub must be rank #1"
    );
    assert_eq!(clip.reclaimable_bytes, 250 * MIB);
    assert_eq!(clip.savings_band, SIM_SAVINGS_200MB_500MB);
    assert_eq!(
        clip.ignore_signature,
        sim_ignore_signature("03-clip-overlap", [&c1, &c2])
    );

    let edit = by_tier[&SimilarityTier::EditMatch];
    assert_eq!(edit.members.len(), 2);
    assert_eq!(edit.reclaimable_bytes, 90 * MIB);
    assert_eq!(edit.savings_band, SIM_SAVINGS_50MB_200MB);
    assert_eq!(
        edit.ignore_signature,
        sim_ignore_signature("04-edit-match", [&d1, &d2])
    );
}

/// P1 regression: when an already-synced active cluster (`dirty = 0` in SQLite) is
/// externally deleted (`ItemMutation::Delete`, with or without unlinking member edges,
/// e.g. `Canonicalize` -> `Undo`) or partially modified in CRDT while its files remain
/// alive, the next `run_analysis_cycle` detects the CRDT drift, restores the tombstoned
/// CRDT item (`alive == true`), and repairs all cluster properties and member edges
/// without duplicating edges or colliding with prior command receipts.
#[tokio::test]
async fn v3_crdt_drift_restores_externally_tombstoned_and_unlinked_clusters() {
    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    let w = 128usize;
    let h = 128usize;
    let mut img_a = vec![0u8; w * h];
    for y in 0..h {
        let fy = y as f64 / h as f64;
        for x in 0..w {
            let fx = x as f64 / w as f64;
            let v =
                128.0 + 65.0 * (fx * 7.0 + fy * 11.0).sin() + 40.0 * (fx * 13.0 - fy * 5.0).cos();
            img_a[y * w + x] = v.round().clamp(10.0, 245.0) as u8;
        }
    }
    let mut img_b = img_a.clone();
    img_b[0] = img_b[0].saturating_add(1);
    let path_a = tmp.path().join("drift_a.png");
    let path_b = tmp.path().join("drift_b.png");
    image::GrayImage::from_raw(w as u32, h as u32, img_a)
        .unwrap()
        .save(&path_a)
        .unwrap();
    image::GrayImage::from_raw(w as u32, h as u32, img_b)
        .unwrap()
        .save(&path_b)
        .unwrap();
    let (h1, s1) = write_cas_object(&cas_root, &path_a);
    let (h2, s2) = write_cas_object(&cas_root, &path_b);
    assert_ne!(h1, h2);

    let db_url = format!("sqlite:{}", tmp.path().join("drift_weft.sqlite").display());
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "drift-recovery");
    library.catalog().initialize().await.unwrap();

    let mut seed = Vec::new();
    push_represented_file(&mut seed, "df1", "a.png", &h1, s1, "image", "image/png");
    push_represented_file(&mut seed, "df2", "b.png", &h2, s2, "image", "image/png");
    library
        .apply("seed-drift-files".into(), None, seed)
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
    let mut state = StateDb::open(&tmp.path().join("drift_state.sqlite")).unwrap();

    // Helper to query live `trove:similarity_member` edges for `cluster_id`.
    async fn live_member_edges(
        library: &Library,
        cluster_id: &str,
    ) -> Vec<trove_core::library::ItemEdge> {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: cluster_id.into(),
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
        page.entries
            .into_iter()
            .filter_map(|e| e.edge)
            .filter(|edge| edge.alive)
            .collect()
    }

    // Cycle 1: creates G00001 with 2 member edges and marks SQLite clean (`dirty = 0`).
    run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    let active = state.list_active_clusters().unwrap();
    assert_eq!(active.len(), 1);
    assert!(!active[0].dirty);
    let cluster_id = active[0].crdt_item_id.clone().unwrap();
    let expected_members: BTreeSet<String> = active[0]
        .members
        .iter()
        .map(|m| m.file_item_id.clone())
        .collect();
    let expected_reclaimable = active[0].reclaimable_bytes as i64;
    assert_eq!(expected_members.len(), 2);

    // 1. Simulate external Canonicalize -> Undo: unlink all member edges AND Delete the cluster
    //    item in CRDT while leaving both media files alive and SQLite `dirty = 0`.
    let initial_edges = live_member_edges(&library, &cluster_id).await;
    assert_eq!(initial_edges.len(), 2);
    let mut external_dissolve = Vec::new();
    for edge in &initial_edges {
        external_dissolve.push(ItemMutation::Unlink {
            edge_id: edge.id.clone(),
        });
    }
    external_dissolve.push(ItemMutation::Delete {
        item: ItemRef::Id(cluster_id.clone()),
    });
    library
        .apply("external-dissolve-cluster".into(), None, external_dissolve)
        .await
        .unwrap();
    assert!(
        !library.get(cluster_id.clone()).await.unwrap().summary.alive,
        "cluster must be tombstoned before recovery cycle"
    );

    // Cycle 2: detects CRDT tombstone, restores `alive == true`, and re-links all 2 edges!
    let r2 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r2.phase0_clusters_flushed, 1);
    let restored_item = library.get(cluster_id.clone()).await.unwrap();
    assert!(
        restored_item.summary.alive,
        "externally tombstoned CRDT cluster must be restored to alive=true"
    );
    assert_eq!(
        restored_item.properties[SIM_CLUSTER_KEY].as_str(),
        Some("G00001")
    );
    assert_eq!(restored_item.properties[SIM_CLUSTER_NUM].as_i64(), Some(1));
    assert_eq!(
        restored_item.properties[SIM_SAVINGS_BAND].as_str(),
        Some(SIM_SAVINGS_UNDER_50MB)
    );
    assert_eq!(
        restored_item.properties[SIM_RECLAIMABLE_BYTES].as_i64(),
        Some(expected_reclaimable)
    );
    assert_eq!(restored_item.properties[SIM_MEMBER_COUNT].as_i64(), Some(2));
    let recovered_edges = live_member_edges(&library, &cluster_id).await;
    assert_eq!(recovered_edges.len(), 2);
    let recovered_children: BTreeSet<String> =
        recovered_edges.iter().map(|e| e.child.clone()).collect();
    assert_eq!(recovered_children, expected_members);

    // 2. Repeated external Delete WITHOUT unlinking edges: proves `sync_revision` advances
    //    (no command_id replay) and restoring does NOT create duplicate member edges.
    library
        .apply(
            "external-delete-only-second-time".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(cluster_id.clone()),
            }],
        )
        .await
        .unwrap();
    assert!(!library.get(cluster_id.clone()).await.unwrap().summary.alive);

    let r3 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r3.phase0_clusters_flushed, 1);
    assert!(
        library.get(cluster_id.clone()).await.unwrap().summary.alive,
        "repeated external delete must restore again with fresh sync_revision"
    );
    let edges_after_delete_only = live_member_edges(&library, &cluster_id).await;
    assert_eq!(
        edges_after_delete_only.len(),
        2,
        "restoring a delete-only tombstone must never duplicate member edges"
    );

    // 3. External partial drift while alive: unlink 1 member edge AND corrupt `savings_band`.
    library
        .apply(
            "external-partial-drift".into(),
            None,
            vec![
                ItemMutation::Unlink {
                    edge_id: edges_after_delete_only[0].id.clone(),
                },
                ItemMutation::EditProperties {
                    item: ItemRef::Id(cluster_id.clone()),
                    mutations: vec![weft_core::items::ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_SAVINGS_BAND.into(),
                        value: weft_core::items::ItemPropertyValue::Json(
                            SIM_SAVINGS_2GB_PLUS.into(),
                        ),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(live_member_edges(&library, &cluster_id).await.len(), 1);

    let r4 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r4.phase0_clusters_flushed, 1);
    let repaired_item = library.get(cluster_id.clone()).await.unwrap();
    assert!(repaired_item.summary.alive);
    assert_eq!(
        repaired_item.properties[SIM_SAVINGS_BAND].as_str(),
        Some(SIM_SAVINGS_UNDER_50MB)
    );
    let repaired_edges = live_member_edges(&library, &cluster_id).await;
    assert_eq!(repaired_edges.len(), 2);
    let repaired_children: BTreeSet<String> =
        repaired_edges.iter().map(|e| e.child.clone()).collect();
    assert_eq!(repaired_children, expected_members);

    // 4. Steady-state follow-up cycle performs ZERO CRDT writes and leaves zero schema issues.
    let ver_before = library.state().await.unwrap().applied_version;
    let r5 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert_eq!(r5.phase0_clusters_flushed, 0);
    assert_eq!(r5.lane2_clusters_flushed, 0);
    assert_eq!(library.state().await.unwrap().applied_version, ver_before);

    // 5. Delayed Undo across an intervening analyzer cycle:
    //    (a) Day 1 Canonicalize hides/unlinks one member's representation edge and deletes C1 (G00001).
    let losing_file_id = expected_members.iter().next().unwrap().clone();
    let f2_parents = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: losing_file_id.clone(),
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
    assert_eq!(f2_parents.entries.len(), 1);
    let f2_rep_edge_id = f2_parents.entries[0].edge.as_ref().unwrap().id.clone();
    let edges_before_day1 = live_member_edges(&library, &cluster_id).await;
    let mut day1_muts: Vec<ItemMutation> = vec![ItemMutation::Unlink {
        edge_id: f2_rep_edge_id.clone(),
    }];
    for e in &edges_before_day1 {
        day1_muts.push(ItemMutation::Unlink {
            edge_id: e.id.clone(),
        });
    }
    day1_muts.push(ItemMutation::Delete {
        item: ItemRef::Id(cluster_id.clone()),
    });
    library
        .apply("delayed-undo-day1-dissolve".into(), None, day1_muts)
        .await
        .unwrap();

    //    (b) Intervening analyzer cycle sees f2 unrepresented -> marks G00001 active=0, dirty=0 in SQLite.
    let _r6 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    assert!(state.active_cluster_map().unwrap().is_empty());

    //    (c) Day 2 delayed Undo restores f2's representation edge AND restores C1 (G00001) + edges in CRDT.
    let mut day2_restore_muts = vec![
        ItemMutation::RestoreEdge {
            edge_id: f2_rep_edge_id,
        },
        ItemMutation::Restore {
            item: ItemRef::Id(cluster_id.clone()),
        },
    ];
    for e in &edges_before_day1 {
        day2_restore_muts.push(ItemMutation::RestoreEdge {
            edge_id: e.id.clone(),
        });
    }
    library
        .apply("delayed-undo-day2-restore".into(), None, day2_restore_muts)
        .await
        .unwrap();

    //    (d) Next analyzer cycle MUST reactivate & reuse G00001 (C1) with ZERO duplicate G00002 in CRDT!
    let _r7 = run_analysis_cycle(&library, &mut state, &cfg, &mut rx)
        .await
        .unwrap();
    let active_after_delayed_undo = state.active_cluster_map().unwrap();
    assert_eq!(
        active_after_delayed_undo.len(),
        1,
        "delayed undo must reuse G00001 rather than creating a duplicate cluster"
    );
    assert!(
        active_after_delayed_undo.contains_key("G00001"),
        "reused cluster key must remain G00001, got {active_after_delayed_undo:?}"
    );
    let crdt_alive_after = library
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
            32,
        )
        .await
        .unwrap();
    let alive_ids: Vec<String> = crdt_alive_after
        .entries
        .iter()
        .filter(|e| e.item.alive)
        .map(|e| e.item.id.clone())
        .collect();
    assert_eq!(
        alive_ids,
        vec![cluster_id.clone()],
        "CRDT must contain ONLY the original G00001 cluster item with zero orphaned duplicates"
    );

    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(state);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn v3_flush_lane2_batches_dissolutions_and_active_updates() {
    use trove_media_analysis::sync::{AdaptivePacer, flush_lane2_clusters};

    let tmp = tempfile::tempdir().unwrap();
    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("batched_weft.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let library = Library::local(owner.clone(), "batched-lane2-ws");
    library.catalog().initialize().await.unwrap();
    let mut state = StateDb::open(&tmp.path().join("batched_state.sqlite")).unwrap();

    // Seed 24 files (12 pairs) in CRDT.
    let mut seed = Vec::new();
    for i in 0..24usize {
        let hash = format!("{:064x}", i + 1);
        push_represented_file(
            &mut seed,
            &format!("bf{i}"),
            &format!("vid_{i}.mp4"),
            &hash,
            10_000_000,
            "video",
            "video/mp4",
        );
    }
    let created = library
        .apply("seed-batched-files".into(), None, seed)
        .await
        .unwrap();
    let file_ids: Vec<String> = (0..24)
        .map(|i| created.created_items[&format!("bf{i}")].clone())
        .collect();

    let mk_cluster = |idx: usize, reclaimable: u64, band: &str| {
        let ids = [file_ids[idx * 2].as_str(), file_ids[idx * 2 + 1].as_str()];
        ComputedCluster {
            tier: SimilarityTier::Exact,
            media_kind: MediaKind::Video,
            signature: trove_media_analysis::cluster::compute_cluster_signature(
                SimilarityTier::Exact,
                MediaKind::Video,
                ids.iter().copied(),
            ),
            reclaimable_bytes: reclaimable,
            savings_band: band.into(),
            ignore_signature: sim_ignore_signature(
                SimilarityTier::Exact.as_str(),
                ids.iter().copied(),
            ),
            members: ids
                .iter()
                .enumerate()
                .map(|(m_i, id)| RankedClusterMember {
                    file_item_id: (*id).into(),
                    rank: (m_i + 1) as i64,
                    clarity_score: 8000 - (m_i as i64 * 500),
                    clarity_grade: "A".into(),
                    effective_resolution: 1080,
                    similarity_bps: 10_000,
                    overlap_ms: None,
                    match_note: None,
                })
                .collect(),
        }
    };

    // 1. Create all 12 clusters in CRDT.
    let initial: Vec<ComputedCluster> = (0..12)
        .map(|i| mk_cluster(i, 10_000_000, SIM_SAVINGS_UNDER_50MB))
        .collect();
    state
        .reconcile_clusters(&initial, &[MediaKind::Video], true)
        .unwrap();
    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);
    let flushed_create = flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
        .await
        .unwrap();
    assert_eq!(flushed_create, 12);
    let active_after_create = state.list_active_clusters().unwrap();
    assert_eq!(active_after_create.len(), 12);
    let crdt_ids: Vec<String> = active_after_create
        .iter()
        .map(|c| c.crdt_item_id.clone().unwrap())
        .collect();

    // 2. Keep 2 clusters with updated savings_band (2GB+) and dissolve the remaining 10.
    let updated = vec![
        mk_cluster(0, 3_000_000_000, SIM_SAVINGS_2GB_PLUS),
        mk_cluster(1, 2_500_000_000, SIM_SAVINGS_2GB_PLUS),
    ];
    let stats = state
        .reconcile_clusters(&updated, &[MediaKind::Video], true)
        .unwrap();
    assert_eq!(stats.dissolved, 10);

    let head_before = library.state().await.unwrap().head;
    let flushed_wave = flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
        .await
        .unwrap();
    let head_after = library.state().await.unwrap().head;
    assert_eq!(flushed_wave, 12);
    assert!(
        head_after - head_before <= 4,
        "10 dissolutions + 2 active updates should batch-pack into <= 4 CRDT ops, took {}",
        head_after - head_before
    );
    assert!(state.list_dirty_clusters().unwrap().is_empty());

    // Verify the 2 kept clusters have updated savings_band and the 10 dissolved clusters are tombstoned.
    for id in &crdt_ids[..2] {
        let item = library.get(id.clone()).await.unwrap();
        assert!(item.summary.alive);
        assert_eq!(
            item.properties[SIM_SAVINGS_BAND].as_str(),
            Some(SIM_SAVINGS_2GB_PLUS)
        );
    }
    for id in &crdt_ids[2..] {
        let item = library.get(id.clone()).await.unwrap();
        assert!(
            !item.summary.alive,
            "dissolved cluster {id} must be tombstoned"
        );
        let edges = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: id.clone(),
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
        assert!(
            edges
                .entries
                .iter()
                .all(|e| e.edge.as_ref().is_none_or(|edge| !edge.alive)),
            "dissolved cluster {id} must have zero live member edges"
        );
    }
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(state);
    drop(library);
    owner.close().await.unwrap();
}

async fn seed_budget_videos(library: &Library, hash: &str, count: usize) -> Vec<String> {
    let mut files = Vec::new();
    for start in (0..count).step_by(20) {
        let seed = (start..(start + 20).min(count))
            .map(|i| ItemMutation::Create {
                temp_id: format!("file-{i:03}"),
                kind: ItemContentKind::File,
                types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                title: format!("input-{i}.mp4"),
                file: Some(ItemFile {
                    hash: hash.to_owned(),
                    size: 1234,
                    media_type: "video/mp4".into(),
                }),
                properties: Default::default(),
            })
            .collect();
        let result = library
            .apply(format!("seed-{start}"), None, seed)
            .await
            .unwrap();
        files.extend(result.created_items.into_values());
    }
    files
}

#[tokio::test]
async fn lane1_replacements_count_removed_paths_and_resume_after_apply() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "lane1-budget");
    library.catalog().initialize().await.unwrap();
    let hash = "a".repeat(64);
    let files: Vec<_> = seed_budget_videos(&library, &hash, 140)
        .await
        .into_iter()
        .enumerate()
        .map(|(i, file_item_id)| DiscoveredFile {
            file_item_id,
            cas_hash: hash.clone(),
            file_size: 1234,
            media_kind: MediaKind::Video,
            title: format!("input-{i}.mp4"),
            observed_synced_version: 0,
        })
        .collect();
    let mut old_paths = BTreeSet::new();
    for (i, file) in files.iter().take(8).enumerate() {
        let fields: serde_json::Map<_, _> = (0..48)
            .map(|j| {
                let field = format!("old_{i}_{j}");
                old_paths.insert(vec![MEDIA_VPDQ_SUMMARY.to_owned(), field.clone()]);
                (field, serde_json::json!(j))
            })
            .collect();
        library
            .apply(
                format!("old-{i}"),
                None,
                vec![ItemMutation::SetProperty {
                    item: ItemRef::Id(file.file_item_id.clone()),
                    key: MEDIA_VPDQ_SUMMARY.into(),
                    value: Some(fields.into()),
                }],
            )
            .await
            .unwrap();
    }
    let analysis = make_analyzed_video_stub(1, vec![], 10_000, 8500, 1080, [0; 4]);
    let pending = || {
        let mut state = StateDb::open_in_memory().unwrap();
        state
            .upsert_discovered_files(&files, &[MediaKind::Video])
            .unwrap();
        state.record_cas_success(&hash, &analysis).unwrap();
        state
    };
    let mut state = pending();
    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);
    let before = library.state().await.unwrap();
    let expected_ids: Vec<_> = state
        .list_pending_lane1_files(None)
        .unwrap()
        .into_iter()
        .map(|file| file.file_item_id)
        .collect();
    // A closed shutdown channel interrupts the pacer immediately after the first
    // durable Apply. Resume the suffix, including a second 128-ID read page.
    let (_, mut disconnected) = watch::channel(false);
    let interrupted = flush_lane1_files(
        &library,
        &mut state,
        None,
        &mut AdaptivePacer::new(60_000),
        &mut disconnected,
    )
    .await;
    assert!(matches!(interrupted, Err(SyncError::Cancelled)));
    assert_eq!(
        library.state().await.unwrap().change_head,
        before.change_head + 1
    );
    let remaining = state.list_pending_lane1_files(None).unwrap().len();
    assert!(remaining > 128 && remaining < files.len());
    assert_eq!(
        flush_lane1_files(&library, &mut state, None, &mut pacer, &mut rx)
            .await
            .unwrap(),
        remaining
    );
    assert!(state.list_pending_lane1_files(None).unwrap().is_empty());
    let after = library.state().await.unwrap();
    assert!(after.change_head > before.change_head + 1);
    let mut actual = Vec::new();
    for summary in media_summaries(&owner, &library, (&before).into()).await {
        assert!(summary.properties.contains(MEDIA_VPDQ_SUMMARY));
        for path in &summary.property_paths {
            old_paths.remove(path);
        }
        actual.extend(summary.touched_item_ids);
    }
    assert!(old_paths.is_empty());
    assert_eq!(actual, expected_ids);
    for file in &files {
        let item = library.get(file.file_item_id.clone()).await.unwrap();
        assert_eq!(
            item.properties[MEDIA_VPDQ_SUMMARY],
            serde_json::from_str::<serde_json::Value>(&analysis.vpdq_summary_json).unwrap()
        );
        assert_eq!(item.properties[MEDIA_ANALYZED_HASH], hash);
    }

    // Simulate losing the local acknowledgement after Weft committed.
    let mut replay = pending();
    assert_eq!(
        flush_lane1_files(&library, &mut replay, None, &mut pacer, &mut rx)
            .await
            .unwrap(),
        files.len()
    );
    assert!(replay.list_pending_lane1_files(None).unwrap().is_empty());
    assert_eq!(library.state().await.unwrap(), after);
    owner.close().await.unwrap();
}

fn exact_cluster(ids: &[String]) -> ComputedCluster {
    ComputedCluster {
        tier: SimilarityTier::Exact,
        media_kind: MediaKind::Video,
        signature: trove_media_analysis::cluster::compute_cluster_signature(
            SimilarityTier::Exact,
            MediaKind::Video,
            ids.iter().map(String::as_str),
        ),
        reclaimable_bytes: 1_000_000,
        savings_band: SIM_SAVINGS_UNDER_50MB.into(),
        ignore_signature: sim_ignore_signature("01-exact", ids.iter().map(String::as_str)),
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
    }
}

async fn media_summaries(
    owner: &std::sync::Arc<Owner>,
    library: &Library,
    mut from: ItemReadVersion,
) -> Vec<ItemChangeSummary> {
    let space = library.space();
    let end = ItemReadVersion::from(&library.state().await.unwrap());
    owner
        .storage(move |store| {
            Box::pin(async move {
                let mut summaries = Vec::new();
                while from.change_head < end.change_head {
                    let page = store
                        .item_change_summary_page_through(&space, &from, &end, from.change_head + 1)
                        .await
                        .unwrap()
                        .expect("each media commit must retain its summary");
                    assert_eq!(page.through.change_head, from.change_head + 1);
                    assert!(
                        serde_json::to_vec(&page.summary).unwrap().len()
                            <= MAX_CHANGE_SUMMARY_BYTES
                    );
                    assert!(
                        !page.summary.items_overflow
                            && !page.summary.edges_overflow
                            && !page.summary.sets_overflow
                    );
                    summaries.push(*page.summary);
                    from = page.through;
                }
                Ok(summaries)
            })
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn lane2_keeps_fitting_clusters_atomic_and_pages_large_memberships() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let library = Library::local(owner.clone(), "lane2-budget");
    library.catalog().initialize().await.unwrap();
    let mut state = StateDb::open_in_memory().unwrap();
    let mut pacer = AdaptivePacer::new(0);
    let (_tx, mut rx) = watch::channel(false);
    let files = seed_budget_videos(&library, &"a".repeat(64), 95).await;
    for size in [26, 95] {
        let ids = &files[..size];
        state
            .reconcile_clusters(&[exact_cluster(ids)], &[MediaKind::Video], true)
            .unwrap();
        let before = library.state().await.unwrap();
        assert_eq!(
            flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
                .await
                .unwrap(),
            1
        );
        let cluster = state
            .list_active_clusters()
            .unwrap()
            .remove(0)
            .crdt_item_id
            .unwrap();
        let changes = media_summaries(&owner, &library, (&before).into()).await;
        assert_eq!(changes.len() == 1, size == 26);
        assert!(changes[0].created_item_ids.contains(&cluster));
        let mut members = BTreeSet::new();
        for edge in changes.iter().flat_map(|s| &s.added_edges) {
            assert_eq!(edge.parent, cluster);
            assert_eq!(edge.relation, SIMILARITY_MEMBER_RELATION);
            assert!(members.insert(edge.child.clone()));
        }
        assert_eq!(members, ids.iter().cloned().collect());
        let edges = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: cluster.clone(),
                        relation: SIMILARITY_MEMBER_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                String::new(),
                128,
            )
            .await
            .unwrap();
        assert_eq!(edges.entries.len(), size);
        for edge in edges.entries {
            let rank = edge.edge.unwrap().properties[SIM_RANK].as_u64().unwrap() as usize;
            assert_eq!(edge.item.id, ids[rank - 1]);
        }
        assert_eq!(
            flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
                .await
                .unwrap(),
            0
        );
        state
            .reconcile_clusters(&[], &[MediaKind::Video], true)
            .unwrap();
        let before = library.state().await.unwrap();
        assert_eq!(
            flush_lane2_clusters(&library, &mut state, &mut pacer, &mut rx)
                .await
                .unwrap(),
            1
        );
        let changes = media_summaries(&owner, &library, (&before).into()).await;
        assert_eq!(changes.len() == 1, size == 26);
        assert!(changes.last().unwrap().touched_item_ids.contains(&cluster));
        assert!(!library.get(cluster).await.unwrap().summary.alive);
        assert!(state.list_dirty_clusters().unwrap().is_empty());
    }
    owner.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// 11. NAS Whole-Host Rolling Cutover & Analyzer Self-Upgrade Resume Tests
// ---------------------------------------------------------------------------

fn make_textured_scene_image(width: u32, height: u32, seed: usize) -> Vec<u8> {
    let w = width as usize;
    let h = height as usize;
    let mut luma = vec![0u8; w * h];
    // Keep spatial frequencies well inside PDQ's 16x16 DCT passband while varying
    // asymmetric quadrant structures per seed so distinct pairs stay far apart.
    let (fx1, fy1, fx2, fy2, rx0, rx1, ry0, ry1, tilt) = match seed % 6 {
        0 => (5.2, 2.7, 9.5, -6.3, 0.10, 0.55, 0.12, 0.62, 1.0),
        1 => (3.1, 6.4, -7.8, 4.9, 0.42, 0.88, 0.25, 0.80, -1.0),
        2 => (7.3, -3.5, 4.2, 8.1, 0.15, 0.68, 0.45, 0.90, 0.8),
        3 => (2.4, -5.8, 10.2, 3.3, 0.30, 0.78, 0.08, 0.48, -0.9),
        4 => (6.1, 5.1, -5.4, -7.2, 0.08, 0.46, 0.35, 0.85, 1.2),
        _ => (4.0, -4.6, 8.7, 6.0, 0.50, 0.92, 0.10, 0.58, -1.1),
    };
    let phase = (seed as f64) * 0.93;
    for y in 0..h {
        let fy = y as f64 / h as f64;
        for x in 0..w {
            let fx = x as f64 / w as f64;
            let region = if fx > rx0 && fx < rx1 && fy > ry0 && fy < ry1 {
                55.0 * tilt * (fx - rx0) + 28.0
            } else {
                -30.0 * tilt * (fy - 0.5)
            };
            let v = 122.0
                + 52.0 * (fx * fx1 + fy * fy1 + phase).sin()
                + 34.0 * (fx * fx2 + fy * fy2 - phase * 0.6).cos()
                + region;
            luma[y * w + x] = v.round().clamp(0.0, 255.0) as u8;
        }
    }
    luma
}

fn write_png_cas_pair(
    tmp: &Path,
    cas_root: &Path,
    name: &str,
    seed: usize,
) -> ((String, u64), (String, u64)) {
    let w = 256u32;
    let h = 192u32;
    let luma = make_textured_scene_image(w, h, seed);
    let flipped = flip_horizontal(&luma, w as usize, h as usize);
    let path_a = tmp.join(format!("{name}_a.png"));
    let path_b = tmp.join(format!("{name}_b_flip.png"));
    image::GrayImage::from_raw(w, h, luma)
        .unwrap()
        .save(&path_a)
        .unwrap();
    image::GrayImage::from_raw(w, h, flipped)
        .unwrap()
        .save(&path_b)
        .unwrap();
    (
        write_cas_object(cas_root, &path_a),
        write_cas_object(cas_root, &path_b),
    )
}

#[tokio::test]
async fn rolling_cutover_resilience_across_discovery_and_crdt_flush() {
    use std::sync::{Arc, Mutex};
    use weft_core::{
        CancellationToken, ConnectError,
        client::Client,
        proto::weft::items::v1 as pb,
        rpc::{Handler, configured_service, router},
        server::serve_unix_service,
    };
    use weft_storage::WriterFence;

    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // 5 unique PNG CAS blobs: 2 mirror pairs (HighSimilar) + 1 shared blob across 126 files
    // (130 files total so `discover_files` genuinely paginates across 2 pages of 128 and
    // `flush_lane1_files` spans 2 chunks, while the 2 distinct mirror pairs produce 2 clusters).
    let ((hash_a1, size_a1), (hash_a2, size_a2)) =
        write_png_cas_pair(tmp.path(), &cas_root, "p1", 0);
    let ((hash_b1, size_b1), (hash_b2, size_b2)) =
        write_png_cas_pair(tmp.path(), &cas_root, "p2", 1);
    let shared_path = tmp.path().join("shared_exact.png");
    image::GrayImage::from_raw(256, 192, make_textured_scene_image(256, 192, 2))
        .unwrap()
        .save(&shared_path)
        .unwrap();
    let (hash_c, size_c) = write_cas_object(&cas_root, &shared_path);

    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("weft_cutover.sqlite").display()
    );
    let blue_owner = Owner::open(&db_url).await.unwrap();
    // Promote nas-blue to DB writer epoch 2 and initialize the catalog + 130 represented files.
    let epoch_blue = blue_owner
        .storage_write(|store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(Some(1), "nas-blue")
                    .await
                    .map_err(weft_core::service::storage_error)
            })
        })
        .await
        .unwrap();
    assert_eq!(epoch_blue, 2);

    let workspace_id = "nas-rolling-cutover";
    let seed_library = Library::local(blue_owner.clone(), workspace_id);
    seed_library.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&seed_library).await.unwrap();

    let mut expected_file_hashes: BTreeMap<String, String> = BTreeMap::new();
    let mut initial_muts = Vec::new();
    push_represented_file(
        &mut initial_muts,
        "a1",
        "pair1_a.png",
        &hash_a1,
        size_a1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "a2",
        "pair1_b.png",
        &hash_a2,
        size_a2,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "b1",
        "pair2_a.png",
        &hash_b1,
        size_b1,
        "image",
        "image/png",
    );
    push_represented_file(
        &mut initial_muts,
        "b2",
        "pair2_b.png",
        &hash_b2,
        size_b2,
        "image",
        "image/png",
    );
    let res = seed_library
        .apply("seed-mirror-pairs".into(), None, initial_muts)
        .await
        .unwrap();
    for (temp, hash) in [
        ("a1", &hash_a1),
        ("a2", &hash_a2),
        ("b1", &hash_b1),
        ("b2", &hash_b2),
    ] {
        expected_file_hashes.insert(res.created_items[temp].clone(), hash.clone());
    }

    for start in (0..126).step_by(18) {
        let mut batch = Vec::new();
        for idx in start..(start + 18).min(126) {
            push_represented_file(
                &mut batch,
                &format!("c_{idx:03}"),
                &format!("exact_{idx:03}.png"),
                &hash_c,
                size_c,
                "image",
                "image/png",
            );
        }
        let res = seed_library
            .apply(format!("seed-exact-{start}"), None, batch)
            .await
            .unwrap();
        for idx in start..(start + 18).min(126) {
            expected_file_hashes.insert(
                res.created_items[&format!("c_{idx:03}")].clone(),
                hash_c.clone(),
            );
        }
    }
    assert_eq!(expected_file_hashes.len(), 130);
    drop(seed_library);

    // Standby green host opens the exact same DB before cutover.
    let green_owner = Owner::open_existing(&db_url).await.unwrap();
    green_owner
        .storage(|store| {
            Box::pin(async move {
                store.set_writer_fence(WriterFence::ReadOnly);
                Ok(())
            })
        })
        .await
        .unwrap();

    #[derive(Default)]
    struct CutoverState {
        switched_to_green: bool,
        injected_discovery_p1_unavail: bool,
        injected_discovery_p2_aborted: bool,
        injected_lane1_fenced: bool,
        injected_lane1_stale: bool,
        injected_lane1_lost_ack: bool,
        injected_lane2_fenced: bool,
        injected_lane2_lost_ack: bool,
        lane1_fenced_cmd_id: Option<String>,
        lane1_fenced_retry_matched: bool,
        lane1_lost_ack_cmd_id: Option<String>,
        lane1_lost_ack_retry_matched: bool,
        lane2_fenced_cmd_id: Option<String>,
        lane2_fenced_retry_matched: bool,
        lane2_lost_ack_cmd_id: Option<String>,
        lane2_lost_ack_retry_matched: bool,
    }

    let cutover = Arc::new(Mutex::new(CutoverState::default()));
    let blue_handler = Handler::Owner {
        owner: blue_owner.clone(),
        allow_proxy: false,
    };
    let green_handler = Handler::Owner {
        owner: green_owner.clone(),
        allow_proxy: false,
    };
    let green_for_promote = green_owner.clone();

    let mut rpc_router = router(blue_handler.clone()).allow_overrides();

    // Intercept `Query` to inject transient cutover errors during multi-page discovery
    // and route reads to whichever host is currently active.
    {
        let cutover = Arc::clone(&cutover);
        let blue = blue_handler.clone();
        let green = green_handler.clone();
        rpc_router = rpc_router.route_view::<_, pb::QueryRequestView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "Query",
            connectrpc::view_handler_fn(move |ctx, req, format| {
                let cutover = Arc::clone(&cutover);
                let blue = blue.clone();
                let green = green.clone();
                async move {
                    let sreq = connectrpc::ServiceRequest::<pb::QueryRequest>::from_parts(
                        req.reborrow(),
                        req.bytes(),
                    );
                    let owned = sreq.to_owned_message();
                    let is_page2 = !owned.after.is_empty();
                    let use_green = {
                        let mut st = cutover.lock().unwrap();
                        if !is_page2 && !st.injected_discovery_p1_unavail {
                            st.injected_discovery_p1_unavail = true;
                            return Err(ConnectError::unavailable(
                                "cutover: transient UDS disconnect during discovery page 1",
                            ));
                        }
                        if is_page2 && !st.injected_discovery_p2_aborted {
                            st.injected_discovery_p2_aborted = true;
                            return Err(ConnectError::aborted(
                                "cutover: snapshot aborted during discovery page 2",
                            ));
                        }
                        st.switched_to_green
                    };
                    let target = if use_green { &green } else { &blue };
                    pb::ItemService::query(target, ctx, sreq)
                        .await?
                        .encode::<pb::ItemList>(format)
                }
            }),
        );
    }

    // Route `State`, `QueryPage`, `Get` to active host (blue before cutover, green after).
    {
        let cutover = Arc::clone(&cutover);
        let blue = blue_handler.clone();
        let green = green_handler.clone();
        rpc_router = rpc_router.route_view::<_, pb::ItemSpaceKeyView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "State",
            connectrpc::view_handler_fn(move |ctx, req, format| {
                let cutover = Arc::clone(&cutover);
                let blue = blue.clone();
                let green = green.clone();
                async move {
                    let sreq = connectrpc::ServiceRequest::<pb::ItemSpaceKey>::from_parts(
                        req.reborrow(),
                        req.bytes(),
                    );
                    let use_green = cutover.lock().unwrap().switched_to_green;
                    let target = if use_green { &green } else { &blue };
                    pb::ItemService::state(target, ctx, sreq)
                        .await?
                        .encode::<pb::SpaceState>(format)
                }
            }),
        );
    }
    {
        let cutover = Arc::clone(&cutover);
        let blue = blue_handler.clone();
        let green = green_handler.clone();
        rpc_router = rpc_router.route_view::<_, pb::QueryPageRequestView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "QueryPage",
            connectrpc::view_handler_fn(move |ctx, req, format| {
                let cutover = Arc::clone(&cutover);
                let blue = blue.clone();
                let green = green.clone();
                async move {
                    let sreq = connectrpc::ServiceRequest::<pb::QueryPageRequest>::from_parts(
                        req.reborrow(),
                        req.bytes(),
                    );
                    let use_green = cutover.lock().unwrap().switched_to_green;
                    let target = if use_green { &green } else { &blue };
                    pb::ItemService::query_page(target, ctx, sreq)
                        .await?
                        .encode::<pb::QueryPageResult>(format)
                }
            }),
        );
    }
    {
        let cutover = Arc::clone(&cutover);
        let blue = blue_handler.clone();
        let green = green_handler.clone();
        rpc_router = rpc_router.route_view::<_, pb::ItemKeyView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "Get",
            connectrpc::view_handler_fn(move |ctx, req, format| {
                let cutover = Arc::clone(&cutover);
                let blue = blue.clone();
                let green = green.clone();
                async move {
                    let sreq = connectrpc::ServiceRequest::<pb::ItemKey>::from_parts(
                        req.reborrow(),
                        req.bytes(),
                    );
                    let use_green = cutover.lock().unwrap().switched_to_green;
                    let target = if use_green { &green } else { &blue };
                    pb::ItemService::get(target, ctx, sreq)
                        .await?
                        .encode::<pb::Item>(format)
                }
            }),
        );
    }

    // Intercept `Apply` to exercise real DB writer-epoch fencing (blue epoch 2 fenced by
    // green epoch 3), concurrent StaleVersion (`Aborted`), and lost-ACK `Unavailable`
    // after durable commit on both Lane 1 and Lane 2.
    {
        let cutover = Arc::clone(&cutover);
        let blue = blue_handler.clone();
        let green = green_handler.clone();
        let green_owner = green_for_promote.clone();
        rpc_router = rpc_router.route_view::<_, pb::ApplyRequestView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "Apply",
            connectrpc::view_handler_fn(move |ctx, req, format| {
                let cutover = Arc::clone(&cutover);
                let blue = blue.clone();
                let green = green.clone();
                let green_owner = green_owner.clone();
                async move {
                    let sreq = connectrpc::ServiceRequest::<pb::ApplyRequest>::from_parts(
                        req.reborrow(),
                        req.bytes(),
                    );
                    let cmd_id = sreq.to_owned_message().command_id.clone();

                    enum Action {
                        PromoteGreenThenSendToFencedBlue,
                        SendToFencedBlue,
                        InjectConcurrentWriteThenGreen,
                        CommitOnGreenThenDropAck,
                        ForwardGreen,
                    }

                    let action = {
                        let mut st = cutover.lock().unwrap();
                        if cmd_id.starts_with("trove:media-analysis:file-v1:") {
                            if !st.injected_lane1_fenced {
                                st.injected_lane1_fenced = true;
                                st.lane1_fenced_cmd_id = Some(cmd_id.clone());
                                Action::PromoteGreenThenSendToFencedBlue
                            } else if st.lane1_fenced_cmd_id.as_deref() == Some(cmd_id.as_str()) {
                                st.lane1_fenced_retry_matched = true;
                                Action::ForwardGreen
                            } else if !st.injected_lane1_stale {
                                st.injected_lane1_stale = true;
                                Action::InjectConcurrentWriteThenGreen
                            } else if !st.injected_lane1_lost_ack {
                                st.injected_lane1_lost_ack = true;
                                st.lane1_lost_ack_cmd_id = Some(cmd_id.clone());
                                Action::CommitOnGreenThenDropAck
                            } else {
                                if st.lane1_lost_ack_cmd_id.as_deref() == Some(cmd_id.as_str()) {
                                    st.lane1_lost_ack_retry_matched = true;
                                }
                                Action::ForwardGreen
                            }
                        } else if cmd_id.starts_with("trove:media-analysis:cluster-") {
                            if !st.injected_lane2_fenced {
                                st.injected_lane2_fenced = true;
                                st.lane2_fenced_cmd_id = Some(cmd_id.clone());
                                Action::SendToFencedBlue
                            } else if !st.injected_lane2_lost_ack {
                                if st.lane2_fenced_cmd_id.as_deref() == Some(cmd_id.as_str()) {
                                    st.lane2_fenced_retry_matched = true;
                                }
                                st.injected_lane2_lost_ack = true;
                                st.lane2_lost_ack_cmd_id = Some(cmd_id.clone());
                                Action::CommitOnGreenThenDropAck
                            } else {
                                if st.lane2_lost_ack_cmd_id.as_deref() == Some(cmd_id.as_str()) {
                                    st.lane2_lost_ack_retry_matched = true;
                                }
                                Action::ForwardGreen
                            }
                        } else {
                            Action::ForwardGreen
                        }
                    };

                    match action {
                        Action::PromoteGreenThenSendToFencedBlue => {
                            // Promote nas-green to epoch 3, fencing nas-blue's epoch 2.
                            let epoch_green = green_owner
                                .storage_write(|store| {
                                    Box::pin(async move {
                                        store
                                            .promote_writer_epoch(Some(2), "nas-green")
                                            .await
                                            .map_err(weft_core::service::storage_error)
                                    })
                                })
                                .await
                                .unwrap();
                            assert_eq!(epoch_green, 3);
                            cutover.lock().unwrap().switched_to_green = true;
                            // Route this in-flight request to the now-fenced nas-blue host;
                            // `weft-storage` rejects it with real `FailedPrecondition` ("fenced").
                            pb::ItemService::apply(&blue, ctx, sreq)
                                .await?
                                .encode::<pb::MutationResult>(format)
                        }
                        Action::SendToFencedBlue => {
                            // Still fenced at epoch 2 -> real `FailedPrecondition` ("fenced").
                            pb::ItemService::apply(&blue, ctx, sreq)
                                .await?
                                .encode::<pb::MutationResult>(format)
                        }
                        Action::InjectConcurrentWriteThenGreen => {
                            // Advance the catalog version via a real concurrent write on green
                            // so this Lane 1 Apply hits genuine `StaleVersion` (`Aborted`).
                            let concurrent = Library::local(green_owner.clone(), workspace_id);
                            concurrent
                                .apply(
                                    "concurrent-cutover-note".into(),
                                    None,
                                    vec![ItemMutation::Create {
                                        temp_id: "note".into(),
                                        kind: ItemContentKind::Metadata,
                                        types: vec!["trove:test_note".into()],
                                        title: "concurrent-write".into(),
                                        properties: ItemProperties::new(),
                                        file: None,
                                    }],
                                )
                                .await
                                .unwrap();
                            pb::ItemService::apply(&green, ctx, sreq)
                                .await?
                                .encode::<pb::MutationResult>(format)
                        }
                        Action::CommitOnGreenThenDropAck => {
                            // Commit durably on green, then simulate UDS drop before ACK.
                            let _committed = pb::ItemService::apply(&green, ctx, sreq).await?;
                            Err(ConnectError::unavailable(
                                "cutover: connection reset after commit before ACK",
                            ))
                        }
                        Action::ForwardGreen => pb::ItemService::apply(&green, ctx, sreq)
                            .await?
                            .encode::<pb::MutationResult>(format),
                    }
                }
            }),
        );
    }

    let socket_path = tmp.path().join("platform.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let server_stop = CancellationToken::new();
    let server_task = tokio::spawn(serve_unix_service(
        listener,
        configured_service(rpc_router),
        server_stop.clone(),
    ));

    let client = Client::unix(socket_path.to_str().unwrap()).unwrap();
    let library = Library::new(client, workspace_id);
    let state_db_path = tmp.path().join("media_analysis.sqlite");
    let mut state = StateDb::open(&state_db_path).unwrap();
    let cfg = AnalyzerConfig {
        cas_root,
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let report = run_analysis_cycle(&library, &mut state, &cfg, &mut shutdown_rx)
        .await
        .expect("analysis cycle must survive rolling host cutover cleanly");

    // Verify every simulated cutover fault actually fired and retried with identical command IDs.
    {
        let st = cutover.lock().unwrap();
        assert!(st.switched_to_green);
        assert!(st.injected_discovery_p1_unavail);
        assert!(st.injected_discovery_p2_aborted);
        assert!(st.injected_lane1_fenced);
        assert!(st.lane1_fenced_retry_matched);
        assert!(st.injected_lane1_lost_ack);
        assert!(st.lane1_lost_ack_retry_matched);
        assert!(st.injected_lane1_stale);
        assert!(st.injected_lane2_fenced);
        assert!(st.lane2_fenced_retry_matched);
        assert!(st.injected_lane2_lost_ack);
        assert!(st.lane2_lost_ack_retry_matched);
    }

    // Verify full completion, zero errors, and preserved SQLite state.
    assert!(!report.cancelled);
    assert_eq!(report.discovered_files, 130);
    assert_eq!(report.analyzed_ok, 5);
    assert_eq!(report.analyzed_errors, 0);
    assert_eq!(report.lane1_files_flushed, 130);
    assert_eq!(report.lane2_clusters_flushed, 2);
    assert_eq!(state.summary_counts().unwrap(), (130, 5, 0, 2));
    assert!(state.list_pending_lane1_files(None).unwrap().is_empty());
    assert!(state.list_dirty_clusters().unwrap().is_empty());

    // Verify authoritative CRDT state directly on nas-green: all 130 files synced,
    // exactly 2 alive mirror clusters with zero duplicates despite fenced retries and lost ACKs.
    let verify_lib = Library::local(green_owner.clone(), workspace_id);
    for (file_id, expected_hash) in &expected_file_hashes {
        let item = verify_lib.get(file_id.clone()).await.unwrap();
        assert_eq!(
            item.properties
                .get(MEDIA_ANALYZED_HASH)
                .and_then(|v| v.as_str()),
            Some(expected_hash.as_str())
        );
        assert_eq!(
            item.properties
                .get(MEDIA_ANALYSIS_VERSION)
                .and_then(|v| v.as_i64()),
            Some(ANALYSIS_VERSION)
        );
        assert!(item.properties.contains_key(MEDIA_CLARITY_SCORE));
    }

    let cluster_page = verify_lib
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
            128,
        )
        .await
        .unwrap();
    let alive_clusters: Vec<_> = cluster_page
        .entries
        .into_iter()
        .filter(|e| e.item.alive)
        .collect();
    assert_eq!(alive_clusters.len(), 2, "must have zero duplicate clusters");

    let mut member_counts = Vec::new();
    for entry in &alive_clusters {
        let edges = verify_lib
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
                128,
            )
            .await
            .unwrap();
        let live_edges = edges
            .entries
            .into_iter()
            .filter(|e| e.edge.as_ref().is_some_and(|edge| edge.alive))
            .count();
        member_counts.push(live_edges);
    }
    member_counts.sort_unstable();
    assert_eq!(member_counts, vec![2, 2]);

    server_stop.cancel();
    let _ = server_task.await;
    drop(state);
    drop(library);
    drop(verify_lib);
    blue_owner.close().await.unwrap();
    green_owner.close().await.unwrap();
}

#[tokio::test]
async fn analyzer_self_upgrade_resume_skips_committed_items_and_completes_remaining_queue() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use weft_core::{
        CancellationToken,
        client::Client,
        proto::weft::items::v1 as pb,
        rpc::{Handler, configured_service, router},
        server::serve_unix_service,
    };

    let tmp = tempfile::tempdir().unwrap();
    let cas_root = tmp.path().join("cas/objects");
    std::fs::create_dir_all(&cas_root).unwrap();

    // Create 6 unique PNG images (3 distinct horizontally-mirrored pairs).
    let pairs = [
        write_png_cas_pair(tmp.path(), &cas_root, "upg_p1", 0),
        write_png_cas_pair(tmp.path(), &cas_root, "upg_p2", 1),
        write_png_cas_pair(tmp.path(), &cas_root, "upg_p3", 2),
    ];
    let mut all_cas: Vec<(String, u64, String)> = Vec::new();
    for (idx, ((h_a, s_a), (h_b, s_b))) in pairs.into_iter().enumerate() {
        all_cas.push((h_a, s_a, format!("pair{idx}_a.png")));
        all_cas.push((h_b, s_b, format!("pair{idx}_b_flip.png")));
    }

    let db_url = format!(
        "sqlite:{}",
        tmp.path().join("weft_self_upgrade.sqlite").display()
    );
    let owner = Owner::open(&db_url).await.unwrap();
    let workspace_id = "analyzer-self-upgrade";
    let seed_lib = Library::local(owner.clone(), workspace_id);
    seed_lib.catalog().initialize().await.unwrap();
    ensure_similarity_schema(&seed_lib).await.unwrap();

    let mut muts = Vec::new();
    for (idx, (hash, size, title)) in all_cas.iter().enumerate() {
        push_represented_file(
            &mut muts,
            &format!("img_{idx}"),
            title,
            hash,
            *size,
            "image",
            "image/png",
        );
    }
    let seeded = seed_lib
        .apply("seed-upgrade-images".into(), None, muts)
        .await
        .unwrap();
    let file_ids: Vec<(String, String)> = all_cas
        .iter()
        .enumerate()
        .map(|(idx, (hash, _, _))| {
            (
                seeded.created_items[&format!("img_{idx}")].clone(),
                hash.clone(),
            )
        })
        .collect();
    drop(seed_lib);

    // Deterministically trigger shutdown_rx mid-queue right when Cycle 1 finishes its
    // first `cluster_every = 2` chunk and enters `recluster_and_flush` (signalled by
    // `load_ignored_signatures` querying `SIMILARITY_IGNORE_TYPE`).
    let (shutdown_tx_1, mut shutdown_rx_1) = watch::channel(false);
    let shutdown_tx_1 = Arc::new(shutdown_tx_1);
    let triggered_shutdown = Arc::new(AtomicBool::new(false));

    let inner_handler = Handler::Owner {
        owner: owner.clone(),
        allow_proxy: false,
    };
    let mut rpc_router = router(inner_handler.clone()).allow_overrides();
    {
        let inner = inner_handler.clone();
        let shutdown_tx = Arc::clone(&shutdown_tx_1);
        let triggered = Arc::clone(&triggered_shutdown);
        rpc_router = rpc_router.route_view::<_, pb::QueryRequestView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "Query",
            connectrpc::view_handler_fn(move |ctx, req, format| {
                let inner = inner.clone();
                let shutdown_tx = Arc::clone(&shutdown_tx);
                let triggered = Arc::clone(&triggered);
                async move {
                    let sreq = connectrpc::ServiceRequest::<pb::QueryRequest>::from_parts(
                        req.reborrow(),
                        req.bytes(),
                    );
                    let raw = sreq.bytes();
                    if raw
                        .windows(SIMILARITY_IGNORE_TYPE.len())
                        .any(|w| w == SIMILARITY_IGNORE_TYPE.as_bytes())
                        && !triggered.swap(true, Ordering::SeqCst)
                    {
                        let _ = shutdown_tx.send(true);
                    }
                    pb::ItemService::query(&inner, ctx, sreq)
                        .await?
                        .encode::<pb::ItemList>(format)
                }
            }),
        );
    }

    let socket_path = tmp.path().join("platform.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let server_stop = CancellationToken::new();
    let server_task = tokio::spawn(serve_unix_service(
        listener,
        configured_service(rpc_router),
        server_stop.clone(),
    ));

    let state_db_path = tmp.path().join("media_analysis.sqlite");

    // --- Cycle 1 (old analyzer binary interrupted mid-queue via shutdown_rx) ---
    let committed_in_cycle1: BTreeSet<String>;
    let pending_after_cycle1: BTreeSet<String>;
    {
        let client1 = Client::unix(socket_path.to_str().unwrap()).unwrap();
        let library1 = Library::new(client1, workspace_id);
        let mut state1 = StateDb::open(&state_db_path).unwrap();
        let cfg1 = AnalyzerConfig {
            cas_root: cas_root.clone(),
            media_kind_filter: MediaKindFilter::Image,
            workers: 1,
            batch_interval_ms: 0,
            cluster_every: 2,
            extract: ExtractConfig::default(),
            dry_run: false,
        };
        let report1 = run_analysis_cycle(&library1, &mut state1, &cfg1, &mut shutdown_rx_1)
            .await
            .expect("graceful shutdown mid-queue must return Ok(CycleReport)");
        assert!(triggered_shutdown.load(Ordering::SeqCst));
        assert!(report1.cancelled);
        assert!(
            report1.analyzed_ok >= 2 && report1.analyzed_ok < 6,
            "expected mid-queue interruption (2 <= analyzed_ok < 6), got {}",
            report1.analyzed_ok
        );
        assert_eq!(report1.analyzed_errors, 0);
        assert_eq!(state1.summary_counts().unwrap().1, report1.analyzed_ok);

        committed_in_cycle1 = all_cas
            .iter()
            .filter(|(h, _, _)| state1.cas_status(h).unwrap().as_deref() == Some("ok"))
            .map(|(h, _, _)| h.clone())
            .collect();
        pending_after_cycle1 = state1
            .list_pending_cas(Some(MediaKind::Image), current_epoch_ms())
            .unwrap()
            .into_iter()
            .map(|p| p.cas_hash)
            .collect();
        assert_eq!(committed_in_cycle1.len(), report1.analyzed_ok);
        assert_eq!(pending_after_cycle1.len(), 6 - report1.analyzed_ok);
        assert!(committed_in_cycle1.is_disjoint(&pending_after_cycle1));
        // `state1` drops here: checkpoints WAL and releases the exclusive OS lock file.
    }

    // Build a second CAS root containing ONLY the remaining unanalyzed CAS objects.
    // Any attempt by the upgraded analyzer to re-analyze Cycle 1's committed items
    // would fail with `CasObjectMissing` (`analyzed_errors > 0`).
    let cas_root_upgraded = tmp.path().join("cas_upgraded/objects");
    std::fs::create_dir_all(&cas_root_upgraded).unwrap();
    for cas_hash in &pending_after_cycle1 {
        let src = resolve_cas_path(&cas_root, cas_hash).unwrap();
        let dst = resolve_cas_path(&cas_root_upgraded, cas_hash).unwrap();
        std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
        std::fs::copy(&src, &dst).unwrap();
    }

    // --- Cycle 2 (upgraded analyzer binary reopening the exact same StateDb) ---
    let client2 = Client::unix(socket_path.to_str().unwrap()).unwrap();
    let library2 = Library::new(client2, workspace_id);
    let mut state2 = StateDb::open(&state_db_path)
        .expect("reopening StateDb after clean shutdown must succeed immediately");
    assert_eq!(
        state2.summary_counts().unwrap().1,
        committed_in_cycle1.len()
    );
    assert_eq!(
        state2
            .list_pending_cas(Some(MediaKind::Image), current_epoch_ms())
            .unwrap()
            .len(),
        pending_after_cycle1.len()
    );

    let cfg2 = AnalyzerConfig {
        cas_root: cas_root_upgraded,
        media_kind_filter: MediaKindFilter::Image,
        workers: 2,
        batch_interval_ms: 0,
        cluster_every: 10,
        extract: ExtractConfig::default(),
        dry_run: false,
    };
    let (_shutdown_tx_2, mut shutdown_rx_2) = watch::channel(false);
    let report2 = run_analysis_cycle(&library2, &mut state2, &cfg2, &mut shutdown_rx_2)
        .await
        .expect("resumed analyzer cycle must complete cleanly");

    assert!(!report2.cancelled);
    assert_eq!(
        report2.analyzed_ok,
        pending_after_cycle1.len(),
        "upgraded analyzer must analyze ONLY remaining unanalyzed items"
    );
    assert_eq!(
        report2.analyzed_errors, 0,
        "upgraded analyzer must NEVER re-read already-committed CAS objects"
    );
    assert_eq!(state2.summary_counts().unwrap(), (6, 6, 0, 3));
    assert!(state2.list_pending_lane1_files(None).unwrap().is_empty());
    assert!(state2.list_dirty_clusters().unwrap().is_empty());

    // Verify all 6 files and all 3 mirror clusters are completely synced in Weft CRDT.
    let verify_lib = Library::local(owner.clone(), workspace_id);
    for (file_id, expected_hash) in &file_ids {
        let item = verify_lib.get(file_id.clone()).await.unwrap();
        assert_eq!(
            item.properties
                .get(MEDIA_ANALYZED_HASH)
                .and_then(|v| v.as_str()),
            Some(expected_hash.as_str())
        );
        assert_eq!(
            item.properties
                .get(MEDIA_ANALYSIS_VERSION)
                .and_then(|v| v.as_i64()),
            Some(ANALYSIS_VERSION)
        );
    }
    let cluster_page = verify_lib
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
            128,
        )
        .await
        .unwrap();
    let alive_clusters: Vec<_> = cluster_page
        .entries
        .into_iter()
        .filter(|e| e.item.alive)
        .collect();
    assert_eq!(alive_clusters.len(), 3);
    for entry in &alive_clusters {
        let edges = verify_lib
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
                128,
            )
            .await
            .unwrap();
        assert_eq!(edges.entries.len(), 2);
    }

    server_stop.cancel();
    let _ = server_task.await;
    drop(state2);
    drop(library2);
    drop(verify_lib);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn cutover_retry_classifies_errors_fails_fast_on_permanent_precondition_and_cancels_cleanly()
{
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use weft_core::{
        CancellationToken, ConnectError, ErrorCode,
        client::Client,
        proto::weft::items::v1 as pb,
        rpc::{Handler, configured_service, router},
        server::serve_unix_service,
    };

    // 1. Classification contract: transient cutover errors vs permanent domain/schema errors.
    for transient in [
        ConnectError::unavailable("transport reset"),
        ConnectError::aborted("stale version"),
        ConnectError::failed_precondition("database writer epoch is fenced"),
        ConnectError::failed_precondition("owner is closed"),
        ConnectError::failed_precondition("host Owner closed"),
        ConnectError::failed_precondition("standby host is read-only"),
    ] {
        assert!(
            is_transient_cutover_error(&transient),
            "expected transient cutover error: {transient}"
        );
    }
    for permanent in [
        ConnectError::failed_precondition("incompatible media similarity schema"),
        ConnectError::failed_precondition("ambiguous similarity cluster identity"),
        ConnectError::failed_precondition("item storage schema or projection is inconsistent"),
        ConnectError::invalid_argument("bad filter"),
        ConnectError::not_found("missing item"),
        ConnectError::permission_denied("denied"),
    ] {
        assert!(
            !is_transient_cutover_error(&permanent),
            "expected non-transient error: {permanent}"
        );
    }

    // 2. Wire-level UDS behavior: fail-fast on non-fenced FailedPrecondition, immediate
    // cancellation during retry backoff, and bounded retry exhaustion on persistent Unavailable.
    #[derive(Clone, Copy)]
    enum FaultMode {
        PermanentPrecondition,
        CancelOnFirstUnavailable,
        AlwaysUnavailable,
    }

    let tmp = tempfile::tempdir().unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let mode = Arc::new(Mutex::new(FaultMode::PermanentPrecondition));
    let attempts = Arc::new(AtomicUsize::new(0));
    let cancel_trigger: Arc<Mutex<Option<watch::Sender<bool>>>> = Arc::new(Mutex::new(None));

    let base_handler = Handler::Owner {
        owner: owner.clone(),
        allow_proxy: false,
    };
    let mut rpc_router = router(base_handler).allow_overrides();
    {
        let mode = Arc::clone(&mode);
        let attempts = Arc::clone(&attempts);
        let cancel_trigger = Arc::clone(&cancel_trigger);
        rpc_router = rpc_router.route_view::<_, pb::QueryRequestView<'static>>(
            pb::ITEM_SERVICE_SERVICE_NAME,
            "Query",
            connectrpc::view_handler_fn(move |_ctx, req, _format| {
                let mode = Arc::clone(&mode);
                let attempts = Arc::clone(&attempts);
                let cancel_trigger = Arc::clone(&cancel_trigger);
                let _sreq = connectrpc::ServiceRequest::<pb::QueryRequest>::from_parts(
                    req.reborrow(),
                    req.bytes(),
                );
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    let cur = *mode.lock().unwrap();
                    match cur {
                        FaultMode::PermanentPrecondition => Err(ConnectError::failed_precondition(
                            "incompatible media similarity schema",
                        )),
                        FaultMode::CancelOnFirstUnavailable => {
                            if let Some(tx) = cancel_trigger.lock().unwrap().take() {
                                let _ = tx.send(true);
                            }
                            Err(ConnectError::unavailable("cutover in progress"))
                        }
                        FaultMode::AlwaysUnavailable => {
                            Err(ConnectError::unavailable("upstream host down"))
                        }
                    }
                }
            }),
        );
    }

    let socket_path = tmp.path().join("fault.sock");
    let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
    let server_stop = CancellationToken::new();
    let server_task = tokio::spawn(serve_unix_service(
        listener,
        configured_service(rpc_router),
        server_stop.clone(),
    ));

    let client = Client::unix(socket_path.to_str().unwrap()).unwrap();
    let library = Library::new(client, "retry-bounds");
    let mut state = StateDb::open_in_memory().unwrap();
    let cfg = AnalyzerConfig {
        cas_root: tmp.path().to_owned(),
        media_kind_filter: MediaKindFilter::Image,
        workers: 1,
        batch_interval_ms: 0,
        cluster_every: 1,
        extract: ExtractConfig::default(),
        dry_run: true,
    };

    // Case A: non-fenced FailedPrecondition fails immediately on attempt 1 (zero retries).
    let (_tx_a, mut rx_a) = watch::channel(false);
    let err_a = run_analysis_cycle(&library, &mut state, &cfg, &mut rx_a)
        .await
        .unwrap_err();
    match err_a {
        SyncError::Connect(e) => assert_eq!(e.code, ErrorCode::FailedPrecondition),
        other => panic!("expected FailedPrecondition, got {other:?}"),
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    // Case B: shutdown signalled during retry backoff cancels immediately before attempt 2.
    attempts.store(0, Ordering::SeqCst);
    *mode.lock().unwrap() = FaultMode::CancelOnFirstUnavailable;
    let (tx_b, mut rx_b) = watch::channel(false);
    *cancel_trigger.lock().unwrap() = Some(tx_b);
    let err_b = run_analysis_cycle(&library, &mut state, &cfg, &mut rx_b)
        .await
        .unwrap_err();
    assert!(matches!(err_b, SyncError::Cancelled));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    // Case C: persistent Unavailable retries up to the bounded limit (9 total attempts)
    // and then surfaces Unavailable instead of looping unboundedly.
    attempts.store(0, Ordering::SeqCst);
    *mode.lock().unwrap() = FaultMode::AlwaysUnavailable;
    let (_tx_c, mut rx_c) = watch::channel(false);
    let err_c = run_analysis_cycle(&library, &mut state, &cfg, &mut rx_c)
        .await
        .unwrap_err();
    match err_c {
        SyncError::Connect(e) => assert_eq!(e.code, ErrorCode::Unavailable),
        other => panic!("expected Unavailable, got {other:?}"),
    }
    assert_eq!(attempts.load(Ordering::SeqCst), 9);

    server_stop.cancel();
    let _ = server_task.await;
    drop(library);
    owner.close().await.unwrap();
}
