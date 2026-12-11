//! Exact 16x16-bit Multi-Index Hashing (MIH) + 1D Hough offset voting +
//! monotonic run alignment for video & image perceptual matching.
//!
//! Guarantees 100% recall for Hamming distance `<= 31` (`floor(31 / 16) = 1`
//! bit flip per 16-bit slot => 16 * 17 = 272 bucket lookups per query frame),
//! with symmetric stop-frame suppression and horizontal-mirror (`flip_y`) matching.

use crate::{
    contract::{MediaKind, SimilarityTier},
    extract::VpdqFrame,
    pdq::PdqHash,
};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Maximum Hamming distance guaranteed by 16x16-bit MIH with 0-flip + 1-flip queries.
pub const MIH_MAX_HAMMING: u32 = 31;

/// Configuration for MIH indexing and pair matching.
#[derive(Clone, Debug, Default)]
pub struct MihConfig {
    /// Override stop-frame threshold (number of distinct matched videos/images
    /// above which a frame is discarded as a common stop-frame).
    /// Defaults to `max(50, ceil(0.005 * indexed_media_count))`.
    pub stop_video_limit: Option<usize>,
}

/// One unique media asset (typically keyed by `cas_hash`) indexed in MIH.
#[derive(Clone, Debug)]
pub struct IndexedMedia {
    pub id: String,
    pub media_kind: MediaKind,
    pub duration_ms: u64,
    pub crop: [u8; 4],
    pub frames: Vec<VpdqFrame>,
}

/// Verified perceptual match between two distinct indexed media items.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PairMatch {
    /// Index into the `IndexedMedia` slice (`idx_a < idx_b`).
    pub idx_a: usize,
    pub idx_b: usize,
    pub id_a: String,
    pub id_b: String,
    pub tier: SimilarityTier,
    pub media_kind: MediaKind,
    /// Similarity in basis points (`0..=10000`).
    pub similarity_bps: i64,
    /// Matched overlap duration in milliseconds (for clips / edits / videos).
    pub overlap_ms: Option<i64>,
    /// Concise human-readable match note (`"FLIP"`, `"CLIP@04m12s"`, `"EDITx2"`, ...).
    pub match_note: Option<String>,
    /// For `ClipOverlap`, `true` if `idx_a` is the longer source hub, `false` if `idx_b`.
    pub a_is_longer_hub: bool,
    pub flipped: bool,
    pub mean_hamming_x10: u32,
}

#[derive(Clone, Copy, Debug)]
struct IndexedEntry {
    media_idx: u32,
    frame_idx: u16,
    t_hs: u32,
    hash: PdqHash,
}

#[derive(Clone, Copy, Debug)]
struct FrameHit {
    idx_a: u16,
    t_a_hs: u32,
    idx_b: u16,
    t_b_hs: u32,
    dist: u32,
    flipped: bool,
}

/// Compact CSR 16x16-bit Multi-Index Hash table.
pub struct MihIndex {
    media_count: usize,
    stop_video_limit: usize,
    /// Exact frame hashes appearing in `> stop_video_limit` distinct media (omitted from `entries`
    /// and symmetrically suppressed on the query side).
    stop_hashes: HashSet<PdqHash>,
    entries: Vec<IndexedEntry>,
    /// 16 CSR offset tables, each of length 65537.
    offsets: [Box<[u32]>; 16],
    /// 16 CSR posting arrays holding indices into `entries`.
    postings: [Vec<u32>; 16],
}

impl MihIndex {
    /// Build a 16x16-bit MIH index over all `media` items.
    pub fn build(media: &[IndexedMedia], config: &MihConfig) -> Self {
        let media_count = media.len();
        let stop_video_limit = config
            .stop_video_limit
            .unwrap_or_else(|| ((media_count as f64) * 0.005).ceil().max(50.0) as usize)
            .max(1);

        // Pre-pass: suppress exact hashes appearing in > stop_video_limit distinct media.
        let mut exact_media_counts: HashMap<PdqHash, (u32, usize)> = HashMap::new();
        for (m_idx, item) in media.iter().enumerate() {
            let m_u32 = m_idx as u32;
            for frame in &item.frames {
                let entry = exact_media_counts
                    .entry(frame.hash)
                    .or_insert((u32::MAX, 0));
                if entry.0 != m_u32 {
                    entry.0 = m_u32;
                    entry.1 += 1;
                }
            }
        }

        let stop_hashes: HashSet<PdqHash> = exact_media_counts
            .into_iter()
            .filter_map(|(hash, (_, cnt))| (cnt > stop_video_limit).then_some(hash))
            .collect();

        let mut entries = Vec::new();
        for (m_idx, item) in media.iter().enumerate() {
            for (f_idx, frame) in item.frames.iter().enumerate() {
                if stop_hashes.contains(&frame.hash) {
                    continue;
                }
                entries.push(IndexedEntry {
                    media_idx: m_idx as u32,
                    frame_idx: f_idx.min(u16::MAX as usize) as u16,
                    t_hs: frame.t_hs,
                    hash: frame.hash,
                });
            }
        }

        // Build 16 CSR tables via 2-pass counting sort (fast and memory-compact).
        let mut counts: [Box<[u32]>; 16] =
            std::array::from_fn(|_| vec![0u32; 65536].into_boxed_slice());
        for entry in &entries {
            let words = entry.hash.words16();
            for s in 0..16 {
                counts[s][usize::from(words[s])] += 1;
            }
        }

        let mut offsets: [Box<[u32]>; 16] =
            std::array::from_fn(|_| vec![0u32; 65537].into_boxed_slice());
        let mut cursors: [Box<[u32]>; 16] =
            std::array::from_fn(|_| vec![0u32; 65536].into_boxed_slice());
        for s in 0..16 {
            let mut acc = 0u32;
            for b in 0..65536 {
                offsets[s][b] = acc;
                cursors[s][b] = acc;
                acc += counts[s][b];
            }
            offsets[s][65536] = acc;
        }

        let total = entries.len();
        let mut postings: [Vec<u32>; 16] = std::array::from_fn(|_| vec![0u32; total]);
        for (e_idx, entry) in entries.iter().enumerate() {
            let words = entry.hash.words16();
            let e_u32 = e_idx as u32;
            for s in 0..16 {
                let bucket = usize::from(words[s]);
                let pos = cursors[s][bucket] as usize;
                postings[s][pos] = e_u32;
                cursors[s][bucket] += 1;
            }
        }

        Self {
            media_count,
            stop_video_limit,
            stop_hashes,
            entries,
            offsets,
            postings,
        }
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn stop_video_limit(&self) -> usize {
        self.stop_video_limit
    }

    /// Query all indexed entries within `max_hamming` (`<= 31`) of `needle`.
    /// Returns `(entry_idx, hamming_distance)` pairs.
    pub fn query_hash(
        &self,
        needle: PdqHash,
        max_hamming: u32,
        seen_gen: &mut [u32],
        gen_token: u32,
        out: &mut Vec<(usize, u32)>,
    ) {
        out.clear();
        if self.entries.is_empty() {
            return;
        }
        let max_d = max_hamming.min(MIH_MAX_HAMMING);
        let do_one_flip = max_d >= 16;
        let bucket_skip = self.stop_video_limit.saturating_mul(12).max(256);
        let words = needle.words16();

        for (s, &base_w) in words.iter().enumerate() {
            self.scan_bucket(
                s,
                base_w,
                needle,
                max_d,
                bucket_skip,
                seen_gen,
                gen_token,
                out,
            );
            if do_one_flip {
                for bit in 0..16 {
                    let flipped_w = base_w ^ (1u16 << bit);
                    self.scan_bucket(
                        s,
                        flipped_w,
                        needle,
                        max_d,
                        bucket_skip,
                        seen_gen,
                        gen_token,
                        out,
                    );
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn scan_bucket(
        &self,
        slot: usize,
        word: u16,
        needle: PdqHash,
        max_d: u32,
        bucket_skip: usize,
        seen_gen: &mut [u32],
        gen_token: u32,
        out: &mut Vec<(usize, u32)>,
    ) {
        let b = usize::from(word);
        let start = self.offsets[slot][b] as usize;
        let end = self.offsets[slot][b + 1] as usize;
        if end <= start || (end - start) > bucket_skip {
            return;
        }
        for &e_u32 in &self.postings[slot][start..end] {
            let e_idx = e_u32 as usize;
            if seen_gen[e_idx] == gen_token {
                continue;
            }
            seen_gen[e_idx] = gen_token;
            let dist = needle.hamming_distance(&self.entries[e_idx].hash);
            if dist <= max_d {
                out.push((e_idx, dist));
            }
        }
    }

    /// Find and verify all similar media pairs across `media` (same `MediaKind`),
    /// streaming one query media item `i` at a time (`t_idx > i`) so unverified
    /// frame hits never accumulate across the full corpus.
    pub fn find_all_matches(&self, media: &[IndexedMedia]) -> Vec<PairMatch> {
        let all_indices: Vec<usize> = (0..media.len()).collect();
        self.find_matches_for_indices(media, &all_indices)
    }

    /// Incrementally find and verify all similar media pairs involving at least one
    /// media item in `query_indices` against the full MIH index.
    ///
    /// - Preserves symmetric stop-frame suppression across the ENTIRE corpus before
    ///   filtering candidate targets.
    /// - Evaluates each candidate pair `(min(m_idx, t_idx), max(m_idx, t_idx))` at
    ///   most once (`!is_query[t_idx] || t_idx > m_idx`), canonicalizing `FrameHit`
    ///   orientation so incremental results match `find_all_matches` identically.
    pub fn find_matches_for_indices(
        &self,
        media: &[IndexedMedia],
        query_indices: &[usize],
    ) -> Vec<PairMatch> {
        if self.media_count < 2 || self.entries.is_empty() || query_indices.is_empty() {
            return Vec::new();
        }

        let mut is_query = vec![false; media.len()];
        let mut sorted_queries = Vec::with_capacity(query_indices.len());
        for &idx in query_indices {
            if idx < media.len() && !is_query[idx] {
                is_query[idx] = true;
                sorted_queries.push(idx);
            }
        }
        if sorted_queries.is_empty() {
            return Vec::new();
        }
        sorted_queries.sort_unstable();

        let mut seen_gen = vec![0u32; self.entries.len()];
        let mut gen_token = 0u32;
        let mut query_hits: Vec<(usize, u32)> = Vec::new();
        let mut matched_targets: HashSet<u32> = HashSet::new();
        let mut target_hits: HashMap<usize, Vec<FrameHit>> = HashMap::new();
        let mut target_keys: Vec<usize> = Vec::new();
        let mut results = Vec::new();

        for &m_idx in &sorted_queries {
            let item = &media[m_idx];
            target_hits.clear();
            for (f_idx, frame) in item.frames.iter().enumerate() {
                if self.stop_hashes.contains(&frame.hash) {
                    continue;
                }
                let mut frame_is_stop = false;
                for &(needle, flipped) in &[(frame.hash, false), (frame.flip_y, true)] {
                    if frame_is_stop || (flipped && self.stop_hashes.contains(&needle)) {
                        continue;
                    }
                    gen_token = gen_token.wrapping_add(1);
                    if gen_token == 0 {
                        seen_gen.fill(0);
                        gen_token = 1;
                    }
                    self.query_hash(
                        needle,
                        MIH_MAX_HAMMING,
                        &mut seen_gen,
                        gen_token,
                        &mut query_hits,
                    );
                    if query_hits.is_empty() {
                        continue;
                    }

                    // Symmetric stop-frame suppression: count ALL distinct media matched by
                    // `needle` across the full corpus (matching `exact_media_counts` semantics)
                    // before restricting targets. If the unflipped frame itself is a stop-frame,
                    // suppress its flipped lookup as well so reverse queries remain symmetric.
                    matched_targets.clear();
                    for &(e_idx, _) in &query_hits {
                        let target = self.entries[e_idx].media_idx;
                        if media[target as usize].media_kind == item.media_kind {
                            matched_targets.insert(target);
                            if matched_targets.len() > self.stop_video_limit {
                                break;
                            }
                        }
                    }
                    if matched_targets.len() > self.stop_video_limit {
                        if !flipped {
                            frame_is_stop = true;
                        }
                        continue;
                    }

                    for &(e_idx, raw_dist) in &query_hits {
                        let target_entry = self.entries[e_idx];
                        let t_idx = target_entry.media_idx as usize;
                        if t_idx == m_idx || media[t_idx].media_kind != item.media_kind {
                            continue;
                        }
                        if is_query[t_idx] && t_idx <= m_idx {
                            continue;
                        }
                        let dist = if flipped {
                            media[t_idx]
                                .frames
                                .get(usize::from(target_entry.frame_idx))
                                .map_or(raw_dist, |tf| {
                                    raw_dist.min(tf.flip_y.hamming_distance(&frame.hash))
                                })
                        } else {
                            raw_dist
                        };
                        let m_frame_idx = f_idx.min(u16::MAX as usize) as u16;
                        let hit = if m_idx < t_idx {
                            FrameHit {
                                idx_a: m_frame_idx,
                                t_a_hs: frame.t_hs,
                                idx_b: target_entry.frame_idx,
                                t_b_hs: target_entry.t_hs,
                                dist,
                                flipped,
                            }
                        } else {
                            FrameHit {
                                idx_a: target_entry.frame_idx,
                                t_a_hs: target_entry.t_hs,
                                idx_b: m_frame_idx,
                                t_b_hs: frame.t_hs,
                                dist,
                                flipped,
                            }
                        };
                        target_hits.entry(t_idx).or_default().push(hit);
                    }
                }
            }

            if target_hits.is_empty() {
                continue;
            }
            target_keys.clear();
            target_keys.extend(target_hits.keys().copied());
            target_keys.sort_unstable();

            for &t_idx in &target_keys {
                let hits = &target_hits[&t_idx];
                let (idx_a, idx_b) = if m_idx < t_idx {
                    (m_idx, t_idx)
                } else {
                    (t_idx, m_idx)
                };
                let a = &media[idx_a];
                let b = &media[idx_b];
                let matched = match item.media_kind {
                    MediaKind::Image => verify_image_pair(idx_a, idx_b, a, b, hits),
                    MediaKind::Video => verify_video_pair(idx_a, idx_b, a, b, hits),
                };
                if let Some(m) = matched {
                    results.push(m);
                }
            }
        }
        results.sort_by_key(|m| (m.idx_a, m.idx_b));
        results
    }
}

fn verify_image_pair(
    idx_a: usize,
    idx_b: usize,
    a: &IndexedMedia,
    b: &IndexedMedia,
    hits: &[FrameHit],
) -> Option<PairMatch> {
    let best_normal = hits.iter().filter(|h| !h.flipped).min_by_key(|h| h.dist);
    let best_flip = hits.iter().filter(|h| h.flipped).min_by_key(|h| h.dist);

    let (dist, flipped) = match (best_normal, best_flip) {
        (Some(n), Some(f)) => {
            if n.dist <= f.dist {
                (n.dist, false)
            } else {
                (f.dist, true)
            }
        }
        (Some(n), None) => (n.dist, false),
        (None, Some(f)) => (f.dist, true),
        (None, None) => return None,
    };

    if dist > MIH_MAX_HAMMING {
        return None;
    }

    let crop_diff = crops_differ(a.crop, b.crop);
    let tier = if dist <= 18 && !flipped && !crop_diff {
        SimilarityTier::Exact
    } else {
        SimilarityTier::HighSimilar
    };

    let similarity_bps = (((256 - dist) as f64 / 256.0) * 10_000.0)
        .round()
        .clamp(1.0, 9999.0) as i64;
    let match_note = if flipped {
        Some("FLIP".into())
    } else if crop_diff {
        Some("CROP".into())
    } else {
        None
    };

    Some(PairMatch {
        idx_a,
        idx_b,
        id_a: a.id.clone(),
        id_b: b.id.clone(),
        tier,
        media_kind: MediaKind::Image,
        similarity_bps,
        overlap_ms: None,
        match_note,
        a_is_longer_hub: true,
        flipped,
        mean_hamming_x10: dist * 10,
    })
}

#[derive(Clone, Debug)]
struct MonotonicRun {
    hits: usize,
    start_a_ms: u64,
    end_a_ms: u64,
    start_b_ms: u64,
    end_b_ms: u64,
    sum_dist: u64,
    /// Maximum deviation (ms) of any frame offset `t_b - t_a` from the run's median offset.
    max_offset_dev_ms: u64,
}

impl MonotonicRun {
    fn mean_hamming(&self) -> f64 {
        (self.sum_dist as f64) / (self.hits.max(1) as f64)
    }

    fn span_a_ms(&self) -> u64 {
        self.end_a_ms.saturating_sub(self.start_a_ms)
    }

    fn span_b_ms(&self) -> u64 {
        self.end_b_ms.saturating_sub(self.start_b_ms)
    }
}

/// Verify and classify a candidate video pair via 1D Hough offset voting +
/// monotonic run alignment (tolerating speed factors `0.80..=1.25`).
fn verify_video_pair(
    idx_a: usize,
    idx_b: usize,
    a: &IndexedMedia,
    b: &IndexedMedia,
    hits: &[FrameHit],
) -> Option<PairMatch> {
    let normal_hits: Vec<FrameHit> = hits.iter().copied().filter(|h| !h.flipped).collect();
    let flip_hits: Vec<FrameHit> = hits.iter().copied().filter(|h| h.flipped).collect();

    let normal_res = evaluate_video_orientation(idx_a, idx_b, a, b, &normal_hits, false);
    let flip_res = evaluate_video_orientation(idx_a, idx_b, a, b, &flip_hits, true);

    match (normal_res, flip_res) {
        (Some(n), Some(f)) => {
            // Prefer stronger tier (lower enum ord), then higher similarity, preferring non-flipped on tie.
            if (n.tier, std::cmp::Reverse(n.similarity_bps))
                <= (f.tier, std::cmp::Reverse(f.similarity_bps))
            {
                Some(n)
            } else {
                Some(f)
            }
        }
        (Some(n), None) => Some(n),
        (None, Some(f)) => Some(f),
        (None, None) => None,
    }
}

fn evaluate_video_orientation(
    idx_a: usize,
    idx_b: usize,
    a: &IndexedMedia,
    b: &IndexedMedia,
    raw_hits: &[FrameHit],
    flipped: bool,
) -> Option<PairMatch> {
    if raw_hits.is_empty() || a.frames.is_empty() || b.frames.is_empty() {
        return None;
    }

    // Deduplicate identical `(idx_a, idx_b)` keeping lowest Hamming distance.
    let mut best_by_pair: BTreeMap<(u16, u16), FrameHit> = BTreeMap::new();
    for &h in raw_hits {
        best_by_pair
            .entry((h.idx_a, h.idx_b))
            .and_modify(|cur| {
                if h.dist < cur.dist {
                    *cur = h;
                }
            })
            .or_insert(h);
    }
    let mut dedup: Vec<FrameHit> = best_by_pair.into_values().collect();
    dedup.sort_by_key(|h| (h.t_a_hs, h.idx_a, h.t_b_hs, h.idx_b, h.dist));

    // Extract monotonic runs via DP (supports speed shifts 0.80..=1.25 AND multi-clip edits)
    // and cross-check against dominant 1D Hough peak (2s bins with +-1 smoothing).
    let dp_runs = extract_monotonic_runs(&dedup, a.frames.len().min(b.frames.len()));
    let hough_run = extract_hough_peak_run(&dedup);

    let runs = match (dp_runs.is_empty(), hough_run.as_ref()) {
        (true, Some(hr)) => vec![hr.clone()],
        (false, Some(hr))
            if dp_runs.len() == 1
                && (hr.hits > dp_runs[0].hits
                    || (hr.hits == dp_runs[0].hits && hr.sum_dist < dp_runs[0].sum_dist)) =>
        {
            vec![hr.clone()]
        }
        _ => dp_runs,
    };

    if runs.is_empty() {
        return None;
    }

    let total_hits: usize = runs.iter().map(|r| r.hits).sum();
    let total_dist: u64 = runs.iter().map(|r| r.sum_dist).sum();
    let mean_hamming = (total_dist as f64) / (total_hits.max(1) as f64);

    let total_cov_a = (total_hits as f64 / a.frames.len() as f64).clamp(0.0, 1.0);
    let total_cov_b = (total_hits as f64 / b.frames.len() as f64).clamp(0.0, 1.0);
    let total_cov = total_cov_a.max(total_cov_b);

    let dur_a = a.duration_ms.max(1);
    let dur_b = b.duration_ms.max(1);
    let a_is_longer = dur_a >= dur_b;
    let dur_short = dur_a.min(dur_b);
    let dur_long = dur_a.max(dur_b);
    let dur_ratio = (dur_short as f64) / (dur_long as f64);

    let short_frames = if a_is_longer {
        b.frames.len()
    } else {
        a.frames.len()
    };

    let step_ms_est = estimate_frame_step_ms(a.duration_ms, a.frames.len())
        .min(estimate_frame_step_ms(b.duration_ms, b.frames.len()));

    let primary = runs
        .iter()
        .max_by_key(|r| (r.hits, std::cmp::Reverse(r.sum_dist)))
        .unwrap();
    let primary_cov_a = (primary.hits as f64 / a.frames.len() as f64).clamp(0.0, 1.0);
    let primary_cov_b = (primary.hits as f64 / b.frames.len() as f64).clamp(0.0, 1.0);
    let primary_cov_short = (primary.hits as f64 / short_frames.max(1) as f64).clamp(0.0, 1.0);
    let primary_span_ms =
        (primary.span_a_ms().min(primary.span_b_ms()) + step_ms_est).min(dur_short);
    let overlap_ms: u64 = runs
        .iter()
        .map(|r| r.span_a_ms().min(r.span_b_ms()) + step_ms_est)
        .sum::<u64>()
        .min(dur_short);

    let speed_shifted = if primary.hits >= 3 && primary.span_a_ms() >= 4_000 {
        let ratio = (primary.span_b_ms() as f64) / (primary.span_a_ms() as f64);
        !(0.94..=1.06).contains(&ratio)
    } else {
        false
    };
    let crop_diff = crops_differ(a.crop, b.crop);

    let min_single_hits = if a.frames.len().min(b.frames.len()) <= 1 {
        1
    } else {
        2
    };

    // Tier 1 (`01-exact`): strictly requires coverage within a SINGLE dominant
    // constant-offset band (1D Hough peak or tightly offset-consistent single run).
    // Disjoint reordered scenes (e.g. swapped halves) NEVER sum into `01-exact`.
    let single_offset_run = hough_run.as_ref().unwrap_or(primary);
    let exact_cov_a = (single_offset_run.hits as f64 / a.frames.len() as f64).clamp(0.0, 1.0);
    let exact_cov_b = (single_offset_run.hits as f64 / b.frames.len() as f64).clamp(0.0, 1.0);
    let exact_mean_h = single_offset_run.mean_hamming();
    let exact_offset_consistent = single_offset_run.max_offset_dev_ms <= 4_000;
    let exact_metrics = single_offset_run.hits >= min_single_hits
        && exact_offset_consistent
        && dur_ratio >= 0.92
        && exact_cov_a >= 0.85
        && exact_cov_b >= 0.85
        && exact_mean_h <= 18.0;

    if exact_metrics && !flipped && !speed_shifted && !crop_diff {
        let exact_span = (single_offset_run
            .span_a_ms()
            .min(single_offset_run.span_b_ms())
            + step_ms_est)
            .min(dur_short);
        let sim = score_similarity_bps(exact_mean_h, 0.5 * (exact_cov_a + exact_cov_b), 0.65);
        return Some(PairMatch {
            idx_a,
            idx_b,
            id_a: a.id.clone(),
            id_b: b.id.clone(),
            tier: SimilarityTier::Exact,
            media_kind: MediaKind::Video,
            similarity_bps: sim,
            overlap_ms: Some(exact_span as i64),
            match_note: None,
            a_is_longer_hub: a_is_longer,
            flipped: false,
            mean_hamming_x10: (exact_mean_h * 10.0).round() as u32,
        });
    }

    // Tier 2 (`02-high-similar`): strictly evaluated on the SINGLE primary monotonic run
    // (supporting uniform speed shifts 0.80..=1.25, flips, and crops, but rejecting reordered edits).
    let primary_mean_h = primary.mean_hamming();
    let high_similar_metrics = primary.hits >= min_single_hits
        && dur_ratio >= 0.80
        && primary_cov_a >= 0.65
        && primary_cov_b >= 0.65
        && primary_mean_h <= 31.0;

    if exact_metrics || high_similar_metrics {
        let sim = score_similarity_bps(primary_mean_h, 0.5 * (primary_cov_a + primary_cov_b), 0.65);
        let note = compose_variant_note(flipped, speed_shifted, crop_diff);
        return Some(PairMatch {
            idx_a,
            idx_b,
            id_a: a.id.clone(),
            id_b: b.id.clone(),
            tier: SimilarityTier::HighSimilar,
            media_kind: MediaKind::Video,
            similarity_bps: sim,
            overlap_ms: Some(primary_span_ms as i64),
            match_note: note,
            a_is_longer_hub: a_is_longer,
            flipped,
            mean_hamming_x10: (primary_mean_h * 10.0).round() as u32,
        });
    }

    // Tier 3 (`03-clip-overlap`)
    let min_clip_hits = if dur_short < 10_000 { 3 } else { 4 };
    if dur_ratio < 0.85
        && primary_cov_short >= 0.65
        && primary.hits >= min_clip_hits
        && primary_mean_h <= 28.0
    {
        let offset_ms = if a_is_longer {
            primary.start_a_ms
        } else {
            primary.start_b_ms
        };
        let offset_s = offset_ms / 1000;
        let clip_tag = format!("CLIP@{:02}m{:02}s", offset_s / 60, offset_s % 60);
        let note = if flipped {
            format!("FLIP,{clip_tag}")
        } else {
            clip_tag
        };
        let sim = score_similarity_bps(primary_mean_h, primary_cov_short, 0.60);
        return Some(PairMatch {
            idx_a,
            idx_b,
            id_a: a.id.clone(),
            id_b: b.id.clone(),
            tier: SimilarityTier::ClipOverlap,
            media_kind: MediaKind::Video,
            similarity_bps: sim,
            overlap_ms: Some(primary_span_ms as i64),
            match_note: Some(note),
            a_is_longer_hub: a_is_longer,
            flipped,
            mean_hamming_x10: (primary_mean_h * 10.0).round() as u32,
        });
    }

    // Tier 4 (`04-edit-match`)
    let qualifies_edit =
        runs.len() >= 2 || (runs.len() == 1 && primary_span_ms >= 10_000 && primary.hits >= 5);
    if qualifies_edit && total_hits >= 4 && total_cov >= 0.20 && mean_hamming <= 30.0 {
        let base_note = if runs.len() >= 2 {
            format!("EDITx{}", runs.len())
        } else {
            "EDIT".into()
        };
        let note = if flipped {
            format!("FLIP,{base_note}")
        } else {
            base_note
        };
        let sim = score_similarity_bps(mean_hamming, total_cov, 0.50);
        return Some(PairMatch {
            idx_a,
            idx_b,
            id_a: a.id.clone(),
            id_b: b.id.clone(),
            tier: SimilarityTier::EditMatch,
            media_kind: MediaKind::Video,
            similarity_bps: sim,
            overlap_ms: Some(overlap_ms as i64),
            match_note: Some(note),
            a_is_longer_hub: a_is_longer,
            flipped,
            mean_hamming_x10: (mean_hamming * 10.0).round() as u32,
        });
    }

    None
}

/// 1D Hough offset voting (`Delta t = t_B - t_A` in 2-second bins with +-1 bin smoothing)
/// followed by extracting the best monotonic run around the winning peak.
fn extract_hough_peak_run(hits: &[FrameHit]) -> Option<MonotonicRun> {
    if hits.is_empty() {
        return None;
    }
    let mut bins: BTreeMap<i64, u64> = BTreeMap::new();
    for h in hits {
        let delta_s = (i64::from(h.t_b_hs) - i64::from(h.t_a_hs)) as f64 / 100.0;
        let center = (delta_s / 2.0).round() as i64;
        let w = u64::from(32u32.saturating_sub(h.dist));
        for offset in [-1i64, 0, 1] {
            *bins.entry(center + offset).or_insert(0) += w;
        }
    }
    let (&peak_bin, _) = bins.iter().max_by_key(|&(_, w)| w)?;
    let peak_delta_s = (peak_bin as f64) * 2.0;

    // For each `idx_a`, retain the best hit within +-3.5s of `peak_delta_s`.
    let mut per_a: BTreeMap<u16, FrameHit> = BTreeMap::new();
    for &h in hits {
        let delta_s = (i64::from(h.t_b_hs) - i64::from(h.t_a_hs)) as f64 / 100.0;
        if (delta_s - peak_delta_s).abs() <= 3.5 {
            per_a
                .entry(h.idx_a)
                .and_modify(|cur| {
                    if h.dist < cur.dist {
                        *cur = h;
                    }
                })
                .or_insert(h);
        }
    }
    let candidates: Vec<FrameHit> = per_a.into_values().collect();
    if candidates.is_empty() {
        return None;
    }

    // Longest monotonic chain (strictly increasing in `idx_a` and `idx_b`).
    let m = candidates.len();
    let mut dp_len = vec![1usize; m];
    let mut dp_score = vec![0u64; m];
    let mut prev = vec![None::<usize>; m];
    for i in 0..m {
        dp_score[i] = u64::from(32u32.saturating_sub(candidates[i].dist));
        for j in 0..i {
            if candidates[j].idx_a < candidates[i].idx_a
                && candidates[j].idx_b < candidates[i].idx_b
            {
                let cand_len = dp_len[j] + 1;
                let cand_score = dp_score[j] + u64::from(32u32.saturating_sub(candidates[i].dist));
                if (cand_len, cand_score) > (dp_len[i], dp_score[i]) {
                    dp_len[i] = cand_len;
                    dp_score[i] = cand_score;
                    prev[i] = Some(j);
                }
            }
        }
    }
    let best_end = (0..m).max_by_key(|&i| (dp_len[i], dp_score[i]))?;
    let mut chain = Vec::new();
    let mut cur = Some(best_end);
    while let Some(i) = cur {
        chain.push(candidates[i]);
        cur = prev[i];
    }
    chain.reverse();
    Some(summarize_run(&chain))
}

/// Extract disjoint maximal monotonic runs supporting speed factors `0.80..=1.25`
/// and multi-segment compilation edits.
fn extract_monotonic_runs(hits: &[FrameHit], min_track_len: usize) -> Vec<MonotonicRun> {
    let min_run_len = if min_track_len <= 1 { 1 } else { 2 };
    let mut used_a: HashSet<u16> = HashSet::new();
    let mut used_b: HashSet<u16> = HashSet::new();
    let mut runs = Vec::new();

    for _ in 0..16 {
        let active: Vec<FrameHit> = hits
            .iter()
            .copied()
            .filter(|h| !used_a.contains(&h.idx_a) && !used_b.contains(&h.idx_b))
            .collect();
        if active.len() < min_run_len {
            break;
        }
        let m = active.len();
        let mut dp_len = vec![1usize; m];
        let mut dp_score = vec![0u64; m];
        let mut prev = vec![None::<usize>; m];

        for i in 0..m {
            dp_score[i] = u64::from(32u32.saturating_sub(active[i].dist));
            let hi = active[i];
            for j in (0..i).rev() {
                let hj = active[j];
                if hj.t_a_hs + 3200 < hi.t_a_hs {
                    break;
                }
                if hj.idx_a >= hi.idx_a || hj.idx_b >= hi.idx_b {
                    continue;
                }
                if hi.t_a_hs <= hj.t_a_hs || hi.t_b_hs <= hj.t_b_hs {
                    continue;
                }
                let dt_a = f64::from(hi.t_a_hs - hj.t_a_hs) / 100.0;
                let dt_b = f64::from(hi.t_b_hs - hj.t_b_hs) / 100.0;
                if dt_a > 32.0 || dt_b > 40.0 {
                    continue;
                }
                // Allow speed factor 0.80..=1.25 plus +-2.5s keyframe sampling jitter.
                if dt_b < 0.80 * dt_a - 2.5 || dt_b > 1.25 * dt_a + 2.5 {
                    continue;
                }
                let cand_len = dp_len[j] + 1;
                let cand_score = dp_score[j] + u64::from(32u32.saturating_sub(hi.dist));
                if (cand_len, cand_score) > (dp_len[i], dp_score[i]) {
                    dp_len[i] = cand_len;
                    dp_score[i] = cand_score;
                    prev[i] = Some(j);
                }
            }
        }

        let Some(best_end) = (0..m).max_by_key(|&i| (dp_len[i], dp_score[i])) else {
            break;
        };
        if dp_len[best_end] < min_run_len {
            break;
        }

        let mut chain = Vec::with_capacity(dp_len[best_end]);
        let mut cur = Some(best_end);
        while let Some(i) = cur {
            let h = active[i];
            used_a.insert(h.idx_a);
            used_b.insert(h.idx_b);
            chain.push(h);
            cur = prev[i];
        }
        chain.reverse();
        runs.push(summarize_run(&chain));
        if min_run_len == 1 {
            break;
        }
    }

    runs
}

fn summarize_run(chain: &[FrameHit]) -> MonotonicRun {
    let first = chain[0];
    let last = chain[chain.len() - 1];
    let sum_dist: u64 = chain.iter().map(|h| u64::from(h.dist)).sum();
    let mut deltas: Vec<i64> = chain
        .iter()
        .map(|h| (i64::from(h.t_b_hs) - i64::from(h.t_a_hs)) * 10)
        .collect();
    deltas.sort_unstable();
    let median_delta = deltas[deltas.len() / 2];
    let max_offset_dev_ms = deltas
        .iter()
        .map(|&d| d.abs_diff(median_delta))
        .max()
        .unwrap_or(0);
    MonotonicRun {
        hits: chain.len(),
        start_a_ms: u64::from(first.t_a_hs) * 10,
        end_a_ms: u64::from(last.t_a_hs) * 10,
        start_b_ms: u64::from(first.t_b_hs) * 10,
        end_b_ms: u64::from(last.t_b_hs) * 10,
        sum_dist,
        max_offset_dev_ms,
    }
}

fn estimate_frame_step_ms(duration_ms: u64, frame_count: usize) -> u64 {
    if frame_count <= 1 || duration_ms == 0 {
        1000
    } else {
        (duration_ms / (frame_count as u64)).clamp(500, 4000)
    }
}

fn crops_differ(a: [u8; 4], b: [u8; 4]) -> bool {
    a.iter()
        .zip(b.iter())
        .any(|(&ca, &cb)| ca.abs_diff(cb) >= 16)
}

fn compose_variant_note(flipped: bool, speed_shifted: bool, crop_diff: bool) -> Option<String> {
    let mut parts = Vec::new();
    if flipped {
        parts.push("FLIP");
    }
    if speed_shifted {
        parts.push("SPEED");
    }
    if crop_diff {
        parts.push("CROP");
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(","))
    }
}

fn score_similarity_bps(mean_hamming: f64, coverage: f64, hamming_weight: f64) -> i64 {
    let h_term = (1.0 - mean_hamming / 64.0).clamp(0.0, 1.0);
    let c_term = coverage.clamp(0.0, 1.0);
    let score = (hamming_weight * h_term + (1.0 - hamming_weight) * c_term) * 10_000.0;
    score.round().clamp(1.0, 9999.0) as i64
}
