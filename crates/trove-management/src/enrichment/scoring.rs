//! Beets-style normalized distance scoring (0..=10000 bps) and dual-threshold
//! acceptance gates for enrichment candidates.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use unicode_normalization::UnicodeNormalization;

/// Strong-match minimum confidence (85.00%).
pub const STRONG_CONFIDENCE_THRESHOLD_BPS: u16 = 8_500;
/// Strong-match minimum margin between top-1 and top-2 distinct candidates (10.00%).
pub const STRONG_GAP_THRESHOLD_BPS: u16 = 1_000;
/// Medium-match minimum confidence (65.00%).
pub const MEDIUM_CONFIDENCE_THRESHOLD_BPS: u16 = 6_500;
/// Low-match minimum confidence (40.00%).
pub const LOW_CONFIDENCE_THRESHOLD_BPS: u16 = 4_000;

/// Recommendation tier assigned by the dual-threshold gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recommendation {
    None,
    Low,
    Medium,
    Strong,
}

impl Recommendation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::Strong => "strong",
        }
    }

    pub fn parse(raw: &str) -> Self {
        match raw {
            "strong" => Self::Strong,
            "medium" => Self::Medium,
            "low" => Self::Low,
            _ => Self::None,
        }
    }
}

/// Observed local work hints used to cross-check candidate quality and detect
/// critical mismatches (e.g. duration or year conflicts).
#[derive(Clone, Debug, Default)]
pub struct WorkScoringContext {
    pub title: String,
    pub authors: Vec<String>,
    pub published_year: Option<i32>,
    pub duration_ms: Option<u64>,
    pub source_url: Option<String>,
}

/// Candidate attributes evaluated against [`WorkScoringContext`].
#[derive(Clone, Debug)]
pub struct CandidateScoringInput {
    pub matched_key_kind: String,
    pub reported_confidence_bps: u16,
    pub candidate_title: Option<String>,
    pub candidate_authors: Vec<String>,
    pub candidate_published_year: Option<i32>,
    pub candidate_duration_ms: Option<u64>,
    pub candidate_source_url: Option<String>,
}

/// Normalized Beets-style distance score for one candidate.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistanceScore {
    pub distance_bps: u16,
    pub confidence_bps: u16,
    pub recommendation: Recommendation,
    pub penalty_breakdown: BTreeMap<String, u16>,
    pub capped_by_critical_mismatch: bool,
}

/// Score a single candidate against the target work's observed metadata before
/// evaluating the top-1 vs top-2 margin gate.
pub fn score_candidate(ctx: &WorkScoringContext, input: &CandidateScoringInput) -> DistanceScore {
    let reported = input.reported_confidence_bps.min(10_000);
    let mut penalties: BTreeMap<String, u16> = BTreeMap::new();
    let mut distance: u32 = u32::from(10_000u16.saturating_sub(reported));
    let mut critical_cap = false;

    let is_exact_key = matches!(
        input.matched_key_kind.as_str(),
        "canonical_external_id" | "content_hash" | "url" | "sidecar"
    );

    // Base penalty for fuzzy key kinds when provider reported very high score without exact ID.
    if !is_exact_key {
        let key_penalty: u16 = match input.matched_key_kind.as_str() {
            "release_code" => 200,
            "title_hints" => 600,
            _ => 400,
        };
        if key_penalty > 0 {
            penalties.insert("key_kind".into(), key_penalty);
            distance = distance.saturating_add(u32::from(key_penalty));
        }
    }

    // Title similarity check (only penalizes fuzzy queries; exact IDs/sidecars may improve
    // raw filenames like "IMG_001.mp4" into real canonical titles!).
    if !is_exact_key
        && let Some(cand_title) = input.candidate_title.as_deref()
        && !ctx.title.trim().is_empty()
    {
        let sim_bps = token_jaccard_bps(&ctx.title, cand_title);
        let title_penalty = ((10_000u32.saturating_sub(u32::from(sim_bps))) * 35 / 100) as u16;
        if title_penalty > 0 {
            penalties.insert("title_mismatch".into(), title_penalty);
            distance = distance.saturating_add(u32::from(title_penalty));
        }
    }

    // Author overlap check when BOTH work and candidate report authors.
    if !ctx.authors.is_empty() && !input.candidate_authors.is_empty() {
        let work_authors: BTreeSet<String> = ctx
            .authors
            .iter()
            .map(|a| normalize_text(a))
            .filter(|a| !a.is_empty())
            .collect();
        let cand_authors: BTreeSet<String> = input
            .candidate_authors
            .iter()
            .map(|a| normalize_text(a))
            .filter(|a| !a.is_empty())
            .collect();
        if !work_authors.is_empty()
            && !cand_authors.is_empty()
            && work_authors.is_disjoint(&cand_authors)
        {
            let penalty = if is_exact_key { 400 } else { 1_800 };
            penalties.insert("author_mismatch".into(), penalty);
            distance = distance.saturating_add(u32::from(penalty));
            if !is_exact_key {
                critical_cap = true;
            }
        }
    }

    // Published year consistency check.
    if let (Some(wy), Some(cy)) = (ctx.published_year, input.candidate_published_year) {
        let diff = (wy - cy).unsigned_abs();
        if diff >= 3 {
            let penalty = if is_exact_key { 800 } else { 2_500 };
            penalties.insert("year_mismatch".into(), penalty);
            distance = distance.saturating_add(u32::from(penalty));
            critical_cap = true;
        } else if diff > 0 {
            let penalty = (diff.min(2) * 300) as u16;
            penalties.insert("year_delta".into(), penalty);
            distance = distance.saturating_add(u32::from(penalty));
        }
    }

    // Duration consistency check (if both known and > 10s).
    if let (Some(wd), Some(cd)) = (ctx.duration_ms, input.candidate_duration_ms)
        && wd >= 10_000
        && cd >= 10_000
    {
        let diff = wd.abs_diff(cd);
        let max_d = wd.max(cd);
        let ratio_bps = (diff.saturating_mul(10_000) / max_d) as u16;
        if ratio_bps >= 2_500 {
            let penalty = 2_500u16;
            penalties.insert("duration_mismatch".into(), penalty);
            distance = distance.saturating_add(u32::from(penalty));
            critical_cap = true;
        } else if ratio_bps >= 1_000 {
            let penalty = 700u16;
            penalties.insert("duration_delta".into(), penalty);
            distance = distance.saturating_add(u32::from(penalty));
        }
    }

    let distance_bps = distance.min(10_000) as u16;
    let confidence_bps = 10_000u16.saturating_sub(distance_bps);
    let recommendation = classify_single_recommendation(confidence_bps, critical_cap);

    DistanceScore {
        distance_bps,
        confidence_bps,
        recommendation,
        penalty_breakdown: penalties,
        capped_by_critical_mismatch: critical_cap,
    }
}

/// Apply the dual-threshold margin gate (`strong` requires `confidence >= 8500`
/// AND `(top1 - top2) >= 1000` AND no critical mismatch cap) across all candidates
/// for one work.
///
/// Candidates that agree on the exact same `canonical_external_id` do not compete
/// against each other for the top-2 gap check. Non-canonical local observations
/// (`canonical_external_id == None`, such as `.nfo` or archive sidecars describing
/// the same local work) do not compete against canonical provider identity matches.
pub fn apply_dual_threshold_gate(scores: &mut [(Option<String>, DistanceScore)]) {
    if scores.is_empty() {
        return;
    }

    // Evaluate the identity-ambiguity margin across candidates that assert a
    // canonical external identity (`Some(canonical_external_id)`).
    let top1_canonical_entry = scores
        .iter()
        .filter_map(|(canon, score)| canon.as_deref().map(|id| (id, score.confidence_bps)))
        .max_by_key(|(_, conf)| *conf)
        .map(|(id, conf)| (id.to_owned(), conf));

    let (top1_canon_id, canon_gap_ok) = if let Some((top1_id, top1_conf)) = top1_canonical_entry {
        let top2_conf = scores
            .iter()
            .filter_map(|(canon, score)| {
                canon
                    .as_deref()
                    .filter(|id| *id != top1_id.as_str())
                    .map(|_| score.confidence_bps)
            })
            .max()
            .unwrap_or(0);
        let gap_ok = top1_conf.saturating_sub(top2_conf) >= STRONG_GAP_THRESHOLD_BPS;
        (Some(top1_id), gap_ok)
    } else {
        (None, false)
    };

    for (canon, score) in scores.iter_mut() {
        if score.capped_by_critical_mismatch {
            // Critical mismatch strictly caps recommendation at Medium (never Strong).
            score.recommendation = if score.confidence_bps >= MEDIUM_CONFIDENCE_THRESHOLD_BPS {
                Recommendation::Medium
            } else if score.confidence_bps >= LOW_CONFIDENCE_THRESHOLD_BPS {
                Recommendation::Low
            } else {
                Recommendation::None
            };
        } else if let Some(canon_id) = canon.as_deref() {
            let same_as_top1 = top1_canon_id.as_deref() == Some(canon_id);
            if score.confidence_bps >= STRONG_CONFIDENCE_THRESHOLD_BPS
                && same_as_top1
                && canon_gap_ok
            {
                score.recommendation = Recommendation::Strong;
            } else if score.confidence_bps >= MEDIUM_CONFIDENCE_THRESHOLD_BPS {
                score.recommendation = Recommendation::Medium;
            } else if score.confidence_bps >= LOW_CONFIDENCE_THRESHOLD_BPS {
                score.recommendation = Recommendation::Low;
            } else {
                score.recommendation = Recommendation::None;
            }
        } else {
            score.recommendation = classify_single_recommendation(
                score.confidence_bps,
                score.capped_by_critical_mismatch,
            );
        }
    }
}

fn classify_single_recommendation(confidence_bps: u16, critical_cap: bool) -> Recommendation {
    if !critical_cap && confidence_bps >= STRONG_CONFIDENCE_THRESHOLD_BPS {
        Recommendation::Strong
    } else if confidence_bps >= MEDIUM_CONFIDENCE_THRESHOLD_BPS {
        Recommendation::Medium
    } else if confidence_bps >= LOW_CONFIDENCE_THRESHOLD_BPS {
        Recommendation::Low
    } else {
        Recommendation::None
    }
}

fn normalize_text(raw: &str) -> String {
    raw.nfkc()
        .flat_map(char::to_lowercase)
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn token_jaccard_bps(lhs: &str, rhs: &str) -> u16 {
    let a: BTreeSet<String> = normalize_text(lhs)
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    let b: BTreeSet<String> = normalize_text(rhs)
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    if a.is_empty() || b.is_empty() {
        return 0;
    }
    let inter = a.intersection(&b).count() as u64;
    let union = a.union(&b).count() as u64;
    ((inter * 10_000) / union.max(1)) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic_score(confidence_bps: u16, capped: bool) -> DistanceScore {
        DistanceScore {
            distance_bps: 10_000u16.saturating_sub(confidence_bps),
            confidence_bps,
            recommendation: classify_single_recommendation(confidence_bps, capped),
            penalty_breakdown: BTreeMap::new(),
            capped_by_critical_mismatch: capped,
        }
    }

    #[test]
    fn local_sidecar_does_not_demote_canonical_provider_candidate() {
        let mut scores = vec![
            (None, synthetic_score(9_200, false)),
            (
                Some("trove.provider-a::work:1001".into()),
                synthetic_score(9_600, false),
            ),
        ];
        apply_dual_threshold_gate(&mut scores);
        assert_eq!(scores[0].1.recommendation, Recommendation::Strong);
        assert_eq!(scores[1].1.recommendation, Recommendation::Strong);
    }

    #[test]
    fn competing_distinct_canonical_candidates_within_margin_demote_to_medium() {
        let mut scores = vec![
            (
                Some("trove.provider-a::work:1001".into()),
                synthetic_score(9_400, false),
            ),
            (
                Some("trove.provider-a::work:1002".into()),
                synthetic_score(8_900, false),
            ),
        ];
        apply_dual_threshold_gate(&mut scores);
        assert_eq!(scores[0].1.recommendation, Recommendation::Medium);
        assert_eq!(scores[1].1.recommendation, Recommendation::Medium);
    }

    #[test]
    fn critical_mismatch_strictly_caps_recommendation_at_medium() {
        let mut scores = vec![(
            Some("trove.provider-a::work:1001".into()),
            synthetic_score(9_600, true),
        )];
        apply_dual_threshold_gate(&mut scores);
        assert_eq!(scores[0].1.recommendation, Recommendation::Medium);
    }
}
