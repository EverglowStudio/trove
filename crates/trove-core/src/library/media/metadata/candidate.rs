//! Provider-independent evidence shared by offline imports, plugins and enrichment.
use super::scoring::{CandidateScoringInput, DistanceScore, WorkScoringContext, score_candidate};
use crate::library::catalog::sidecar::ParsedSidecarMetadata;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
/// Normalized author payload carried inside an [`EnrichmentCandidatePatch`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrichmentAuthor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_id: Option<String>,
    pub display_name: String,
    pub role: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
}

/// Normalized tag payload carried inside an [`EnrichmentCandidatePatch`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrichmentTag {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

/// Unified candidate metadata patch persisted in `trove_enrich_candidate.patch_json`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnrichmentCandidatePatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_work_external_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_scope: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_rating: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_ai_generated: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub authors: Vec<EnrichmentAuthor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<EnrichmentTag>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub ext: Map<String, Value>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub field_confidence_bps: BTreeMap<String, u16>,
}

impl EnrichmentCandidatePatch {
    pub fn digest(
        &self,
        source_kind: &str,
        source_id: &str,
        canonical_external_id: Option<&str>,
    ) -> serde_json::Result<String> {
        let payload = serde_json::to_vec(&(
            "trove:enrich:candidate:v1",
            source_kind,
            source_id,
            canonical_external_id,
            self,
        ))?;
        Ok(blake3::hash(&payload).to_hex().to_string())
    }

    pub fn is_empty(&self) -> bool {
        self.title.is_none()
            && self.aliases.is_empty()
            && self.summary.is_none()
            && self.body_text.is_none()
            && self.body_format.is_none()
            && self.published_ms.is_none()
            && self.published_at.is_none()
            && self.source_url.is_none()
            && self.content_rating.is_none()
            && self.is_ai_generated.is_none()
            && self.authors.is_empty()
            && self.tags.is_empty()
            && self.ext.is_empty()
            && self.canonical_work_external_id.is_none()
    }
}

impl From<&ParsedSidecarMetadata> for EnrichmentCandidatePatch {
    fn from(parsed: &ParsedSidecarMetadata) -> Self {
        EnrichmentCandidatePatch {
            provider_id: None,
            canonical_work_external_id: None,
            account_scope: None,
            title: parsed.title.clone(),
            aliases: parsed.aliases.clone(),
            summary: parsed.summary.clone(),
            body_text: parsed.body_text.clone(),
            body_format: parsed.body_format.clone(),
            published_ms: parsed.published_ms,
            duration_ms: None,
            published_at: parsed.published_at.clone(),
            source_url: parsed.source_url.clone(),
            content_rating: None,
            is_ai_generated: None,
            authors: parsed
                .authors
                .iter()
                .map(|a| EnrichmentAuthor {
                    external_id: a.external_id.clone(),
                    display_name: a.name.clone(),
                    role: a.role.clone(),
                    aliases: a.aliases.clone(),
                    source_url: a.source_url.clone(),
                })
                .collect(),
            tags: parsed
                .tags
                .iter()
                .map(|t| EnrichmentTag {
                    namespace: t.namespace.clone(),
                    key: t.name.clone(),
                    display_name: Some(t.name.clone()),
                    aliases: Vec::new(),
                })
                .collect(),
            ext: parsed.ext.clone(),
            field_confidence_bps: BTreeMap::new(),
        }
    }
}

impl EnrichmentCandidatePatch {
    pub fn score(
        &self,
        ctx: &WorkScoringContext,
        key: &str,
        confidence: u16,
        year: Option<i32>,
    ) -> DistanceScore {
        score_candidate(
            ctx,
            &CandidateScoringInput {
                matched_key_kind: key.into(),
                reported_confidence_bps: confidence,
                candidate_title: self.title.clone(),
                candidate_authors: self
                    .authors
                    .iter()
                    .map(|a| a.display_name.clone())
                    .collect(),
                candidate_published_year: year,
                candidate_duration_ms: self.duration_ms,
                candidate_source_url: self.source_url.clone(),
            },
        )
    }
}

/// Stable ordering shared by routed automatic decisions and explicit per-field selections.
/// Smaller keys win. Digest only breaks ties between equivalently ranked evidence.
pub fn field_rank(
    tier: u8,
    priority: u16,
    field_confidence: u16,
    confidence: u16,
    evidence: &str,
) -> (std::cmp::Reverse<(u8, u16, u16, u16)>, &str) {
    (
        std::cmp::Reverse((tier, priority, field_confidence, confidence)),
        evidence,
    )
}
