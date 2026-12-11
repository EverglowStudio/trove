//! Atomic similar-media inspection, canonicalization, undo, ignore, trash purge,
//! and high-confidence auto-preview operations backed by CRDT SchemaSet v3 and
//! the existing `recently_deleted` / CAS reclamation lifecycle.
mod ops;
#[cfg(test)]
mod tests;

use crate::{Error, Management, Result, recently_deleted::TrashScope, rpc::MAX_CONTROL_BYTES};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const MAX_REQUEST_BYTES: usize = 64 * 1024;
pub const DEFAULT_PREVIEW_AUTO_LIMIT: u32 = 100;
pub const MAX_PREVIEW_AUTO_LIMIT: u32 = 10_000;

/// Canonical lowercase BLAKE3 hex digest of an empty 0-byte payload (`blake3::hash(b"")`).
pub const EMPTY_BLAKE3_HASH: &str =
    "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";

/// Clarity warning bitmask matching `trove-media-analysis::contract::CLARITY_FLAG_UPSCALE_SUSPECTED`.
pub const CLARITY_FLAG_UPSCALE_SUSPECTED: i64 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Inspect {
        workspace_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rank: Option<i64>,
    },
    Canonicalize {
        workspace_id: String,
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_rank: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_file_id: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        merge_ranks: Vec<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        merge_file_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_keep_size: Option<u64>,
    },
    Undo {
        workspace_id: String,
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        canonicalize_id: Option<String>,
    },
    Ignore {
        workspace_id: String,
        command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_id: Option<String>,
    },
    PurgeCanonicalized {
        workspace_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        canonicalize_id: Option<String>,
        #[serde(default)]
        dry_run: bool,
    },
    PreviewAuto {
        workspace_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
}

impl Command {
    pub fn workspace_id(&self) -> &str {
        match self {
            Self::Inspect { workspace_id, .. }
            | Self::Canonicalize { workspace_id, .. }
            | Self::Undo { workspace_id, .. }
            | Self::Ignore { workspace_id, .. }
            | Self::PurgeCanonicalized { workspace_id, .. }
            | Self::PreviewAuto { workspace_id, .. } => workspace_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterMemberInfo {
    pub file_id: String,
    pub edge_id: String,
    pub cas_hash: String,
    pub file_size: u64,
    pub media_type: String,
    pub rank: i64,
    pub clarity_score: i64,
    pub clarity_grade: String,
    pub clarity_flags: i64,
    pub effective_resolution: i64,
    pub similarity_bps: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_note: Option<String>,
    pub title: String,
    pub work_count: usize,
    pub artifact_count: usize,
    pub work_ids: Vec<String>,
    pub artifact_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoCandidate {
    pub cluster_id: String,
    pub cluster_key: String,
    pub tier: String,
    pub media_kind: String,
    pub keep_file_id: String,
    pub keep_rank: i64,
    pub keep_cas_hash: String,
    pub keep_file_size: u64,
    pub keep_clarity_score: i64,
    pub keep_clarity_grade: String,
    pub keep_effective_resolution: i64,
    pub keep_title: String,
    pub member_count: usize,
    pub distinct_cas_count: usize,
    pub losing_cas_count: usize,
    pub reclaimable_bytes: u64,
    pub savings_band: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    Inspect {
        cluster_id: String,
        cluster_key: String,
        tier: String,
        media_kind: String,
        member_count: usize,
        distinct_cas_count: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected_rank: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected_file_id: Option<String>,
        reclaimable_bytes: u64,
        savings_band: String,
        members: Vec<ClusterMemberInfo>,
    },
    Canonicalize {
        canonicalize_id: String,
        cluster_key: String,
        keep_file_id: String,
        repointed_artifacts: usize,
        trashed_count: usize,
        losing_cas_count: usize,
        reclaimable_bytes: u64,
        cluster_dissolved: bool,
        trash_ids: Vec<String>,
    },
    Undo {
        canonicalize_id: String,
        cluster_key: String,
        restored_members: usize,
        removed_repoints: usize,
    },
    Ignore {
        ignore_signature: String,
        cluster_key: String,
        tier: String,
        cluster_dissolved: bool,
    },
    PurgeCanonicalized {
        dry_run: bool,
        expired_count: u64,
        reclaimed_count: u64,
        reclaimed_bytes: u64,
        retained_count: u64,
        already_absent_count: u64,
    },
    PreviewAuto {
        candidates: Vec<AutoCandidate>,
        total_clusters: usize,
        total_reclaimable_bytes: u64,
    },
}

pub fn decode(bytes: &[u8]) -> Result<Command> {
    if bytes.is_empty() || bytes.len() > MAX_REQUEST_BYTES {
        return Err(Error::Invalid("bounded similar-media command required"));
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid similar-media command"))
}

pub fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > MAX_CONTROL_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

/// Parse a mounted `similar-media` file path matching basename `^(G\d{5,})\s+#(\d{2,})\s+\[`
/// into `(cluster_key, rank)`.
pub fn parse_mounted_path(path: &Path) -> std::result::Result<(String, i64), &'static str> {
    let name = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .ok_or("mounted path must have a valid UTF-8 filename")?;
    parse_mounted_basename(name)
}

/// Parse a rendered `similar-media` basename `^(G\d{5,})\s+#(\d{2,})\s+\[` into `(cluster_key, rank)`.
pub fn parse_mounted_basename(name: &str) -> std::result::Result<(String, i64), &'static str> {
    let rest = name
        .strip_prefix('G')
        .ok_or("filename must start with G<digits> #<rank> [")?;
    let key_digits_len = rest
        .bytes()
        .take_while(|b| b.is_ascii_digit())
        .count();
    if key_digits_len < 5 {
        return Err("cluster key must have at least 5 digits (e.g. G00012)");
    }
    let cluster_key = &name[..1 + key_digits_len];
    let after_key = &rest[key_digits_len..];
    let ws1_len = after_key
        .char_indices()
        .take_while(|(_, ch)| ch.is_whitespace())
        .last()
        .map(|(idx, ch)| idx + ch.len_utf8())
        .unwrap_or(0);
    if ws1_len == 0 {
        return Err("expected whitespace after cluster key");
    }
    let after_ws1 = &after_key[ws1_len..];
    let after_hash = after_ws1
        .strip_prefix('#')
        .ok_or("expected #<rank> after cluster key")?;
    let rank_digits_len = after_hash
        .bytes()
        .take_while(|b| b.is_ascii_digit())
        .count();
    if rank_digits_len < 2 {
        return Err("rank must have at least 2 digits (e.g. #01)");
    }
    let rank = after_hash[..rank_digits_len]
        .parse::<i64>()
        .map_err(|_| "rank overflow")?;
    if rank <= 0 {
        return Err("rank must be positive");
    }
    let after_rank = &after_hash[rank_digits_len..];
    let ws2_len = after_rank
        .char_indices()
        .take_while(|(_, ch)| ch.is_whitespace())
        .last()
        .map(|(idx, ch)| idx + ch.len_utf8())
        .unwrap_or(0);
    if ws2_len == 0 {
        return Err("expected whitespace after rank");
    }
    if !after_rank[ws2_len..].starts_with('[') {
        return Err("expected '[' clarity bracket after rank");
    }
    Ok((cluster_key.to_owned(), rank))
}

pub(crate) fn is_empty_media_file(file_size: u64, cas_hash: &str) -> bool {
    file_size == 0 || cas_hash.is_empty() || cas_hash.eq_ignore_ascii_case(EMPTY_BLAKE3_HASH)
}

impl Management {
    pub async fn similar_media(&self, scope: &TrashScope, command: Command) -> Result<Reply> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        scope.require(command.workspace_id())?;
        match command {
            Command::Inspect {
                workspace_id,
                cluster_key,
                cluster_id,
                rank,
            } => {
                self.similar_media_inspect(
                    &workspace_id,
                    cluster_key.as_deref(),
                    cluster_id.as_deref(),
                    rank,
                )
                .await
            }
            Command::Canonicalize {
                workspace_id,
                command_id,
                cluster_key,
                cluster_id,
                keep_rank,
                keep_file_id,
                merge_ranks,
                merge_file_ids,
                expected_keep_size,
            } => {
                Box::pin(self.similar_media_canonicalize(
                    scope,
                    ops::CanonicalizeParams {
                        workspace_id,
                        command_id,
                        cluster_key,
                        cluster_id,
                        keep_rank,
                        keep_file_id,
                        merge_ranks,
                        merge_file_ids,
                        expected_keep_size,
                    },
                ))
                .await
            }
            Command::Undo {
                workspace_id,
                command_id,
                canonicalize_id,
            } => {
                Box::pin(self.similar_media_undo(
                    scope,
                    &workspace_id,
                    &command_id,
                    canonicalize_id.as_deref(),
                ))
                .await
            }
            Command::Ignore {
                workspace_id,
                command_id,
                cluster_key,
                cluster_id,
            } => {
                Box::pin(self.similar_media_ignore(
                    &workspace_id,
                    &command_id,
                    cluster_key.as_deref(),
                    cluster_id.as_deref(),
                ))
                .await
            }
            Command::PurgeCanonicalized {
                workspace_id,
                canonicalize_id,
                dry_run,
            } => {
                Box::pin(self.similar_media_purge_canonicalized(
                    &workspace_id,
                    canonicalize_id.as_deref(),
                    dry_run,
                ))
                .await
            }
            Command::PreviewAuto {
                workspace_id,
                limit,
            } => self.similar_media_preview_auto(&workspace_id, limit).await,
        }
    }
}
