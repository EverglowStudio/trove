//! Real `weft-plugin-sdk` self-exec provider streaming bytes from a local HTTP/1.1 source URL
//! (directly or via a real HTTP `CONNECT` proxy server).
//!
//! Supports:
//! - Streaming arbitrarily large payloads (including 2 GiB) over 1 TCP connection in
//!   `<= MAX_CHUNK_BYTES` (256 KiB) `ReadFrame`s with constant O(256 KiB) memory.
//! - Subscription discovery (`PublicIdentity`, `creator/...`) with valid Catalog v4 metadata,
//!   checkpoint-aware incremental updates, multi-item / multi-page pagination, confirmed skips
//!   (`confirmed_skips` + `skip_counts`), empty directories, and file-gated transient last-item
//!   failures.
//! - Explicit 429 / `Retry-After` rate-limit mode (`ROLLING_PROVIDER_MODE=rate_limit_429`)
//!   for testing `ProviderHold` + `ProviderWindow` persistence across host cutovers.

use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    io::Write as _,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixListener},
};
use trove_core::library::{
    catalog::{SubscriptionInitialWindowKind, SubscriptionKind, SubscriptionVideoQuality},
    views::{
        ProviderManifestMetadata, ProviderSubscriptionCapabilities, SubscriptionTargetCapabilities,
    },
};
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, CancellationToken, ConnectError, DiscoverRequest,
    DiscoveryFrame, DiscoverySkip, DiscoveryStream, ErrorDetail, MAX_CHUNK_BYTES, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, REQUEST_CAPACITY_DETAIL, ReadFrame, ReadRequest,
    RequestCapacity, Server, SkipReason, SkipUnit, Target,
    incremental_discovery::Start as Boundary,
};

pub const PROVIDER_ID: &str = "rolling.fixture";
pub const PROVIDER_ARTIFACT_V1: &str = "rolling-v1";
pub const S1_SUB_TARGET: &str = "creator/s1-history";
pub const S1_FILE_ID: &str = "s1-large";
pub const S2_SUB_TARGET: &str = "creator/s2-ordinary";
pub const S2_FILE_ID: &str = "s2-ordinary-file";
pub const T2_SUB_TARGET: &str = "creator/t2-reupgrade";
pub const T2_FILE_ID: &str = "t2-reupgrade";
pub const RATE_LIMIT_SUB_TARGET: &str = "creator/rate-limited";
pub const EXTERNAL_FORMAT_NAME: &str = "rolling.external.v1";

// Multi-item / multi-page / empty-dir / confirmed-skip / failed-last-item / proxy fixtures.
pub const EMPTY_DIR_SUB_TARGET: &str = "creator/empty-dir";
pub const MULTI_PAGE_SUB_TARGET: &str = "creator/multi-page";
pub const MP_ATT1_ID: &str = "mp-att-1";
pub const MP_ATT2_ID: &str = "mp-att-2";
pub const MP_ITEM3_ID: &str = "mp-item-3";
pub const FAIL_LAST_SUB_TARGET: &str = "creator/fail-last";
pub const FL_ITEM1_ID: &str = "fl-item-1";
pub const FL_ITEM2_ID: &str = "fl-item-2";
pub const FL_ITEM3_ID: &str = "fl-item-3";

pub const HIST_MULTI_PAGE_SUB_TARGET: &str = "creator/hist-multi-page";
pub const HMP_ATT1_ID: &str = "hmp-att-1";
pub const HMP_ATT2_ID: &str = "hmp-att-2";
pub const HMP_ITEM3_ID: &str = "hmp-item-3";
pub const HIST_FAIL_LAST_SUB_TARGET: &str = "creator/hist-fail-last";
pub const HFL_ITEM1_ID: &str = "hfl-item-1";
pub const HFL_ITEM2_ID: &str = "hfl-item-2";
pub const HFL_ITEM3_ID: &str = "hfl-item-3";

pub const PROXY_MULTI_SUB_TARGET: &str = "creator/proxy-multi";
pub const PROXY_FILE_ID: &str = "proxy-large-file";
pub const PROXY_FILE_2_ID: &str = "proxy-large-file-2";

// Wave F3-B fencing matrix E2E fixtures (P1 #1, #4, #5, #6, #7).
pub const P1_LOST_NOTIFY_ID: &str = "p1-lost-notify";
pub const P1_LOST_NOTIFY_BYTES: u64 = 1024 * 1024 + 19;
pub const P1_UNACK_PRESERVE_ID: &str = "p1-unack-preserve";
pub const P1_UNACK_PRESERVE_BYTES: u64 = 128 * 1024 + 7;

pub const P1_EXCLUSION_SUB_TARGET: &str = "creator/p1-exclusion";
pub const P1_EXCL_ORIG_ID: &str = "p1-excl-orig";
pub const P1_EXCL_ORIG_BYTES: u64 = 256 * 1024 + 11;
pub const P1_EXCL_1080_ID: &str = "p1-excl-1080";
pub const P1_EXCL_1080_BYTES: u64 = 256 * 1024 + 23;
pub const P1_EXCL_TRIGGER_ID: &str = "p1-excl-trigger";
pub const P1_EXCL_TRIGGER_BYTES: u64 = 256 * 1024 + 29;

pub const P1_RESUME_FILE_ID: &str = "p1-resume-file";
pub const P1_RESUME_FILE_BYTES: u64 = 4 * 1024 * 1024 + 512 * 1024 + 37;

pub const P1_POST_429_SUB_TARGET: &str = "creator/p1-post-429";
pub const P1_POST_429_SIBLING_SUB_TARGET: &str = "creator/p1-post-429-sibling";
pub const P1_POST_429_FILE_ID: &str = "p1-post-429-file";
pub const P1_POST_429_FILE_BYTES: u64 = 256 * 1024 + 41;

pub const P1_HELD_READ_FILE_ID: &str = "p1-held-read-file";
pub const P1_HELD_READ_FILE_BYTES: u64 = 64 * 1024 + 13;

pub const P1_UNWIND_FILE_ID: &str = "p1-unwind-file";
pub const P1_UNWIND_FILE_BYTES: u64 = 512 * 1024 + 29;

pub const P1_SECONDARY_TAKEOVER_ID: &str = "p1-secondary-takeover";
pub const P1_SECONDARY_TAKEOVER_BYTES: u64 = 1024 * 1024 + 17;

pub fn external_format() -> trove_integration_protocol::Format {
    trove_integration_protocol::Format {
        name: EXTERNAL_FORMAT_NAME.into(),
        version: 1,
    }
}

struct RollingProvider {
    plugin_id: String,
    artifact: String,
    source_url: String,
    s1_bytes: u64,
    s2_bytes: u64,
    t2_bytes: u64,
    mp_bytes: u64,
    proxy_bytes: u64,
    mode: String,
    dispatch_log: Option<PathBuf>,
    read_log: Option<PathBuf>,
    fail_once_dir: Option<PathBuf>,
    proxy_addr: Option<String>,
    proxy_addr_file: Option<PathBuf>,
}

impl RollingProvider {
    fn metadata_bytes(&self) -> Vec<u8> {
        let meta = ProviderManifestMetadata {
            view: None,
            discovery_stats: false,
            quality_upgrade: false,
            quality_views_only_v2: false,
            diagnostics: Vec::new(),
            subscriptions: Some(ProviderSubscriptionCapabilities {
                targets: vec![SubscriptionTargetCapabilities {
                    kind: SubscriptionKind::PublicIdentity,
                    target_prefix: Some("creator/".into()),
                    initial_windows: vec![
                        SubscriptionInitialWindowKind::CurrentMonth,
                        SubscriptionInitialWindowKind::CurrentYear,
                        SubscriptionInitialWindowKind::Since,
                        SubscriptionInitialWindowKind::All,
                        SubscriptionInitialWindowKind::HeadOnly,
                    ],
                    default_initial_window: None,
                    video_qualities: vec![
                        SubscriptionVideoQuality::Best,
                        SubscriptionVideoQuality::All,
                    ],
                    filter_rebind: true,
                    author_username: true,
                    retry_scan: false,
                    continuous_history: true,
                    history_target: true,
                    manual_only: false,
                }],
            }),
        };
        serde_json::to_vec(&meta).expect("serialize provider manifest metadata")
    }

    fn file_target(
        &self,
        author_value: &str,
        work_value: &str,
        work_title: &str,
        media_id: &str,
        display_name: &str,
        size: u64,
    ) -> Target {
        self.variant_file_target(
            author_value,
            work_value,
            work_title,
            media_id,
            media_id,
            "v1",
            display_name,
            None,
            size,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn variant_file_target(
        &self,
        author_value: &str,
        work_value: &str,
        work_title: &str,
        media_value: &str,
        target_id: &str,
        version: &str,
        display_name: &str,
        variant_key: Option<&str>,
        size: u64,
    ) -> Target {
        let mut media = json!({
            "external_id": {
                "namespace": self.plugin_id,
                "value": media_value
            },
            "name": display_name,
            "kind": if variant_key.is_some() { "video" } else { "file" }
        });
        if let Some(variant) = variant_key {
            media["mime"] = json!("video/mp4");
            media["variant_key"] = json!(variant);
            media["is_preferred"] = json!(variant == "original");
        }
        let metadata = json!({
            "author": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": author_value
                }
            },
            "work": {
                "external_id": {
                    "namespace": self.plugin_id,
                    "value": work_value
                },
                "title": work_title
            },
            "media": media
        });
        Target {
            id: target_id.into(),
            display_name: display_name.into(),
            size: Some(size),
            version: version.into(),
            directory: false,
            public_metadata: serde_json::to_vec(&metadata).expect("serialize media metadata"),
            ..Default::default()
        }
    }

    fn p1_exclusion_phase(&self) -> String {
        self.fail_once_dir
            .as_ref()
            .and_then(|dir| fs::read_to_string(dir.join("p1-exclusion.phase")).ok())
            .map(|raw| raw.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "seed".to_owned())
    }

    fn s1_file_target(&self) -> Target {
        self.file_target(
            S1_SUB_TARGET,
            "s1-large-work",
            "S1 Large Rolling Transfer",
            S1_FILE_ID,
            "s1-large.bin",
            self.s1_bytes,
        )
    }

    fn t2_file_target(&self) -> Target {
        self.file_target(
            T2_SUB_TARGET,
            "t2-reupgrade-work",
            "T2 Re-Upgrade Subscription Work",
            T2_FILE_ID,
            "t2-reupgrade.bin",
            self.t2_bytes,
        )
    }

    fn s2_file_target(&self) -> Target {
        self.file_target(
            S2_SUB_TARGET,
            "s2-ordinary-work",
            "S2 Ordinary Incremental Work",
            S2_FILE_ID,
            "s2-ordinary.bin",
            self.s2_bytes,
        )
    }

    fn proxy_file_target(&self) -> Target {
        self.file_target(
            PROXY_MULTI_SUB_TARGET,
            "proxy-large-work-1",
            "Proxy Continuity Transfer 1",
            PROXY_FILE_ID,
            "proxy-large-1.bin",
            self.proxy_bytes,
        )
    }

    fn proxy_file_2_target(&self) -> Target {
        self.file_target(
            PROXY_MULTI_SUB_TARGET,
            "proxy-large-work-2",
            "Proxy Continuity Transfer 2",
            PROXY_FILE_2_ID,
            "proxy-large-2.bin",
            self.proxy_bytes,
        )
    }

    fn known_file_target(&self, id: &str) -> Option<Target> {
        match id {
            S1_FILE_ID => Some(self.s1_file_target()),
            S2_FILE_ID => Some(self.s2_file_target()),
            T2_FILE_ID => Some(self.t2_file_target()),
            PROXY_FILE_ID => Some(self.proxy_file_target()),
            PROXY_FILE_2_ID => Some(self.proxy_file_2_target()),
            MP_ATT1_ID => Some(self.file_target(
                MULTI_PAGE_SUB_TARGET,
                "work-mp-p1",
                "Multi-Page Work 1",
                MP_ATT1_ID,
                "mp-att-1.bin",
                self.mp_bytes,
            )),
            MP_ATT2_ID => Some(self.file_target(
                MULTI_PAGE_SUB_TARGET,
                "work-mp-p1",
                "Multi-Page Work 1",
                MP_ATT2_ID,
                "mp-att-2.bin",
                self.mp_bytes,
            )),
            MP_ITEM3_ID => Some(self.file_target(
                MULTI_PAGE_SUB_TARGET,
                "work-mp-p2",
                "Multi-Page Work 2",
                MP_ITEM3_ID,
                "mp-item-3.bin",
                self.mp_bytes,
            )),
            FL_ITEM1_ID => Some(self.file_target(
                FAIL_LAST_SUB_TARGET,
                "work-fl-1",
                "Fail-Last Work 1",
                FL_ITEM1_ID,
                "fl-item-1.bin",
                self.mp_bytes,
            )),
            FL_ITEM2_ID => Some(self.file_target(
                FAIL_LAST_SUB_TARGET,
                "work-fl-2",
                "Fail-Last Work 2",
                FL_ITEM2_ID,
                "fl-item-2.bin",
                self.mp_bytes,
            )),
            FL_ITEM3_ID => Some(self.file_target(
                FAIL_LAST_SUB_TARGET,
                "work-fl-3",
                "Fail-Last Work 3",
                FL_ITEM3_ID,
                "fl-item-3.bin",
                self.mp_bytes,
            )),
            HMP_ATT1_ID => Some(self.file_target(
                HIST_MULTI_PAGE_SUB_TARGET,
                "work-hmp-p1",
                "History Multi-Page Work 1",
                HMP_ATT1_ID,
                "hmp-att-1.bin",
                self.mp_bytes,
            )),
            HMP_ATT2_ID => Some(self.file_target(
                HIST_MULTI_PAGE_SUB_TARGET,
                "work-hmp-p1",
                "History Multi-Page Work 1",
                HMP_ATT2_ID,
                "hmp-att-2.bin",
                self.mp_bytes,
            )),
            HMP_ITEM3_ID => Some(self.file_target(
                HIST_MULTI_PAGE_SUB_TARGET,
                "work-hmp-p2",
                "History Multi-Page Work 2",
                HMP_ITEM3_ID,
                "hmp-item-3.bin",
                self.mp_bytes,
            )),
            HFL_ITEM1_ID => Some(self.file_target(
                HIST_FAIL_LAST_SUB_TARGET,
                "work-hfl-1",
                "History Fail-Last Work 1",
                HFL_ITEM1_ID,
                "hfl-item-1.bin",
                self.mp_bytes,
            )),
            HFL_ITEM2_ID => Some(self.file_target(
                HIST_FAIL_LAST_SUB_TARGET,
                "work-hfl-2",
                "History Fail-Last Work 2",
                HFL_ITEM2_ID,
                "hfl-item-2.bin",
                self.mp_bytes,
            )),
            HFL_ITEM3_ID => Some(self.file_target(
                HIST_FAIL_LAST_SUB_TARGET,
                "work-hfl-3",
                "History Fail-Last Work 3",
                HFL_ITEM3_ID,
                "hfl-item-3.bin",
                self.mp_bytes,
            )),
            P1_LOST_NOTIFY_ID => Some(self.file_target(
                "creator/p1-lost-notify",
                "work-p1-lost-notify",
                "P1 Lost Notification Work",
                P1_LOST_NOTIFY_ID,
                "p1-lost-notify.bin",
                P1_LOST_NOTIFY_BYTES,
            )),
            P1_UNACK_PRESERVE_ID => Some(self.file_target(
                "creator/p1-unack-preserve",
                "work-p1-unack-preserve",
                "P1 Unack Preserve Work",
                P1_UNACK_PRESERVE_ID,
                "p1-unack-preserve.bin",
                P1_UNACK_PRESERVE_BYTES,
            )),
            P1_RESUME_FILE_ID => Some(self.file_target(
                "creator/p1-resume",
                "work-p1-resume",
                "P1 Resume Offset Work",
                P1_RESUME_FILE_ID,
                "p1-resume-file.bin",
                P1_RESUME_FILE_BYTES,
            )),
            P1_POST_429_FILE_ID => Some(self.file_target(
                P1_POST_429_SUB_TARGET,
                "work-p1-post-429",
                "P1 Post-Cutover 429 Work",
                P1_POST_429_FILE_ID,
                "p1-post-429-file.bin",
                P1_POST_429_FILE_BYTES,
            )),
            P1_HELD_READ_FILE_ID => Some(self.file_target(
                "creator/p1-held-read",
                "work-p1-held-read",
                "P1 Held Read Gate Work",
                P1_HELD_READ_FILE_ID,
                "p1-held-read-file.bin",
                P1_HELD_READ_FILE_BYTES,
            )),
            P1_UNWIND_FILE_ID => Some(self.file_target(
                "creator/p1-unwind",
                "work-p1-unwind",
                "P1 Handoff Prepare Unwind Work",
                P1_UNWIND_FILE_ID,
                "p1-unwind-file.bin",
                P1_UNWIND_FILE_BYTES,
            )),
            P1_SECONDARY_TAKEOVER_ID => Some(self.file_target(
                "creator/p1-secondary-takeover",
                "work-p1-secondary-takeover",
                "P1 Secondary Takeover Work",
                P1_SECONDARY_TAKEOVER_ID,
                "p1-secondary-takeover.bin",
                P1_SECONDARY_TAKEOVER_BYTES,
            )),
            P1_EXCL_TRIGGER_ID => Some(self.variant_file_target(
                P1_EXCLUSION_SUB_TARGET,
                "work-excl-trigger",
                "P1 Exclusion Handoff Trigger",
                "media-excl-trigger",
                P1_EXCL_TRIGGER_ID,
                "v1",
                "excl-trigger.mp4",
                Some("original"),
                P1_EXCL_TRIGGER_BYTES,
            )),
            P1_EXCL_ORIG_ID => {
                if self.p1_exclusion_phase() == "conflict" {
                    Some(self.variant_file_target(
                        P1_EXCLUSION_SUB_TARGET,
                        "work-excl-other-owner",
                        "Conflicting Owner Work",
                        "media-excl-other-owner",
                        P1_EXCL_ORIG_ID,
                        "v3",
                        "excl-spoof.mp4",
                        Some("original"),
                        P1_EXCL_ORIG_BYTES,
                    ))
                } else {
                    Some(self.variant_file_target(
                        P1_EXCLUSION_SUB_TARGET,
                        "work-excl",
                        "Deletion Exclusion Work",
                        "media-excl",
                        P1_EXCL_ORIG_ID,
                        "v1",
                        "excl-clip.mp4",
                        Some("original"),
                        P1_EXCL_ORIG_BYTES,
                    ))
                }
            }
            P1_EXCL_1080_ID => {
                let version = if self.p1_exclusion_phase() == "adopted_suppress" {
                    "v2"
                } else {
                    "v1"
                };
                Some(self.variant_file_target(
                    P1_EXCLUSION_SUB_TARGET,
                    "work-excl",
                    "Deletion Exclusion Work",
                    "media-excl",
                    P1_EXCL_1080_ID,
                    version,
                    "excl-clip-1080p.mp4",
                    Some("1080p"),
                    P1_EXCL_1080_BYTES,
                ))
            }
            _ => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_two_page_frames(
        &self,
        invocation: weft_plugin_sdk::Invocation,
        entry: Target,
        cursor: &[u8],
        page1_targets: Vec<Target>,
        page2_cursor: &'static [u8],
        page2_targets: Vec<Target>,
        page2_skips: (u64, Vec<DiscoverySkip>),
        final_checkpoint: Vec<u8>,
    ) -> Vec<Result<DiscoveryFrame, ConnectError>> {
        if cursor.is_empty() {
            let f1 = DiscoveryFrame {
                invocation: Some(invocation.clone()).into(),
                sequence: 1,
                r#final: false,
                entry: Some(entry.clone()).into(),
                targets: page1_targets,
                cursor: page2_cursor.to_vec(),
                ..Default::default()
            };
            let f2 = DiscoveryFrame {
                invocation: Some(invocation).into(),
                sequence: 2,
                r#final: true,
                entry: Some(entry).into(),
                targets: page2_targets,
                candidate_checkpoint: final_checkpoint,
                confirmed_skips: page2_skips.0,
                skip_counts: page2_skips.1,
                ..Default::default()
            };
            vec![Ok(f1), Ok(f2)]
        } else if cursor == page2_cursor {
            let f2 = DiscoveryFrame {
                invocation: Some(invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(entry).into(),
                targets: page2_targets,
                candidate_checkpoint: final_checkpoint,
                confirmed_skips: page2_skips.0,
                skip_counts: page2_skips.1,
                ..Default::default()
            };
            vec![Ok(f2)]
        } else {
            let empty = DiscoveryFrame {
                invocation: Some(invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(entry).into(),
                candidate_checkpoint: final_checkpoint,
                ..Default::default()
            };
            vec![Ok(empty)]
        }
    }
}

impl Plugin for RollingProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: self.artifact.clone(),
            capabilities: vec!["discover".into(), "read".into(), "action".into()],
            metadata: self.metadata_bytes(),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn action(
        &self,
        call: Call,
        request: ActionRequest,
    ) -> Result<ActionResponse, ConnectError> {
        trove_integration_sdk::dispatch(self, call, request).await
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        if self.mode == "rate_limit_429"
            || (!request.describe_only && request.target == RATE_LIMIT_SUB_TARGET)
        {
            if request.describe_only {
                let entry = Target {
                    id: request.target.clone(),
                    display_name: "Rate Limited Creator".into(),
                    directory: true,
                    version: "v1".into(),
                    ..Default::default()
                };
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    ..Default::default()
                };
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            let mut err = ConnectError::resource_exhausted("upstream 429 rate limited");
            err.trailers_mut()
                .append("retry-after", "180".parse().expect("retry-after header"));
            return Err(err);
        }

        if let Some(file_target) = self.known_file_target(&request.target)
            && (request.describe_only
                || matches!(
                    request.target.as_str(),
                    S1_FILE_ID
                        | PROXY_FILE_ID
                        | P1_LOST_NOTIFY_ID
                        | P1_UNACK_PRESERVE_ID
                        | P1_RESUME_FILE_ID
                        | P1_SECONDARY_TAKEOVER_ID
                ))
        {
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(file_target).into(),
                ..Default::default()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }

        let entry = Target {
            id: request.target.clone(),
            display_name: format!("Creator {}", request.target.replace('/', "-")),
            directory: true,
            version: "v1".into(),
            ..Default::default()
        };
        if request.describe_only {
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(entry).into(),
                ..Default::default()
            };
            return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
        }

        let checkpoint = match request
            .incremental
            .as_option()
            .and_then(|inc| inc.start.as_ref())
        {
            Some(Boundary::Checkpoint(cp)) => Some(cp.as_slice()),
            _ => None,
        };
        let is_backfill = matches!(
            request
                .incremental
                .as_option()
                .and_then(|inc| inc.start.as_ref()),
            Some(Boundary::Backfill(_))
        );

        match request.target.as_str() {
            EMPTY_DIR_SUB_TARGET => {
                let cp = if is_backfill {
                    br#"{"cursor":null,"scanned":0}"#.to_vec()
                } else {
                    b"cp-empty-done".to_vec()
                };
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    candidate_checkpoint: cp,
                    ..Default::default()
                };
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            MULTI_PAGE_SUB_TARGET => {
                if checkpoint == Some(b"cp-multi-page-done".as_slice()) {
                    let frame = DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(entry).into(),
                        candidate_checkpoint: b"cp-multi-page-done".to_vec(),
                        ..Default::default()
                    };
                    return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                }
                let skips = vec![DiscoverySkip {
                    unit: SkipUnit::Attachment.into(),
                    reason: SkipReason::FilteredOut.into(),
                    count: 1,
                    ..Default::default()
                }];
                let frames = self.build_two_page_frames(
                    call.invocation,
                    entry,
                    &request.cursor,
                    vec![
                        self.known_file_target(MP_ATT1_ID).unwrap(),
                        self.known_file_target(MP_ATT2_ID).unwrap(),
                    ],
                    b"mp-page-2",
                    vec![self.known_file_target(MP_ITEM3_ID).unwrap()],
                    (1, skips),
                    b"cp-multi-page-done".to_vec(),
                );
                return Ok(Box::pin(futures::stream::iter(frames)));
            }
            FAIL_LAST_SUB_TARGET => {
                if checkpoint == Some(b"cp-fail-last-done".as_slice()) {
                    let frame = DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(entry).into(),
                        candidate_checkpoint: b"cp-fail-last-done".to_vec(),
                        ..Default::default()
                    };
                    return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                }
                let frames = self.build_two_page_frames(
                    call.invocation,
                    entry,
                    &request.cursor,
                    vec![
                        self.known_file_target(FL_ITEM1_ID).unwrap(),
                        self.known_file_target(FL_ITEM2_ID).unwrap(),
                    ],
                    b"fl-page-2",
                    vec![self.known_file_target(FL_ITEM3_ID).unwrap()],
                    (0, Vec::new()),
                    b"cp-fail-last-done".to_vec(),
                );
                return Ok(Box::pin(futures::stream::iter(frames)));
            }
            HIST_MULTI_PAGE_SUB_TARGET => {
                if !is_backfill {
                    let frame = DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(entry).into(),
                        candidate_checkpoint: b"head-hmp".to_vec(),
                        ..Default::default()
                    };
                    return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                }
                let skips = vec![DiscoverySkip {
                    unit: SkipUnit::Attachment.into(),
                    reason: SkipReason::FilteredOut.into(),
                    count: 1,
                    ..Default::default()
                }];
                let frames = self.build_two_page_frames(
                    call.invocation,
                    entry,
                    &request.cursor,
                    vec![
                        self.known_file_target(HMP_ATT1_ID).unwrap(),
                        self.known_file_target(HMP_ATT2_ID).unwrap(),
                    ],
                    b"hmp-page-2",
                    vec![self.known_file_target(HMP_ITEM3_ID).unwrap()],
                    (1, skips),
                    br#"{"cursor":"hist-hmp-done","scanned":4}"#.to_vec(),
                );
                return Ok(Box::pin(futures::stream::iter(frames)));
            }
            HIST_FAIL_LAST_SUB_TARGET => {
                if !is_backfill {
                    let frame = DiscoveryFrame {
                        invocation: Some(call.invocation).into(),
                        sequence: 1,
                        r#final: true,
                        entry: Some(entry).into(),
                        candidate_checkpoint: b"head-hfl".to_vec(),
                        ..Default::default()
                    };
                    return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                }
                let frames = self.build_two_page_frames(
                    call.invocation,
                    entry,
                    &request.cursor,
                    vec![
                        self.known_file_target(HFL_ITEM1_ID).unwrap(),
                        self.known_file_target(HFL_ITEM2_ID).unwrap(),
                    ],
                    b"hfl-page-2",
                    vec![self.known_file_target(HFL_ITEM3_ID).unwrap()],
                    (0, Vec::new()),
                    br#"{"cursor":"hist-hfl-done","scanned":3}"#.to_vec(),
                );
                return Ok(Box::pin(futures::stream::iter(frames)));
            }
            P1_EXCLUSION_SUB_TARGET => {
                let phase = self.p1_exclusion_phase();
                match phase.as_str() {
                    "adopted_suppress" => {
                        let frames = self.build_two_page_frames(
                            call.invocation,
                            entry,
                            &request.cursor,
                            vec![
                                self.known_file_target(P1_EXCL_TRIGGER_ID)
                                    .expect("P1_EXCL_TRIGGER_ID target"),
                            ],
                            b"p1-excl-page-2",
                            vec![
                                self.known_file_target(P1_EXCL_1080_ID)
                                    .expect("P1_EXCL_1080_ID target"),
                            ],
                            (0, Vec::new()),
                            b"cp-p1-excl-adopted-suppress".to_vec(),
                        );
                        return Ok(Box::pin(futures::stream::iter(frames)));
                    }
                    "conflict" => {
                        let frame = DiscoveryFrame {
                            invocation: Some(call.invocation).into(),
                            sequence: 1,
                            r#final: true,
                            entry: Some(entry).into(),
                            targets: vec![
                                self.known_file_target(P1_EXCL_ORIG_ID)
                                    .expect("P1_EXCL_ORIG_ID conflict target"),
                            ],
                            candidate_checkpoint: b"cp-p1-excl-conflict".to_vec(),
                            ..Default::default()
                        };
                        return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                    }
                    _ => {
                        let frame = DiscoveryFrame {
                            invocation: Some(call.invocation).into(),
                            sequence: 1,
                            r#final: true,
                            entry: Some(entry).into(),
                            targets: vec![
                                self.known_file_target(P1_EXCL_ORIG_ID)
                                    .expect("P1_EXCL_ORIG_ID seed target"),
                                self.known_file_target(P1_EXCL_1080_ID)
                                    .expect("P1_EXCL_1080_ID seed target"),
                            ],
                            candidate_checkpoint: b"cp-p1-excl-seed".to_vec(),
                            ..Default::default()
                        };
                        return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
                    }
                }
            }
            PROXY_MULTI_SUB_TARGET => {
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    targets: vec![self.proxy_file_target(), self.proxy_file_2_target()],
                    candidate_checkpoint: b"cp-proxy-multi-v1".to_vec(),
                    ..Default::default()
                };
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            P1_POST_429_SUB_TARGET => {
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    targets: vec![
                        self.known_file_target(P1_POST_429_FILE_ID)
                            .expect("P1_POST_429_FILE_ID target"),
                    ],
                    candidate_checkpoint: b"cp-p1-post-429".to_vec(),
                    ..Default::default()
                };
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            P1_POST_429_SIBLING_SUB_TARGET => {
                let frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(entry).into(),
                    candidate_checkpoint: b"cp-p1-post-429-sibling".to_vec(),
                    ..Default::default()
                };
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }
            _ => {}
        }

        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(entry).into(),
            ..Default::default()
        };
        if request.target == S2_SUB_TARGET {
            if checkpoint != Some(b"cp-s2-v1".as_slice()) {
                frame.targets.push(self.s2_file_target());
            }
            frame.candidate_checkpoint = b"cp-s2-v1".to_vec();
        } else if request.target == T2_SUB_TARGET {
            if checkpoint != Some(b"cp-t2-v1".as_slice()) {
                frame.targets.push(self.t2_file_target());
            }
            frame.candidate_checkpoint = b"cp-t2-v1".to_vec();
        } else {
            frame.candidate_checkpoint = b"cp-generic-v1".to_vec();
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let target_id = request.target.id.clone();
        if let Some(read_log) = &self.read_log
            && let Ok(mut f) = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(read_log)
        {
            let line = format!("{target_id}\n");
            let _ = f.write_all(line.as_bytes());
            let _ = f.flush();
        }

        // File-gated hold + transient failure injection for deterministic failed-last-item testing:
        // - If `<target_id>.hold` exists, stream waits (respecting cancellation) until removed
        //   after host cutover so the failure fires deterministically on the replacement host.
        // - Once `<target_id>.hold` is gone, if `<target_id>.fail` exists, yields `OutOfRange`
        //   (`FailureKind::Capacity`) until the test removes `<target_id>.fail` after verifying
        //   settled failure and frozen checkpoint.
        let fail_dir_for_stream = self.fail_once_dir.clone();
        if let Some(dir) = &self.fail_once_dir {
            let hold = dir.join(format!("{target_id}.hold"));
            let marker = dir.join(format!("{target_id}.fail"));
            if !hold.exists() && marker.exists() {
                return Err(ConnectError::out_of_range(format!(
                    "injected capacity failure for {target_id}"
                )));
            }
        }

        let mut context_proxy: Option<String> = None;
        let url_str = if !request.context.is_empty()
            && let Ok(val) = serde_json::from_slice::<serde_json::Value>(&request.context)
        {
            // Production `RouteLease` JSON injected by Management (`context["route"]["endpoint"]`).
            context_proxy = val
                .get("route")
                .and_then(|r| r.get("endpoint"))
                .and_then(|ep| {
                    (ep.get("kind").and_then(|k| k.as_str()) == Some("mixed"))
                        .then(|| ep.get("address").and_then(|a| a.as_str()))
                        .flatten()
                })
                .map(str::to_owned)
                .or_else(|| val.get("proxy").and_then(|v| v.as_str()).map(str::to_owned));
            if let Some(u) = val.get("url").and_then(|v| v.as_str()) {
                u.to_owned()
            } else {
                format!(
                    "{}/file/{}",
                    self.source_url.trim_end_matches('/'),
                    target_id
                )
            }
        } else {
            format!(
                "{}/file/{}",
                self.source_url.trim_end_matches('/'),
                target_id
            )
        };

        // BLOCKED(P1 #18): `weft-route` gates `EngineSource::Fixture` behind `#[cfg(test)]`
        // and `MihomoArtifact::verify` requires the hardcoded Linux x86_64 archive SHA-256,
        // so until `weft-route` exposes a `test-fixture` feature, fall back to the test
        // supervisor-launched proxy address when Management emits `RouteEndpoint::Direct`.
        let proxy_addr = context_proxy.or_else(|| {
            if matches!(target_id.as_str(), PROXY_FILE_ID | PROXY_FILE_2_ID) {
                self.proxy_addr.clone().or_else(|| {
                    self.proxy_addr_file
                        .as_ref()
                        .and_then(|p| fs::read_to_string(p).ok())
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                })
            } else {
                None
            }
        });

        let parsed = url::Url::parse(&url_str)
            .map_err(|e| ConnectError::invalid_argument(format!("invalid source URL: {e}")))?;
        let host = parsed
            .host_str()
            .ok_or_else(|| ConnectError::invalid_argument("source URL missing host"))?
            .to_owned();
        let port = parsed
            .port_or_known_default()
            .ok_or_else(|| ConnectError::invalid_argument("source URL missing port"))?;
        let mut path_and_query = parsed.path().to_owned();
        if let Some(q) = parsed.query() {
            path_and_query.push('?');
            path_and_query.push_str(q);
        }

        let offset_req = request.offset;
        let length_req = request.length;
        let invocation = call.invocation.clone();
        let cancelled = call.cancelled.clone();

        let target_id_for_stream = target_id.clone();
        let stream = async_stream::try_stream! {
            let abort_after_bytes: Option<u64> = fail_dir_for_stream
                .as_ref()
                .and_then(|dir| {
                    fs::read_to_string(dir.join(format!("{target_id_for_stream}.abort_after"))).ok()
                })
                .and_then(|raw| raw.trim().parse::<u64>().ok());

            if let Some(dir) = &fail_dir_for_stream {
                let hold = dir.join(format!("{target_id_for_stream}.hold"));
                while hold.exists() {
                    let wait_res = tokio::select! {
                        biased;
                        _ = cancelled.cancelled() => {
                            Err(ConnectError::canceled("provider read cancelled during hold"))
                        }
                        _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => Ok(())
                    };
                    wait_res?;
                }
                let marker = dir.join(format!("{target_id_for_stream}.fail"));
                if marker.exists() {
                    Err(ConnectError::out_of_range(format!(
                        "injected capacity failure for {target_id_for_stream}"
                    )))?;
                }
                let marker_429 = dir.join(format!("{target_id_for_stream}.429"));
                if marker_429.exists() {
                    Err(build_429_error_from_marker(&marker_429))?;
                }
            }
            let mut tcp = if let Some(proxy) = proxy_addr {
                let mut stream = TcpStream::connect(&proxy)
                    .await
                    .map_err(|e| ConnectError::unavailable(format!("connect HTTP proxy failed: {e}")))?;
                let _ = stream.set_nodelay(true);
                let connect_req = format!(
                    "CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n"
                );
                stream
                    .write_all(connect_req.as_bytes())
                    .await
                    .map_err(|e| ConnectError::unavailable(format!("write proxy CONNECT failed: {e}")))?;
                let mut proxy_reader = BufReader::new(stream);
                let mut proxy_status = String::new();
                proxy_reader
                    .read_line(&mut proxy_status)
                    .await
                    .map_err(|e| ConnectError::unavailable(format!("read proxy CONNECT status failed: {e}")))?;
                let proxy_code: u16 = proxy_status
                    .split_whitespace()
                    .nth(1)
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| ConnectError::unavailable(format!("malformed proxy status: {proxy_status}")))?;
                if proxy_code != 200 {
                    Err(ConnectError::unavailable(format!("proxy CONNECT rejected: {proxy_code}")))?;
                }
                loop {
                    let mut hdr = String::new();
                    let n = proxy_reader
                        .read_line(&mut hdr)
                        .await
                        .map_err(|e| ConnectError::unavailable(format!("read proxy header failed: {e}")))?;
                    if n == 0 || hdr == "\r\n" || hdr == "\n" {
                        break;
                    }
                }
                proxy_reader.into_inner()
            } else {
                let stream = TcpStream::connect((host.as_str(), port))
                    .await
                    .map_err(|e| ConnectError::unavailable(format!("connect HTTP source failed: {e}")))?;
                let _ = stream.set_nodelay(true);
                stream
            };

            let range_line = match (offset_req, length_req) {
                (0, None) => String::new(),
                (off, None) => format!("Range: bytes={off}-\r\n"),
                (off, Some(len)) if len > 0 => format!("Range: bytes={off}-{}\r\n", off + len - 1),
                _ => String::new(),
            };
            let req_text = format!(
                "GET {path_and_query} HTTP/1.1\r\nHost: {host}:{port}\r\n{range_line}Connection: close\r\n\r\n"
            );
            tcp.write_all(req_text.as_bytes())
                .await
                .map_err(|e| ConnectError::unavailable(format!("write HTTP GET failed: {e}")))?;

            let mut reader = BufReader::with_capacity(MAX_CHUNK_BYTES, tcp);
            let mut status_line = String::new();
            reader
                .read_line(&mut status_line)
                .await
                .map_err(|e| ConnectError::unavailable(format!("read HTTP status failed: {e}")))?;
            let status_code: u16 = status_line
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| ConnectError::unavailable(format!("malformed HTTP status: {status_line}")))?;
            if status_code != 200 && status_code != 206 {
                Err(ConnectError::unavailable(format!("unexpected HTTP status {status_code}")))?;
            }

            let mut content_length: Option<u64> = None;
            loop {
                let mut line = String::new();
                let n = reader
                    .read_line(&mut line)
                    .await
                    .map_err(|e| ConnectError::unavailable(format!("read HTTP header failed: {e}")))?;
                if n == 0 || line == "\r\n" || line == "\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_length = v.trim().parse().ok();
                }
            }

            let mut buf = vec![0u8; MAX_CHUNK_BYTES];
            let mut seq = 0u64;
            let mut offset = offset_req;
            let mut remaining = content_length;

            loop {
                let mut want = match remaining {
                    Some(0) => break,
                    Some(r) => (r as usize).min(MAX_CHUNK_BYTES),
                    None => MAX_CHUNK_BYTES,
                };
                if let Some(cut_at) = abort_after_bytes {
                    if offset >= cut_at {
                        Err(ConnectError::unknown(format!(
                            "simulated mid-stream HTTP disconnect for {target_id_for_stream} at {offset} bytes"
                        )))?;
                    }
                    want = want.min((cut_at - offset) as usize);
                }
                let read_res = tokio::select! {
                    biased;
                    _ = cancelled.cancelled() => {
                        Err(ConnectError::canceled("provider read cancelled"))
                    }
                    res = reader.read(&mut buf[..want]) => {
                        res.map_err(|e| ConnectError::unavailable(format!("read HTTP body failed: {e}")))
                    }
                };
                let n = read_res?;
                if let Some(dir) = &fail_dir_for_stream
                    && dir.join(format!("{target_id_for_stream}.429")).exists()
                {
                    Err(build_429_error_from_marker(
                        &dir.join(format!("{target_id_for_stream}.429")),
                    ))?;
                }
                if n == 0 {
                    if remaining.is_some_and(|r| r > 0) {
                        Err(ConnectError::unavailable(format!(
                            "upstream HTTP stream disconnected prematurely for {target_id_for_stream} at {offset} bytes"
                        )))?;
                    }
                    break;
                }
                seq += 1;
                let frame_offset = offset;
                offset += n as u64;
                if let Some(r) = remaining.as_mut() {
                    *r = r.saturating_sub(n as u64);
                }
                yield ReadFrame {
                    invocation: Some(invocation.clone()).into(),
                    sequence: seq,
                    offset: frame_offset,
                    data: buf[..n].to_vec(),
                    ..Default::default()
                };
                if let Some(cut_at) = abort_after_bytes
                    && offset >= cut_at
                {
                    Err(ConnectError::unknown(format!(
                        "simulated mid-stream HTTP disconnect for {target_id_for_stream} at {offset} bytes"
                    )))?;
                }
            }

            seq += 1;
            yield ReadFrame {
                invocation: Some(invocation).into(),
                sequence: seq,
                offset,
                complete: true,
                ..Default::default()
            };
        };

        Ok(Box::pin(stream))
    }
}

impl trove_integration_sdk::Integration for RollingProvider {
    fn descriptor(&self) -> trove_integration_protocol::Descriptor {
        let fmt = external_format();
        trove_integration_protocol::Descriptor {
            version: trove_integration_protocol::VERSION,
            provider: trove_integration_protocol::ProviderIdentity {
                provider_id: self.plugin_id.clone(),
                artifact: self.artifact.clone(),
            },
            identity_format: fmt.clone(),
            account_format: fmt.clone(),
            capabilities: vec![
                trove_integration_protocol::CapabilitySpec::ExternalOperation {
                    version: 1,
                    formats: vec![fmt.clone()],
                    reference_formats: vec![fmt],
                },
            ],
        }
    }

    async fn quote(
        &self,
        _call: Call,
        request: trove_integration_protocol::QuoteRequest,
        _context: Vec<u8>,
    ) -> Result<trove_integration_protocol::QuoteResponse, ConnectError> {
        use trove_integration_protocol as p;
        let fmt = external_format();
        let scope = p::binding_digest(&request.execution.binding)
            .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        let req_material = p::Material::new(fmt.clone(), scope, b"paid-op-request".to_vec())
            .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        let conf_material = p::Material::new(fmt, scope, b"paid-op-terms".to_vec())
            .map_err(|e| ConnectError::invalid_argument(e.to_string()))?;
        let proposal = p::QuoteProposal {
            binding_digest: scope,
            operation: request.operation,
            operation_revision: request.operation_revision,
            quote_id: uuid::Uuid::now_v7(),
            selection_digest: p::digest(&request.selection)
                .map_err(|e| ConnectError::internal(e.to_string()))?,
            request_digest: p::digest(&req_material)
                .map_err(|e| ConnectError::internal(e.to_string()))?,
            request: req_material,
            confirmation: conf_material,
            previous_confirmation: request
                .previous_confirmation
                .as_ref()
                .map(p::digest)
                .transpose()
                .map_err(|e| ConnectError::internal(e.to_string()))?,
        };
        Ok(p::QuoteResponse { proposal })
    }

    async fn dispatch(
        &self,
        call: Call,
        request: trove_integration_protocol::DispatchRequest,
        _context: Vec<u8>,
    ) -> Result<trove_integration_protocol::DispatchResponse, ConnectError> {
        if let Some(log_path) = &self.dispatch_log
            && let Ok(mut f) = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(log_path)
        {
            let line = format!("{}\n", request.dispatch.fence_id);
            let _ = f.write_all(line.as_bytes());
            let _ = f.flush();
        }
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            call.cancelled.cancelled(),
        )
        .await;
        Err(ConnectError::canceled(
            "paid dispatch interrupted by cutover",
        ))
    }
}

/// Build a `ResourceExhausted` Connect error with `REQUEST_CAPACITY_DETAIL` and one or more
/// `retry-after` trailers parsed from `marker_path` (comma-separated, e.g. `"0,180"`, defaulting
/// to `["180"]` when empty or `"1"`).
fn build_429_error_from_marker(marker_path: &Path) -> ConnectError {
    let raw = fs::read_to_string(marker_path).unwrap_or_default();
    let trimmed = raw.trim();
    let values: Vec<&str> = if trimmed.is_empty() || trimmed == "1" {
        vec!["180"]
    } else {
        trimmed
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect()
    };
    let mut err =
        ConnectError::resource_exhausted("upstream 429 rate limited after cutover").with_detail(
            ErrorDetail::from_message(REQUEST_CAPACITY_DETAIL, &RequestCapacity::default()),
        );
    for val in values {
        err.trailers_mut()
            .append("retry-after", val.parse().expect("retry-after header"));
    }
    err
}

/// Entrypoint for the self-exec `rolling_provider` subprocess.
pub async fn run_provider_process() {
    let plugin_id = std::env::var("ROLLING_PROVIDER_ID").unwrap_or_else(|_| PROVIDER_ID.to_owned());
    let artifact = std::env::var("ROLLING_PROVIDER_ARTIFACT")
        .unwrap_or_else(|_| PROVIDER_ARTIFACT_V1.to_owned());
    let source_url =
        std::env::var("ROLLING_SOURCE_URL").expect("ROLLING_SOURCE_URL required for provider");
    let s1_bytes: u64 = std::env::var("ROLLING_S1_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(32 * 1024 * 1024);
    let s2_bytes: u64 = std::env::var("ROLLING_S2_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2 * 1024 * 1024);
    let t2_bytes: u64 = std::env::var("ROLLING_T2_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8 * 1024 * 1024);
    let mp_bytes: u64 = std::env::var("ROLLING_MP_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(512 * 1024);
    let proxy_bytes: u64 = std::env::var("ROLLING_PROXY_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4 * 1024 * 1024);
    let mode = std::env::var("ROLLING_PROVIDER_MODE").unwrap_or_else(|_| "normal".to_owned());
    let dispatch_log = std::env::var_os("ROLLING_PROVIDER_DISPATCH_LOG").map(PathBuf::from);
    let read_log = std::env::var_os("ROLLING_READ_LOG").map(PathBuf::from);
    let fail_once_dir = std::env::var_os("ROLLING_FAIL_ONCE_DIR").map(PathBuf::from);
    let proxy_addr = std::env::var("ROLLING_PROXY_ADDR")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let proxy_addr_file = std::env::var_os("ROLLING_PROXY_ADDR_FILE")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);

    let socket_path =
        std::env::var_os("WEFT_PLUGIN_SOCKET").expect("WEFT_PLUGIN_SOCKET required for provider");
    let listener = UnixListener::bind(socket_path).expect("bind WEFT_PLUGIN_SOCKET");
    let provider = RollingProvider {
        plugin_id,
        artifact,
        source_url,
        s1_bytes,
        s2_bytes,
        t2_bytes,
        mp_bytes,
        proxy_bytes,
        mode,
        dispatch_log,
        read_log,
        fail_once_dir,
        proxy_addr,
        proxy_addr_file,
    };
    Server::new(provider)
        .expect("build rolling provider server")
        .serve(listener, CancellationToken::new())
        .await
        .expect("serve rolling provider");
}

/// Create an owner-only executable wrapper script launching `rolling_provider` from the current test binary.
pub fn write_provider_wrapper(dir: &Path, filename: &str) -> PathBuf {
    let exe = std::env::current_exe().expect("current test executable");
    let escaped = exe.to_str().expect("utf8 exe").replace('\'', "'\\''");
    let script =
        format!("#!/bin/sh\nexec '{escaped}' --exact rolling_provider --ignored --nocapture\n");
    let path = dir.join(filename);
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o700)
        .open(&path)
        .expect("create provider wrapper");
    file.write_all(script.as_bytes())
        .expect("write provider wrapper");
    drop(file);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o500)).expect("chmod provider wrapper");
    path
}

/// Write a sealed `plugins.json` manifest with an optional `ROLLING_PROVIDER_DISPATCH_LOG`
/// path for verifying paid external `dispatch_fenced` calls are never replayed.
#[allow(dead_code)]
pub fn write_plugins_manifest_with_dispatch_log(
    root: &Path,
    source_url: &str,
    s2_bytes: u64,
    mode: &str,
    dispatch_log: Option<&Path>,
) -> (PathBuf, PathBuf) {
    write_plugins_manifest_with_sizes(
        root,
        source_url,
        32 * 1024 * 1024,
        s2_bytes,
        8 * 1024 * 1024,
        mode,
        dispatch_log,
    )
}

/// Write a sealed `plugins.json` manifest with explicit S1/S2/T2 byte sizes.
pub fn write_plugins_manifest_with_sizes(
    root: &Path,
    source_url: &str,
    s1_bytes: u64,
    s2_bytes: u64,
    t2_bytes: u64,
    mode: &str,
    dispatch_log: Option<&Path>,
) -> (PathBuf, PathBuf) {
    write_plugins_manifest_with_extra_env(
        root,
        source_url,
        s1_bytes,
        s2_bytes,
        t2_bytes,
        mode,
        dispatch_log,
        &BTreeMap::new(),
    )
}

/// Write a sealed `plugins.json` manifest with additional provider environment variables
/// (such as `ROLLING_MP_BYTES`, `ROLLING_PROXY_ADDR`, `ROLLING_READ_LOG`, `ROLLING_FAIL_ONCE_DIR`).
#[allow(clippy::too_many_arguments)]
pub fn write_plugins_manifest_with_extra_env(
    root: &Path,
    source_url: &str,
    s1_bytes: u64,
    s2_bytes: u64,
    t2_bytes: u64,
    mode: &str,
    dispatch_log: Option<&Path>,
    extra_env: &BTreeMap<String, String>,
) -> (PathBuf, PathBuf) {
    let dir = root.join("plugins");
    fs::create_dir_all(dir.join("versions")).expect("create plugins dir");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).expect("chmod plugins dir");
    fs::set_permissions(dir.join("versions"), fs::Permissions::from_mode(0o700))
        .expect("chmod versions dir");
    let wrapper = write_provider_wrapper(&dir, "rolling-provider.sh");
    let manifest_path = dir.join("plugins.json");
    let mut env_map = serde_json::Map::new();
    env_map.insert("ROLLING_PROVIDER_ID".into(), json!(PROVIDER_ID));
    env_map.insert(
        "ROLLING_PROVIDER_ARTIFACT".into(),
        json!(PROVIDER_ARTIFACT_V1),
    );
    env_map.insert("ROLLING_SOURCE_URL".into(), json!(source_url));
    env_map.insert("ROLLING_S1_BYTES".into(), json!(s1_bytes.to_string()));
    env_map.insert("ROLLING_S2_BYTES".into(), json!(s2_bytes.to_string()));
    env_map.insert("ROLLING_T2_BYTES".into(), json!(t2_bytes.to_string()));
    env_map.insert("ROLLING_PROVIDER_MODE".into(), json!(mode));
    if let Some(log) = dispatch_log {
        env_map.insert("ROLLING_PROVIDER_DISPATCH_LOG".into(), json!(log));
    }
    for (k, v) in extra_env {
        env_map.insert(k.clone(), json!(v));
    }
    let body = json!({
        "plugins": [
            {
                "plugin_id": PROVIDER_ID,
                "artifact": PROVIDER_ARTIFACT_V1,
                "executable": wrapper,
                "env": env_map,
            }
        ]
    });
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .open(&manifest_path)
        .expect("create plugins.json");
    file.write_all(body.to_string().as_bytes())
        .expect("write plugins.json");
    drop(file);
    fs::set_permissions(&manifest_path, fs::Permissions::from_mode(0o400))
        .expect("chmod plugins.json");
    (manifest_path, wrapper)
}
