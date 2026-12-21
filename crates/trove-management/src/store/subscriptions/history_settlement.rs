//! Settle one automatic history page without advancing the ordinary subscription head.
use super::*;
use serde::{Deserialize, Serialize};

const RECHECK_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const MAX_PAGE_DELAY_MS: i64 = 24 * 60 * 60 * 1000;

pub(super) async fn previous_succeeded(
    tx: &DatabaseTransaction,
    subscription: &str,
    window: &str,
) -> Result<bool> {
    // Inspect the last finished page, including failures. An intervening head
    // check must neither grant nor consume a history retry.
    let previous = runs::Entity::find()
        .select_only()
        .columns([
            runs::Column::State,
            runs::Column::Error,
            runs::Column::Failed,
        ])
        .filter(runs::Column::SubscriptionItemId.eq(subscription))
        .filter(runs::Column::WindowId.eq(window))
        .filter(runs::Column::FinishedAtMs.is_not_null())
        .order_by_desc(runs::Column::CommandId)
        .limit(1)
        .into_tuple::<(String, Option<i32>, i64)>()
        .one(tx)
        .await?;
    Ok(matches!(previous, Some((state, None, 0)) if state == "completed"))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Through {
    #[serde(deserialize_with = "cursor")]
    cursor: Option<String>,
    #[serde(deserialize_with = "Option::deserialize")]
    since: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    #[serde(deserialize_with = "cursor")]
    cursor: Option<String>,
    scanned: u64,
    #[serde(default, deserialize_with = "present_time")]
    next_at_ms: Option<i64>,
}

// Decode the integer directly so only a missing field defaults to None.
fn present_time<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<i64>, D::Error> {
    i64::deserialize(input).map(Some)
}

// An absent cursor must fail decoding. Only an explicit null can end a round.
fn cursor<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<Option<String>, D::Error> {
    let cursor = Option::<String>::deserialize(input)?;
    if cursor
        .as_ref()
        .is_some_and(|s| s.is_empty() || s.len() > 4096)
    {
        return Err(serde::de::Error::custom("invalid history cursor"));
    }
    Ok(cursor)
}

fn object<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    // Struct deserialization also accepts positional arrays.
    if !bytes.trim_ascii_start().starts_with(b"{") {
        return None;
    }
    serde_json::from_slice(bytes).ok()
}

fn next_page(
    window: &SubscriptionBackfillWindow,
    files: &FileSettlement,
    now: i64,
) -> Option<(Through, u64, i64)> {
    if window.after != b"trove.history.v1"
        || !files.failed.is_empty()
        // Acknowledged projection quarantines are gaps in an otherwise settled page.
        || (!files.all_expected_published_and_projected && files.quarantined.is_empty())
    {
        return None;
    }
    let mut through: Through = object(&window.through)?;
    if let Some(since) = &through.since {
        canonical_rfc3339_utc(since).ok()?;
    }
    let checkpoint: Checkpoint = object(files.checkpoint.as_deref()?)?;
    if checkpoint.cursor.is_some() && checkpoint.cursor == through.cursor {
        return None;
    }
    let next_at_ms = match (&checkpoint.cursor, checkpoint.next_at_ms) {
        (None, None) => now.saturating_add(RECHECK_MS),
        (Some(_), None) => now,
        (Some(_), Some(at)) if at > 0 && at <= now.saturating_add(MAX_PAGE_DELAY_MS) => {
            std::cmp::max(now, at)
        }
        _ => return None,
    };
    through.cursor = checkpoint.cursor;
    Some((through, checkpoint.scanned, next_at_ms))
}

pub(super) fn settle(
    window: &mut SubscriptionBackfillWindow,
    outcome: &mut RunOutcome,
    now: i64,
) -> Result<()> {
    let completed = outcome.state == "completed";
    let page = if completed && outcome.error.is_none() {
        next_page(window, &outcome.files, now)
    } else {
        None
    };
    let progress = window.history.as_option_mut().ok_or(Error::Schema)?;
    progress.last_finished_at_ms = now;
    if let Some((through, scanned, next_at_ms)) = page {
        window.completed = through.cursor.is_none();
        window.through = pack(&through)?;
        progress.batches = progress.batches.saturating_add(1);
        progress.scanned = progress.scanned.saturating_add(scanned);
        progress.published = progress.published.saturating_add(outcome.published);
        let mut counts = crate::skips::from_wire(progress.skipped, &progress.skip_counts)?;
        counts
            .merge(&outcome.skip_counts)
            .map_err(|_| Error::Capacity)?;
        progress.skipped = progress
            .skipped
            .checked_add(outcome.skipped)
            .ok_or(Error::Capacity)?;
        counts
            .validate(progress.skipped)
            .map_err(|_| Error::Schema)?;
        progress.skip_counts = crate::skips::wire(&counts);
        progress.gaps = progress
            .gaps
            .saturating_add(outcome.files.quarantined.len() as u64);
        progress.next_at_ms = next_at_ms;
    } else {
        progress.failures = progress.failures.saturating_add(1);
        // Commit the failed occurrence and release the command so the head can still run.
        if completed {
            outcome.state = "failed";
            if outcome.error.is_none() {
                outcome.error = Some(connectrpc::ErrorCode::DataLoss);
                outcome.diagnostic_label = Some("publication/protocol".into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::uuid::Uuid;
    use connectrpc::ErrorCode;
    use serde_json::json;
    use trove_core::library::catalog::{
        ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind,
    };

    const SINCE: &str = "2026-05-01T08:00:00+08:00";
    const NOW: i64 = 10_000;
    const HEAD_DUE: i64 = 900_000;

    fn window() -> SubscriptionBackfillWindow {
        SubscriptionBackfillWindow {
            window_id: Uuid::now_v7().to_string(),
            after: b"trove.history.v1".to_vec(),
            through: pack(&json!({"cursor":"prior", "since":SINCE})).unwrap(),
            revision: 1,
            history: Some(SubscriptionHistoryProgress {
                started_at_ms: 10,
                scope: "fixture".into(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }
    }

    fn page(checkpoint: &[u8]) -> RunOutcome {
        RunOutcome {
            state: "completed",
            discovered: 3,
            published: 1,
            skipped: 2,
            skip_counts: weft_plugin_sdk::SkipCounts::unknown(2),
            files: FileSettlement {
                checkpoint: Some(checkpoint.to_vec()),
                all_expected_published_and_projected: true,
                fulfilled: BTreeSet::from(["hole".into()]),
                ..Default::default()
            },
            error: None,
            retry_after_ms: 0,
            diagnostic_label: None,
            paused_credential_revision: None,
        }
    }

    fn empty_page(checkpoint: &[u8]) -> RunOutcome {
        let mut empty = page(checkpoint);
        empty.published = 0;
        empty.discovered = 0;
        empty.skipped = 0;
        empty.skip_counts = Default::default();
        empty.files.fulfilled.clear();
        empty
    }

    #[test]
    fn continues_with_exact_opaque_cursor_and_since_then_rechecks_in_seven_days() {
        let mut window = window();
        let id = window.window_id.clone();
        let cursor = "🚀".repeat(1024);
        let mut first = page(&pack(&json!({"cursor":cursor,"scanned":8})).unwrap());
        settle(&mut window, &mut first, NOW).unwrap();
        assert!(!window.completed);
        assert_eq!(window.history.next_at_ms, NOW);
        assert_eq!(
            unpack::<serde_json::Value>(&window.through).unwrap(),
            json!({"cursor":cursor,"since":SINCE})
        );
        let mut last = page(br#"{"cursor":null,"scanned":4}"#);
        last.skip_counts = Default::default();
        last.skip_counts
            .add(
                weft_plugin_sdk::SkipUnit::Attachment,
                weft_plugin_sdk::SkipReason::PreviewOnly,
                2,
            )
            .unwrap();
        settle(&mut window, &mut last, NOW + 50).unwrap();
        assert!(window.completed);
        assert_eq!(window.window_id, id);
        assert_eq!(window.history.scope, "fixture");
        assert_eq!(window.history.started_at_ms, 10);
        assert_eq!(window.history.last_finished_at_ms, NOW + 50);
        assert_eq!(window.history.next_at_ms, NOW + 50 + 604_800_000);
        assert_eq!(window.history.batches, 2);
        assert_eq!(window.history.scanned, 12);
        assert_eq!(window.history.published, 2);
        assert_eq!(window.history.skipped, 4);
        assert_eq!(window.history.skip_counts.len(), 2);
        assert_eq!(
            window.history.skip_counts[0].reason,
            Some(crate::api::SkipReason::Unknown.into())
        );
        assert_eq!(
            window.history.skip_counts[1].reason,
            Some(crate::api::SkipReason::PreviewOnly.into())
        );
        assert_eq!(window.history.failures, 0);
        assert_eq!(
            unpack::<serde_json::Value>(&window.through).unwrap(),
            json!({"cursor":null,"since":SINCE})
        );
    }

    #[test]
    fn empty_initial_page_ends_only_with_an_explicit_boundary() {
        let mut window = window();
        window.through = br#"{"cursor":null,"since":null}"#.to_vec();
        let mut empty = empty_page(br#"{"cursor":null,"scanned":0}"#);
        settle(&mut window, &mut empty, NOW).unwrap();
        assert!(window.completed);
        assert_eq!(window.history.batches, 1);
        assert_eq!(window.history.next_at_ms, NOW + 604_800_000);
    }

    #[test]
    fn history_wake_bounds_are_relative_to_settlement_and_saturate_safely() {
        for (now, at, expected) in [
            (NOW, 1, NOW),
            (NOW, NOW, NOW),
            (NOW, NOW + 1, NOW + 1),
            (NOW, NOW + 86_400_000, NOW + 86_400_000),
            (i64::MAX - 1, i64::MAX, i64::MAX),
        ] {
            let mut window = window();
            let bytes = pack(&json!({"cursor":"more","scanned":3,"next_at_ms":at})).unwrap();
            let mut outcome = page(&bytes);
            settle(&mut window, &mut outcome, now).unwrap();
            assert_eq!(outcome.state, "completed");
            assert!(!window.completed);
            assert_eq!(window.history.next_at_ms, expected);
        }
    }

    #[test]
    fn rejects_missing_malformed_stalled_and_unsettled_pages() {
        let mut window = window();
        let input = window.through.clone();
        let too_long = pack(&json!({
            "cursor":"🚀".repeat(1024) + "a", "scanned":1, "next_at_ms":NOW + 1
        }))
        .unwrap();
        for invalid in [
            b"".as_slice(),
            b"\xff",
            br#"{"scanned":1}"#,
            br#"{"cursor":null}"#,
            br#"{"cursor":"prior","scanned":1}"#,
            br#"{"cursor":"","scanned":1}"#,
            br#"{"cursor":7,"scanned":1}"#,
            br#"{"cursor":null,"scanned":-1}"#,
            br#"{"cursor":null,"scanned":18446744073709551616}"#,
            br#"{"cursor":null,"scanned":0,"extra":false}"#,
            br#"{"cursor":"more","cursor":null,"scanned":1}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":null}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":0}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":-1}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":true}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":"1"}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":1.0}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":9223372036854775808}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":1,"next_at_ms":2}"#,
            br#"{"cursor":"more","scanned":1,"next_at_ms":1,"extra":false}"#,
            br#"{"cursor":"prior","scanned":1,"next_at_ms":10001}"#,
            br#"{"cursor":"","scanned":1,"next_at_ms":10001}"#,
            br#"{"cursor":null,"scanned":1,"next_at_ms":10001}"#,
            br#"{"scanned":1,"next_at_ms":10001}"#,
            br#"{"cursor":"more","next_at_ms":10001}"#,
            b"[null,0]",
            &too_long,
        ] {
            let mut outcome = page(invalid);
            settle(&mut window, &mut outcome, NOW).unwrap();
            assert_eq!(outcome.state, "failed");
            assert_eq!(outcome.error, Some(ErrorCode::DataLoss));
            assert_eq!(
                outcome.diagnostic_label.as_deref(),
                Some("publication/protocol")
            );
        }
        let mut pending = page(br#"{"cursor":null,"scanned":1}"#);
        pending.files.all_expected_published_and_projected = false;
        settle(&mut window, &mut pending, NOW).unwrap();
        assert_eq!(pending.state, "failed");
        assert_eq!(window.through, input);
        assert!(!window.completed);
        assert_eq!(window.history.batches, 0);
        assert_eq!(window.history.scanned, 0);
    }

    fn subscription(store: &ManagementStore) -> SubscriptionItem {
        SubscriptionItem {
            item_id: Uuid::now_v7().to_string(),
            revision: 1,
            subscription: SubscriptionDraft {
                kind: SubscriptionKind::PublicIdentity,
                title: "Creator".into(),
                external_id: ExternalId {
                    namespace: "fixture:creator".into(),
                    value: "creator".into(),
                },
                source_provider: "fixture".into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 600,
                    manual_only: false,
                    filters: Default::default(),
                    route_policy: SubscriptionRoute::Direct,
                    execution_node_id: store.node_id.clone(),
                    parent_item_id: None,
                    account_ref: None,
                    initial_window: None,
                },
            },
        }
    }

    fn credential_failure() -> RunOutcome {
        RunOutcome {
            state: "failed",
            error: Some(ErrorCode::Unauthenticated),
            paused_credential_revision: Some(7),
            ..page(br#"{"cursor":null,"scanned":5}"#)
        }
    }

    // Freeze a real backfill assignment, then attach progress to its stored window.
    // Settlement stays independent of the scheduler's history eligibility decisions.
    async fn stored(
        outcome: RunOutcome,
    ) -> (states::Model, runs::Model, SubscriptionBackfillWindow) {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let item = subscription(&store);
        let mut window = window();
        let progress = std::mem::take(&mut window.history);
        let mut state = store
            .observe_subscription("space", &item, 10)
            .await
            .unwrap()
            .into_active_model();
        state.checkpoint_bytes = Set(b"head".to_vec());
        state.backfill_windows = Set(pack(&[&window]).unwrap());
        state.update(&store.connection).await.unwrap();
        let run = store
            .admit_subscription("space", &item, "fixture", None, None, 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.window_id.as_ref(), Some(&window.window_id));
        window.history = progress;
        let read = || states::Entity::find_by_id(&item.item_id).one(&store.connection);
        let mut state = read().await.unwrap().unwrap().into_active_model();
        state.next_check_at_ms = Set(Some(HEAD_DUE));
        state.retry_keys = Set(pack(&["hole", "other"]).unwrap());
        state.skip_keys = Set(pack(&["skip"]).unwrap());
        state.backfill_windows = Set(pack(&[&window]).unwrap());
        state.update(&store.connection).await.unwrap();

        let mut ext = SubscriptionRuntimeExt::empty("space", "fixture", &item.item_id);
        let proof = records::LastRunExecutionProof {
            command_id: Uuid::now_v7().to_string(),
            account_id: None,
            credential_revision: None,
            remote_account_key: None,
            execution_node_id: store.node_id.clone(),
            ordinary: true,
            head_only: false,
            succeeded: true,
            all_expected_published_and_projected: true,
            checkpoint_settled: true,
        };
        ext.retained_run_proofs
            .insert(proof.command_id.clone(), proof.clone());
        ext.last_run_proof = Some(proof);
        ext.completed_targets.insert("done".into(), "v1".into());
        let tx = store.begin().await.unwrap();
        records::upsert_subscription_ext_in(&tx, &ext)
            .await
            .unwrap();
        finish(tx, Ok(())).await.unwrap();

        store
            .finish_subscription(Some(&item), &run, outcome, NOW)
            .await
            .unwrap();
        store
            .finish_subscription(Some(&item), &run, credential_failure(), NOW + 1)
            .await
            .unwrap();
        let state = read().await.unwrap().unwrap();
        let settled = runs::Entity::find_by_id(&run.command_id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.committed_checkpoint, b"head");
        assert_eq!(state.checkpoint_bytes, b"head");
        assert_eq!(retry_queue(&state).unwrap(), ["hole", "other"]);
        assert_eq!(unpack::<Vec<String>>(&state.skip_keys).unwrap(), ["skip"]);
        let after = store
            .read_subscription_ext("space", "fixture", &item.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.completed_targets, ext.completed_targets);
        assert!(after.quarantined_targets.is_empty());
        assert_eq!(after.last_run_proof, ext.last_run_proof);
        assert_eq!(after.retained_run_proofs, ext.retained_run_proofs);
        let saved = windows(&state).unwrap().pop().unwrap();
        assert_eq!(saved.window_id, window.window_id);
        assert_eq!(saved.history.last_finished_at_ms, NOW);
        if state.paused_reason.is_some() {
            let mut deleted = page(b"");
            deleted.state = "cancelled";
            deleted.error = Some(ErrorCode::Canceled);
            store
                .finish_subscription(None, &settled, deleted, NOW + 2)
                .await
                .unwrap();
            let drained = read().await.unwrap().unwrap();
            assert!(drained.active_command_id.is_none());
            assert!(drained.paused_reason.is_none());
            assert!(drained.next_check_at_ms.is_none());
            assert_eq!(drained.backfill_windows, state.backfill_windows);
        }
        drop(store);
        platform.close().await.unwrap();
        (state, settled, saved)
    }

    #[tokio::test]
    async fn quarantines_commit_as_gaps_without_overwriting_ordinary_progress() {
        let mut outcome = page(br#"{"cursor":null,"scanned":5}"#);
        outcome.files.all_expected_published_and_projected = false;
        outcome.files.quarantined.insert(
            "broken".into(),
            records::QuarantinedTarget {
                version: "v1".into(),
                error_code: ErrorCode::DataLoss.grpc_code() as i32,
                diagnostic_label: "publication/protocol".into(),
                command_id: Uuid::now_v7().to_string(),
            },
        );
        let (state, run, window) = stored(outcome).await;
        assert_eq!(state.next_check_at_ms, Some(HEAD_DUE));
        assert!(state.active_command_id.is_none());
        assert_eq!(run.state, "completed");
        assert_eq!(run.failed, 1);
        assert!(window.completed);
        assert_eq!(window.history.gaps, 1);
        assert_eq!(window.history.failures, 0);
        assert_eq!(window.history.scanned, 5);
    }

    #[tokio::test]
    async fn missing_checkpoint_fails_and_releases_the_command_for_ordinary_checks() {
        let mut outcome = page(b"");
        outcome.files.checkpoint = None;
        let (state, run, saved) = stored(outcome).await;
        assert_eq!(state.next_check_at_ms, Some(HEAD_DUE));
        assert!(state.active_command_id.is_none());
        assert_eq!(run.state, "failed");
        assert_eq!(run.finished_at_ms, Some(NOW));
        assert_eq!(run.error, Some(ErrorCode::DataLoss.grpc_code() as i32));
        assert!(run.compact_pending);
        assert_eq!(saved.through, window().through);
        assert!(!saved.completed);
        assert_eq!(saved.history.failures, 1);
        assert_eq!(saved.history.next_at_ms, NOW + 600_000);
    }

    #[tokio::test]
    async fn history_wake_over_one_day_keeps_the_prior_cursor_and_failure_backoff() {
        let bytes = pack(&json!({
            "cursor":"more", "scanned":3, "next_at_ms":NOW + 86_400_001
        }))
        .unwrap();
        let (state, run, saved) = stored(page(&bytes)).await;
        assert_eq!(run.state, "failed");
        assert_eq!(run.error, Some(ErrorCode::DataLoss.grpc_code() as i32));
        assert_eq!(state.next_check_at_ms, Some(HEAD_DUE));
        assert!(state.active_command_id.is_none());
        assert_eq!(saved.through, window().through);
        assert!(!saved.completed);
        assert_eq!(saved.history.batches, 0);
        assert_eq!(saved.history.scanned, 0);
        assert_eq!(saved.history.failures, 1);
        assert_eq!(saved.history.next_at_ms, NOW + 600_000);
    }

    #[tokio::test]
    async fn provider_hold_and_credentials_do_not_advance_a_failed_page() {
        let mut limited = page(br#"{"cursor":"more","scanned":5,"next_at_ms":10001}"#);
        limited.state = "failed";
        limited.error = Some(ErrorCode::Unavailable);
        limited.retry_after_ms = 950_000;
        limited.files.failed.insert("new".into());
        let (state, run, saved) = stored(limited).await;
        assert_eq!(state.next_check_at_ms, Some(HEAD_DUE));
        assert!(state.active_command_id.is_none());
        assert_eq!(saved.history.next_at_ms, NOW + 950_000);
        assert_eq!(saved.history.failures, 1);
        assert_eq!(saved.through, window().through);
        assert_eq!(
            run.diagnostic_label
                .as_deref()
                .and_then(retry::provider_wait_ms),
            Some(950_000)
        );

        let (state, run, saved) = stored(credential_failure()).await;
        assert_eq!(state.paused_reason.as_deref(), Some("credentials"));
        assert_eq!(state.paused_credential_revision, Some(7));
        assert_eq!(state.active_command_id.as_ref(), Some(&run.command_id));
        assert_eq!(state.next_check_at_ms, None);
        assert_eq!(run.finished_at_ms, None);
        assert_eq!(saved.history.failures, 1);
        assert_eq!(saved.through, window().through);
    }

    async fn checked_head(
        store: &ManagementStore,
        interval_secs: u32,
    ) -> (SubscriptionItem, SubscriptionTargetCapabilities) {
        let mut item = subscription(store);
        item.subscription.config.interval_secs = interval_secs;
        store
            .observe_subscription("space", &item, 10)
            .await
            .unwrap();
        let head = store
            .admit_subscription("space", &item, "fixture", None, None, 10)
            .await
            .unwrap()
            .unwrap();
        store
            .finish_subscription(Some(&item), &head, page(b"head"), NOW - 2)
            .await
            .unwrap();
        let caps = serde_json::from_value(json!({
            "kind": item.subscription.kind,
            "continuous_history": true
        }))
        .unwrap();
        (item, caps)
    }

    async fn history_at(
        store: &ManagementStore,
        item: &SubscriptionItem,
        caps: &SubscriptionTargetCapabilities,
        now: i64,
    ) -> Option<runs::Model> {
        store
            .admit_with_scan(
                "space",
                item,
                "fixture",
                None,
                Some(caps),
                now,
                Admission::History,
                None,
            )
            .await
            .unwrap()
    }

    async fn history_run(store: &ManagementStore) -> (SubscriptionItem, runs::Model) {
        let (item, caps) = checked_head(store, 600).await;
        let history = history_at(store, &item, &caps, NOW - 1).await.unwrap();
        assert!(history.window_id.is_some());
        (item, history)
    }

    const PLUGIN_LIMIT: &str = "plugin.rpc/resource_exhausted";
    const HOUR: i64 = 3_600_000;

    fn throttled(after: i64) -> RunOutcome {
        RunOutcome {
            state: "failed",
            error: Some(ErrorCode::ResourceExhausted),
            retry_after_ms: after,
            diagnostic_label: Some(PLUGIN_LIMIT.into()),
            ..page(b"")
        }
    }

    async fn continued_history(
        store: &ManagementStore,
        first: RunOutcome,
    ) -> (
        SubscriptionItem,
        SubscriptionTargetCapabilities,
        runs::Model,
    ) {
        let (item, caps) = checked_head(store, 3600).await;
        let run = history_at(store, &item, &caps, NOW - 1).await.unwrap();
        store
            .finish_subscription(Some(&item), &run, first, NOW)
            .await
            .unwrap();
        let next = history_at(store, &item, &caps, NOW).await.unwrap();
        assert_eq!(next.window_id, run.window_id);
        (item, caps, next)
    }

    #[tokio::test]
    async fn history_wake_survives_restart_and_allows_an_earlier_ordinary_check() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("db").display());
        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let (item, caps) = checked_head(&store, 600).await;
        let key = request(&item).key.into_option().unwrap();
        let before = state_in(&store.connection, &key).await.unwrap();
        let due = before.next_check_at_ms.unwrap();
        let wake = due + 60_000;
        let first = history_at(&store, &item, &caps, NOW - 1).await.unwrap();
        let cursor = "🚀".repeat(1024);
        let bytes = pack(&json!({"cursor":cursor,"scanned":0,"next_at_ms":wake})).unwrap();
        store
            .finish_subscription(Some(&item), &first, empty_page(&bytes), NOW)
            .await
            .unwrap();
        drop(store);
        platform.close().await.unwrap();

        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let state = state_in(&store.connection, &key).await.unwrap();
        assert!(state.active_command_id.is_none());
        assert_eq!(state.next_check_at_ms, Some(due));
        assert_eq!(state.checkpoint_bytes, b"head");
        let saved = windows(&state).unwrap().remove(0);
        assert!(!saved.completed);
        assert_eq!(saved.history.batches, 1);
        assert_eq!(saved.history.scanned, 0);
        assert_eq!(saved.history.next_at_ms, wake);
        assert_eq!(
            object::<Through>(&saved.through).unwrap().cursor,
            Some(cursor)
        );
        assert!(history_at(&store, &item, &caps, due - 1).await.is_none());
        let head = store
            .admit_subscription("space", &item, "fixture", None, None, due)
            .await
            .unwrap()
            .unwrap();
        assert!(head.window_id.is_none());
        store
            .finish_subscription(Some(&item), &head, page(b"new-head"), due + 1)
            .await
            .unwrap();
        assert!(history_at(&store, &item, &caps, wake - 1).await.is_none());
        let next = history_at(&store, &item, &caps, wake).await.unwrap();
        assert_eq!(next.window_id, first.window_id);
        assert_eq!(next.previous_checkpoint, b"new-head");
        let binding = store.binding(&next.command_id).await.unwrap();
        assert_eq!(
            binding.request.incremental,
            Some(IncrementalDiscovery::Backfill {
                after: saved.after,
                through: saved.through,
            })
        );
        let last = page(br#"{"cursor":null,"scanned":3}"#);
        store
            .finish_subscription(Some(&item), &next, last, wake + 1)
            .await
            .unwrap();
        let state = state_in(&store.connection, &key).await.unwrap();
        assert_eq!(state.checkpoint_bytes, b"new-head");
        let finished = windows(&state).unwrap().remove(0);
        assert!(finished.completed);
        assert_eq!(finished.history.next_at_ms, wake + 1 + 604_800_000);
        drop(store);
        platform.close().await.unwrap();
    }

    async fn scheduled_at(
        store: &ManagementStore,
        item: &SubscriptionItem,
        now: i64,
    ) -> Option<runs::Model> {
        store
            .admit_subscription("space", item, "fixture", None, None, now)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn outage_retries_survive_restart_and_resume_history_only_after_head_success() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("db").display());
        let mut platform = weft_storage::Store::open(&url).await.unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        let (item, caps) = checked_head(&store, 4 * 3600).await;
        let key = request(&item).key.into_option().unwrap();
        let first = history_at(&store, &item, &caps, NOW - 1).await.unwrap();
        let page_one = page(br#"{"cursor":"resume","scanned":3}"#);
        store
            .finish_subscription(Some(&item), &first, page_one, NOW)
            .await
            .unwrap();
        let before = state_in(&store.connection, &key).await.unwrap();
        let head_due = before.next_check_at_ms.unwrap();
        assert_eq!(head_due, NOW - 2 + 4 * HOUR);
        let original = windows(&before).unwrap().remove(0);

        // Leave a failed page due when the ordinary check starts its own retry sequence.
        let mut now = NOW;
        let mut history_due = NOW;
        for automatic in [true, false] {
            if !automatic {
                assert!(now < head_due);
                now = head_due;
            }
            for attempt in 1..=11 {
                let run = if automatic {
                    history_at(&store, &item, &caps, now).await.unwrap()
                } else {
                    assert!(history_at(&store, &item, &caps, now).await.is_none());
                    scheduled_at(&store, &item, now).await.unwrap()
                };
                assert_eq!(run.window_id.is_some(), automatic);
                assert_eq!(run.previous_checkpoint, b"head");
                let (expected, retry_after_ms, diagnostic_label) = match attempt {
                    1..=5 => {
                        let base = 2_000_i64 << (attempt - 1);
                        (base..=base * 3 / 2, 0, None)
                    }
                    6 => (300_000..=450_000, 0, None),
                    7 | 8 => (600_000..=900_000, 0, None),
                    9 => (1_200_000..=1_200_000, 1_200_000, None),
                    10 => (300_000..=300_000, 60_000, Some("fixture.http_429".into())),
                    // The limit broke the streak. This failure must not count against the head.
                    _ => (2_000..=3_000, 0, None),
                };
                let failure = RunOutcome {
                    state: "failed",
                    error: Some(ErrorCode::Unavailable),
                    files: FileSettlement::default(),
                    retry_after_ms,
                    diagnostic_label,
                    ..empty_page(b"")
                };
                store
                    .finish_subscription(Some(&item), &run, failure, now)
                    .await
                    .unwrap();
                let state = state_in(&store.connection, &key).await.unwrap();
                let saved = windows(&state).unwrap().remove(0);
                assert!(state.active_command_id.is_none());
                assert_eq!(state.checkpoint_bytes, b"head");
                assert_eq!(saved.through, original.through);
                assert_eq!(saved.history.batches, 1);
                let next = if automatic {
                    assert_eq!(state.next_check_at_ms, Some(head_due));
                    assert_eq!(saved.history.failures, attempt);
                    history_due = saved.history.next_at_ms;
                    history_due
                } else {
                    assert_eq!(saved.history.failures, 11);
                    assert_eq!(saved.history.next_at_ms, history_due);
                    state.next_check_at_ms.unwrap()
                };
                let wait = next - now;
                assert!(
                    expected.contains(&wait),
                    "automatic={automatic} attempt={attempt} wait={wait}"
                );
                if attempt == 6 {
                    drop(store);
                    platform.close().await.unwrap();
                    platform = weft_storage::Store::open(&url).await.unwrap();
                    store = ManagementStore::open(&platform).await.unwrap();
                    assert_eq!(state_in(&store.connection, &key).await.unwrap(), state);
                }
                assert!(scheduled_at(&store, &item, next - 1).await.is_none());
                assert!(history_at(&store, &item, &caps, next - 1).await.is_none());
                now = next;
            }
        }
        let head = scheduled_at(&store, &item, now).await.unwrap();
        assert!(head.window_id.is_none());
        store
            .finish_subscription(Some(&item), &head, page(b"new-head"), now)
            .await
            .unwrap();
        let resumed = history_at(&store, &item, &caps, now).await.unwrap();
        assert_eq!(resumed.window_id, first.window_id);
        assert_eq!(resumed.previous_checkpoint, b"new-head");
        let binding = store.binding(&resumed.command_id).await.unwrap();
        assert_eq!(
            binding.request.incremental,
            Some(IncrementalDiscovery::Backfill {
                after: original.after,
                through: original.through,
            })
        );
        let last = page(br#"{"cursor":null,"scanned":3}"#);
        store
            .finish_subscription(Some(&item), &resumed, last, now + 1)
            .await
            .unwrap();
        let state = state_in(&store.connection, &key).await.unwrap();
        let saved = windows(&state).unwrap().remove(0);
        assert!(saved.completed);
        assert_eq!(saved.history.batches, 2);
        assert_eq!(state.checkpoint_bytes, b"new-head");
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn history_throttle_allows_one_retry_and_an_ordinary_check_keeps_priority() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let first = page(br#"{"cursor":"more","scanned":3}"#);
        let (item, caps, run) = continued_history(&store, first).await;
        let key = request(&item).key.into_option().unwrap();
        let before = state_in(&store.connection, &key).await.unwrap();
        let due = before.next_check_at_ms.unwrap();
        let failed = due - 300_000;
        store
            .set_job_diagnostic(
                &run.command_id,
                Some("plugin.rpc/resource_exhausted/retry_after_75"),
            )
            .await
            .unwrap();
        let mut failure = throttled(0);
        failure.diagnostic_label = Some("publication/provider".into());
        store
            .finish_subscription(Some(&item), &run, failure, failed)
            .await
            .unwrap();
        let state = state_in(&store.connection, &key).await.unwrap();
        let saved = windows(&state).unwrap().remove(0);
        assert_eq!(saved.history.next_at_ms, due);
        assert_eq!(saved.through, windows(&before).unwrap()[0].through);
        assert_eq!(state.next_check_at_ms, Some(due));
        assert_eq!(state.checkpoint_bytes, b"head");
        assert!(history_at(&store, &item, &caps, due - 1).await.is_none());
        assert!(history_at(&store, &item, &caps, due).await.is_none());

        let head = store
            .admit_subscription("space", &item, "fixture", None, None, due)
            .await
            .unwrap()
            .unwrap();
        assert!(head.window_id.is_none());
        store
            .finish_subscription(Some(&item), &head, page(b"new-head"), due + 1)
            .await
            .unwrap();
        let retry = history_at(&store, &item, &caps, due + 1).await.unwrap();
        assert_eq!(retry.window_id, run.window_id);
        store
            .finish_subscription(Some(&item), &retry, throttled(60_000), due + 2)
            .await
            .unwrap();
        let state = state_in(&store.connection, &key).await.unwrap();
        let again = windows(&state).unwrap().remove(0);
        assert_eq!(again.history.next_at_ms, due + 2 + HOUR);
        assert_eq!(again.history.failures, 2);
        assert_eq!(again.through, saved.through);
        assert_eq!(state.next_check_at_ms, Some(due + 1 + HOUR));
        assert_eq!(state.checkpoint_bytes, b"new-head");
        assert!(
            history_at(&store, &item, &caps, due + 2 + 300_000)
                .await
                .is_none()
        );
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn history_throttle_requires_exact_short_hint_and_preserves_provider_floor() {
        use ErrorCode::{PermissionDenied, ResourceExhausted as Limit};
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        for (code, label, after, expected) in [
            (Limit, PLUGIN_LIMIT, 1, 300_000),
            (Limit, PLUGIN_LIMIT, 300_000, 300_000),
            (Limit, PLUGIN_LIMIT, 0, HOUR),
            (Limit, PLUGIN_LIMIT, 300_001, HOUR),
            (
                Limit,
                "plugin.rpc/resource_exhausted/retry_after_0",
                0,
                HOUR,
            ),
            (
                Limit,
                "plugin.rpc/resource_exhausted/retry_after_301",
                30_000,
                HOUR,
            ),
            (
                Limit,
                "plugin.rpc/resource_exhausted/retry_after_7200",
                30_000,
                2 * HOUR,
            ),
            (
                Limit,
                "plugin.rpc/resource_exhausted/retry_after_30",
                2 * HOUR,
                2 * HOUR,
            ),
            (Limit, "connect/resource_exhausted", 60_000, HOUR),
            (Limit, "publication/capacity", 60_000, HOUR),
            (
                Limit,
                "plugin.rpc/resource_exhausted/input.budget/used_2/limit_1",
                60_000,
                HOUR,
            ),
            (
                Limit,
                "plugin.rpc/resource_exhausted/fixture.http_429",
                60_000,
                300_000,
            ),
            (PermissionDenied, PLUGIN_LIMIT, 60_000, HOUR),
        ] {
            let first = page(br#"{"cursor":"more","scanned":3}"#);
            let (item, caps, run) = continued_history(&store, first).await;
            store
                .set_job_diagnostic(&run.command_id, Some(label))
                .await
                .unwrap();
            let mut outcome = throttled(after);
            outcome.error = Some(code);
            store
                .finish_subscription(Some(&item), &run, outcome, NOW + 1)
                .await
                .unwrap();
            let state = state_in(&store.connection, &request(&item).key)
                .await
                .unwrap();
            assert_eq!(
                windows(&state).unwrap()[0].history.next_at_ms,
                NOW + 1 + expected,
                "{label} {after}"
            );
            if expected == 300_000 {
                assert!(
                    history_at(&store, &item, &caps, NOW + expected)
                        .await
                        .is_none()
                );
                assert!(
                    history_at(&store, &item, &caps, NOW + 1 + expected)
                        .await
                        .is_some()
                );
            }
        }
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn history_throttle_requires_publication_and_a_clean_preceding_page() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        for case in ["first", "gap", "unpublished", "cancelled"] {
            let (item, run) = if case == "first" {
                let (item, caps) = checked_head(&store, 3600).await;
                let run = history_at(&store, &item, &caps, NOW).await.unwrap();
                (item, run)
            } else {
                let mut first = page(br#"{"cursor":"more","scanned":3}"#);
                if case == "gap" {
                    first.files.quarantined.insert(
                        "broken".into(),
                        records::QuarantinedTarget {
                            version: "v1".into(),
                            error_code: ErrorCode::DataLoss.grpc_code() as i32,
                            diagnostic_label: "publication/protocol".into(),
                            command_id: Uuid::now_v7().to_string(),
                        },
                    );
                }
                let (item, _, run) = continued_history(&store, first).await;
                (item, run)
            };
            let mut outcome = throttled(60_000);
            if case == "unpublished" {
                outcome.published = 0;
            } else if case == "cancelled" {
                outcome.state = "cancelled";
                outcome.error = Some(ErrorCode::Canceled);
            }
            store
                .finish_subscription(Some(&item), &run, outcome, NOW + 1)
                .await
                .unwrap();
            let state = state_in(&store.connection, &request(&item).key)
                .await
                .unwrap();
            assert_eq!(
                windows(&state).unwrap()[0].history.next_at_ms,
                NOW + 1 + HOUR,
                "{case}"
            );
        }
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn history_throttle_leaves_ordinary_and_explicit_backfill_delays_alone() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        for backfill in [false, true] {
            let (item, _) = checked_head(&store, 3600).await;
            let key = request(&item).key.into_option().unwrap();
            if backfill {
                store
                    .put_backfill(
                        &key,
                        PutSubscriptionBackfillRequest {
                            window_id: Uuid::now_v7().to_string(),
                            after: b"lo".to_vec(),
                            through: b"hi".to_vec(),
                            ..Default::default()
                        },
                        NOW,
                    )
                    .await
                    .unwrap();
            }
            let run = store
                .admit_subscription_with_options(
                    "space", &item, "fixture", None, None, NOW, !backfill,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(run.window_id.is_some(), backfill);
            store
                .finish_subscription(Some(&item), &run, throttled(60_000), NOW + 1)
                .await
                .unwrap();
            let state = state_in(&store.connection, &key).await.unwrap();
            assert_eq!(state.next_check_at_ms, Some(NOW + 1 + HOUR));
        }
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn history_probe_and_admission_require_room_to_settle_the_page() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let (item, caps) = checked_head(&store, 600).await;
        let key = request(&item).key.into_option().unwrap();
        let mut state = state_in(&store.connection, &key)
            .await
            .unwrap()
            .into_active_model();
        let archived: Vec<_> = (0..11)
            .map(|_| SubscriptionBackfillWindow {
                window_id: Uuid::now_v7().to_string(),
                after: vec![1; 4096],
                through: vec![2; 4096],
                revision: 2,
                archived: true,
                ..Default::default()
            })
            .collect();
        state.backfill_windows = Set(pack(&archived).unwrap());
        let before = state.update(&store.connection).await.unwrap();
        let mut eligible = false;
        for admission in [Admission::CheckHistory(&mut eligible), Admission::History] {
            let run = store
                .admit_with_scan(
                    "space",
                    &item,
                    "fixture",
                    None,
                    Some(&caps),
                    NOW,
                    admission,
                    None,
                )
                .await
                .unwrap();
            assert!(run.is_none());
        }
        assert!(!eligible);
        assert_eq!(state_in(&store.connection, &key).await.unwrap(), before);
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn manual_backfills_preserve_space_to_settle_and_reopen_active_history() {
        use buffa::Enumeration;

        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("db").display());
        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let (item, run) = history_run(&store).await;
        let key = request(&item).key.into_option().unwrap();
        let mut appended = 0;
        loop {
            let request = PutSubscriptionBackfillRequest {
                window_id: Uuid::now_v7().to_string(),
                after: vec![1; 4096],
                through: vec![2; 4096],
                ..Default::default()
            };
            match store.put_backfill(&key, request, NOW).await {
                Ok(()) => appended += 1,
                Err(Error::Capacity) => break,
                Err(error) => panic!("{error:?}"),
            }
        }
        assert!(appended > 0);
        let before = state_in(&store.connection, &key).await.unwrap();
        assert_eq!(
            before.active_command_id.as_deref(),
            Some(run.command_id.as_str())
        );
        assert_eq!(windows(&before).unwrap().len(), 1 + appended);

        // A control character needs six bytes in JSON before the range is base64 encoded.
        let cursor = "\0".repeat(4096);
        let mut outcome = page(&pack(&json!({"cursor":cursor,"scanned":u64::MAX})).unwrap());
        outcome.skip_counts = Default::default();
        outcome.skipped = 0;
        for &unit in weft_plugin_sdk::SkipUnit::values() {
            for &reason in weft_plugin_sdk::SkipReason::values() {
                outcome.skip_counts.add(unit, reason, 1).unwrap();
                outcome.skipped += 1;
            }
        }
        outcome.discovered = outcome.skipped + outcome.published;
        let counts = crate::skips::wire(&outcome.skip_counts);
        store
            .finish_subscription(Some(&item), &run, outcome, NOW)
            .await
            .unwrap();
        drop(store);
        platform.close().await.unwrap();

        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let state = state_in(&store.connection, &key).await.unwrap();
        assert!(state.active_command_id.is_none());
        assert!(state.backfill_windows.len() <= MAX_STATE_BYTES);
        let runtime = runtime_wire(&state).unwrap();
        assert_eq!(runtime.backfills.len(), 1 + appended);
        let saved = &runtime.backfills[0];
        assert_eq!(saved.history.skip_counts, counts);
        assert_eq!(saved.history.skipped, counts.len() as u64);
        assert_eq!(
            object::<Through>(&saved.through).unwrap().cursor,
            Some(cursor)
        );
        let next = store
            .admit_subscription("space", &item, "fixture", None, None, NOW + 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            next.window_id.as_ref(),
            Some(&runtime.backfills[1].window_id)
        );
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn runtime_reports_unknown_history_skips_and_rejects_inconsistent_groups() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let mut state = store
            .observe_subscription("space", &subscription(&store), NOW)
            .await
            .unwrap();
        let mut history = window();
        history.history.as_option_mut().unwrap().skipped = 12;
        state.backfill_windows = pack(&[&history]).unwrap();
        let result = runtime_wire(&state).unwrap();
        assert_eq!(
            result.backfills[0].history.skip_counts,
            crate::skips::wire(&weft_plugin_sdk::SkipCounts::unknown(12))
        );
        history.history.as_option_mut().unwrap().skip_counts =
            crate::skips::wire(&weft_plugin_sdk::SkipCounts::unknown(11));
        state.backfill_windows = pack(&[&history]).unwrap();
        assert!(matches!(runtime_wire(&state), Err(Error::Schema)));
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancelling_paused_history_releases_the_head_without_charging_another_failure() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let (item, run) = history_run(&store).await;
        let read = || states::Entity::find_by_id(&item.item_id).one(&store.connection);
        store
            .finish_subscription(Some(&item), &run, credential_failure(), NOW)
            .await
            .unwrap();
        let paused = read().await.unwrap().unwrap();
        assert_eq!(paused.paused_reason.as_deref(), Some("credentials"));
        assert_eq!(windows(&paused).unwrap()[0].history.failures, 1);
        let cancelled = RunOutcome {
            state: "cancelled",
            error: Some(ErrorCode::Canceled),
            ..page(b"")
        };
        store
            .finish_subscription(Some(&item), &run, cancelled, NOW + 1)
            .await
            .unwrap();
        store
            .finish_subscription(Some(&item), &run, credential_failure(), NOW + 2)
            .await
            .unwrap();
        let released = read().await.unwrap().unwrap();
        assert!(released.active_command_id.is_none());
        assert!(released.paused_reason.is_none());
        assert!(released.paused_credential_revision.is_none());
        assert_eq!(released.next_check_at_ms, Some(NOW + 1));
        assert_eq!(released.backfill_windows, paused.backfill_windows);
        assert_eq!(released.checkpoint_bytes, b"head");
        let settled = runs::Entity::find_by_id(&run.command_id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, "cancelled");
        assert_eq!(settled.finished_at_ms, Some(NOW + 1));
        let next = store
            .admit_subscription("space", &item, "fixture", None, None, NOW + 2)
            .await
            .unwrap()
            .unwrap();
        assert!(next.window_id.is_none());
        drop(store);
        platform.close().await.unwrap();
    }

    fn request(item: &SubscriptionItem) -> RunSubscriptionNowRequest {
        RunSubscriptionNowRequest {
            key: Some(SubscriptionKey {
                workspace_id: "space".into(),
                item_id: item.item_id.clone(),
                ..Default::default()
            })
            .into(),
            command_id: Uuid::now_v7().to_string(),
            expected_revision: item.revision,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn run_now_ignores_history_backoff_but_obeys_provider_deadlines() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        for (label, after, wait, reason) in [
            (None, 0, 0, "local_interval"),
            (Some("fixture.http_429"), 0, 300_000, "rate_limited"),
            (None, 90_000, 90_000, "retry_after"),
        ] {
            let (item, run) = history_run(&store).await;
            let failure = RunOutcome {
                state: "failed",
                error: Some(ErrorCode::Unavailable),
                diagnostic_label: label.map(str::to_owned),
                retry_after_ms: after,
                ..page(b"")
            };
            store
                .finish_subscription(Some(&item), &run, failure, NOW)
                .await
                .unwrap();
            let at = |time| store.clone().with_clock(std::sync::Arc::new(move || time));
            if wait > 0 {
                let held = at(NOW + 1)
                    .manual_attempt(&request(&item), &item, "fixture", false)
                    .await
                    .unwrap();
                assert_eq!(held.status, "deferred");
                assert_eq!(held.reason, reason);
                assert_eq!(held.basis, "provider");
                assert_eq!(held.blocking_run_command_id, Some(run.command_id));
                assert_eq!(held.earliest_at_ms, Some(NOW + wait));
            }
            let accepted = at(NOW + std::cmp::max(wait, 1))
                .manual_attempt(&request(&item), &item, "fixture", false)
                .await
                .unwrap();
            assert_eq!(accepted.status, "accepted");
            assert_eq!(accepted.reason, "local_interval");
            assert_eq!(accepted.original_next_check_at_ms, Some(NOW - 2 + 600_000));
            let ordinary = runs::Entity::find_by_id(accepted.run_command_id)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap();
            assert!(ordinary.window_id.is_none());
            assert_eq!(ordinary.previous_checkpoint, b"head");
        }
        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn run_now_obeys_provider_holds_from_explicit_backfills() {
        let platform = weft_storage::Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(std::sync::Arc::new(|| NOW + 1));
        let item = subscription(&store);
        let manual = request(&item);
        store
            .observe_subscription("space", &item, 10)
            .await
            .unwrap();
        let window_id = Uuid::now_v7().to_string();
        store
            .put_backfill(
                &manual.key,
                PutSubscriptionBackfillRequest {
                    window_id: window_id.clone(),
                    after: b"lo".to_vec(),
                    through: b"hi".to_vec(),
                    ..Default::default()
                },
                NOW - 1,
            )
            .await
            .unwrap();
        let run = store
            .admit_subscription("space", &item, "fixture", None, None, NOW - 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.window_id.as_ref(), Some(&window_id));
        let failure = RunOutcome {
            state: "failed",
            error: Some(ErrorCode::Unavailable),
            diagnostic_label: Some("fixture.http_429/retry_after_900".into()),
            ..page(b"")
        };
        store
            .finish_subscription(Some(&item), &run, failure, NOW)
            .await
            .unwrap();
        let held = store
            .manual_attempt(&manual, &item, "fixture", false)
            .await
            .unwrap();
        assert_eq!(held.status, "deferred");
        assert_eq!(held.reason, "rate_limited");
        assert_eq!(held.earliest_at_ms, Some(NOW + 900_000));
        assert_eq!(held.blocking_run_command_id, Some(run.command_id));
        drop(store);
        platform.close().await.unwrap();
    }
}
