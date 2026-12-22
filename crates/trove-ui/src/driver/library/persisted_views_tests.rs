use super::*;
use std::future::ready;
use trove_core::library::ItemSpaceKey;

fn state(change_head: u64) -> ViewReadState {
    ViewReadState {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "test".into(),
        },
        version: ItemReadVersion {
            epoch: "test".into(),
            change_head,
        },
    }
}

fn page(id: &str, has_more: bool) -> ViewRecordList {
    let preset = app_builtin_views_with_refs(
        &AppBuiltinMountRefs::default(),
        CANONICAL_BUILTIN_SIMILAR_SEED.into(),
    )
    .remove(0);
    ViewRecordList {
        entries: vec![ViewRecord {
            item_id: id.into(),
            spec: preset.spec,
            enabled: true,
        }],
        through: id.into(),
        has_more,
    }
}

#[tokio::test]
async fn single_page_needs_no_extra_state_reads() {
    let mut first = Some(page("only", false));
    let records = collect_persisted_views(
        || ready(Err(ConnectError::aborted("unexpected state read"))),
        |after| {
            assert!(after.is_empty());
            ready(Ok(first.take().unwrap()))
        },
    )
    .await
    .unwrap();
    assert_eq!(records, page("only", false).entries);
}

#[tokio::test]
async fn restarts_after_stale_page_or_change_between_pages() {
    for stale_page in [true, false] {
        let mut heads = [1, 2, 2, 2].into_iter();
        let mut pages = [
            ("", Err(ConnectError::aborted("first read"))),
            ("", Ok(page("probe", true))),
            ("", Ok(page("old", true))),
            (
                "old",
                if stale_page {
                    Err(ConnectError::aborted("stale page"))
                } else {
                    Ok(page("mixed", false))
                },
            ),
            ("", Ok(page("first", true))),
            ("first", Ok(page("last", false))),
        ]
        .into_iter();
        let records = collect_persisted_views(
            || ready(Ok(state(heads.next().unwrap()))),
            |after| {
                let (cursor, result) = pages.next().unwrap();
                assert_eq!(after, cursor);
                ready(result)
            },
        )
        .await
        .unwrap();
        assert_eq!(
            records
                .iter()
                .map(|r| r.item_id.as_str())
                .collect::<Vec<_>>(),
            ["first", "last"]
        );
    }
}

#[tokio::test]
async fn propagates_non_stale_error_immediately() {
    let mut calls = 0;
    let err = collect_persisted_views(
        || ready(Ok(state(1))),
        |_| {
            calls += 1;
            ready(Err(ConnectError::permission_denied("denied")))
        },
    )
    .await
    .unwrap_err();
    assert_eq!(calls, 1);
    assert_eq!(err.code, ErrorCode::PermissionDenied);
    assert_eq!(err.message.as_deref(), Some("denied"));
}

#[tokio::test]
async fn returns_last_abort_after_three_attempts() {
    let mut messages = ["one", "two", "three"].into_iter();
    let err = collect_persisted_views(
        || ready(Ok(state(1))),
        |after| {
            assert!(after.is_empty());
            ready(Err(ConnectError::aborted(messages.next().unwrap())))
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::Aborted);
    assert_eq!(err.message.as_deref(), Some("three"));
}
