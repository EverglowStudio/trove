use super::*;
use weft_core::CancellationToken;

const FILE: &str = "Blue S02E01 1080p.mkv";
const PERIOD: i64 = 178 * 60_000;

async fn scan(schedule: &MediaSchedule, validator: Option<&str>) -> DirectoryIndex {
    schedule
        .refresh_due_directory(&CancellationToken::new(), |_, _| async {
            Ok(vec![DirectoryFile {
                leaf: FILE.into(),
                length: Some(16384),
                validator: validator.map(str::to_owned),
            }])
        })
        .await
        .unwrap()
}

fn correction(source: &str, season: u32) -> DirectoryCorrection {
    serde_json::from_value(serde_json::json!({
        "source_id": source, "original_number": 13, "release_order": 25,
        "segments": [
            {"season":season,"number":2,"edition":"original","kind":"episode","start_ms":0,"end_ms":6000},
            {"season":season,"number":3,"edition":"original","kind":"episode","start_ms":6000,"end_ms":12000}
        ]
    })).unwrap()
}

#[tokio::test]
async fn confirmed_segments_survive_restart_but_do_not_rebind_to_replacements() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("mapping.db").display());
    let f = Fixture::open(&url).await;
    let id = LocalDirectory::approve(
        &f.store,
        "media",
        "Blue".into(),
        "https://media.invalid/show/".into(),
        Some(2),
        false,
    )
    .await
    .unwrap();
    let schedule = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
    let index = scan(&schedule, Some("\"a\"")).await;
    let initial = &index.hits[0].source_id;
    assert!(
        schedule
            .edit_directory_mapping(FILE, initial, Some(correction(initial, 1)))
            .await
            .is_err()
    );
    assert!(schedule.inspect_directory(Some("../other")).await.is_err());
    let confirmed = schedule
        .edit_directory_mapping(FILE, initial, Some(correction(initial, 2)))
        .await
        .unwrap();
    assert_eq!(confirmed.hits.len(), 2);
    assert_eq!(confirmed.unmatched_files(), 0);
    drop(schedule);
    f.close().await;

    let f = Fixture::open(&url).await;
    let schedule = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
    assert_eq!(
        schedule.directory_index().await.unwrap(),
        Some(confirmed.clone())
    );
    f.tick(PERIOD);
    assert_eq!(scan(&schedule, Some("\"a\"")).await.hits, confirmed.hits);
    for validator in [
        Some("\"b\""),
        Some("W/\"b\""),
        Some("W/\"b\""),
        None,
        None,
        Some("\"not a tag\""),
        Some("\"not a tag\""),
        Some("\"\""),
        Some("\"\""),
        Some("\"one\",\"two\""),
        Some("\"one\",\"two\""),
    ] {
        let old = schedule.directory_index().await.unwrap().unwrap().hits[0]
            .source_id
            .clone();
        f.tick(PERIOD);
        let changed = scan(&schedule, validator).await;
        assert!(
            changed.hits.is_empty(),
            "even an inferred episode would retarget the user's cut"
        );
        assert_eq!(changed.unmatched_files(), 1);
        let (_, new) = schedule.inspect_directory(Some(FILE)).await.unwrap();
        let new = new.unwrap();
        assert_ne!(old, new);
        assert!(matches!(
            schedule
                .edit_directory_mapping(FILE, &old, Some(correction(&old, 2)))
                .await,
            Err(Error::Conflict)
        ));
        let rebound = schedule
            .edit_directory_mapping(FILE, &new, Some(correction(&new, 2)))
            .await
            .unwrap();
        assert_eq!(rebound.hits.len(), 2);
        assert!(rebound.hits.iter().all(|hit| hit.source_id == new));
    }
    assert!(schedule.pending().await.unwrap().is_empty());
    drop(schedule);
    f.close().await;
}

#[tokio::test]
async fn returning_manual_cut_cannot_stall_unrelated_directory_matches() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("conflict.db").display()
    ))
    .await;
    let id = LocalDirectory::approve(
        &f.store,
        "media",
        "Blue".into(),
        "https://media.invalid/show/".into(),
        Some(2),
        false,
    )
    .await
    .unwrap();
    let schedule = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
    let stop = CancellationToken::new();
    let files = |names: &[&str]| {
        let entries = names
            .iter()
            .map(|name| DirectoryFile {
                leaf: name.to_string(),
                length: Some(16384),
                validator: Some("\"same\"".into()),
            })
            .collect();
        move |_, _| async move { Ok(entries) }
    };
    let second = "Blue S02E04 1080p.mkv";
    let new = "Blue S02E05 1080p.mkv";
    for file in [FILE, second] {
        let snapshot = schedule
            .refresh_due_directory(&stop, files(&[file]))
            .await
            .unwrap();
        let source = &snapshot.hits[0].source_id;
        schedule
            .edit_directory_mapping(file, source, Some(correction(source, 2)))
            .await
            .unwrap();
        f.tick(PERIOD);
    }
    let snapshot = schedule
        .refresh_due_directory(&stop, files(&[FILE, second, new]))
        .await
        .unwrap();
    assert_eq!(snapshot.hits.len(), 1);
    assert_eq!(snapshot.hits[0].episode, episode(2, 5));
    assert_eq!(snapshot.unmatched_files(), 2);
    let (_, source) = schedule.inspect_directory(Some(FILE)).await.unwrap();
    let resolved = schedule
        .edit_directory_mapping(FILE, &source.unwrap(), None)
        .await
        .unwrap();
    assert_eq!(
        resolved
            .hits
            .iter()
            .map(|h| h.episode.number)
            .collect::<Vec<_>>(),
        [1, 2, 3, 5]
    );
    assert_eq!(resolved.unmatched_files(), 0);
    assert!(schedule.pending().await.unwrap().is_empty());
    drop(schedule);
    f.close().await;
}
