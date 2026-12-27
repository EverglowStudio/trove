use super::*;
use crate::{media_schedule::DirectoryFile, w2s_contracts::TestHost};
use buffa::Message as _;
use serde_json::{Value, json};

const ABSOLUTE: &str = "Series - 13 1080p.mkv";
const DOUBLE: &str = "Series - 11-12 1080p.mkv";
const REMAKE: &str = "Series 2026 S02E02 1080p.mkv";

fn request(command: Value) -> MediaFeedAdminInput {
    MediaFeedAdminInput {
        private_json: serde_json::to_vec(&command).unwrap(),
        ..Default::default()
    }
}

fn check_receipt(reply: &MediaFeedAdminReceipt) {
    assert_eq!(reply.scope, "directory_index_only");
    let bytes = reply.encode_to_vec();
    let wire = String::from_utf8_lossy(&bytes);
    for private in ["Series", ".mkv", "private-collection"] {
        assert!(!wire.contains(private));
    }
}

struct Directory {
    host: TestHost,
    subscription: String,
}

impl Directory {
    async fn open(files: &[&str]) -> Self {
        let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), None).await;
        let approved = admin(host.management.clone(), request(json!({
            "action":"approve_directory", "workspace_id":"media", "title":"Series",
            "season":null, "url":"https://media.invalid/private-collection/", "allow_local":false
        }))).await.unwrap();
        check_receipt(&approved);
        let schedule = MediaSchedule::open(&host.management.store, "media", &approved.subscription)
            .await
            .unwrap();
        schedule
            .refresh_due_directory(&weft_core::CancellationToken::new(), |_, _| async {
                Ok(files
                    .iter()
                    .map(|leaf| DirectoryFile {
                        leaf: (*leaf).into(),
                        length: Some(5000),
                        validator: Some("\"r1\"".into()),
                    })
                    .collect())
            })
            .await
            .unwrap();
        drop(schedule);
        Self {
            host,
            subscription: approved.subscription,
        }
    }

    async fn call(&self, mut command: Value) -> Result<MediaFeedAdminReceipt> {
        command["workspace_id"] = json!("media");
        command["subscription"] = json!(self.subscription);
        let reply = admin(self.host.management.clone(), request(command.clone())).await?;
        check_receipt(&reply);
        assert_eq!(reply.action, command["action"].as_str().unwrap());
        assert_eq!(reply.subscription, self.subscription);
        assert!(reply.origin.is_empty());
        Ok(reply)
    }

    async fn inspect(&self) -> MediaDirectoryIndex {
        let reply = self
            .call(json!({"action":"inspect_directory"}))
            .await
            .unwrap();
        reply.directory_index.as_option().unwrap().clone()
    }

    async fn source(&self, file: &str) -> String {
        let reply = self
            .call(json!({"action":"inspect_directory", "file":file}))
            .await
            .unwrap();
        let id = reply.directory_source_id;
        assert_eq!(id.len(), 64);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()));
        id
    }

    async fn edit(&self, command: Value) -> MediaDirectoryIndex {
        let reply = self.call(command).await.unwrap();
        let index = reply.directory_index.as_option().unwrap();
        assert_eq!(self.inspect().await.hits, index.hits);
        index.clone()
    }
}

fn mapping(file: &str, source: &str, original: u32, order: u32, segments: Value) -> Value {
    json!({
        "action":"map_directory", "file":file, "source_id":source,
        "original_number":original, "release_order":order, "segments":segments
    })
}

fn unmap(file: &str, source: &str) -> Value {
    json!({"action":"unmap_directory", "file":file, "source_id":source})
}

fn pair(end: u64) -> Value {
    json!([
        {"season":1,"number":11,"edition":"original","kind":"episode","start_ms":0,"end_ms":end},
        {"season":2,"number":1,"edition":"original","kind":"episode","start_ms":120000,"end_ms":240000}
    ])
}

#[tokio::test]
async fn directory_corrections_preserve_cross_season_segments_and_editions() {
    let singles = [
        (ABSOLUTE, 13, 17, 2, "episode", "original"),
        ("Series - 13v2 1080p.mkv", 13, 18, 2, "episode", "v2"),
        ("Series SP01.mkv", 1, 19, 1, "special", "original"),
        ("Series - 14 upper.mkv", 14, 20, 3, "upper", "original"),
        ("Series - 14 lower.mkv", 14, 21, 3, "lower", "original"),
    ];
    let mut files = vec![DOUBLE, REMAKE];
    files.extend(singles.iter().map(|s| s.0));
    let dir = Directory::open(&files).await;
    let initial = dir.inspect().await;
    assert_eq!(initial.scanned as usize, files.len());
    assert!(initial.hits.is_empty());
    let remake = dir.source(REMAKE).await;
    let shared = dir.source(DOUBLE).await;
    let index = dir
        .edit(mapping(DOUBLE, &shared, 11, 16, pair(120000)))
        .await;
    assert_eq!(index.hits.len(), 2);
    for (season, number, start, end) in [(1, 11, 0, 120000), (2, 1, 120000, 240000)] {
        let hit = index.hits.iter().find(|h| h.season == season).unwrap();
        assert_eq!(hit.source_id, shared);
        assert_eq!(
            (hit.number, hit.original_number, hit.release_order),
            (number, 11, 16)
        );
        assert_eq!((hit.start_ms, hit.end_ms), (start, end));
        assert_eq!(
            (hit.kind.as_str(), hit.edition.as_str()),
            ("episode", "original")
        );
        assert!(hit.manual);
    }
    for (file, original, order, number, kind, edition) in singles {
        let source = dir.source(file).await;
        let segments = json!([{
            "season":2,"number":number,"edition":edition,"kind":kind,"start_ms":0
        }]);
        let index = dir
            .edit(mapping(file, &source, original, order, segments))
            .await;
        let hit = index.hits.iter().find(|h| h.source_id == source).unwrap();
        assert_eq!((hit.season, hit.number), (2, number));
        assert_eq!((hit.original_number, hit.release_order), (original, order));
        assert_eq!((hit.kind.as_str(), hit.edition.as_str()), (kind, edition));
        assert_eq!((hit.start_ms, hit.end_ms), (0, 0));
        assert!(hit.manual);
    }
    let index = dir.inspect().await;
    assert_eq!(index.hits.len(), singles.len() + 2);
    assert!(index.hits.iter().all(|hit| hit.source_id != remake));
    let schedule = MediaSchedule::open(&dir.host.management.store, "media", &dir.subscription)
        .await
        .unwrap();
    assert!(schedule.request_episode(&shared).await.is_err());
    assert!(schedule.pending().await.unwrap().is_empty());
    assert!(schedule.preferences().await.unwrap().is_none());
    drop(schedule);
    dir.host.close().await;
}

#[tokio::test]
async fn directory_corrections_reject_stale_overlapping_conflicting_and_disabled_edits() {
    let dir = Directory::open(&[DOUBLE, ABSOLUTE]).await;
    let shared = dir.source(DOUBLE).await;
    let other = dir.source(ABSOLUTE).await;
    assert_ne!(shared, other);
    let valid = mapping(DOUBLE, &shared, 11, 16, pair(120000));
    assert!(
        dir.call(mapping(DOUBLE, &other, 11, 16, pair(120000)))
            .await
            .is_err()
    );
    assert!(
        dir.call(mapping(DOUBLE, &shared, 11, 16, pair(120001)))
            .await
            .is_err()
    );
    assert!(dir.inspect().await.hits.is_empty());

    let mapped = dir.edit(valid.clone()).await;
    let conflict = mapping(
        ABSOLUTE,
        &other,
        13,
        17,
        json!([
            {"season":2,"number":1,"edition":"original","kind":"episode","start_ms":0}
        ]),
    );
    assert!(dir.call(conflict.clone()).await.is_err());
    assert!(dir.call(unmap(DOUBLE, &other)).await.is_err());
    assert_eq!(dir.inspect().await.hits, mapped.hits);
    assert!(dir.edit(unmap(DOUBLE, &shared)).await.hits.is_empty());
    let restored = dir.edit(conflict).await;
    assert_eq!(restored.hits.len(), 1);
    assert_eq!(restored.hits[0].source_id, other);

    dir.call(json!({"action":"disable_directory"}))
        .await
        .unwrap();
    assert!(matches!(dir.call(valid).await, Err(Error::Disabled)));
    assert!(matches!(
        dir.call(unmap(ABSOLUTE, &other)).await,
        Err(Error::Disabled)
    ));
    dir.host.close().await;
}

#[tokio::test]
async fn directory_unmap_restores_the_automatic_match() {
    let file = "Series S01E09 1080p.mkv";
    let dir = Directory::open(&[file]).await;
    let source = dir.source(file).await;
    let before = dir.inspect().await;
    assert_eq!(before.hits.len(), 1);
    let automatic = &before.hits[0];
    assert_eq!(automatic.source_id, source);
    assert_eq!((automatic.season, automatic.number), (1, 9));
    assert!(!automatic.manual);

    let corrected = dir
        .edit(mapping(
            file,
            &source,
            9,
            10,
            json!([
                {"season":2,"number":4,"edition":"original","kind":"episode","start_ms":0}
            ]),
        ))
        .await;
    assert_eq!(corrected.hits.len(), 1);
    let hit = &corrected.hits[0];
    assert_eq!(hit.source_id, source);
    assert_eq!((hit.season, hit.number), (2, 4));
    assert!(hit.manual);
    assert_eq!(dir.edit(unmap(file, &source)).await.hits, before.hits);
    dir.host.close().await;
}
