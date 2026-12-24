use super::*;
use std::collections::BTreeSet;
use tokio::net::UnixStream;
use trove_ui::ObservationWatermark;

#[derive(serde::Serialize, serde::Deserialize, Debug)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Ready {
        ids: [String; 2],
        node_id: String,
    },
    Sample {
        id: String,
        at_ms: i64,
        watermark: ObservationWatermark,
        completed: u64,
        target_key: String,
        target_watermark: ObservationWatermark,
        target_completed: u64,
        child: bool,
    },
    Expand {
        id: String,
        expanded: bool,
        completed: u64,
    },
    Countdown,
    Cut {
        at_ms: i64,
    },
    Restore,
    Leave,
    Done {
        files: u64,
        bytes: Option<u64>,
        cancelled: bool,
    },
}

const FIXTURE_EPOCH_MS: i64 = 1_735_000_000_000;

pub fn now_ms() -> i64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let elapsed = START
        .get_or_init(std::time::Instant::now)
        .elapsed()
        .as_millis();
    FIXTURE_EPOCH_MS + i64::try_from(elapsed).unwrap_or(i64::MAX - FIXTURE_EPOCH_MS)
}

/// One independent control connection. Never inject data into the UI stream.
pub struct Client(pub UnixStream);

impl Client {
    pub async fn send(&mut self, event: Event) {
        let bytes = serde_json::to_vec(&event).unwrap();
        println!("E07 {}", std::str::from_utf8(&bytes).unwrap());
        timeout(Duration::from_secs(30), async {
            self.0.write_u32(bytes.len() as u32).await.unwrap();
            self.0.write_all(&bytes).await.unwrap();
            assert_eq!(self.0.read_u8().await.unwrap(), 1);
        })
        .await
        .expect("display acknowledgement");
    }
}

pub struct Job {
    pub id: String,
    pub run: Execution,
    pub listener: UnixListener,
    pub gate: UnixStream,
    pub frame: u64,
}

impl Job {
    pub async fn sample(&mut self, client: &mut Client, child: bool) {
        let mut progress = self.run.progress();
        self.frame += 1;
        let expected = self.frame * CHUNK;
        assert!(self.frame < FRAMES);
        self.gate.write_u8(1).await.unwrap();
        assert_eq!(self.gate.read_u64().await.unwrap(), expected + CHUNK);
        let p = timeout(Duration::from_secs(10), async {
            loop {
                let p = progress.message().await.unwrap();
                assert!(p.bytes_done_total <= expected);
                if p.bytes_done_total == expected {
                    break p;
                }
            }
        })
        .await
        .expect("managed staging write");
        assert_eq!(p.command_id, self.id);
        assert_eq!(p.active_targets.len(), 1);
        let t = &p.active_targets[0];
        let target_completed = t.stage.as_option().unwrap().completed;
        assert_eq!(target_completed, expected);
        client
            .send(Event::Sample {
                id: self.id.clone(),
                at_ms: p.sampled_at_ms.unwrap(),
                watermark: ObservationWatermark {
                    attempt: p.attempt.unwrap().try_into().unwrap(),
                    sequence: p.sequence,
                    generation: p.generation,
                    stage_instance: p.stage_instance,
                    observation_id: p.observation_id.unwrap(),
                },
                completed: p.bytes_done_total,
                target_key: t.target_key.clone(),
                target_watermark: ObservationWatermark {
                    attempt: t.attempt,
                    sequence: t.sequence,
                    generation: t.generation,
                    stage_instance: t.stage_instance,
                    observation_id: t.observation_id.clone(),
                },
                target_completed,
                child,
            })
            .await;
    }

    pub async fn expand(&self, client: &mut Client, expanded: bool) {
        client
            .send(Event::Expand {
                id: self.id.clone(),
                expanded,
                completed: self.frame * CHUNK,
            })
            .await;
    }

    // The ingest queue starts the next file before the previous receipt is
    // durable. Alternate jobs on real publication receipts after display sampling.
    pub async fn publish(&mut self, item: u64) {
        if item != 0 {
            if item.is_multiple_of(32) {
                println!("E07 id={} transfers={item}", self.id);
            }
            self.gate = tokio::select! {
                result = self.run.wait() => panic!("execution ended at file {item}: {result:?}"),
                accepted = self.listener.accept() => accepted.unwrap().0,
            };
            self.frame = 0;
            assert_eq!(self.gate.read_u64().await.unwrap(), CHUNK);
        }
        for frame in self.frame + 1..=FRAMES {
            self.gate.write_u8(1).await.unwrap();
            if frame < FRAMES {
                assert_eq!(self.gate.read_u64().await.unwrap(), (frame + 1) * CHUNK);
            }
        }
        let mut progress = self.run.progress();
        loop {
            let p = progress
                .message()
                .await
                .expect("missing publication receipt");
            if p.targets_done == item + 1 {
                break;
            }
            if p.result.is_some() {
                panic!(
                    "publication failed for file {item}: {:?}",
                    self.run.wait().await
                )
            }
        }
    }

    pub async fn verify_targets(&self, host: &TroveHost, completed: bool) {
        if completed {
            assert_eq!(self.run.wait().await.unwrap().state, "completed");
        }
        let mut cursor = String::new();
        let mut keys = BTreeSet::new();
        let mut files = 0;
        loop {
            let page = host
                .management()
                .job_targets(ListJobTargetsRequest {
                    command_id: self.id.clone(),
                    workspace_id: Some(WORKSPACE.into()),
                    limit: 128,
                    after_target_key: cursor,
                    ..Default::default()
                })
                .await
                .unwrap();
            for row in page.targets {
                assert!(keys.insert(row.target_key));
                if !row.directory {
                    assert!(!row.excluded);
                    if completed {
                        assert!(row.sealed);
                    }
                    files += 1;
                }
            }
            cursor = page.next_target_key;
            if cursor.is_empty() {
                break;
            }
        }
        let done = self.run.progress().latest();
        println!(
            "E07 id={} unique_rows={} files={files} bytes={} targets_done={} targets_known={}",
            self.id,
            keys.len(),
            done.bytes_done_total,
            done.targets_done,
            done.targets_known
        );
        assert_eq!(files, ITEMS);
        assert_eq!(done.targets_known, ITEMS);
        assert_eq!(
            done.bytes_done_total,
            if completed {
                ITEMS * FRAMES * CHUNK
            } else {
                self.frame * CHUNK
            }
        );
    }
}
