use super::*;
use crate::{ManagementStore, api::*, rpc};
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFilter, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemRef, ItemScalar,
    Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, CONFIRMED_PROPERTY, ExternalId,
        FILE_TYPE, SIMILARITY_CANONICALIZE_NAMESPACE,
        SIMILARITY_CANONICALIZE_TYPE, SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE,
        SIMILARITY_IGNORE_NAMESPACE, SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION,
        SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_CLARITY_FLAGS, MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE,
            MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS,
            SIM_CANONICALIZE_UNDONE, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
            SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION, SIM_IGNORE_SIGNATURE, SIM_IGNORED_AT_MS,
            SIM_MATCH_NOTE, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_RANK, SIM_RECLAIMABLE_BYTES,
            SIM_SAVINGS_BAND, SIM_SIMILARITY_BPS, SIM_SORT_ORDINAL, SIM_TIER, SIM_TIER_CLIP_OVERLAP,
            SIM_TIER_EXACT, SIM_TIER_HIGH_SIMILAR, TimeField, VARIANT_KEY, sim_ignore_signature,
            sim_savings_band,
        },
        record_mutation, Record,
    },
};
use uuid::Uuid;
use weft_core::{files::FileStore, service::Owner};
use weft_host_logging::Logging;
use weft_ingest::IngestRuntime;
use weft_plugin_host::Host;
use weft_storage::{
    Store,
    items::{LocalFileFact, LocalFileStatus},
};

const WORKSPACE: &str = "similar-media-test";

struct Harness {
    _root: tempfile::TempDir,
    platform: Arc<Store>,
    owner: Arc<Owner>,
    management: Arc<Management>,
    logging: Arc<Logging>,
    host: Arc<Host>,
    cas: FileStore,
    control: rpc::UnixClient,
    socket: PathBuf,
    stop: tokio_util::sync::CancellationToken,
    listener: tokio::task::JoinHandle<std::io::Result<()>>,
}

struct MemberFixture {
    work_id: String,
    artifact_id: String,
    binding_id: String,
    file_id: String,
}

struct ClusterMemberSpec<'a> {
    file_id: &'a str,
    rank: i64,
    clarity_score: i64,
    clarity_grade: &'a str,
    effective_resolution: i64,
    similarity_bps: i64,
    match_note: Option<&'a str>,
}

impl Harness {
    async fn open() -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let url = format!("sqlite:{}", root.path().join("library.sqlite").display());
        Store::migrate(&url).await.unwrap();
        let platform = Arc::new(Store::open_existing(&url).await.unwrap());
        let owner = Owner::open_existing_with_route(&url, None).await.unwrap();
        let cas = FileStore::open(root.path().join("cas")).unwrap();
        owner.attach_files(cas.clone()).unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let ingest = Arc::new(
            IngestRuntime::open(
                platform.clone(),
                owner.files().unwrap(),
                root.path().join("staging"),
                weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 3000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 4 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let host = Arc::new(Host::new());
        let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
        let management = Management::new(
            store,
            platform.clone(),
            ingest,
            host.clone(),
            None,
            logging.clone(),
        );
        let stop = tokio_util::sync::CancellationToken::new();
        let socket = root.path().join("management.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let listener = tokio::spawn(rpc::serve_local(management.clone(), listener, stop.clone()));
        let control = rpc::connect(&socket).await.unwrap();
        let harness = Self {
            _root: root,
            platform,
            owner,
            management,
            logging,
            host,
            cas,
            control,
            socket,
            stop,
            listener,
        };
        harness.library().catalog().initialize().await.unwrap();
        harness
    }

    fn library(&self) -> Library {
        Library::local(self.owner.clone(), WORKSPACE)
    }

    async fn call_rpc(&self, command: Command) -> std::result::Result<Reply, connectrpc::ConnectError> {
        let response = self
            .control
            .similar_media(SimilarMediaInput {
                json: serde_json::to_vec(&command).unwrap(),
                ..Default::default()
            })
            .await?
            .into_owned();
        Ok(serde_json::from_slice(&response.json).unwrap())
    }

    async fn import_bytes(&self, name: &str, bytes: &[u8]) -> ItemFile {
        let path = self._root.path().join(format!("{}-{name}", Uuid::now_v7()));
        fs::write(&path, bytes).unwrap();
        let manifest = self.owner.files().unwrap().import_file(&path).await.unwrap();
        ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "video/mp4".into(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_member(
        &self,
        title: &str,
        item_file: &ItemFile,
        variant_key: &str,
        clarity_score: i64,
        clarity_grade: &str,
        effective_resolution: i64,
        clarity_flags: i64,
        published_ms: Option<i64>,
    ) -> MemberFixture {
        let mut file_props = ItemProperties::new();
        file_props.insert(MEDIA_CLARITY_SCORE.into(), clarity_score.into());
        file_props.insert(MEDIA_CLARITY_GRADE.into(), clarity_grade.into());
        file_props.insert(MEDIA_EFFECTIVE_RESOLUTION.into(), effective_resolution.into());
        file_props.insert(MEDIA_CLARITY_FLAGS.into(), clarity_flags.into());

        let mut art_props = ItemProperties::new();
        art_props.insert(MEDIA_ROLE.into(), "primary".into());
        art_props.insert(MEDIA_KIND.into(), "video".into());

        let mut rep_props = ItemProperties::new();
        rep_props.insert(SOURCE_PROPERTY.into(), "test-fixture".into());
        rep_props.insert(CONFIRMED_PROPERTY.into(), true.into());
        rep_props.insert(MEDIA_KIND.into(), "video".into());
        rep_props.insert(MEDIA_ROLE.into(), "primary".into());
        rep_props.insert(MEDIA_MIME.into(), item_file.media_type.clone().into());
        rep_props.insert(VARIANT_KEY.into(), variant_key.into());
        rep_props.insert(IS_PREFERRED.into(), true.into());
        rep_props.insert(
            PRESENTATION_FACTS.into(),
            serde_json::json!({
                "original_name": format!("{title}.mp4"),
                "mime_observations": []
            }),
        );
        if let Some(ts) = published_ms {
            rep_props.insert(TimeField::Published.property().into(), ts.into());
        }

        let mutations = vec![
            ItemMutation::Create {
                temp_id: "work".into(),
                kind: ItemContentKind::Metadata,
                types: vec![CATALOG_TYPE.into(), WORK_TYPE.into()],
                title: title.into(),
                properties: Default::default(),
                file: None,
            },
            ItemMutation::Create {
                temp_id: "artifact".into(),
                kind: ItemContentKind::Metadata,
                types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                title: format!("{title}-artifact"),
                properties: art_props,
                file: None,
            },
            ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                title: format!("{title}.mp4"),
                properties: file_props,
                file: Some(item_file.clone()),
            },
            ItemMutation::Link {
                temp_id: "work_art".into(),
                parent: ItemRef::Temp("work".into()),
                child: ItemRef::Temp("artifact".into()),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: [
                    (SOURCE_PROPERTY.into(), "test-fixture".into()),
                    (CONFIRMED_PROPERTY.into(), true.into()),
                ]
                .into(),
                order: ItemOrderTarget::End,
            },
            ItemMutation::Link {
                temp_id: "rep".into(),
                parent: ItemRef::Temp("artifact".into()),
                child: ItemRef::Temp("file".into()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: format!("{title}.mp4"),
                properties: rep_props,
                order: ItemOrderTarget::End,
            },
        ];

        let res = self
            .library()
            .apply(Uuid::now_v7().to_string(), None, mutations)
            .await
            .unwrap();
        let file_id = res.created_items["file"].clone();
        self.platform
            .item_record_file_fact(
                &self.library().space(),
                &file_id,
                &LocalFileFact {
                    hash: item_file.hash.clone(),
                    size: item_file.size,
                    status: LocalFileStatus::Ready,
                    verified_bytes: item_file.size,
                },
                false,
            )
            .await
            .unwrap();

        MemberFixture {
            work_id: res.created_items["work"].clone(),
            artifact_id: res.created_items["artifact"].clone(),
            binding_id: res.created_edges["rep"].clone(),
            file_id,
        }
    }

    async fn create_cluster(
        &self,
        cluster_num: i64,
        tier: &str,
        media_kind: &str,
        members: &[ClusterMemberSpec<'_>],
    ) -> String {
        let cluster_key = format!("G{cluster_num:05}");
        let mut cluster_props = ItemProperties::new();
        cluster_props.insert(SIM_TIER.into(), tier.into());
        cluster_props.insert(SIM_MEDIA_KIND.into(), media_kind.into());
        cluster_props.insert(SIM_CLUSTER_KEY.into(), cluster_key.clone().into());
        cluster_props.insert(SIM_CLUSTER_NUM.into(), cluster_num.into());
        cluster_props.insert(SIM_MEMBER_COUNT.into(), (members.len() as i64).into());

        let mut mutations = vec![
            record_mutation(
                "cluster".into(),
                Record {
                    type_id: SIMILARITY_CLUSTER_TYPE.into(),
                    title: cluster_key.clone(),
                    external_id: Some(ExternalId {
                        namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                        value: cluster_key.clone(),
                    }),
                    properties: cluster_props,
                },
            )
            .unwrap(),
        ];
        for (idx, m) in members.iter().enumerate() {
            let mut edge_props = ItemProperties::new();
            edge_props.insert(SOURCE_PROPERTY.into(), "nas-media-analysis".into());
            edge_props.insert(CONFIRMED_PROPERTY.into(), true.into());
            edge_props.insert(SIM_TIER.into(), tier.into());
            edge_props.insert(SIM_MEDIA_KIND.into(), media_kind.into());
            edge_props.insert(SIM_CLUSTER_KEY.into(), cluster_key.clone().into());
            edge_props.insert(SIM_RANK.into(), m.rank.into());
            edge_props.insert(
                SIM_SORT_ORDINAL.into(),
                ((cluster_num << 16) | (m.rank & 0xFFFF)).into(),
            );
            edge_props.insert(SIM_CLARITY_SCORE.into(), m.clarity_score.into());
            edge_props.insert(SIM_CLARITY_GRADE.into(), m.clarity_grade.into());
            edge_props.insert(SIM_EFFECTIVE_RESOLUTION.into(), m.effective_resolution.into());
            edge_props.insert(SIM_SIMILARITY_BPS.into(), m.similarity_bps.into());
            if let Some(note) = m.match_note {
                edge_props.insert(SIM_MATCH_NOTE.into(), note.into());
            }
            mutations.push(ItemMutation::Link {
                temp_id: format!("m-{idx}"),
                parent: ItemRef::Temp("cluster".into()),
                child: ItemRef::Id(m.file_id.into()),
                relation: SIMILARITY_MEMBER_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: edge_props,
                order: ItemOrderTarget::End,
            });
        }

        let res = self
            .library()
            .apply(Uuid::now_v7().to_string(), None, mutations)
            .await
            .unwrap();
        res.created_items["cluster"].clone()
    }

    async fn live_reps_for_artifact(&self, artifact_id: &str) -> Vec<(String, weft_core::items::ItemEdge)> {
        let page = self
            .library()
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact_id.into(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                String::new(),
                64,
            )
            .await
            .unwrap();
        page.entries
            .into_iter()
            .filter_map(|e| {
                let edge = e.edge?;
                (edge.alive && edge.visible).then_some((e.item.id, edge))
            })
            .collect()
    }

    fn cas_blob_path(&self, hash: &str) -> PathBuf {
        self.cas
            .root()
            .join("objects")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(hash)
    }

    async fn close(self) {
        self.stop.cancel();
        self.listener.await.unwrap().unwrap();
        let _ = fs::remove_file(&self.socket);
        self.management.close().await.unwrap();
        self.host.close().await.unwrap();
        self.owner.close().await.unwrap();
        self.logging.close().await.unwrap();
        drop(self.management);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}

#[test]
fn mounted_basename_parser_and_strict_serde_contract() {
    assert_eq!(
        parse_mounted_basename("G00012 #01 [S 1080p Q92] Clip Title.mp4"),
        Ok(("G00012".to_owned(), 1))
    );
    assert_eq!(
        parse_mounted_basename("G123456 #102 [A 720p Q78 CLIP 45s] Cut.mkv"),
        Ok(("G123456".to_owned(), 102))
    );
    assert_eq!(
        parse_mounted_path(Path::new("/Volumes/Trove/similar-media/01-exact/G00001-G00100/G00007 #02 [B 720p Q68] foo.mp4")),
        Ok(("G00007".to_owned(), 2))
    );
    for invalid in [
        "G0001 #01 [S Q90] short-cluster.mp4",
        "G00012 #1 [S Q90] short-rank.mp4",
        "G00012 #00 [S Q90] zero-rank.mp4",
        "G00012 #01 missing-bracket.mp4",
        "plain-file.mp4",
    ] {
        assert!(parse_mounted_basename(invalid).is_err(), "expected failure for {invalid}");
    }

    // Command rejects unknown fields.
    let bad_cmd = br#"{"kind":"preview_auto","workspace_id":"ws","bogus":true}"#;
    assert!(decode(bad_cmd).is_err());

    // Reply round-trips and rejects unknown fields.
    let reply = Reply::Ignore {
        ignore_signature: "a".repeat(64),
        cluster_key: "G00001".into(),
        tier: SIM_TIER_EXACT.into(),
        cluster_dissolved: true,
    };
    let encoded = encode(&reply).unwrap();
    let decoded: Reply = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, reply);
    let bad_reply = br#"{"kind":"ignore","ignore_signature":"a","cluster_key":"G00001","tier":"01-exact","cluster_dissolved":true,"extra":1}"#;
    assert!(serde_json::from_slice::<Reply>(bad_reply).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_1_multi_work_canonicalize_inspect_replay_and_partial_merge() {
    let h = Harness::open().await;
    let f_win = h.import_bytes("win.mp4", &vec![0x11; 2048]).await;
    let f_lose = h.import_bytes("lose.mp4", &vec![0x22; 1536]).await;
    let m_win = h
        .create_member("Work Win", &f_win, "original", 9200, "S", 1080, 0, Some(1_700_000_000_000))
        .await;
    let m_lose = h
        .create_member("Work Lose", &f_lose, "720p", 7400, "A", 720, 0, Some(1_700_000_123_000))
        .await;
    let cluster_id = h
        .create_cluster(
            1,
            SIM_TIER_EXACT,
            "video",
            &[
                ClusterMemberSpec {
                    file_id: &m_win.file_id,
                    rank: 1,
                    clarity_score: 9200,
                    clarity_grade: "S",
                    effective_resolution: 1080,
                    similarity_bps: 10000,
                    match_note: None,
                },
                ClusterMemberSpec {
                    file_id: &m_lose.file_id,
                    rank: 2,
                    clarity_score: 7400,
                    clarity_grade: "A",
                    effective_resolution: 720,
                    similarity_bps: 9900,
                    match_note: None,
                },
            ],
        )
        .await;

    // Inspect verifies exact reclaimable bytes and work/artifact counts.
    let Reply::Inspect {
        cluster_id: got_cid,
        cluster_key,
        reclaimable_bytes,
        distinct_cas_count,
        selected_rank,
        selected_file_id,
        members,
        ..
    } = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00001".into()),
            cluster_id: None,
            rank: Some(1),
        })
        .await
        .unwrap()
    else {
        panic!("expected Inspect reply");
    };
    assert_eq!(got_cid, cluster_id);
    assert_eq!(cluster_key, "G00001");
    assert_eq!(reclaimable_bytes, 1536);
    assert_eq!(distinct_cas_count, 2);
    assert_eq!(selected_rank, Some(1));
    assert_eq!(selected_file_id.as_deref(), Some(m_win.file_id.as_str()));
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].work_count, 1);
    assert_eq!(members[1].artifact_count, 1);

    // Mismatched expected_keep_size fails closed without mutating.
    let mismatch = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00001".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: Some(9999),
        })
        .await;
    assert_eq!(mismatch.unwrap_err().code, connectrpc::ErrorCode::Aborted);

    // Canonicalize keeping rank #1.
    let cmd_id = Uuid::now_v7().to_string();
    let canon_cmd = Command::Canonicalize {
        workspace_id: WORKSPACE.into(),
        command_id: cmd_id.clone(),
        cluster_key: Some("G00001".into()),
        cluster_id: None,
        keep_rank: Some(1),
        keep_file_id: None,
        merge_ranks: Vec::new(),
        merge_file_ids: Vec::new(),
        expected_keep_size: Some(2048),
    };
    let reply = h.call_rpc(canon_cmd.clone()).await.unwrap();
    let Reply::Canonicalize {
        canonicalize_id,
        cluster_key,
        keep_file_id,
        repointed_artifacts,
        trashed_count,
        losing_cas_count,
        reclaimable_bytes,
        cluster_dissolved,
        trash_ids,
    } = reply.clone()
    else {
        panic!("expected Canonicalize reply");
    };
    assert_eq!(canonicalize_id, cmd_id);
    assert_eq!(cluster_key, "G00001");
    assert_eq!(keep_file_id, m_win.file_id);
    assert_eq!(repointed_artifacts, 1);
    assert_eq!(trashed_count, 1);
    assert_eq!(losing_cas_count, 1);
    assert_eq!(reclaimable_bytes, 1536);
    assert!(cluster_dissolved);
    assert_eq!(trash_ids.len(), 1);

    // Losing Work & Artifact remain alive & visible, now repointed to F_win with metadata preserved.
    let lose_work = h.library().get(m_lose.work_id.clone()).await.unwrap();
    assert!(lose_work.summary.alive);
    let lose_art = h.library().get(m_lose.artifact_id.clone()).await.unwrap();
    assert!(lose_art.summary.alive);
    let reps = h.live_reps_for_artifact(&m_lose.artifact_id).await;
    assert_eq!(reps.len(), 1);
    assert_eq!(reps[0].0, m_win.file_id);
    assert_eq!(
        reps[0].1.properties.get(VARIANT_KEY).and_then(Value::as_str),
        Some("720p")
    );
    assert_eq!(
        reps[0].1.properties.get(MEDIA_KIND).and_then(Value::as_str),
        Some("video")
    );
    assert_eq!(
        reps[0].1.properties.get(MEDIA_ROLE).and_then(Value::as_str),
        Some("primary")
    );
    assert_eq!(
        reps[0]
            .1
            .properties
            .get(TimeField::Published.property())
            .and_then(Value::as_i64),
        Some(1_700_000_123_000)
    );

    // Losing member appears in recently-deleted.
    let trash_page = h
        .control
        .list_recently_deleted(RecentlyDeletedPage {
            workspace_id: WORKSPACE.into(),
            after: String::new(),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(trash_page.entries.len(), 1);
    assert_eq!(
        trash_page.entries[0]
            .deletion
            .as_option()
            .unwrap()
            .key
            .as_option()
            .unwrap()
            .trash_id,
        trash_ids[0]
    );

    // Cluster dissolved immediately -> Inspect returns NotFound.
    let gone = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00001".into()),
            cluster_id: None,
            rank: None,
        })
        .await;
    assert_eq!(gone.unwrap_err().code, connectrpc::ErrorCode::NotFound);

    // Idempotent replay with same command_id returns identical receipt.
    let replayed = h.call_rpc(canon_cmd).await.unwrap();
    assert_eq!(replayed, reply);

    // Same command_id with different params fails closed with Aborted (Conflict).
    let conflict = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: cmd_id,
            cluster_key: Some("G00001".into()),
            cluster_id: None,
            keep_rank: Some(2),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await;
    assert_eq!(conflict.unwrap_err().code, connectrpc::ErrorCode::Aborted);

    // Partial merge in 03-clip-overlap keeps cluster alive when >= 2 distinct CAS remain.
    let f1 = h.import_bytes("c1.mp4", &vec![0x31; 3000]).await;
    let f2 = h.import_bytes("c2.mp4", &vec![0x32; 2000]).await;
    let f3 = h.import_bytes("c3.mp4", &vec![0x33; 1000]).await;
    let m1 = h.create_member("Clip 1", &f1, "original", 9000, "S", 1080, 0, None).await;
    let m2 = h.create_member("Clip 2", &f2, "original", 8000, "A", 720, 0, None).await;
    let m3 = h.create_member("Clip 3", &f3, "original", 7000, "A", 720, 0, None).await;
    let c2_id = h
        .create_cluster(
            2,
            SIM_TIER_CLIP_OVERLAP,
            "video",
            &[
                ClusterMemberSpec {
                    file_id: &m1.file_id,
                    rank: 1,
                    clarity_score: 9000,
                    clarity_grade: "S",
                    effective_resolution: 1080,
                    similarity_bps: 9000,
                    match_note: Some("CLIP 60s"),
                },
                ClusterMemberSpec {
                    file_id: &m2.file_id,
                    rank: 2,
                    clarity_score: 8000,
                    clarity_grade: "A",
                    effective_resolution: 720,
                    similarity_bps: 8800,
                    match_note: Some("CLIP 55s"),
                },
                ClusterMemberSpec {
                    file_id: &m3.file_id,
                    rank: 3,
                    clarity_score: 7000,
                    clarity_grade: "A",
                    effective_resolution: 720,
                    similarity_bps: 8500,
                    match_note: Some("CLIP 30s"),
                },
            ],
        )
        .await;
    let Reply::Canonicalize {
        cluster_dissolved,
        reclaimable_bytes,
        ..
    } = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00002".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: vec![2],
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Canonicalize reply");
    };
    assert!(!cluster_dissolved);
    assert_eq!(reclaimable_bytes, 2000);
    let updated_cluster = h.library().get(c2_id).await.unwrap();
    assert!(updated_cluster.summary.alive);
    assert_eq!(
        updated_cluster.properties.get(SIM_MEMBER_COUNT).and_then(Value::as_i64),
        Some(2)
    );
    assert_eq!(
        updated_cluster
            .properties
            .get(SIM_RECLAIMABLE_BYTES)
            .and_then(Value::as_i64),
        Some(1000)
    );
    assert_eq!(
        updated_cluster
            .properties
            .get(SIM_SAVINGS_BAND)
            .and_then(Value::as_str),
        Some(sim_savings_band(1000))
    );

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_2_shared_cas_canonicalize_and_purge_physically_deletes_losing_cas() {
    let h = Harness::open().await;
    let cas_win = h.import_bytes("win.mp4", &vec![0xAA; 3072]).await;
    let cas_lose = h.import_bytes("lose.mp4", &vec![0xBB; 4096]).await;

    let m_win = h
        .create_member("Winner", &cas_win, "original", 9500, "S", 1080, 0, None)
        .await;
    // Two distinct `trove:file` items sharing the exact same `cas_lose` blob!
    // Only `m_lose1` is listed in cluster G00010; `m_lose2` is another Work referencing `cas_lose`.
    let m_lose1 = h
        .create_member("Loser A", &cas_lose, "original", 7000, "A", 720, 0, None)
        .await;
    let m_lose2 = h
        .create_member("Loser B", &cas_lose, "original", 7000, "A", 720, 0, None)
        .await;
    assert_ne!(m_lose1.file_id, m_lose2.file_id);

    h.create_cluster(
        10,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m_win.file_id,
                rank: 1,
                clarity_score: 9500,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m_lose1.file_id,
                rank: 2,
                clarity_score: 7000,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 9900,
                match_note: None,
            },
        ],
    )
    .await;

    let canon_id = Uuid::now_v7().to_string();
    let Reply::Canonicalize {
        repointed_artifacts,
        trashed_count,
        losing_cas_count,
        reclaimable_bytes,
        cluster_dissolved,
        trash_ids,
        ..
    } = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: canon_id.clone(),
            cluster_key: Some("G00010".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Canonicalize reply");
    };
    assert_eq!(repointed_artifacts, 2);
    assert_eq!(trashed_count, 2);
    assert_eq!(losing_cas_count, 1);
    assert_eq!(reclaimable_bytes, 4096);
    assert!(cluster_dissolved);
    assert_eq!(trash_ids.len(), 2);

    // Both Loser A and Loser B artifacts now point to F_win.
    for art_id in [&m_lose1.artifact_id, &m_lose2.artifact_id] {
        let reps = h.live_reps_for_artifact(art_id).await;
        assert_eq!(reps.len(), 1);
        assert_eq!(reps[0].0, m_win.file_id);
    }

    // Dry-run purge reports counts & bytes without deleting CAS.
    let Reply::PurgeCanonicalized {
        dry_run,
        expired_count,
        reclaimed_count,
        reclaimed_bytes,
        retained_count,
        already_absent_count,
    } = h
        .call_rpc(Command::PurgeCanonicalized {
            workspace_id: WORKSPACE.into(),
            canonicalize_id: Some(canon_id.clone()),
            dry_run: true,
        })
        .await
        .unwrap()
    else {
        panic!("expected PurgeCanonicalized dry-run reply");
    };
    assert!(dry_run);
    assert_eq!(expired_count, 2);
    assert_eq!(reclaimed_count, 2);
    assert_eq!(reclaimed_bytes, 4096);
    assert_eq!(retained_count, 0);
    assert_eq!(already_absent_count, 0);
    assert!(h.cas_blob_path(&cas_lose.hash).exists());

    // Live purge physically deletes cas_lose from FileStore while keeping cas_win intact!
    let Reply::PurgeCanonicalized {
        dry_run,
        expired_count,
        reclaimed_count,
        reclaimed_bytes,
        retained_count,
        already_absent_count,
    } = h
        .call_rpc(Command::PurgeCanonicalized {
            workspace_id: WORKSPACE.into(),
            canonicalize_id: None,
            dry_run: false,
        })
        .await
        .unwrap()
    else {
        panic!("expected PurgeCanonicalized reply");
    };
    assert!(!dry_run);
    assert_eq!(expired_count, 2);
    assert_eq!(reclaimed_count, 2);
    assert_eq!(reclaimed_bytes, 4096);
    assert_eq!(retained_count, 0);
    assert_eq!(already_absent_count, 0);

    assert!(!h.cas_blob_path(&cas_lose.hash).exists());
    assert!(h.owner.files().unwrap().open_reader(&cas_lose.hash).await.is_err());
    assert!(h.cas_blob_path(&cas_win.hash).exists());
    assert_eq!(
        h.owner
            .files()
            .unwrap()
            .open_reader(&cas_win.hash)
            .await
            .unwrap()
            .manifest()
            .size,
        3072
    );

    // Repeating purge is an idempotent zero-work no-op.
    let Reply::PurgeCanonicalized {
        expired_count,
        reclaimed_count,
        reclaimed_bytes,
        ..
    } = h
        .call_rpc(Command::PurgeCanonicalized {
            workspace_id: WORKSPACE.into(),
            canonicalize_id: Some(canon_id.clone()),
            dry_run: false,
        })
        .await
        .unwrap()
    else {
        panic!("expected second PurgeCanonicalized reply");
    };
    assert_eq!((expired_count, reclaimed_count, reclaimed_bytes), (0, 0, 0));

    // Undo after purge MUST fail closed with FailedPrecondition (TrashExpired).
    let undo_after_purge = h
        .call_rpc(Command::Undo {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            canonicalize_id: Some(canon_id),
        })
        .await;
    assert_eq!(
        undo_after_purge.unwrap_err().code,
        connectrpc::ErrorCode::FailedPrecondition
    );

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_3_undo_restores_losing_edges_removes_repoints_and_retains_cas() {
    let h = Harness::open().await;
    let cas_win = h.import_bytes("win.mp4", &vec![0x55; 2500]).await;
    let cas_lose = h.import_bytes("lose.mp4", &vec![0x66; 1800]).await;
    let m_win = h
        .create_member("Keep", &cas_win, "original", 9100, "S", 1080, 0, None)
        .await;
    let m_lose = h
        .create_member("Drop", &cas_lose, "original", 6500, "B", 720, 0, None)
        .await;

    h.create_cluster(
        15,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m_win.file_id,
                rank: 1,
                clarity_score: 9100,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m_lose.file_id,
                rank: 2,
                clarity_score: 6500,
                clarity_grade: "B",
                effective_resolution: 720,
                similarity_bps: 9800,
                match_note: None,
            },
        ],
    )
    .await;

    let canon_id = Uuid::now_v7().to_string();
    h.call_rpc(Command::Canonicalize {
        workspace_id: WORKSPACE.into(),
        command_id: canon_id.clone(),
        cluster_key: Some("G00015".into()),
        cluster_id: None,
        keep_rank: Some(1),
        keep_file_id: None,
        merge_ranks: Vec::new(),
        merge_file_ids: Vec::new(),
        expected_keep_size: None,
    })
    .await
    .unwrap();

    // Verify repoint happened before undo.
    let reps_before = h.live_reps_for_artifact(&m_lose.artifact_id).await;
    assert_eq!(reps_before.len(), 1);
    assert_eq!(reps_before[0].0, m_win.file_id);

    // Undo without explicit canonicalize_id picks the most recent non-undone receipt.
    let undo_cmd_id = Uuid::now_v7().to_string();
    let undo_reply = h
        .call_rpc(Command::Undo {
            workspace_id: WORKSPACE.into(),
            command_id: undo_cmd_id.clone(),
            canonicalize_id: None,
        })
        .await
        .unwrap();
    let Reply::Undo {
        canonicalize_id,
        cluster_key,
        restored_members,
        removed_repoints,
    } = undo_reply.clone()
    else {
        panic!("expected Undo reply");
    };
    assert_eq!(canonicalize_id, canon_id);
    assert_eq!(cluster_key, "G00015");
    assert_eq!(restored_members, 1);
    assert_eq!(removed_repoints, 1);

    // Original Artifact -> F_lose edge restored, added Artifact -> F_win edge removed.
    let reps_after = h.live_reps_for_artifact(&m_lose.artifact_id).await;
    assert_eq!(reps_after.len(), 1);
    assert_eq!(reps_after[0].0, m_lose.file_id);
    assert_eq!(reps_after[0].1.id, m_lose.binding_id);

    // Winner's own Artifact -> F_win edge stays intact.
    let win_reps = h.live_reps_for_artifact(&m_win.artifact_id).await;
    assert_eq!(win_reps.len(), 1);
    assert_eq!(win_reps[0].0, m_win.file_id);

    // Receipt item is marked undone in CRDT.
    let ext = ExternalId {
        namespace: SIMILARITY_CANONICALIZE_NAMESPACE.into(),
        value: canon_id.clone(),
    };
    let page = h
        .library()
        .catalog()
        .lookup(Some(SIMILARITY_CANONICALIZE_TYPE.into()), ext, String::new(), 4)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    let receipt_item = h.library().get(page.entries[0].item.id.clone()).await.unwrap();
    assert_eq!(
        receipt_item
            .properties
            .get(SIM_CANONICALIZE_UNDONE)
            .and_then(Value::as_bool),
        Some(true)
    );

    // cas_lose is retained in FileStore.
    assert!(h.cas_blob_path(&cas_lose.hash).exists());

    // Idempotent replay of the exact same Undo command succeeds.
    let replay = h
        .call_rpc(Command::Undo {
            workspace_id: WORKSPACE.into(),
            command_id: undo_cmd_id,
            canonicalize_id: None,
        })
        .await
        .unwrap();
    assert_eq!(replay, undo_reply);

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_4_ignore_writes_deterministic_marker_and_dissolves_cluster() {
    let h = Harness::open().await;
    let cas_a = h.import_bytes("a.mp4", &vec![0x71; 1024]).await;
    let cas_b = h.import_bytes("b.mp4", &vec![0x72; 2048]).await;
    let m_a = h
        .create_member("Item A", &cas_a, "original", 8800, "S", 1080, 0, None)
        .await;
    let m_b = h
        .create_member("Item B", &cas_b, "original", 8100, "A", 1080, 0, None)
        .await;

    h.create_cluster(
        20,
        SIM_TIER_HIGH_SIMILAR,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m_a.file_id,
                rank: 1,
                clarity_score: 8800,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 9400,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m_b.file_id,
                rank: 2,
                clarity_score: 8100,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 9400,
                match_note: None,
            },
        ],
    )
    .await;

    let expected_sig = sim_ignore_signature(SIM_TIER_HIGH_SIMILAR, [&cas_a.hash, &cas_b.hash]);
    let Reply::Ignore {
        ignore_signature,
        cluster_key,
        tier,
        cluster_dissolved,
    } = h
        .call_rpc(Command::Ignore {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00020".into()),
            cluster_id: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Ignore reply");
    };
    assert_eq!(ignore_signature, expected_sig);
    assert_eq!(cluster_key, "G00020");
    assert_eq!(tier, SIM_TIER_HIGH_SIMILAR);
    assert!(cluster_dissolved);

    // Cluster immediately disappears.
    let gone = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00020".into()),
            cluster_id: None,
            rank: None,
        })
        .await;
    assert_eq!(gone.unwrap_err().code, connectrpc::ErrorCode::NotFound);

    // Durable CRDT `trove:similarity_ignore` item carries expected properties & external ID.
    let ext = ExternalId {
        namespace: SIMILARITY_IGNORE_NAMESPACE.into(),
        value: expected_sig.clone(),
    };
    let found = h
        .library()
        .catalog()
        .lookup(Some(SIMILARITY_IGNORE_TYPE.into()), ext, String::new(), 4)
        .await
        .unwrap();
    assert_eq!(found.entries.len(), 1);
    let ignore_item = h.library().get(found.entries[0].item.id.clone()).await.unwrap();
    assert_eq!(
        ignore_item.properties.get(SIM_TIER).and_then(Value::as_str),
        Some(SIM_TIER_HIGH_SIMILAR)
    );
    assert_eq!(
        ignore_item
            .properties
            .get(SIM_IGNORE_SIGNATURE)
            .and_then(Value::as_str),
        Some(expected_sig.as_str())
    );
    assert!(
        ignore_item
            .properties
            .get(SIM_IGNORED_AT_MS)
            .and_then(Value::as_i64)
            .is_some_and(|ts| ts > 0)
    );

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_5_preview_auto_excludes_upscale_and_sorts_by_reclaimable_desc() {
    let h = Harness::open().await;

    // G00031 (01-exact): eligible, reclaimable = 5000.
    let c31_w = h.import_bytes("31w.mp4", &vec![1; 1000]).await;
    let c31_l = h.import_bytes("31l.mp4", &vec![2; 5000]).await;
    let m31_w = h.create_member("31W", &c31_w, "original", 9200, "S", 1080, 0, None).await;
    let m31_l = h.create_member("31L", &c31_l, "original", 7500, "A", 720, 0, None).await;
    h.create_cluster(
        31,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m31_w.file_id,
                rank: 1,
                clarity_score: 9200,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m31_l.file_id,
                rank: 2,
                clarity_score: 7500,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 9900,
                match_note: None,
            },
        ],
    )
    .await;

    // G00032 (01-exact): eligible, reclaimable = 9000 + 3000 = 12000 (must sort first!).
    let c32_w = h.import_bytes("32w.mp4", &vec![3; 2000]).await;
    let c32_l1 = h.import_bytes("32l1.mp4", &vec![4; 9000]).await;
    let c32_l2 = h.import_bytes("32l2.mp4", &vec![5; 3000]).await;
    let m32_w = h.create_member("32W", &c32_w, "original", 9500, "S", 1080, 0, None).await;
    let m32_l1 = h.create_member("32L1", &c32_l1, "original", 8000, "A", 1080, 0, None).await;
    let m32_l2 = h.create_member("32L2", &c32_l2, "original", 7000, "A", 720, 0, None).await;
    h.create_cluster(
        32,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m32_w.file_id,
                rank: 1,
                clarity_score: 9500,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m32_l1.file_id,
                rank: 2,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 9900,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m32_l2.file_id,
                rank: 3,
                clarity_score: 7000,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 9800,
                match_note: None,
            },
        ],
    )
    .await;

    // G00033 (01-exact): EXCLUDED because rank #1 has CLARITY_FLAG_UPSCALE_SUSPECTED!
    let c33_w = h.import_bytes("33w.mp4", &vec![6; 2000]).await;
    let c33_l = h.import_bytes("33l.mp4", &vec![7; 20000]).await;
    let m33_w = h
        .create_member(
            "33W",
            &c33_w,
            "original",
            9600,
            "S",
            2160,
            CLARITY_FLAG_UPSCALE_SUSPECTED,
            None,
        )
        .await;
    let m33_l = h.create_member("33L", &c33_l, "original", 8000, "A", 1080, 0, None).await;
    h.create_cluster(
        33,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m33_w.file_id,
                rank: 1,
                clarity_score: 9600,
                clarity_grade: "S",
                effective_resolution: 2160,
                similarity_bps: 10000,
                match_note: Some("UPSCALE"),
            },
            ClusterMemberSpec {
                file_id: &m33_l.file_id,
                rank: 2,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 9900,
                match_note: None,
            },
        ],
    )
    .await;

    // G00034 (01-exact): EXCLUDED because winner effective_resolution (720) < loser (1080).
    let c34_w = h.import_bytes("34w.mp4", &vec![8; 2000]).await;
    let c34_l = h.import_bytes("34l.mp4", &vec![9; 15000]).await;
    let m34_w = h.create_member("34W", &c34_w, "original", 9000, "S", 720, 0, None).await;
    let m34_l = h.create_member("34L", &c34_l, "original", 8500, "S", 1080, 0, None).await;
    h.create_cluster(
        34,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m34_w.file_id,
                rank: 1,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 720,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m34_l.file_id,
                rank: 2,
                clarity_score: 8500,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 9900,
                match_note: None,
            },
        ],
    )
    .await;

    // G00035 (02-high-similar): EXCLUDED because tier != 01-exact.
    let c35_w = h.import_bytes("35w.mp4", &vec![10; 2000]).await;
    let c35_l = h.import_bytes("35l.mp4", &vec![11; 16000]).await;
    let m35_w = h.create_member("35W", &c35_w, "original", 9200, "S", 1080, 0, None).await;
    let m35_l = h.create_member("35L", &c35_l, "original", 7000, "A", 720, 0, None).await;
    h.create_cluster(
        35,
        SIM_TIER_HIGH_SIMILAR,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m35_w.file_id,
                rank: 1,
                clarity_score: 9200,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 9500,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m35_l.file_id,
                rank: 2,
                clarity_score: 7000,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 9500,
                match_note: None,
            },
        ],
    )
    .await;

    // G00036 (01-exact): EXCLUDED because both files share the same CAS hash (< 2 distinct CAS).
    let c36 = h.import_bytes("36.mp4", &vec![12; 8000]).await;
    let m36_1 = h.create_member("36A", &c36, "original", 9000, "S", 1080, 0, None).await;
    let m36_2 = h.create_member("36B", &c36, "original", 9000, "S", 1080, 0, None).await;
    h.create_cluster(
        36,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m36_1.file_id,
                rank: 1,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m36_2.file_id,
                rank: 2,
                clarity_score: 9000,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
        ],
    )
    .await;

    let Reply::PreviewAuto {
        candidates,
        total_clusters,
        total_reclaimable_bytes,
    } = h
        .call_rpc(Command::PreviewAuto {
            workspace_id: WORKSPACE.into(),
            limit: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected PreviewAuto reply");
    };
    assert_eq!(total_clusters, 2);
    assert_eq!(total_reclaimable_bytes, 17_000);
    assert_eq!(candidates.len(), 2);
    assert_eq!(candidates[0].cluster_key, "G00032");
    assert_eq!(candidates[0].reclaimable_bytes, 12_000);
    assert_eq!(candidates[1].cluster_key, "G00031");
    assert_eq!(candidates[1].reclaimable_bytes, 5_000);

    // Limit truncates returned list while preserving total_clusters & total_reclaimable_bytes.
    let Reply::PreviewAuto {
        candidates: limited,
        total_clusters,
        total_reclaimable_bytes,
    } = h
        .call_rpc(Command::PreviewAuto {
            workspace_id: WORKSPACE.into(),
            limit: Some(1),
        })
        .await
        .unwrap()
    else {
        panic!("expected limited PreviewAuto reply");
    };
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].cluster_key, "G00032");
    assert_eq!(total_clusters, 2);
    assert_eq!(total_reclaimable_bytes, 17_000);

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_scoped_rpc_enforces_authorizer_and_workspace_scope() {
    use connectrpc::RequestContext;
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };
    let h = Harness::open().await;

    let remote_rpc = rpc::Rpc::new(
        h.management.clone(),
        Arc::new(|ctx: &RequestContext| {
            if ctx
                .header("x-trove-management")
                .is_some_and(|v| v.as_bytes() == b"test-token")
            {
                Ok(())
            } else {
                Err(connectrpc::ConnectError::permission_denied(
                    "management token required",
                ))
            }
        }),
    )
    .with_trash_scope(TrashScope::library_owner(WORKSPACE).unwrap());

    let service = connectrpc::ConnectRpcService::new(
        Arc::new(remote_rpc).register(connectrpc::Router::new()),
    );
    let sock_path = h._root.path().join("remote-sim.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = server_stop.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    let svc = service.clone();
                    let stop = server_stop.clone();
                    conns.spawn(async move {
                        let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                        let conn = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(svc));
                        tokio::pin!(conn);
                        tokio::select! { _ = &mut conn => {}, _ = stop.cancelled() => {} }
                    });
                }
            }
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });

    let uri: hyper::Uri = "http://trove.management".parse().unwrap();
    let conn = connectrpc::client::Http2Connection::connect_unix(sock_path.clone(), uri.clone())
        .await
        .unwrap()
        .shared(16);

    let unauth_client = ManagementServiceClient::new(
        conn.clone(),
        connectrpc::client::ClientConfig::new(uri.clone()),
    );
    let auth_client = ManagementServiceClient::new(
        conn,
        connectrpc::client::ClientConfig::new(uri)
            .with_default_header("x-trove-management", "test-token"),
    );

    let payload = SimilarMediaInput {
        json: serde_json::to_vec(&Command::PreviewAuto {
            workspace_id: WORKSPACE.into(),
            limit: Some(10),
        })
        .unwrap(),
        ..Default::default()
    };

    // Missing auth header fails closed with PermissionDenied.
    let unauth = unauth_client.similar_media(payload.clone()).await;
    assert_eq!(unauth.unwrap_err().code, connectrpc::ErrorCode::PermissionDenied);

    // Authorized header with matching workspace succeeds!
    let ok = auth_client.similar_media(payload).await;
    assert!(ok.is_ok());

    // Authorized header targeting a DIFFERENT workspace fails closed with PermissionDenied!
    let wrong_ws = SimilarMediaInput {
        json: serde_json::to_vec(&Command::PreviewAuto {
            workspace_id: "other-workspace".into(),
            limit: Some(10),
        })
        .unwrap(),
        ..Default::default()
    };
    let denied = auth_client.similar_media(wrong_ws).await;
    assert_eq!(denied.unwrap_err().code, connectrpc::ErrorCode::PermissionDenied);

    stop.cancel();
    server.await.unwrap();
    let _ = fs::remove_file(&sock_path);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_v3_is_installed_idempotently_on_pre_v3_workspace() {
    let h = Harness::open().await;
    // Open a separate workspace where ONLY base v4 + media_similarity v1 + v2 are installed (NO v3!).
    let pre_v3_ws = "pre-v3-workspace";
    let lib = Library::local(h.owner.clone(), pre_v3_ws);
    for (id, set) in [
        ("weft:directories:v1", weft_core::items::schema::SchemaSet::directories()),
        ("trove:catalog:schema:v4", trove_core::library::catalog::schema()),
        (
            trove_core::library::catalog::MEDIA_SIMILARITY_SCHEMA_ID,
            trove_core::library::catalog::media_similarity(),
        ),
        (
            trove_core::library::catalog::MEDIA_SIMILARITY_SCHEMA_V2_ID,
            trove_core::library::catalog::media_similarity_v2(),
        ),
    ] {
        lib.apply(id.into(), None, set.mutations().unwrap())
            .await
            .unwrap();
    }

    // Create 2 represented files (Work -> Artifact -> File) + cluster in pre-v3 workspace.
    let f1 = h.import_bytes("p1.mp4", &vec![0x91; 1200]).await;
    let f2 = h.import_bytes("p2.mp4", &vec![0x92; 1100]).await;
    let res = lib
        .apply(
            Uuid::now_v7().to_string(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "w1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Pre V3 Work 1".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a1".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Pre V3 Artifact 1".into(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f1".into(),
                    kind: ItemContentKind::File,
                    types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                    title: "p1.mp4".into(),
                    properties: Default::default(),
                    file: Some(f1.clone()),
                },
                ItemMutation::Link {
                    temp_id: "wa1".into(),
                    parent: ItemRef::Temp("w1".into()),
                    child: ItemRef::Temp("a1".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "test-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af1".into(),
                    parent: ItemRef::Temp("a1".into()),
                    child: ItemRef::Temp("f1".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "p1.mp4".into(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "test-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "original".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Create {
                    temp_id: "w2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), WORK_TYPE.into()],
                    title: "Pre V3 Work 2".into(),
                    properties: Default::default(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "a2".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
                    title: "Pre V3 Artifact 2".into(),
                    properties: [(MEDIA_ROLE.into(), "primary".into())].into(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "f2".into(),
                    kind: ItemContentKind::File,
                    types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                    title: "p2.mp4".into(),
                    properties: Default::default(),
                    file: Some(f2.clone()),
                },
                ItemMutation::Link {
                    temp_id: "wa2".into(),
                    parent: ItemRef::Temp("w2".into()),
                    child: ItemRef::Temp("a2".into()),
                    relation: WORK_ARTIFACT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "test-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "af2".into(),
                    parent: ItemRef::Temp("a2".into()),
                    child: ItemRef::Temp("f2".into()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: "p2.mp4".into(),
                    properties: [
                        (SOURCE_PROPERTY.into(), "test-fixture".into()),
                        (CONFIRMED_PROPERTY.into(), true.into()),
                        (MEDIA_ROLE.into(), "primary".into()),
                        (VARIANT_KEY.into(), "original".into()),
                    ]
                    .into(),
                    order: ItemOrderTarget::End,
                },
                record_mutation(
                    "c".into(),
                    Record {
                        type_id: SIMILARITY_CLUSTER_TYPE.into(),
                        title: "G00099".into(),
                        external_id: Some(ExternalId {
                            namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                            value: "G00099".into(),
                        }),
                        properties: [
                            (SIM_TIER.into(), SIM_TIER_EXACT.into()),
                            (SIM_MEDIA_KIND.into(), "video".into()),
                            (SIM_CLUSTER_KEY.into(), "G00099".into()),
                            (SIM_CLUSTER_NUM.into(), 99.into()),
                            (SIM_MEMBER_COUNT.into(), 2.into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Link {
                    temp_id: "e1".into(),
                    parent: ItemRef::Temp("c".into()),
                    child: ItemRef::Temp("f1".into()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(SIM_RANK.into(), 1.into())].into(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "e2".into(),
                    parent: ItemRef::Temp("c".into()),
                    child: ItemRef::Temp("f2".into()),
                    relation: SIMILARITY_MEMBER_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: [(SIM_RANK.into(), 2.into())].into(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let _ = res;

    // Ignore automatically installs SchemaSet v3 idempotently and succeeds!
    let Reply::Ignore {
        ignore_signature,
        cluster_dissolved,
        ..
    } = h
        .call_rpc(Command::Ignore {
            workspace_id: pre_v3_ws.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00099".into()),
            cluster_id: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Ignore reply");
    };
    assert_eq!(
        ignore_signature,
        sim_ignore_signature(SIM_TIER_EXACT, [&f1.hash, &f2.hash])
    );
    assert!(cluster_dissolved);

    // Querying v3 type confirms it was durably created.
    let ignores = lib
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_IGNORE_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![SIM_IGNORE_SIGNATURE.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(ignore_signature),
                    }],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert_eq!(ignores.entries.len(), 1);

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p0_rejects_soft_deleted_keep_file_and_filters_ignore_signature() {
    use trove_core::library::views::{
        DirectoryKey,
        presets::{SIMILAR_MEDIA_VIEW, SIMILAR_MEDIA_VIEW_VERSION},
    };

    let h = Harness::open().await;
    let f1 = h.import_bytes("soft-keep.mp4", &vec![0xA1; 3000]).await;
    let f2 = h.import_bytes("live-a.mp4", &vec![0xA2; 2000]).await;
    let f3 = h.import_bytes("live-b.mp4", &vec![0xA3; 1500]).await;
    let m1 = h
        .create_member("Soft Deleted Winner", &f1, "original", 9500, "S", 1080, 0, None)
        .await;
    let m2 = h
        .create_member("Live A", &f2, "original", 8500, "A", 1080, 0, None)
        .await;
    let m3 = h
        .create_member("Live B", &f3, "original", 7500, "B", 720, 0, None)
        .await;

    h.create_cluster(
        51,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m1.file_id,
                rank: 1,
                clarity_score: 9500,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m2.file_id,
                rank: 2,
                clarity_score: 8500,
                clarity_grade: "A",
                effective_resolution: 1080,
                similarity_bps: 9900,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m3.file_id,
                rank: 3,
                clarity_score: 7500,
                clarity_grade: "B",
                effective_resolution: 720,
                similarity_bps: 9800,
                match_note: None,
            },
        ],
    )
    .await;

    // Soft-delete rank #1 via recently_deleted::delete_member.
    // Its `trove:file` item remains `alive == true` in CRDT, while its `Artifact -> File` edge is hidden.
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    let origin_parent_json = serde_json::to_vec(&DirectoryKey {
        library: scope.space(),
        view: SIMILAR_MEDIA_VIEW.into(),
        node: format!("similar_media:{SIM_TIER_EXACT}"),
        groups: Vec::new(),
    })
    .unwrap();
    h.management
        .delete_member(
            &scope,
            TrashMemberRequest {
                workspace_id: WORKSPACE.into(),
                command_id: Uuid::now_v7().to_string(),
                member: Some(TrashMember {
                    work_id: m1.work_id.clone(),
                    artifact_id: m1.artifact_id.clone(),
                    binding_id: m1.binding_id.clone(),
                    file_id: m1.file_id.clone(),
                    file: Some(PublicationFile {
                        hash: f1.hash.clone(),
                        size: f1.size,
                        media_type: f1.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: SIMILAR_MEDIA_VIEW_VERSION,
                    parent_json: origin_parent_json.clone(),
                    name: "soft-deleted-winner.mp4".into(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Confirm file item is still alive in CRDT, yet has zero live work/artifact owners.
    assert!(h.library().get(m1.file_id.clone()).await.unwrap().summary.alive);
    let Reply::Inspect { members, .. } = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00051".into()),
            cluster_id: None,
            rank: Some(1),
        })
        .await
        .unwrap()
    else {
        panic!("expected Inspect reply");
    };
    assert_eq!(members[0].work_count, 0);
    assert_eq!(members[0].artifact_count, 0);

    // Canonicalize targeting the soft-deleted keep file (by rank OR by file_id) MUST fail closed with Conflict (Aborted).
    let by_rank = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00051".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await;
    assert_eq!(by_rank.unwrap_err().code, connectrpc::ErrorCode::Aborted);

    let by_file_id = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00051".into()),
            cluster_id: None,
            keep_rank: None,
            keep_file_id: Some(m1.file_id.clone()),
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await;
    assert_eq!(by_file_id.unwrap_err().code, connectrpc::ErrorCode::Aborted);

    // Zero mutations happened to m2/m3.
    assert_eq!(h.live_reps_for_artifact(&m2.artifact_id).await[0].0, m2.file_id);
    assert_eq!(h.live_reps_for_artifact(&m3.artifact_id).await[0].0, m3.file_id);

    // Ignore MUST exclude soft-deleted m1 (`work_count == 0`) from `sim_ignore_signature`.
    let expected_live_sig = sim_ignore_signature(SIM_TIER_EXACT, [&f2.hash, &f3.hash]);
    let skewed_sig = sim_ignore_signature(SIM_TIER_EXACT, [&f1.hash, &f2.hash, &f3.hash]);
    assert_ne!(expected_live_sig, skewed_sig);
    let Reply::Ignore {
        ignore_signature,
        cluster_dissolved,
        ..
    } = h
        .call_rpc(Command::Ignore {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00051".into()),
            cluster_id: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Ignore reply");
    };
    assert_eq!(ignore_signature, expected_live_sig);
    assert!(cluster_dissolved);

    // Cluster whose members are ALL soft-deleted fails closed on Ignore with Conflict (Aborted).
    let g1 = h.import_bytes("gone1.mp4", &vec![0xB1; 1000]).await;
    let g2 = h.import_bytes("gone2.mp4", &vec![0xB2; 1100]).await;
    let mg1 = h.create_member("Gone 1", &g1, "original", 8000, "A", 720, 0, None).await;
    let mg2 = h.create_member("Gone 2", &g2, "original", 7000, "B", 720, 0, None).await;
    h.create_cluster(
        52,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &mg1.file_id,
                rank: 1,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &mg2.file_id,
                rank: 2,
                clarity_score: 7000,
                clarity_grade: "B",
                effective_resolution: 720,
                similarity_bps: 9900,
                match_note: None,
            },
        ],
    )
    .await;
    for (idx, (m, f)) in [(&mg1, &g1), (&mg2, &g2)].into_iter().enumerate() {
        h.management
            .delete_member(
                &scope,
                TrashMemberRequest {
                    workspace_id: WORKSPACE.into(),
                    command_id: Uuid::now_v7().to_string(),
                    member: Some(TrashMember {
                        work_id: m.work_id.clone(),
                        artifact_id: m.artifact_id.clone(),
                        binding_id: m.binding_id.clone(),
                        file_id: m.file_id.clone(),
                        file: Some(PublicationFile {
                            hash: f.hash.clone(),
                            size: f.size,
                            media_type: f.media_type.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .into(),
                    origin: Some(TrashOrigin {
                        view_version: SIMILAR_MEDIA_VIEW_VERSION,
                        parent_json: origin_parent_json.clone(),
                        name: format!("gone-{idx}.mp4"),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    let empty_ignore = h
        .call_rpc(Command::Ignore {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            cluster_key: Some("G00052".into()),
            cluster_id: None,
        })
        .await;
    assert_eq!(empty_ignore.unwrap_err().code, connectrpc::ErrorCode::Aborted);

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p1_canonicalize_crash_resume_and_full_undo() {
    let h = Harness::open().await;
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();

    // Case A: 3-member cluster (2 losing files -> 2 repoints + 2 delete_member calls).
    // Simulate mid-flight crash right after Pending receipt + BOTH repoints + 1st delete_member.
    let f_win = h.import_bytes("crash-win.mp4", &vec![0xC1; 4000]).await;
    let f_l1 = h.import_bytes("crash-l1.mp4", &vec![0xC2; 2500]).await;
    let f_l2 = h.import_bytes("crash-l2.mp4", &vec![0xC3; 1500]).await;
    let m_win = h
        .create_member("Crash Win", &f_win, "original", 9600, "S", 1080, 0, None)
        .await;
    let m_l1 = h
        .create_member("Crash Lose 1", &f_l1, "original", 8000, "A", 720, 0, None)
        .await;
    let m_l2 = h
        .create_member("Crash Lose 2", &f_l2, "original", 7000, "B", 480, 0, None)
        .await;
    h.create_cluster(
        61,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &m_win.file_id,
                rank: 1,
                clarity_score: 9600,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m_l1.file_id,
                rank: 2,
                clarity_score: 8000,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 9900,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &m_l2.file_id,
                rank: 3,
                clarity_score: 7000,
                clarity_grade: "B",
                effective_resolution: 480,
                similarity_bps: 9800,
                match_note: None,
            },
        ],
    )
    .await;

    let cmd_id_a = Uuid::now_v7().to_string();
    h.management
        .canonicalize_stopping_at(
            &scope,
            ops::CanonicalizeParams {
                workspace_id: WORKSPACE.into(),
                command_id: cmd_id_a.clone(),
                cluster_key: Some("G00061".into()),
                cluster_id: None,
                keep_rank: Some(1),
                keep_file_id: None,
                merge_ranks: Vec::new(),
                merge_file_ids: Vec::new(),
                expected_keep_size: None,
            },
            ops::TestCanonicalizeStop::FirstTrash,
        )
        .await
        .unwrap();

    // While pending: Undo and PurgeCanonicalized MUST fail closed on the pending receipt.
    let undo_pending_explicit = h
        .call_rpc(Command::Undo {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            canonicalize_id: Some(cmd_id_a.clone()),
        })
        .await;
    assert_eq!(
        undo_pending_explicit.unwrap_err().code,
        connectrpc::ErrorCode::Aborted
    );
    let undo_pending_implicit = h
        .call_rpc(Command::Undo {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            canonicalize_id: None,
        })
        .await;
    assert_eq!(
        undo_pending_implicit.unwrap_err().code,
        connectrpc::ErrorCode::NotFound
    );
    let purge_pending_explicit = h
        .call_rpc(Command::PurgeCanonicalized {
            workspace_id: WORKSPACE.into(),
            canonicalize_id: Some(cmd_id_a.clone()),
            dry_run: true,
        })
        .await;
    assert_eq!(
        purge_pending_explicit.unwrap_err().code,
        connectrpc::ErrorCode::Aborted
    );
    let Reply::PurgeCanonicalized { expired_count, .. } = h
        .call_rpc(Command::PurgeCanonicalized {
            workspace_id: WORKSPACE.into(),
            canonicalize_id: None,
            dry_run: true,
        })
        .await
        .unwrap()
    else {
        panic!("expected PurgeCanonicalized reply");
    };
    assert_eq!(expired_count, 0);

    // Mismatched params with the same pending command_id MUST fail closed with Conflict (Aborted).
    let digest_mismatch = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: cmd_id_a.clone(),
            cluster_key: Some("G00061".into()),
            cluster_id: None,
            keep_rank: Some(2),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await;
    assert_eq!(
        digest_mismatch.unwrap_err().code,
        connectrpc::ErrorCode::Aborted
    );

    // Resume via real RPC with the exact same command_id -> completes cleanly!
    let resumed = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: cmd_id_a.clone(),
            cluster_key: Some("G00061".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await
        .unwrap();
    let Reply::Canonicalize {
        canonicalize_id,
        repointed_artifacts,
        trashed_count,
        losing_cas_count,
        reclaimable_bytes,
        cluster_dissolved,
        trash_ids,
        ..
    } = resumed.clone()
    else {
        panic!("expected Canonicalize reply");
    };
    assert_eq!(canonicalize_id, cmd_id_a);
    assert_eq!(repointed_artifacts, 2);
    assert_eq!(trashed_count, 2);
    assert_eq!(losing_cas_count, 2);
    assert_eq!(reclaimable_bytes, 4000);
    assert!(cluster_dissolved);
    assert_eq!(trash_ids.len(), 2);

    // Zero duplicate repoint edges were created on either losing artifact!
    for art_id in [&m_l1.artifact_id, &m_l2.artifact_id] {
        let reps = h.live_reps_for_artifact(art_id).await;
        assert_eq!(reps.len(), 1);
        assert_eq!(reps[0].0, m_win.file_id);
    }

    // Replaying again after completion returns the identical receipt immediately.
    let replayed = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: cmd_id_a.clone(),
            cluster_key: Some("G00061".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await
        .unwrap();
    assert_eq!(replayed, resumed);

    // Subsequent Undo rolls back 100% cleanly (both trashes, both repoints, and dissolved cluster!).
    let Reply::Undo {
        restored_members,
        removed_repoints,
        ..
    } = h
        .call_rpc(Command::Undo {
            workspace_id: WORKSPACE.into(),
            command_id: Uuid::now_v7().to_string(),
            canonicalize_id: Some(cmd_id_a),
        })
        .await
        .unwrap()
    else {
        panic!("expected Undo reply");
    };
    assert_eq!(restored_members, 2);
    assert_eq!(removed_repoints, 2);
    assert_eq!(h.live_reps_for_artifact(&m_l1.artifact_id).await[0].0, m_l1.file_id);
    assert_eq!(h.live_reps_for_artifact(&m_l2.artifact_id).await[0].0, m_l2.file_id);
    let Reply::Inspect { members, .. } = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00061".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected restored Inspect reply");
    };
    assert_eq!(members.len(), 3);

    // Case B: Crash right after Step 5 (cluster dissolved, before Step 6 marks receipt Completed).
    let g_win = h.import_bytes("crash-b-win.mp4", &vec![0xD1; 3000]).await;
    let g_lose = h.import_bytes("crash-b-lose.mp4", &vec![0xD2; 1200]).await;
    let mb_win = h
        .create_member("Crash B Win", &g_win, "original", 9200, "S", 1080, 0, None)
        .await;
    let mb_lose = h
        .create_member("Crash B Lose", &g_lose, "original", 7200, "A", 720, 0, None)
        .await;
    h.create_cluster(
        62,
        SIM_TIER_EXACT,
        "video",
        &[
            ClusterMemberSpec {
                file_id: &mb_win.file_id,
                rank: 1,
                clarity_score: 9200,
                clarity_grade: "S",
                effective_resolution: 1080,
                similarity_bps: 10000,
                match_note: None,
            },
            ClusterMemberSpec {
                file_id: &mb_lose.file_id,
                rank: 2,
                clarity_score: 7200,
                clarity_grade: "A",
                effective_resolution: 720,
                similarity_bps: 9900,
                match_note: None,
            },
        ],
    )
    .await;

    let cmd_id_b = Uuid::now_v7().to_string();
    // First crash right after Pending receipt (zero graph mutations yet).
    h.management
        .canonicalize_stopping_at(
            &scope,
            ops::CanonicalizeParams {
                workspace_id: WORKSPACE.into(),
                command_id: cmd_id_b.clone(),
                cluster_key: Some("G00062".into()),
                cluster_id: None,
                keep_rank: Some(1),
                keep_file_id: None,
                merge_ranks: Vec::new(),
                merge_file_ids: Vec::new(),
                expected_keep_size: None,
            },
            ops::TestCanonicalizeStop::PendingReceipt,
        )
        .await
        .unwrap();
    assert_eq!(
        h.live_reps_for_artifact(&mb_lose.artifact_id).await[0].0,
        mb_lose.file_id
    );

    // Second crash right after Step 4a repoints (before any delete_member runs).
    h.management
        .canonicalize_stopping_at(
            &scope,
            ops::CanonicalizeParams {
                workspace_id: WORKSPACE.into(),
                command_id: cmd_id_b.clone(),
                cluster_key: Some("G00062".into()),
                cluster_id: None,
                keep_rank: Some(1),
                keep_file_id: None,
                merge_ranks: Vec::new(),
                merge_file_ids: Vec::new(),
                expected_keep_size: None,
            },
            ops::TestCanonicalizeStop::Repoints,
        )
        .await
        .unwrap();
    assert_eq!(h.live_reps_for_artifact(&mb_lose.artifact_id).await.len(), 2);

    // Third crash right after cluster dissolve (before Step 6 completes receipt).
    h.management
        .canonicalize_stopping_at(
            &scope,
            ops::CanonicalizeParams {
                workspace_id: WORKSPACE.into(),
                command_id: cmd_id_b.clone(),
                cluster_key: Some("G00062".into()),
                cluster_id: None,
                keep_rank: Some(1),
                keep_file_id: None,
                merge_ranks: Vec::new(),
                merge_file_ids: Vec::new(),
                expected_keep_size: None,
            },
            ops::TestCanonicalizeStop::ClusterCleanup,
        )
        .await
        .unwrap();
    // Cluster is already dissolved, yet receipt is still pending!
    assert_eq!(
        h.call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00062".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .unwrap_err()
        .code,
        connectrpc::ErrorCode::NotFound
    );

    // Resume via RPC with same command_id succeeds WITHOUT needing the cluster to be alive!
    let Reply::Canonicalize {
        repointed_artifacts,
        trashed_count,
        cluster_dissolved,
        ..
    } = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: cmd_id_b.clone(),
            cluster_key: Some("G00062".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: Vec::new(),
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Canonicalize reply");
    };
    assert_eq!((repointed_artifacts, trashed_count, cluster_dissolved), (1, 1, true));

    // Undo rolls back 100% cleanly and restores cluster G00062!
    h.call_rpc(Command::Undo {
        workspace_id: WORKSPACE.into(),
        command_id: Uuid::now_v7().to_string(),
        canonicalize_id: Some(cmd_id_b),
    })
    .await
    .unwrap();
    assert_eq!(
        h.live_reps_for_artifact(&mb_lose.artifact_id).await[0].0,
        mb_lose.file_id
    );
    assert!(
        h.call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00062".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .is_ok()
    );

    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn regression_p1_undo_immediately_restores_dissolved_and_partial_clusters() {
    let h = Harness::open().await;

    // 1. Dissolved cluster (01-exact, 2 members).
    let d1 = h.import_bytes("d1.mp4", &vec![0xE1; 3500]).await;
    let d2 = h.import_bytes("d2.mp4", &vec![0xE2; 2100]).await;
    let md1 = h.create_member("Dissolve 1", &d1, "original", 9400, "S", 1080, 0, None).await;
    let md2 = h.create_member("Dissolve 2", &d2, "original", 7600, "A", 720, 0, None).await;
    let dissolved_cid = h
        .create_cluster(
            71,
            SIM_TIER_EXACT,
            "video",
            &[
                ClusterMemberSpec {
                    file_id: &md1.file_id,
                    rank: 1,
                    clarity_score: 9400,
                    clarity_grade: "S",
                    effective_resolution: 1080,
                    similarity_bps: 10000,
                    match_note: None,
                },
                ClusterMemberSpec {
                    file_id: &md2.file_id,
                    rank: 2,
                    clarity_score: 7600,
                    clarity_grade: "A",
                    effective_resolution: 720,
                    similarity_bps: 9900,
                    match_note: None,
                },
            ],
        )
        .await;

    let canon_dissolve = Uuid::now_v7().to_string();
    h.call_rpc(Command::Canonicalize {
        workspace_id: WORKSPACE.into(),
        command_id: canon_dissolve.clone(),
        cluster_key: Some("G00071".into()),
        cluster_id: None,
        keep_rank: Some(1),
        keep_file_id: None,
        merge_ranks: Vec::new(),
        merge_file_ids: Vec::new(),
        expected_keep_size: None,
    })
    .await
    .unwrap();
    assert_eq!(
        h.call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00071".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .unwrap_err()
        .code,
        connectrpc::ErrorCode::NotFound
    );

    h.call_rpc(Command::Undo {
        workspace_id: WORKSPACE.into(),
        command_id: Uuid::now_v7().to_string(),
        canonicalize_id: Some(canon_dissolve),
    })
    .await
    .unwrap();

    // Dissolved cluster IMMEDIATELY reappears with exact original ID, edges, ranks, and reclaimable bytes!
    let Reply::Inspect {
        cluster_id,
        cluster_key,
        member_count,
        distinct_cas_count,
        reclaimable_bytes,
        members,
        ..
    } = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00071".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Inspect reply after undo");
    };
    assert_eq!(cluster_id, dissolved_cid);
    assert_eq!(cluster_key, "G00071");
    assert_eq!(member_count, 2);
    assert_eq!(distinct_cas_count, 2);
    assert_eq!(reclaimable_bytes, 2100);
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].file_id, md1.file_id);
    assert_eq!(members[0].rank, 1);
    assert_eq!(members[0].work_count, 1);
    assert_eq!(members[1].file_id, md2.file_id);
    assert_eq!(members[1].rank, 2);
    assert_eq!(members[1].work_count, 1);

    // 2. Partially merged cluster (03-clip-overlap, 3 members -> merge rank #2 -> Undo).
    let p1 = h.import_bytes("p1.mp4", &vec![0xF1; 4000]).await;
    let p2 = h.import_bytes("p2.mp4", &vec![0xF2; 2000]).await;
    let p3 = h.import_bytes("p3.mp4", &vec![0xF3; 1000]).await;
    let mp1 = h.create_member("Partial 1", &p1, "original", 9200, "S", 1080, 0, None).await;
    let mp2 = h.create_member("Partial 2", &p2, "original", 8200, "A", 720, 0, None).await;
    let mp3 = h.create_member("Partial 3", &p3, "original", 7200, "B", 720, 0, None).await;
    let partial_cid = h
        .create_cluster(
            72,
            SIM_TIER_CLIP_OVERLAP,
            "video",
            &[
                ClusterMemberSpec {
                    file_id: &mp1.file_id,
                    rank: 1,
                    clarity_score: 9200,
                    clarity_grade: "S",
                    effective_resolution: 1080,
                    similarity_bps: 9100,
                    match_note: Some("CLIP 60s"),
                },
                ClusterMemberSpec {
                    file_id: &mp2.file_id,
                    rank: 2,
                    clarity_score: 8200,
                    clarity_grade: "A",
                    effective_resolution: 720,
                    similarity_bps: 8900,
                    match_note: Some("CLIP 45s"),
                },
                ClusterMemberSpec {
                    file_id: &mp3.file_id,
                    rank: 3,
                    clarity_score: 7200,
                    clarity_grade: "B",
                    effective_resolution: 720,
                    similarity_bps: 8500,
                    match_note: Some("CLIP 30s"),
                },
            ],
        )
        .await;
    // Set initial v3 savings properties on G00072 to verify exact property restoration on Undo.
    h.library()
        .apply(
            Uuid::now_v7().to_string(),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(partial_cid.clone()),
                mutations: vec![
                    weft_core::items::ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_RECLAIMABLE_BYTES.into(),
                        value: weft_core::items::ItemPropertyValue::Json(Value::from(3000i64)),
                    },
                    weft_core::items::ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: SIM_SAVINGS_BAND.into(),
                        value: weft_core::items::ItemPropertyValue::Json(Value::from(
                            sim_savings_band(3000),
                        )),
                    },
                ],
            }],
        )
        .await
        .unwrap();

    let canon_partial = Uuid::now_v7().to_string();
    let Reply::Canonicalize {
        cluster_dissolved, ..
    } = h
        .call_rpc(Command::Canonicalize {
            workspace_id: WORKSPACE.into(),
            command_id: canon_partial.clone(),
            cluster_key: Some("G00072".into()),
            cluster_id: None,
            keep_rank: Some(1),
            keep_file_id: None,
            merge_ranks: vec![2],
            merge_file_ids: Vec::new(),
            expected_keep_size: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Canonicalize reply");
    };
    assert!(!cluster_dissolved);

    // After partial merge: 2 members remain (ranks 1 and 3).
    let Reply::Inspect {
        member_count,
        reclaimable_bytes,
        ..
    } = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00072".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected Inspect reply");
    };
    assert_eq!(member_count, 2);
    assert_eq!(reclaimable_bytes, 1000);

    // Undo restores rank #2's edge AND original SIM_MEMBER_COUNT / SIM_RECLAIMABLE_BYTES / SIM_SAVINGS_BAND!
    h.call_rpc(Command::Undo {
        workspace_id: WORKSPACE.into(),
        command_id: Uuid::now_v7().to_string(),
        canonicalize_id: Some(canon_partial),
    })
    .await
    .unwrap();

    let Reply::Inspect {
        member_count,
        distinct_cas_count,
        reclaimable_bytes,
        members,
        ..
    } = h
        .call_rpc(Command::Inspect {
            workspace_id: WORKSPACE.into(),
            cluster_key: Some("G00072".into()),
            cluster_id: None,
            rank: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected restored partial Inspect reply");
    };
    assert_eq!(member_count, 3);
    assert_eq!(distinct_cas_count, 3);
    assert_eq!(reclaimable_bytes, 3000);
    assert_eq!(members.iter().map(|m| m.rank).collect::<Vec<_>>(), vec![1, 2, 3]);
    assert_eq!(members[1].file_id, mp2.file_id);
    assert_eq!(members[1].match_note.as_deref(), Some("CLIP 45s"));
    assert_eq!(members[1].work_count, 1);

    let restored_cluster = h.library().get(partial_cid).await.unwrap();
    assert_eq!(
        restored_cluster
            .properties
            .get(SIM_MEMBER_COUNT)
            .and_then(Value::as_i64),
        Some(3)
    );
    assert_eq!(
        restored_cluster
            .properties
            .get(SIM_RECLAIMABLE_BYTES)
            .and_then(Value::as_i64),
        Some(3000)
    );
    assert_eq!(
        restored_cluster
            .properties
            .get(SIM_SAVINGS_BAND)
            .and_then(Value::as_str),
        Some(sim_savings_band(3000))
    );

    h.close().await;
}
