//! Account-free observations of an exact, already resident provider generation.
use super::*;
use tokio::time::{Instant, timeout_at};
use weft_plugin_host::{Attempt, Error as HostError};
use weft_plugin_sdk::ActionRequest;

const ACTION: &str = "trove.discovery_stats.v1";
const QUERY_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoverySourceStats {
    pub requests: u64,
    pub parsed: u64,
    pub parse_errors: u64,
    pub limited: u64,
    pub network_errors: u64,
    pub other_errors: u64,
    pub instructions: u64,
    pub entries: u64,
    pub empty_lists: u64,
    pub modules: u64,
    pub empty_modules: u64,
    pub cursors: u64,
    pub promoted: u64,
    pub pinned: u64,
    pub retweets: u64,
    pub unsupported: u64,
    pub unavailable: u64,
    pub posts: u64,
    pub author_mismatch: u64,
    pub out_of_range: u64,
    pub no_assets: u64,
    pub assets: u64,
    pub filtered: u64,
    pub excluded: u64,
    pub duplicates: u64,
    pub emitted: u64,
    pub confirmed_empty: u64,
    pub partial: u64,
    pub continued: u64,
    pub stopped: u64,
    pub delayed: u64,
    pub repeated_pages: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryStats {
    pub revision: u64,
    pub sources: [DiscoverySourceStats; 2],
}

impl DiscoveryStats {
    pub fn parse(payload: &[u8]) -> Option<Self> {
        // Serde structs also accept positional sequences. The only array on
        // this wire is sources, and no valid field name contains whitespace.
        if payload.len() > 4096
            || payload.iter().any(u8::is_ascii_whitespace)
            || payload.iter().filter(|&&byte| byte == b'[').count() != 1
        {
            return None;
        }
        serde_json::from_slice(payload).ok()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiscoveryStatsRow {
    pub plugin_id: String,
    pub artifact: String,
    pub executor: String,
    pub instance_id: String,
    pub status: String,
    pub stats: Option<DiscoveryStats>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "DiscoveryStatsRow", deny_unknown_fields)]
struct WireRow {
    plugin_id: String,
    artifact: String,
    executor: String,
    instance_id: String,
    status: String,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    stats: Option<DiscoveryStats>,
}

impl DiscoveryStatsRow {
    fn validate(&self) -> std::result::Result<(), &'static str> {
        match (self.status.as_str(), self.stats.is_some()) {
            ("ok", true) | ("stored" | "unsupported" | "busy" | "failed", false) => Ok(()),
            _ => Err("invalid discovery observation"),
        }
    }
}

impl Serialize for DiscoveryStatsRow {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.validate().map_err(serde::ser::Error::custom)?;
        WireRow::serialize(self, s)
    }
}

impl<'de> Deserialize<'de> for DiscoveryStatsRow {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct RowObject;
        impl<'de> serde::de::Visitor<'de> for RowObject {
            type Value = DiscoveryStatsRow;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a discovery observation object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> std::result::Result<Self::Value, M::Error> {
                let row = WireRow::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                row.validate().map_err(serde::de::Error::custom)?;
                Ok(row)
            }
        }
        d.deserialize_map(RowObject)
    }
}

struct Snapshot {
    row: DiscoveryStatsRow,
    handle: Option<PluginHandle>,
}

impl Snapshot {
    fn new(key: &Key, executor: &str, status: &str) -> Self {
        Self {
            row: DiscoveryStatsRow {
                plugin_id: key.0.clone(),
                artifact: key.1.clone(),
                executor: executor.into(),
                instance_id: String::new(),
                status: status.into(),
                stats: None,
            },
            handle: None,
        }
    }

    fn resident(key: &Key, executor: &str, plugin: &RegisteredPlugin) -> Self {
        let mut snapshot = Self::new(key, executor, "failed");
        let manifest = plugin.handle.manifest();
        if manifest.plugin_id != key.0 || manifest.artifact != key.1 {
            return snapshot;
        }
        if !manifest.instance_id.is_empty() {
            snapshot.row.instance_id =
                plugins::sanitize_instance_id_for_log(&manifest.instance_id).into_owned();
        }
        if !healthy(plugin) {
            return snapshot;
        }
        if !plugin.metadata.discovery_stats
            || !manifest.capabilities.iter().any(|cap| cap == "action")
        {
            snapshot.row.status = "unsupported".into();
        } else if in_use(plugin) {
            snapshot.row.status = "busy".into();
        } else {
            // Check before cloning: this handle itself prevents eviction and
            // makes a concurrent observation yield to the first one.
            snapshot.handle = Some(plugin.handle.clone());
        }
        snapshot
    }

    async fn observe(
        mut self,
        deadline: Instant,
        work: Arc<(TaskTrackerToken, TaskTrackerToken)>,
    ) -> DiscoveryStatsRow {
        let Some(handle) = self.handle else {
            return self.row;
        };
        // A caller timeout or disconnect must not drop the SDK future mid-drain.
        let task = tokio::spawn(async move {
            let _work = work;
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(HostError::Timeout);
            }
            let attempt = Attempt::new(uuid::Uuid::now_v7().to_string(), 1)?;
            let request = ActionRequest {
                action: ACTION.into(),
                ..Default::default()
            };
            handle
                .action(&attempt, request, remaining)
                .await
                .map(|response| DiscoveryStats::parse(&response.payload))
        });
        match timeout_at(deadline, task).await {
            Ok(Ok(Ok(Some(stats)))) => {
                self.row.status = "ok".into();
                self.row.stats = Some(stats);
            }
            Ok(Ok(Err(HostError::Capacity))) => self.row.status = "busy".into(),
            Ok(Ok(Err(HostError::Rpc(error)))) => match error.code {
                connectrpc::ErrorCode::Unimplemented => self.row.status = "unsupported".into(),
                connectrpc::ErrorCode::ResourceExhausted => self.row.status = "busy".into(),
                _ => {}
            },
            _ => {}
        }
        self.row
    }
}

impl Management {
    /// Observe only the selected artifact, without consulting a loader or route.
    pub async fn discovery_stats(
        &self,
        plugin_id: &str,
        artifact: &str,
    ) -> Result<Vec<DiscoveryStatsRow>> {
        store::text(plugin_id, 128)?;
        store::text(artifact, 256)?;
        let deadline = Instant::now() + QUERY_TIMEOUT;
        // Take the shutdown token before admission so close cannot miss work.
        let work = Arc::new((self.discovery_queries.token(), self.admit_work()?));
        let snapshots = self.discovery_snapshots(&(plugin_id.into(), artifact.into()))?;
        Ok(futures::future::join_all(
            snapshots
                .into_iter()
                .map(|snapshot| snapshot.observe(deadline, work.clone())),
        )
        .await)
    }

    fn discovery_snapshots(&self, key: &Key) -> Result<Vec<Snapshot>> {
        // Never queue an observation behind deployment, recovery or imports.
        let catalog = self.registration_lock.try_lock();
        let table = self.plugins.try_lock().map_err(|_| Error::Conflict)?;
        let primary = match table.version(&key.0, &key.1) {
            Some(plugin) => Snapshot::resident(key, store::BUILTIN, plugin),
            None if table.catalogued.contains(key) => {
                let state = match &catalog {
                    Err(_) => "busy",
                    Ok(guard)
                        if guard
                            .as_ref()
                            .is_some_and(|c| c.unavailable.contains_key(key)) =>
                    {
                        "failed"
                    }
                    _ => "stored",
                };
                Snapshot::new(key, store::BUILTIN, state)
            }
            None => return Err(Error::NotFound),
        };
        let mut seen = BTreeSet::new();
        seen.insert(primary.row.instance_id.clone());
        let mut snapshots = vec![primary];
        for (executor, group) in &table.executors {
            let replicas = group.plugins.try_lock().map_err(|_| Error::Conflict)?;
            if let Some(plugin) = replicas.retained.get(key) {
                let replica = Snapshot::resident(key, executor, plugin);
                if replica.row.instance_id.is_empty()
                    || seen.insert(replica.row.instance_id.clone())
                {
                    snapshots.push(replica);
                }
            }
        }
        Ok(snapshots)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::w2s_contracts::TestHost;
    use weft_plugin_sdk as sdk;

    fn stats(revision: u64) -> DiscoveryStats {
        DiscoveryStats {
            revision,
            sources: [
                DiscoverySourceStats {
                    requests: 7,
                    repeated_pages: 2,
                    ..Default::default()
                },
                DiscoverySourceStats {
                    confirmed_empty: 3,
                    ..Default::default()
                },
            ],
        }
    }

    #[test]
    fn strict_payload_rejects_unknown_duplicate_missing_and_non_counter_data() {
        let value = stats(u64::MAX);
        let json = serde_json::to_string(&value).unwrap();
        assert_eq!(DiscoveryStats::parse(json.as_bytes()), Some(value));
        for replacement in [
            "",
            r#""requests":7,"requests":7,"#,
            r#""requests":7,"context":"private","#,
            r#""requests":-1,"#,
            r#""requests":0.25,"#,
            r#""requests":"7","#,
            r#""requests":18446744073709551616,"#,
        ] {
            let bad = json.replacen(r#""requests":7,"#, replacement, 1);
            assert_eq!(DiscoveryStats::parse(bad.as_bytes()), None);
        }
        let source = serde_json::to_string(&DiscoverySourceStats::default()).unwrap();
        for sources in [
            source.clone(),
            format!("{source},{source},{source}"),
            format!("[{}],{source}", ["0"; 31].join(",")),
        ] {
            let bad = format!(r#"{{"revision":1,"sources":[{sources}]}}"#);
            assert_eq!(DiscoveryStats::parse(bad.as_bytes()), None);
        }
        let mut oversized = json.into_bytes();
        oversized.resize(4097, b' ');
        assert_eq!(DiscoveryStats::parse(&oversized), None);
    }

    #[test]
    fn unobserved_rows_require_explicit_null_and_known_status() {
        let row = Snapshot::new(&("fixture".into(), "v1".into()), store::BUILTIN, "stored").row;
        let mut json = serde_json::to_value(&row).unwrap();
        assert_eq!(
            serde_json::from_value::<DiscoveryStatsRow>(json.clone()).unwrap(),
            row
        );
        assert!(
            serde_json::from_str::<DiscoveryStatsRow>(
                r#"["fixture","v1","builtin","","stored",null]"#
            )
            .is_err()
        );
        json["status"] = "private".into();
        assert!(serde_json::from_value::<DiscoveryStatsRow>(json.clone()).is_err());
        json["status"] = "ok".into();
        assert!(serde_json::from_value::<DiscoveryStatsRow>(json.clone()).is_err());
        json["status"] = "busy".into();
        json["stats"] = serde_json::to_value(stats(1)).unwrap();
        assert!(serde_json::from_value::<DiscoveryStatsRow>(json.clone()).is_err());
        json.as_object_mut().unwrap().remove("stats");
        assert!(serde_json::from_value::<DiscoveryStatsRow>(json).is_err());
    }

    struct Fixture(u64);

    impl sdk::Plugin for Fixture {
        fn manifest(&self) -> sdk::Manifest {
            sdk::Manifest {
                protocol_version: sdk::PROTOCOL_VERSION,
                plugin_id: "fixture".into(),
                artifact: "v1".into(),
                capabilities: vec!["action".into()],
                metadata: br#"{"discovery_stats":true}"#.to_vec(),
                ..Default::default()
            }
        }

        async fn action(
            &self,
            call: sdk::Call,
            request: ActionRequest,
        ) -> std::result::Result<sdk::ActionResponse, sdk::ConnectError> {
            assert_eq!(request.action, "trove.discovery_stats.v1");
            assert!(request.payload.is_empty() && request.context.is_empty());
            assert_eq!(call.account_ref(), None);
            Ok(sdk::ActionResponse {
                invocation: Some(call.invocation).into(),
                payload: serde_json::to_vec(&stats(self.0)).unwrap(),
                ..Default::default()
            })
        }

        async fn discover_stream(
            &self,
            _: sdk::Call,
            _: sdk::DiscoverRequest,
        ) -> std::result::Result<sdk::DiscoveryStream, sdk::ConnectError> {
            unreachable!()
        }

        async fn read(
            &self,
            _: sdk::Call,
            _: sdk::ReadRequest,
        ) -> std::result::Result<sdk::PluginStream, sdk::ConnectError> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn exact_resident_instances_obey_leases_and_drain_without_loading() {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), None).await;
        let manager = &host.management;
        let key: Key = ("fixture".into(), "v1".into());
        let executor = "a".repeat(64);
        let group = manager
            .registry
            .group(&executor, Arc::new(|_| panic!("unexpected load")));
        let stop = CancellationToken::new();
        let mut servers = vec![];
        for (revision, registry) in [(1, &manager.registry), (2, &group)] {
            let socket = root.path().join(format!("{revision}.sock"));
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let server = sdk::Server::new(Fixture(revision)).unwrap();
            let done = stop.clone();
            servers.push(tokio::spawn(
                async move { server.serve(listener, done).await },
            ));
            let registration = Registration {
                plugin_id: key.0.clone(),
                artifact: key.1.clone(),
                endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(socket),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            };
            let plugin = manager
                .launch_in(registry, (registration, None), None)
                .await
                .unwrap();
            registry
                .plugins
                .lock()
                .await
                .retained
                .insert(key.clone(), plugin);
        }
        {
            let mut table = manager.plugins.lock().await;
            table.executors.insert(executor.clone(), group);
            table.catalogued.insert((key.0.clone(), "v2".into()));
        }
        let stored = manager.discovery_stats("fixture", "v2").await.unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].status, "stored");
        assert!(stored[0].instance_id.is_empty() && stored[0].stats.is_none());
        assert!(matches!(
            manager.discovery_stats("fixture", "v3").await,
            Err(Error::NotFound)
        ));
        let lease = manager.plugins.lock().await.retained[&key].handle.clone();
        let rows = manager.discovery_stats("fixture", "v1").await.unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].executor, store::BUILTIN);
        assert_eq!(rows[0].status, "busy");
        assert!(rows[0].stats.is_none());
        assert_ne!(rows[0].instance_id, rows[1].instance_id);
        assert_eq!(rows[1].executor, executor);
        assert_eq!(rows[1].stats, Some(stats(2)));
        drop(lease);
        let rows = manager.discovery_stats("fixture", "v1").await.unwrap();
        assert_eq!(rows[0].stats, Some(stats(1)));
        assert_eq!(rows[0].status, "ok");
        {
            let mut table = manager.plugins.lock().await;
            let plugin = table.retained.get_mut(&key).unwrap();
            plugin.metadata.discovery_stats = false;
        }
        let rows = manager.discovery_stats("fixture", "v1").await.unwrap();
        assert_eq!(rows[0].status, "unsupported");
        assert!(rows[0].stats.is_none());
        assert_eq!(rows[1].stats, Some(stats(2)));
        let drain = manager.begin_drain(10_000).await.unwrap();
        assert!(matches!(
            manager.discovery_stats("fixture", "v1").await,
            Err(Error::Conflict)
        ));
        manager.resume_drain(drain.token).await.unwrap();
        stop.cancel();
        for server in servers {
            server.await.unwrap().unwrap();
        }
        host.close().await;
    }
}
