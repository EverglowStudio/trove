//! Loopback-only provider fixture for the integrated Trove acceptance run.
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_integration_sdk::{Integration, protocol as p};
use weft_plugin_sdk::*;

const PROVIDER: &str = "joint-fixture";
const ARTIFACT: &str = "joint-fixture-v1";
const COLLECTION: &str = "following";
const ACCOUNT: &str = "fixture-account";
const CHANNEL: &str = "fixture-feed";
const INITIAL: &[u8] = b"joint-baseline";
const FIRST_HEAD: &[u8] = b"joint-head";
const REPLAY_HEAD: &[u8] = b"joint-after-replay";

struct Media {
    id: &'static str,
    title: &'static str,
    marker: Option<u8>,
    bytes: &'static [u8],
}

const MEDIA: [Media; 3] = [
    Media {
        id: "first",
        title: "重庆夜景",
        marker: None,
        bytes: b"accepted-body-one\n",
    },
    Media {
        id: "second",
        title: "上海晨光",
        marker: Some(b'2'),
        bytes: b"accepted-body-two\n",
    },
    Media {
        id: "third",
        title: "南京雨巷",
        marker: Some(b'3'),
        bytes: b"accepted-body-three\n",
    },
];

impl Media {
    fn target(&self) -> Target {
        let name = format!("{}.bin", self.title);
        let identity = json!({"namespace":"fixture","value":self.id});
        let public = json!({
            "author":{"external_id":{"namespace":"fixture","value":CHANNEL},"title":"联动样本"},
            "work":{"external_id":identity,"title":self.title},
            "media":{"external_id":identity,"name":name,"kind":"file","collection":"联动样本"}
        });
        Target {
            id: self.id.into(),
            display_name: name,
            version: "1".into(),
            size: Some(self.bytes.len() as u64),
            public_metadata: serde_json::to_vec(&public).unwrap(),
            ..Default::default()
        }
    }
}

struct Fixture;

fn reference(key: &str) -> p::TypedRef {
    p::TypedRef {
        format: p::Format {
            name: "joint-fixture".into(),
            version: 1,
        },
        key: key.into(),
    }
}

fn authorize(call: &Call, bytes: &[u8]) -> Result<(), ConnectError> {
    let context: serde_json::Value = serde_json::from_slice(bytes)
        .map_err(|_| ConnectError::unauthenticated("fixture context"))?;
    let route: weft_route::RouteLease = serde_json::from_value(context["route"].clone())
        .map_err(|_| ConnectError::unauthenticated("fixture route"))?;
    if route.validate().is_err()
        || route.plugin_id != PROVIDER
        || route.request_id != call.invocation.request_id
        || route.attempt != call.invocation.attempt
        || route.endpoint != weft_route::RouteEndpoint::Direct
        || context["credentials"]["session"] != "joint-acceptance"
    {
        return Err(ConnectError::unauthenticated("fixture credentials"));
    }
    Ok(())
}

impl Integration for Fixture {
    fn descriptor(&self) -> p::Descriptor {
        p::Descriptor {
            version: p::VERSION,
            provider: p::ProviderIdentity {
                provider_id: PROVIDER.into(),
                artifact: ARTIFACT.into(),
            },
            identity_format: reference(CHANNEL).format,
            account_format: reference(ACCOUNT).format,
            capabilities: vec![p::CapabilitySpec::AccountInventory {
                version: p::VERSION,
                formats: vec![reference(CHANNEL).format],
                collections: vec![p::InventoryCollection {
                    id: COLLECTION.into(),
                    mode: p::InventoryMode::Remote,
                }],
                cancellation: false,
                whoami: false,
            }],
        }
    }

    async fn account_inventory(
        &self,
        call: Call,
        request: p::InventoryRequest,
        context: Vec<u8>,
    ) -> Result<p::InventoryResponse, ConnectError> {
        authorize(&call, &context)?;
        let remote_account = reference(ACCOUNT);
        if request.access.remote_account != remote_account {
            return Err(ConnectError::unauthenticated("fixture account"));
        }
        let p::InventoryAction::Page {
            collection,
            after,
            limit,
        } = request.action
        else {
            return Err(ConnectError::unimplemented(
                "fixture inventory is read-only",
            ));
        };
        if collection != COLLECTION || limit != 1 {
            return Err(ConnectError::invalid_argument(
                "fixture collection and page size",
            ));
        }
        let (row, next) = match after.as_deref() {
            None => (CHANNEL, Some("fixture-next".into())),
            Some("fixture-next") => ("fixture-unselected", None),
            _ => return Err(ConnectError::invalid_argument("fixture cursor")),
        };
        Ok(p::InventoryResponse {
            remote_account,
            result: p::InventoryResult::Page(p::InventoryPage {
                rows: vec![p::InventoryObservation::Follow {
                    target: reference(row),
                    label: row.into(),
                    target_handle: None,
                }],
                next,
                snapshot: Some(p::digest_bytes(b"joint-inventory-v1")),
            }),
        })
    }
}

impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PROVIDER.into(),
            artifact: ARTIFACT.into(),
            capabilities: vec!["discover".into(), "read".into(), "action".into()],
            metadata: br#"{"view":{"id":"fixture","layout":"flat_works","date_source_label":{"code":"fx","separator":".","max_chars":18}}}"#.to_vec(),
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
        authorize(&call, &request.context)?;
        if let Some(media) = MEDIA.iter().find(|media| media.id == request.target) {
            return Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(media.target()).into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })])));
        }
        if request.target != CHANNEL {
            return Err(ConnectError::not_found("fixture feed"));
        }
        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            entry: Some(Target {
                id: CHANNEL.into(),
                display_name: "Fixture feed".into(),
                version: "1".into(),
                directory: true,
                ..Default::default()
            })
            .into(),
            sequence: 1,
            r#final: true,
            ..Default::default()
        };
        if !request.describe_only {
            let start = request.incremental.start.as_ref();
            let (targets, head) = match start {
                Some(incremental_discovery::Start::Checkpoint(head)) if head == INITIAL => {
                    (&MEDIA[..], FIRST_HEAD)
                }
                Some(incremental_discovery::Start::Checkpoint(head)) if head == FIRST_HEAD => {
                    (&MEDIA[..1], REPLAY_HEAD)
                }
                Some(incremental_discovery::Start::Checkpoint(head)) if head == REPLAY_HEAD => {
                    (&MEDIA[..0], REPLAY_HEAD)
                }
                _ => {
                    return Err(ConnectError::failed_precondition(
                        "fixture requires a seeded subscription",
                    ));
                }
            };
            frame.targets = targets.iter().map(Media::target).collect();
            frame.checkpoints = targets
                .iter()
                .enumerate()
                .map(|(index, media)| TargetCheckpoint {
                    target_id: media.id.into(),
                    position: (index + 1) as u64,
                    checkpoint: head.to_vec(),
                    ..Default::default()
                })
                .collect();
            frame.candidate_checkpoint = head.to_vec();
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        authorize(&call, &request.context)?;
        let media = MEDIA
            .iter()
            .find(|sample| sample.id == request.target.id)
            .ok_or_else(|| ConnectError::not_found("fixture file"))?;
        if let Some(marker) = media.marker {
            let mut gate =
                tokio::net::UnixStream::connect(std::env::var_os("TROVE_JOINT_EVENTS").unwrap())
                    .await
                    .map_err(|error| ConnectError::internal("fixture gate").with_source(error))?;
            if gate.write_u8(marker).await.is_err() || gate.read_u8().await.ok() != Some(b'+') {
                return Err(ConnectError::canceled("fixture gate closed"));
            }
        }
        let size = media.bytes.len() as u64;
        let end = request
            .length
            .map_or(Some(size), |length| request.offset.checked_add(length))
            .filter(|end| request.offset <= *end && *end <= size)
            .ok_or_else(|| ConnectError::out_of_range("fixture file range"))?;
        let mut frames = Vec::new();
        if request.offset < end {
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                offset: request.offset,
                data: media.bytes[request.offset as usize..end as usize].to_vec(),
                ..Default::default()
            }));
        }
        frames.push(Ok(ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: frames.len() as u64 + 1,
            offset: end,
            complete: true,
            ..Default::default()
        }));
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())?;
    Server::new(Fixture)?
        .serve(listener, CancellationToken::new())
        .await?;
    Ok(())
}
