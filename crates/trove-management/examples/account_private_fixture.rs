//! Synthetic credential consumer through the original SDK and Management/weft-ingest.
#![forbid(unsafe_code)]
#[cfg(not(unix))]
compile_error!("The account-private fixture requires a native Unix host.");

use serde::Deserialize;
use std::{io, ops::Range, os::unix::fs::PermissionsExt};
use weft_plugin_sdk::{
    Call, CancellationToken, ConnectError, DiscoverRequest, DiscoverResponse, Invocation, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, ResolveRequest,
    ResolveResponse, Server, Target,
};

const PLUGIN_ID: &str = "trove.account-private-fixture";
const ARTIFACT: &str = "account-private-validation-v1";
const TARGET_ID: &str = "private-credential";
const MAX_CONTEXT_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Snapshot {
    #[serde(rename = "synthetic-private-a")]
    A,
    #[serde(rename = "synthetic-private-b")]
    B,
}

#[derive(Deserialize)]
struct Context {
    route: weft_core::routes::RouteLease,
    credentials: Credentials,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    session: Snapshot,
}

fn unauthenticated() -> ConnectError {
    ConnectError::unauthenticated("synthetic private credential and direct route required")
}

fn context(bytes: &[u8], call: &Call) -> Result<Snapshot, ConnectError> {
    if bytes.len() > MAX_CONTEXT_BYTES {
        return Err(unauthenticated());
    }
    let value: Context = serde_json::from_slice(bytes).map_err(|_| unauthenticated())?;
    value.route.validate().map_err(|_| unauthenticated())?;
    if value.route.plugin_id != PLUGIN_ID
        || value.route.request_id != call.invocation.request_id
        || value.route.attempt != call.invocation.attempt
        || value.route.endpoint != weft_core::routes::RouteEndpoint::Direct
    {
        return Err(unauthenticated());
    }
    Ok(value.credentials.session)
}

impl Snapshot {
    fn body(self) -> &'static [u8] {
        match self {
            Self::A => b"account-private:snapshot-a\n",
            Self::B => b"account-private:snapshot-b\n",
        }
    }

    fn target(self) -> Target {
        Target {
            id: TARGET_ID.into(),
            display_name: "private-credential.txt".into(),
            version: match self {
                Self::A => "synthetic-a",
                Self::B => "synthetic-b",
            }
            .into(),
            size: Some(self.body().len() as u64),
            ..Default::default()
        }
    }

    fn range(self, request: &ReadRequest) -> Result<Range<usize>, ConnectError> {
        // Check the full Resolve pin, including ID/version/size, against this
        // request's credential snapshot. Never read A under a B context.
        if request.target.as_option() != Some(&self.target()) {
            return Err(ConnectError::failed_precondition(
                "synthetic target pin mismatch",
            ));
        }
        let size = self.body().len() as u64;
        let end = match request.length {
            Some(length) => request.offset.checked_add(length),
            None => Some(size),
        }
        .filter(|end| request.offset <= *end && *end <= size)
        .ok_or_else(|| ConnectError::out_of_range("synthetic read range invalid"))?;
        Ok(request.offset as usize..end as usize)
    }

    fn frames(self, invocation: Invocation, range: Range<usize>) -> Vec<ReadFrame> {
        let mut frames = Vec::with_capacity(2);
        if !range.is_empty() {
            frames.push(ReadFrame {
                invocation: Some(invocation.clone()).into(),
                sequence: 1,
                offset: range.start as u64,
                data: self.body()[range.clone()].to_vec(),
                ..Default::default()
            });
        }
        frames.push(ReadFrame {
            invocation: Some(invocation).into(),
            sequence: frames.len() as u64 + 1,
            offset: range.end as u64,
            complete: true,
            ..Default::default()
        });
        frames
    }
}

struct Fixture;

impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            plugin_id: PLUGIN_ID.into(),
            artifact: ARTIFACT.into(),
            protocol_version: PROTOCOL_VERSION,
            capabilities: vec!["resolve".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        Err(ConnectError::unimplemented(
            "synthetic discovery unavailable",
        ))
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        let snapshot = context(&request.context, &call)?;
        if request.target != TARGET_ID {
            return Err(ConnectError::not_found("synthetic target not found"));
        }
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(snapshot.target()).into(),
            ..Default::default()
        })
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let snapshot = context(&request.context, &call)?;
        let range = snapshot.range(&request)?;
        // SDK selects cancellation around this future and every stream poll,
        // validates frames and owns credit, clean EOF and finish_call drain.
        Ok(Box::pin(futures::stream::iter(
            snapshot.frames(call.invocation, range).into_iter().map(Ok),
        )))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
        != Some(PROTOCOL_VERSION)
    {
        return Err(io::Error::other("WEFT_PLUGIN_PROTOCOL_VERSION must match the SDK").into());
    }
    let socket = std::env::var_os("WEFT_PLUGIN_SOCKET")
        .ok_or_else(|| io::Error::other("WEFT_PLUGIN_SOCKET is required"))?;
    let server = Server::new(Fixture)?;
    // The original Host owns the socket path and removes it after real reaping.
    let listener = tokio::net::UnixListener::bind(&socket)?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
    server.serve(listener, CancellationToken::new()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::{ErrorCode, ReadValidator};

    fn call() -> Call {
        let invocation = Invocation {
            request_id: "private-fixture".into(),
            attempt: 1,
            instance_id: "fixture-instance".into(),
            lease_id: 1,
            ..Default::default()
        };
        Call {
            progress: weft_plugin_sdk::ProgressReporter::new(invocation.clone()).unwrap(),
            invocation,
            cancelled: CancellationToken::new(),
        }
    }
    fn route() -> serde_json::Value {
        serde_json::to_value(weft_core::routes::RouteLease {
            plugin_id: PLUGIN_ID.into(),
            request_id: call().invocation.request_id,
            attempt: 1,
            lease_id: "fixture-route".into(),
            node_id: "direct".into(),
            node_revision: "direct-v1".into(),
            engine_generation: 1,
            endpoint: weft_core::routes::RouteEndpoint::Direct,
        })
        .unwrap()
    }
    #[test]
    fn context_accepts_only_exact_synthetic_sessions_with_direct_route() {
        for (session, snapshot) in [
            ("synthetic-private-a", Snapshot::A),
            ("synthetic-private-b", Snapshot::B),
        ] {
            let value = serde_json::json!({"route":route(),"credentials":{"session":session},"setting":"preserved"});
            assert_eq!(
                context(&serde_json::to_vec(&value).unwrap(), &call()).unwrap(),
                snapshot
            );
        }
        for credentials in [
            serde_json::json!({}),
            serde_json::json!({"session":"unknown-private-value"}),
            serde_json::json!({"session":null}),
        ] {
            let bytes =
                serde_json::to_vec(&serde_json::json!({"route":route(),"credentials":credentials}))
                    .unwrap();
            assert_eq!(
                context(&bytes, &call()).unwrap_err().code,
                ErrorCode::Unauthenticated
            );
        }
        for bytes in [
            b"".as_slice(), b"[]", b"{}",
            br#"{"route":{"kind":"direct"},"credentials":{}}"#,
            br#"{"route":{"kind":"direct"},"credentials":{"session":"unknown-private-value"}}"#,
            br#"{"route":{"kind":"proxy"},"credentials":{"session":"synthetic-private-a"}}"#,
            br#"{"credentials":{"session":"synthetic-private-a"}}"#,
            br#"{"route":{"kind":"direct"},"credentials":{"session":null}}"#,
            br#"{"route":{"kind":"direct"},"credentials":{"session":"synthetic-private-a","session":"synthetic-private-b"}}"#,
        ] {
            let error = context(bytes, &call()).unwrap_err();
            assert_eq!(error.code, ErrorCode::Unauthenticated);
            assert_eq!(error.message, unauthenticated().message);
        }
    }

    #[test]
    fn read_rejects_changed_or_incomplete_pin_and_context_version_mismatch() {
        let target = Snapshot::A.target();
        let request = ReadRequest {
            target: Some(target.clone()).into(),
            ..Default::default()
        };
        assert_eq!(
            Snapshot::B.range(&request).unwrap_err().code,
            ErrorCode::FailedPrecondition
        );
        for changed in [
            Target {
                id: "another-target".into(),
                ..target.clone()
            },
            Target {
                version: "synthetic-b".into(),
                ..target.clone()
            },
            Target {
                size: None,
                ..target.clone()
            },
            Target {
                size: Some(0),
                ..target.clone()
            },
            Target {
                directory: true,
                ..target.clone()
            },
        ] {
            let request = ReadRequest {
                target: Some(changed).into(),
                ..Default::default()
            };
            assert_eq!(
                Snapshot::A.range(&request).unwrap_err().code,
                ErrorCode::FailedPrecondition
            );
        }
    }

    #[test]
    fn sdk_validator_accepts_full_partial_empty_and_eof_ranges() {
        let invocation = Invocation {
            request_id: "synthetic-read".into(),
            attempt: 1,
            lease_id: 3,
            instance_id: "synthetic-process".into(),
            ..Default::default()
        };
        for snapshot in [Snapshot::A, Snapshot::B] {
            let size = snapshot.body().len() as u64;
            for (offset, length) in [(0, None), (3, Some(4)), (0, Some(0)), (size, None)] {
                let request = ReadRequest {
                    invocation: Some(invocation.clone()).into(),
                    target: Some(snapshot.target()).into(),
                    offset,
                    length,
                    ..Default::default()
                };
                let range = snapshot.range(&request).unwrap();
                let mut validator = ReadValidator::new(&request).unwrap();
                let frames = snapshot.frames(invocation.clone(), range.clone());
                let body: Vec<_> = frames
                    .iter()
                    .flat_map(|frame| frame.data.iter().copied())
                    .collect();
                assert_eq!(body, snapshot.body()[range]);
                for frame in &frames {
                    validator.accept(frame).unwrap();
                }
                validator.finish().unwrap();
            }
            for (offset, length) in [(size + 1, None), (size, Some(1)), (1, Some(u64::MAX))] {
                let request = ReadRequest {
                    target: Some(snapshot.target()).into(),
                    offset,
                    length,
                    ..Default::default()
                };
                assert_eq!(
                    snapshot.range(&request).unwrap_err().code,
                    ErrorCode::OutOfRange
                );
            }
        }
    }
}
