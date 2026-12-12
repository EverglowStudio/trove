use super::*;
use std::os::unix::fs::FileExt;
use tokio::net::UnixListener;
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, DiscoveryStream, MAX_CHUNK_BYTES, PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame,
    Server,
};

const WAIT: Duration = Duration::from_secs(30);

struct Provider {
    blocked: CancellationToken,
    drained: CancellationToken,
}

impl Plugin for Provider {
    fn manifest(&self) -> weft_plugin_sdk::Manifest {
        weft_plugin_sdk::Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        unreachable!()
    }

    async fn read(&self, call: Call, r: ReadRequest) -> Result<PluginStream, ConnectError> {
        if self.drained.is_cancelled()
            || r.offset != 0
            || r.length != r.target.size
            || r.target.version != "pinned"
            || r.context != b"context"
        {
            return Err(ConnectError::failed_precondition(
                "expected a full pinned read",
            ));
        }
        let blocked = self.blocked.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let mut offset = 0;
            let mut sequence = 1;
            let size = if r.target.id == "truncated" { 2 } else { r.length.unwrap_or(3) };
            while offset < size {
                let len = (size - offset).min(MAX_CHUNK_BYTES as u64);
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence,
                    offset,
                    data: vec![(sequence % 251) as u8; len as usize],
                    ..Default::default()
                };
                offset += len;
                sequence += 1;
            }
            if r.target.id == "cancel" {
                blocked.cancel();
                std::future::pending::<()>().await;
            }
            if r.target.id != "missing-completion" {
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence,
                    offset,
                    complete: true,
                    ..Default::default()
                };
            }
            if r.target.id == "late-error" {
                Err(ConnectError::deadline_exceeded("provider deadline"))?;
            }
        }))
    }

    async fn finish_call(&self, _: Call) -> Result<(), ConnectError> {
        self.drained.cancel();
        Ok(())
    }
}

async fn stage(id: &str, size: Option<u64>, limit: u64) -> Result<u64, FileError> {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let scratch = tempfile::tempdir_in(root.path()).unwrap();
    let socket = root.path().join("provider.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let blocked = CancellationToken::new();
    let drained = CancellationToken::new();
    let server = Server::new(Provider {
        blocked: blocked.clone(),
        drained: drained.clone(),
    })
    .unwrap();
    let task = tokio::spawn(server.serve(listener, stop.clone()));
    let host = Host::new();
    let plugin = host
        .register(Registration {
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            endpoint: Endpoint::DevelopmentSocket(socket),
            startup_timeout: WAIT,
            shutdown_timeout: WAIT,
        })
        .await
        .unwrap();
    let attempt = Attempt::new("pull", 1).unwrap();
    let target = Target {
        id: id.into(),
        version: "pinned".into(),
        size,
        ..Default::default()
    };
    let read = stage_file(
        &plugin,
        &attempt,
        b"context",
        target,
        size,
        limit,
        scratch.path(),
    );
    let cancel = async {
        if id == "cancel" {
            blocked.cancelled().await;
            attempt.cancel();
        }
    };
    let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(read, cancel) })
        .await
        .unwrap();
    assert!(drained.is_cancelled());
    let result = result.map(|file| {
        let len = file.as_file().metadata().unwrap().len();
        for offset in [0, 64 << 20, 256 << 20, len.saturating_sub(1)] {
            if offset < len {
                let mut byte = [0];
                file.as_file().read_exact_at(&mut byte, offset).unwrap();
                assert_eq!(byte[0], ((offset / MAX_CHUNK_BYTES as u64 + 1) % 251) as u8);
            }
        }
        len
    });
    assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
    let closed = host.close().await;
    if matches!(id, "missing-completion" | "truncated") {
        assert!(closed.unwrap_err().is_protocol());
    } else {
        closed.unwrap();
    }
    stop.cancel();
    task.await.unwrap().unwrap();
    result
}

#[tokio::test]
async fn single_pinned_read_crosses_64_and_256_mib() {
    let len = 256 * 1024 * 1024 + 17;
    assert_eq!(stage("large", Some(len), len).await.unwrap(), len);
}

#[tokio::test]
async fn empty_and_unknown_length_reads_require_completion_and_enforce_limit() {
    assert_eq!(stage("empty", Some(0), 0).await.unwrap(), 0);
    assert_eq!(stage("unknown", None, 3).await.unwrap(), 3);
    assert!(matches!(
        stage("unknown", None, 2).await,
        Err(FileError::Target(ErrorCode::OutOfRange))
    ));
}

#[tokio::test]
async fn cancellation_and_invalid_eof_abort_the_job_but_provider_deadline_is_target_scoped() {
    for (id, expected) in [
        ("cancel", ErrorCode::Canceled),
        ("missing-completion", ErrorCode::DataLoss),
        ("truncated", ErrorCode::DataLoss),
    ] {
        let Err(FileError::Job(error)) = stage(id, Some(3), 3).await else {
            panic!("expected job failure for {id}");
        };
        assert_eq!(error.code, expected);
    }
    assert!(matches!(
        stage("late-error", Some(3), 3).await,
        Err(FileError::Target(ErrorCode::DeadlineExceeded))
    ));
}
