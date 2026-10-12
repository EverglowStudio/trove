use super::*;
use futures::FutureExt;
use std::{any::Any, future::Future, panic::AssertUnwindSafe, time::Instant};

pub(super) type Panic = Box<dyn Any + Send>;

#[derive(Debug, thiserror::Error)]
#[error("contract assertion: {0}")]
pub(super) struct Check(pub &'static str);

#[derive(Debug, thiserror::Error)]
#[error("original WAIT exceeded at {stage}; the original future was still joined")]
pub(super) struct Deadline {
    pub stage: &'static str,
    #[source]
    pub outcome: Option<BoxError>,
}

// A deadline is a test failure, never permission to detach a JoinHandle or drop
// an accepted operation. All callers retain the same future until completion.
pub(super) async fn drain<T>(stage: &'static str, future: impl Future<Output = T>) -> (T, bool) {
    let began = Instant::now();
    tokio::pin!(future);
    let (result, late) = match tokio::time::timeout(b::WAIT, &mut future).await {
        Ok(result) => (result, false),
        Err(_) => (future.await, true),
    };
    eprintln!(
        "composed phase={stage} elapsed_ms={} wait_exceeded={late}",
        began.elapsed().as_millis()
    );
    (result, late)
}

pub(super) async fn bounded<T, E>(
    stage: &'static str,
    future: impl Future<Output = Result<T, E>>,
) -> TestResult<T>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let (result, late) = drain(stage, future).await;
    if late {
        return Err(Box::new(Deadline {
            stage,
            outcome: result.err().map(|e| Box::new(e) as BoxError),
        }));
    }
    result.map_err(|e| Box::new(e) as BoxError)
}

pub(super) async fn execution(
    control: &ExecutionPlacement,
    key: &PlacementKey,
    release: bool,
    stage: &'static str,
) -> TestResult<Result<trove_management::api::Job, trove_management::Failure>> {
    let began = Instant::now();
    // Admission is not selected away. A late admission is cancelled and joined.
    let (admitted, admission_late) = drain("admission", async {
        if release {
            control.release(key).await
        } else {
            control.run(key, b::start(key)).await
        }
    })
    .await;
    let run = admitted?;
    let wait = run.wait();
    tokio::pin!(wait);
    let left = b::WAIT.saturating_sub(began.elapsed());
    let result = if admission_late {
        None
    } else {
        tokio::time::timeout(left, &mut wait).await.ok()
    };
    let late = result.is_none();
    let result = match result {
        Some(result) => result,
        None => {
            eprintln!(
                "composed phase={stage} elapsed_ms={} wait_exceeded=true",
                began.elapsed().as_millis()
            );
            let cancelled = control.cancel(key).await;
            let original = wait.await;
            // Both dispositions are retained if cancellation/join fails.
            return Err(Box::new(ExecutionDeadline {
                stage,
                cancelled: Box::new(cancelled),
                original: Box::new(original),
            }));
        }
    };
    eprintln!(
        "composed phase={stage} elapsed_ms={} wait_exceeded={late}",
        began.elapsed().as_millis()
    );
    Ok(result)
}

#[derive(Debug, thiserror::Error)]
#[error("original WAIT exceeded at {stage}; cancel={cancelled:?}; original={original:?}")]
struct ExecutionDeadline {
    stage: &'static str,
    cancelled: Box<Result<trove_management::api::Job, trove_management::Failure>>,
    original: Box<Result<trove_management::api::Job, trove_management::Failure>>,
}

#[derive(Debug, thiserror::Error)]
#[error("cleanup stage {stage}: {error}")]
pub(super) struct Cleanup {
    stage: &'static str,
    #[source]
    error: BoxError,
}
#[derive(Debug, thiserror::Error)]
#[error("owned cleanup failures: {0:?}")]
pub(super) struct CleanupErrors(pub Vec<Cleanup>);

fn record<T, E>(
    errors: &mut Vec<Cleanup>,
    stage: &'static str,
    result: Result<Result<T, E>, Panic>,
    late: bool,
    expected: impl Fn(&E) -> bool,
) where
    E: std::error::Error + Send + Sync + 'static,
{
    let error: Option<BoxError> = match result {
        Ok(Ok(_)) => None,
        Ok(Err(error)) if expected(&error) => None,
        Ok(Err(error)) => Some(Box::new(error)),
        // Preserve a cleanup panic as a failure; do not stop later cleanup.
        Err(payload) => Some(Box::new(CleanupPanic {
            payload: std::sync::Mutex::new(payload),
        })),
    };
    if late {
        errors.push(Cleanup {
            stage,
            error: Box::new(Deadline {
                stage,
                outcome: error,
            }),
        });
    } else if let Some(error) = error {
        errors.push(Cleanup { stage, error });
    }
}

struct CleanupPanic {
    payload: std::sync::Mutex<Panic>,
}
impl std::fmt::Debug for CleanupPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let payload = self.payload.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(value) = payload.downcast_ref::<&'static str>() {
            f.debug_tuple("CleanupPanic").field(value).finish()
        } else if let Some(value) = payload.downcast_ref::<String>() {
            f.debug_tuple("CleanupPanic").field(value).finish()
        } else {
            f.write_str("CleanupPanic(opaque payload retained)")
        }
    }
}
impl std::fmt::Display for CleanupPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("cleanup panicked")
    }
}
impl std::error::Error for CleanupPanic {}

pub(super) fn refusal(error: &trove_management::Error, expected: Refusal) -> bool {
    // A Cleanup wrapper has an additional failure and is never accepted here.
    matches!(
        (error, expected),
        (
            trove_management::Error::Evidence("release has a local retention obligation"),
            Refusal::LocalRetention
        ) | (
            trove_management::Error::Evidence("release hash has another reference"),
            Refusal::SharedReference
        )
    )
}

impl Fixture {
    pub(super) async fn close_all(&mut self) -> Vec<Cleanup> {
        let began = Instant::now();
        let mut errors = Vec::new();
        // Use the Host's original remux -> Management -> FileHost close order.
        // Keep both Pair directions and every listener alive through these owned
        // joins. Never short-circuit a later close after an earlier error/panic.
        drop(self.remux.take());
        for node in &mut self.nodes {
            if node.closed {
                continue;
            }
            let (result, late) = drain(
                "host_close",
                AssertUnwindSafe(node.host.close()).catch_unwind(),
            )
            .await;
            let expected = node.expected_close.as_ref();
            let exact = matches!(&result, Ok(Err(trove_host::Error::Execution(e))) if expected.is_some_and(|(r, id)| e.id == *id && refusal(&e.cause, *r)));
            if expected.is_some() && !exact {
                errors.push(Cleanup {
                    stage: "host_close",
                    error: Box::new(Check("expected original typed refusal at Host close")),
                });
            }
            record(
                &mut errors,
                "host_close",
                result,
                late,
                |e| matches!(e, trove_host::Error::Execution(f) if expected.is_some_and(|(r, id)| f.id == *id && refusal(&f.cause, *r))),
            );
            node.closed = true;
        }
        for client in self.clients.drain(..) {
            let (result, late) = drain(
                "client_close",
                AssertUnwindSafe(async {
                    if client.close().await {
                        Err(Check("Pair client close is not a remote business join ACK"))
                    } else {
                        Ok(())
                    }
                })
                .catch_unwind(),
            )
            .await;
            record(&mut errors, "client_close", result, late, |_| false);
        }
        self.routes.clear();
        for mut server in self.servers.drain(..).rev() {
            server.stop.cancel();
            // Timeout borrows the handle. It never detaches the server task.
            let (result, late) = drain(
                "listener_close",
                AssertUnwindSafe(async {
                    (&mut server.task)
                        .await
                        .map_err(|e| Box::new(e) as BoxError)?
                        .map_err(|e| Box::new(e) as BoxError)
                })
                .catch_unwind(),
            )
            .await;
            // Box<dyn Error> is already the carrier, so use a concrete wrapper.
            record(
                &mut errors,
                "listener_close",
                result.map(|r| r.map_err(BoxCause)),
                late,
                |_| false,
            );
        }
        eprintln!(
            "composed phase=close_all elapsed_ms={} cleanup_errors={}",
            began.elapsed().as_millis(),
            errors.len()
        );
        errors
    }
}

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
struct BoxCause(BoxError);
