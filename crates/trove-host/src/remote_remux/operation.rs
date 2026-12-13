use super::{Close, Result, failure::failure};
use futures::FutureExt;
use std::{collections::VecDeque, future::Future, panic::AssertUnwindSafe, sync::Arc, sync::Mutex};
use tokio_util::task::task_tracker::TaskTrackerToken;
use trove_core::library::remux::{
    CONTROL_TIMEOUT, PreviewFailure, PreviewFailureCode as Code, RemoteRemuxFinished,
    RemoteRemuxOperation, RemoteRemuxResult,
};
use weft_core::{CancellationToken, ConnectError};

const QUEUE_CAPACITY: usize = 32;

type Completion = weft_core::task::Owned<Result<RemoteRemuxResult>>;

#[derive(Default)]
pub(super) struct State {
    pub closing: bool,
    pub active: VecDeque<Arc<Work>>,
    terminal: Option<Arc<Work>>,
    failure: Option<PreviewFailure>,
    failure_operation: Option<String>,
    pub close: Option<Close>,
}

impl State {
    pub fn work_for_close(&self) -> Vec<Arc<Work>> {
        if self.active.is_empty() {
            self.terminal.iter().cloned().collect()
        } else {
            self.active.iter().cloned().collect()
        }
    }

    pub fn check_available(&self) -> Result<()> {
        if self.closing {
            Err(failure(Code::Closed))
        } else if self.active.len() > QUEUE_CAPACITY {
            Err(failure(Code::Busy))
        } else {
            Ok(())
        }
    }
}

pub(super) struct Work {
    operation: RemoteRemuxOperation,
    pub stop: CancellationToken,
    turn: Arc<tokio::sync::Notify>,
    done: Completion,
}

/// A detachable observer. Dropping a handle or wait future never cancels work.
/// The RPC stream separately signals disconnection and retains this same join.
#[derive(Clone)]
pub struct RemoteRemuxRun {
    work: Arc<Work>,
}

impl RemoteRemuxRun {
    pub fn operation(&self) -> &RemoteRemuxOperation {
        &self.work.operation
    }

    pub fn request_cancel(&self) {
        self.work.stop.cancel();
    }

    pub async fn wait(&self) -> Result<RemoteRemuxResult> {
        self.work.done.clone().await
    }

    pub async fn cancel_and_wait(&self) -> Result<RemoteRemuxResult> {
        self.request_cancel();
        self.wait().await
    }

    pub async fn finished(&self) -> RemoteRemuxFinished {
        RemoteRemuxFinished {
            operation: self.operation().clone(),
            outcome: self.wait().await,
        }
    }
}

pub(super) fn admit<F, Fut>(
    shared: &Arc<Mutex<State>>,
    operation: RemoteRemuxOperation,
    work: Option<TaskTrackerToken>,
    execute: F,
) -> Result<RemoteRemuxRun>
where
    F: FnOnce(CancellationToken) -> Fut + Send + 'static,
    Fut: Future<Output = Result<RemoteRemuxResult>> + Send + 'static,
{
    let mut state = shared.lock().expect("remux admission");
    state.check_available()?;
    let stop = CancellationToken::new();
    let cancelled = stop.clone();
    let turn = Arc::new(tokio::sync::Notify::new());
    let ready = turn.clone();
    if state.active.is_empty() {
        turn.notify_one();
    }
    let owned = shared.clone();
    let identity = operation.clone();
    // Registration holds the lock until the independently owned join is saved.
    let task = tokio::spawn(async move {
        // Include queue wait, probe, cancellation cleanup and terminal publication.
        let _work = work;
        let result = AssertUnwindSafe(async move {
            tokio::select! { biased;
                _ = ready.notified() => {}
                _ = cancelled.cancelled() => return Err(failure(Code::Cancelled)),
            }
            let future = execute(cancelled.clone());
            tokio::pin!(future);
            tokio::select! { biased;
                result = &mut future => result,
                _ = tokio::time::sleep(CONTROL_TIMEOUT) => {
                    cancelled.cancel();
                    // Deadline is a signal, never permission to drop the join.
                    let terminal = future.await;
                    match terminal {
                        Ok(_) => Err(failure(Code::Timeout)),
                        Err(mut error) if error.primary == Code::Cancelled => {
                            error.primary = Code::Timeout;
                            Err(error)
                        }
                        Err(error) => Err(error),
                    }
                }
            }
        })
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(failure(Code::Worker)));
        let mut state = owned.lock().expect("remux admission");
        if let Err(error) = &result
            && !super::failure::bare_cancel(error)
        {
            if !error.cleanup.is_empty() || error.primary == Code::Worker {
                let previous = state.failure.take().map_or(Ok(()), Err);
                state.failure = super::failure::combine(previous, Err(error.clone())).err();
                state.failure_operation = Some(identity.operation_id.clone());
                state.closing = true;
                for work in &state.active {
                    work.stop.cancel();
                }
            } else if state.failure.is_none() {
                state.failure = Some(error.clone());
                state.failure_operation = Some(identity.operation_id.clone());
            }
        }
        // Exactly one terminal is retained. Existing observers own their joins,
        // so replacing this lookup entry cannot detach or cancel them.
        if let Some(index) = state.active.iter().position(|w| w.operation == identity) {
            state.terminal = state.active.remove(index);
            if index == 0
                && let Some(next) = state.active.front()
            {
                next.turn.notify_one();
            }
        }
        result
    });
    let work = Arc::new(Work {
        operation,
        stop,
        turn,
        done: weft_core::task::Owned::observe(
            async move { task.await.map_err(|_| failure(Code::Worker))? },
            || Err(failure(Code::Worker)),
        ),
    });
    state.active.push_back(work.clone());
    Ok(RemoteRemuxRun { work })
}

pub(super) fn observe(
    shared: &Arc<Mutex<State>>,
    operation: &RemoteRemuxOperation,
) -> std::result::Result<RemoteRemuxRun, ConnectError> {
    let state = shared.lock().expect("remux admission");
    let work = state
        .active
        .iter()
        .chain(state.terminal.iter())
        .find(|work| &work.operation == operation)
        .ok_or_else(|| ConnectError::not_found("remote remux operation is not retained"))?;
    Ok(RemoteRemuxRun { work: work.clone() })
}

pub(super) async fn finish_close(shared: &Arc<Mutex<State>>, active: Vec<Arc<Work>>) -> Result<()> {
    let mut settled = Vec::with_capacity(active.len());
    for work in active {
        let result = work.done.clone().await;
        settled.push((work.operation.operation_id.clone(), result));
    }
    let state = shared.lock().expect("remux admission");
    let mut result = state.failure.clone().map_or(Ok(()), Err);
    for (id, outcome) in settled {
        if let Err(error) = outcome
            && !super::failure::bare_cancel(&error)
            && state.failure_operation.as_ref() != Some(&id)
        {
            result = super::failure::combine(result, Err(error));
        }
    }
    result
}

#[cfg(test)]
#[path = "tests/operation.rs"]
mod tests;
