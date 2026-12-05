use super::*;
use std::collections::HashSet;

type Running = BoxFuture<'static, (String, bool, Result<()>)>;

pub(super) async fn run(
    client: Client,
    config: RemoteConfig,
    admission: Arc<Mutex<Admission>>,
    stop: CancellationToken,
    state: watch::Sender<Snapshot>,
    requests: mpsc::Receiver<Request>,
    connected: oneshot::Sender<Result<Connection>>,
) -> Result<()> {
    let prepared = Remote::prepare(client, &config, stop.clone(), state.clone()).await;
    let result = match prepared {
        Err(error) => {
            let _ = connected.send(Err(error.clone()));
            Err(error)
        }
        Ok(remote) => {
            let capture = config.capture.clone();
            drop(config);
            serve(Arc::new(remote), capture, &admission, requests, connected).await
        }
    };
    let seal = {
        let mut admission = admission.lock().expect("capture admission");
        admission.closed = true;
        admission.failure.clone()
    };
    let result = Error::combine(result, seal.map_or(Ok(()), Err));
    state.send_modify(|state| {
        state.accepting = false;
        state.closed = true;
        state.failure = result.clone().err();
    });
    result
}

async fn serve(
    remote: Arc<Remote>,
    config: Config,
    admission: &Mutex<Admission>,
    mut requests: mpsc::Receiver<Request>,
    connected: oneshot::Sender<Result<Connection>>,
) -> Result<()> {
    let opened = open_receiver(&config, admission).await;
    let (listener, receiver, connection) = match opened {
        Ok(value) => value,
        Err(error) => {
            let _ = connected.send(Err(error.clone()));
            return Err(error);
        }
    };
    if remote.stop.is_cancelled() || remote.client.lifetime().is_cancelled() {
        let error = connectrpc::ConnectError::canceled("capture closed before listener admission");
        let result = Error::combine(Err(error.into()), receiver.seal().map_err(helper));
        let _ = connected.send(result.clone());
        return result.map(|_| ());
    }
    let server_stop = CancellationToken::new();
    let server = tokio::spawn(trove_browser_helper::serve(
        listener,
        receiver.clone(),
        server_stop.clone(),
    ));
    let server = weft_core::task::Owned::observe(
        async move { server.await?.map_err(Error::from) },
        Error::task_lost,
    );
    let mut running = FuturesUnordered::<Running>::new();
    let mut automatic = HashSet::new();
    let mut controls = HashSet::new();
    let mut first_failure = None;
    let lifetime = remote.client.lifetime();
    let mut inbox_open = true;
    remote.state.send_modify(|state| state.accepting = true);
    let _ = connected.send(Ok(connection));
    let result = loop {
        tokio::select! { biased;
            _ = remote.stop.cancelled() => break Ok(()),
            _ = lifetime.cancelled() => break Ok(()),
            result = server.clone() => break result.and(Err(Error::Invalid("capture listener stopped unexpectedly"))),
            Some((id, control, result)) = running.next(), if !running.is_empty() => {
                if control { controls.remove(&id); } else { automatic.remove(&id); }
                remember(&remote, &mut first_failure, result);
            },
            request = requests.recv() => {
                match request {
                    Some(request) => accept_control(&remote, &automatic, &mut controls, &mut running, request),
                    None => break Ok(()),
                }
            },
            receipt = receiver.next_pending(&remote.stop), if inbox_open && automatic.len() < MAX_TRANSFERS => {
                match receipt {
                    Ok(Some(receipt)) => {
                        let now = match unix_ms().map_err(contract) { Ok(value) => value, Err(error) => break Err(error) };
                        let capture = match receiver.claim(&receipt.capture_id, now) {
                            Ok(value) => value,
                            Err(trove_browser_helper::Error::NotFound | trove_browser_helper::Error::Conflict) => continue,
                            Err(error) => break Err(helper(error)),
                        };
                        let id = receipt.capture_id.clone();
                        // A remote uncertain command is never evicted to make room.
                        insert(&remote.state, receipt, &uuid::Uuid::now_v7().to_string());
                        remote.update(&id, |t| t.remote = Some(RemoteObservation {
                            stage: RemoteStage::Preparing, node_id: remote.node.clone(),
                            service_generation: remote.generation.clone(), remote_id: None,
                            mapping: None, ready: None, ready_files: Vec::new(), progress: None, failure: None,
                        }));
                        automatic.insert(id.clone());
                        let task = remote.clone();
                        running.push(async move {
                            let result = task.dispatch(capture, &id).await;
                            if let Err(error) = &result { task.finish_error(&id, error); }
                            (id, false, result)
                        }.boxed());
                        if remote.state.borrow().transfers.len() == MAX_TRANSFERS {
                            inbox_open = false;
                            remote.state.send_modify(|s| s.accepting = false);
                            if let Err(error) = receiver.seal() { break Err(helper(error)); }
                        }
                    },
                    Ok(None) | Err(trove_browser_helper::Error::Unauthorized) => {
                        inbox_open = false;
                        remote.state.send_modify(|s| s.accepting = false);
                    },
                    Err(error) => break Err(helper(error)),
                }
            },
        }
    };
    remote.stop.cancel();
    remote.state.send_modify(|s| s.accepting = false);
    requests.close();
    // Requests not yet admitted to an operation get a definite local rejection.
    while let Some(request) = requests.recv().await {
        reject(
            request,
            Error::Invalid("capture closed before control admission"),
        );
    }
    let sealed = receiver.seal().map_err(helper);
    let drained = drain_pending(&receiver, &remote.state).await;
    // Dropping an outer observer cannot bypass these owned local operations.
    // No CancelJob is manufactured here or by borrowed Client closure.
    while let Some((_, _, result)) = running.next().await {
        remember(&remote, &mut first_failure, result);
    }
    server_stop.cancel();
    let transport = server.await;
    // All clones containing Management authorization are dropped after this join.
    let prior_failure = first_failure.is_some();
    Error::combine(
        first_failure.map_or(result.clone(), Err),
        Error::combine(
            if result.is_err() && prior_failure {
                result
            } else {
                Ok(())
            },
            Error::combine(sealed, Error::combine(drained, transport)),
        ),
    )
}

fn remember(remote: &Remote, first: &mut Option<Error>, result: Result<()>) {
    if let Err(error) = result {
        let detached = (remote.stop.is_cancelled() || remote.client.lifetime().is_cancelled())
            && matches!(&error, Error::Core(e) if e.code == weft_core::ErrorCode::Canceled);
        if !detached {
            first.get_or_insert(error);
        }
    }
}

fn reject(request: Request, error: Error) {
    match request {
        Request::Query(_, reply) => {
            let _ = reply.send(Err(error));
        }
        Request::Cancel(_, reply) => {
            let _ = reply.send(Err(error));
        }
    }
}

fn accept_control(
    remote: &Arc<Remote>,
    automatic: &HashSet<String>,
    controls: &mut HashSet<String>,
    running: &mut FuturesUnordered<Running>,
    request: Request,
) {
    let (id, query) = match &request {
        Request::Query(id, _) => (id.clone(), true),
        Request::Cancel(id, _) => (id.clone(), false),
    };
    let transfer = match remote.transfer(&id) {
        Ok(transfer) => transfer,
        Err(error) => {
            reject(request, error);
            return;
        }
    };
    if transfer.source_id.is_none()
        || (transfer.job.is_none()
            && !transfer.remote.as_ref().is_some_and(|r| {
                matches!(r.stage, RemoteStage::Submitting | RemoteStage::Unconfirmed)
            }))
    {
        reject(request, Error::Invalid("capture has no submitted command"));
        return;
    }
    if !query && automatic.contains(&id) && transfer.job.is_none() {
        reject(
            request,
            Error::Invalid("capture submission is not yet observed"),
        );
        return;
    }
    if controls.contains(&id) || (query && automatic.contains(&id)) {
        reject(
            request,
            Error::Invalid("capture command is already being observed"),
        );
        return;
    }
    controls.insert(id.clone());
    let task = remote.clone();
    running.push(
        async move {
            let result = match request {
                Request::Query(_, reply) => {
                    task.stage(&id, RemoteStage::Observing);
                    // A stale Ready is invalid while a fresh observation is in flight.
                    task.update(&id, |t| {
                        let remote = t.remote.as_mut().expect("remote transfer");
                        remote.ready = None;
                        remote.ready_files.clear();
                    });
                    let result = task.observe(&id).await;
                    if let Err(error) = &result {
                        task.finish_error(&id, error);
                    }
                    let _ = reply.send(result.clone().and_then(|()| task.transfer(&id)));
                    result
                }
                Request::Cancel(_, reply) => {
                    let result = task.cancel(&id).await;
                    if let Err(error) = &result {
                        task.finish_error(&id, error);
                    }
                    let completed = result.clone().map(|_| ());
                    let _ = reply.send(result);
                    completed
                }
            };
            (id, true, result)
        }
        .boxed(),
    );
}
