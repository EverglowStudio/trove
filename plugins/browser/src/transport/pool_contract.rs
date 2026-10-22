use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, oneshot},
};
use weft_plugin_sdk::{Call, CancellationToken, ErrorCode, Invocation, ProgressReporter};
use weft_route_client::{RouteEndpoint, RouteLease};
use wreq::dns::{Addrs, Name, Resolve, Resolving};

use super::{BrowserHttp, Expiry};

const WAIT: Duration = Duration::from_secs(5);

struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct GateDns {
    origin: SocketAddr,
    gate: SocketAddr,
    calls: AtomicUsize,
    entered: Arc<Semaphore>,
    dropped: Arc<AtomicBool>,
}

impl Resolve for GateDns {
    fn resolve(&self, name: Name) -> Resolving {
        assert_eq!(name.as_str(), "pool-race.test");
        let ordinal = self.calls.fetch_add(1, Ordering::AcqRel);
        let origin = self.origin;
        if ordinal == 0 {
            return Box::pin(async move { Ok(Box::new([origin].into_iter()) as Addrs) });
        }
        assert_eq!(ordinal, 1, "no extra connection or retry");
        let gate = self.gate;
        let entered = self.entered.clone();
        let dropped = self.dropped.clone();
        Box::pin(async move {
            let _dropped = Dropped(dropped);
            // A real socket pins the unfinished resolver/dial future. It never
            // supplies an address: B must obtain A's returning pooled connection.
            let mut socket = TcpStream::connect(gate).await?;
            entered.add_permits(1);
            let mut byte = [0];
            socket.read_exact(&mut byte).await?;
            Err(std::io::Error::other("dial gate was unexpectedly released").into())
        })
    }
}

async fn request(socket: &mut TcpStream) -> String {
    let mut data = Vec::new();
    while !data.ends_with(b"\r\n\r\n") {
        data.push(socket.read_u8().await.unwrap());
        assert!(data.len() < 16 * 1024);
    }
    String::from_utf8(data).unwrap()
}

async fn closed(socket: &mut TcpStream) {
    let mut byte = [0];
    match tokio::time::timeout(WAIT, socket.read(&mut byte))
        .await
        .unwrap()
    {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
            ) => {}
        other => panic!("expected peer closure: {other:?}"),
    }
}

async fn race(mode: u8) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let entered = Arc::new(Semaphore::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let resolver = Arc::new(GateDns {
        origin: address,
        gate: gate.local_addr().unwrap(),
        calls: AtomicUsize::new(0),
        entered: entered.clone(),
        dropped: dropped.clone(),
    });
    let gate_peer = tokio::spawn(async move {
        let (mut socket, _) = gate.accept().await.unwrap();
        closed(&mut socket).await;
    });
    let (release, released) = oneshot::channel();
    let origin = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        assert!(request(&mut socket).await.starts_with("GET /first "));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\na")
            .await
            .unwrap();
        released.await.unwrap();
        socket.write_all(b"b").await.unwrap();
        assert!(request(&mut socket).await.starts_with("GET /second "));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\ncd")
            .await
            .unwrap();
        closed(&mut socket).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err(),
            "losing dial must not reach origin"
        );
    });
    let invocation = Invocation {
        instance_id: "pool-race".into(),
        request_id: "pool-race-call".into(),
        attempt: 1,
        lease_id: 1,
        ..Default::default()
    };
    let call = Call {
        progress: ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled: CancellationToken::new(),
    };
    let route = RouteLease {
        plugin_id: "trove.browser".into(),
        request_id: "pool-race-call".into(),
        attempt: 1,
        lease_id: "pool-race-route".into(),
        node_id: "direct".into(),
        node_revision: "direct-v1".into(),
        engine_generation: 1,
        endpoint: RouteEndpoint::Direct,
    };
    let expiry = Expiry::Capture(
        trove_browser_contract::unix_ms().unwrap() + if mode == 2 { 2_000 } else { 300_000 },
    );
    let http = BrowserHttp::build_with(&route, &call, expiry, true, |builder| {
        builder.dns_resolver(resolver.clone())
    })
    .unwrap();
    let first =
        url::Url::parse(&format!("http://pool-race.test:{}/first", address.port())).unwrap();
    let second = first.join("second").unwrap();
    let mut response = http.get_page(&first, &|_| Ok(())).await.unwrap();
    assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"a");
    let second_send = http.get_page(&second, &|_| Ok(()));
    let release_first = async {
        tokio::time::timeout(WAIT, entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        release.send(()).unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.unwrap() {
            bytes.extend_from_slice(&chunk);
        }
        assert_eq!(bytes, b"b");
    };
    let (second_result, ()) = tokio::join!(second_send, release_first);
    let mut second_response = second_result.unwrap();
    let mut bytes = Vec::new();
    while let Some(chunk) = second_response.chunk().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, b"cd");
    assert_eq!(resolver.calls.load(Ordering::Acquire), 2);
    assert!(
        !dropped.load(Ordering::Acquire),
        "losing dial must still be pending after checkout wins"
    );
    if mode == 1 {
        call.cancelled.cancel();
    } else if mode == 2 {
        tokio::time::sleep(expiry.remaining().unwrap() + Duration::from_millis(20)).await;
        assert_eq!(http.check().unwrap_err().code, ErrorCode::Unauthenticated);
    }
    let mut gate_peer = gate_peer;
    if mode != 0 {
        tokio::time::timeout(WAIT, &mut gate_peer)
            .await
            .unwrap()
            .unwrap();
        assert!(dropped.load(Ordering::Acquire));
    }
    // Keep the client and both completed responses alive across the barrier.
    tokio::time::timeout(WAIT, http.close())
        .await
        .unwrap()
        .unwrap();
    assert!(dropped.load(Ordering::Acquire));
    assert!(http.tasks.as_ref().unwrap().is_empty());
    if mode == 0 {
        tokio::time::timeout(WAIT, gate_peer)
            .await
            .unwrap()
            .unwrap();
    }
    tokio::time::timeout(WAIT, origin).await.unwrap().unwrap();
    assert!(http.get_page(&second, &|_| Ok(())).await.is_err());
    http.close().await.unwrap();
    if mode == 0 {
        assert!(!call.cancelled.is_cancelled());
    }
    drop((response, second_response, http));
}

#[tokio::test]
async fn checkout_win_background_dial_is_drained_on_close_cancel_and_expiry() {
    for mode in 0..3 {
        tokio::time::timeout(Duration::from_secs(10), race(mode))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn background_failure_is_retained_by_close_and_late_tasks_are_dropped() {
    use wreq_proto::rt::Executor;
    let stop = CancellationToken::new();
    let tasks = super::tasks::Tasks::new(
        &stop,
        Expiry::Capture(trove_browser_contract::unix_ms().unwrap() + 300_000),
    );
    let entered = Arc::new(Semaphore::new(0));
    let event = entered.clone();
    tasks.execute(async move {
        event.add_permits(1);
        panic!("synthetic background failure");
    });
    entered.acquire().await.unwrap().forget();
    assert_eq!(tasks.close().await.unwrap_err().code, ErrorCode::Internal);
    assert_eq!(tasks.close().await.unwrap_err().code, ErrorCode::Internal);
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = Dropped(dropped.clone());
    tasks.execute(async move {
        let _guard = guard;
        std::future::pending::<()>().await;
    });
    assert!(dropped.load(Ordering::Acquire));
    assert!(tasks.is_empty());
    assert!(!stop.is_cancelled());
}
