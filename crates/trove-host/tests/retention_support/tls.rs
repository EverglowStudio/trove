//! Test-only TLS/Bearer transport for the real Owner/Peer and gated FileStore.
//! Production LAN reserves FileService dispatch and must not be overridden.
use super::TOKEN;
use bytes::Bytes;
use connectrpc::ConnectRpcBody;
use http::{Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{body::Incoming, service::Service};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{io, sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_rustls::{TlsAcceptor, rustls};
use weft_core::CancellationToken;

pub(super) fn acceptor(cert: &rcgen::Certificate, key: &rcgen::KeyPair) -> TlsAcceptor {
    #[allow(deprecated)]
    let crypto_provider = rustls::crypto::ring::default_provider();
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(crypto_provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    TlsAcceptor::from(Arc::new(tls))
}

pub(super) async fn serve(
    listener: TcpListener,
    service: weft_core::rpc::Service,
    stop: CancellationToken,
    tls: TlsAcceptor,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let mut failure = None;
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(joined) = connections.join_next() => {
                if let Err(error) = joined {
                    failure.get_or_insert_with(|| io::Error::other(error));
                }
            }
            accepted = listener.accept() => {
                let (socket, _) = match accepted {
                    Ok(value) => value,
                    Err(error) => break Err(error),
                };
                let (service, tls, cancelled) = (service.clone(), tls.clone(), stop.clone());
                connections.spawn(async move {
                    // Keep the production LAN handshake and connection-drain budgets.
                    let stream = tokio::select! {
                        biased;
                        _ = cancelled.cancelled() => return,
                        handshake = tokio::time::timeout(Duration::from_secs(10), tls.accept(socket)) => {
                            match handshake { Ok(Ok(stream)) => stream, _ => return }
                        }
                    };
                    let rpc = TowerToHyperService::new(service);
                    let authenticated = hyper::service::service_fn(move |request: Request<Incoming>| {
                        let rpc = rpc.clone();
                        async move {
                            if !authorized(request.headers()) {
                                return Ok(reject(StatusCode::UNAUTHORIZED));
                            }
                            if request.headers().contains_key("x-weft-remote")
                                || request.headers().contains_key("x-weft-pair")
                                || request.uri().path().rsplit('/').next().is_some_and(|method| {
                                    method.eq_ignore_ascii_case("PrivateClientSetConfig")
                                })
                            {
                                return Ok(reject(StatusCode::FORBIDDEN));
                            }
                            rpc.call(request).await
                        }
                    });
                    let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                    let connection = builder.serve_connection(TokioIo::new(stream), authenticated);
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => {},
                        _ = cancelled.cancelled() => {
                            connection.as_mut().graceful_shutdown();
                            let _ = connection.await;
                        }
                    }
                });
            }
        }
    };
    drop(listener);
    stop.cancel();
    if tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(joined) = connections.join_next().await {
            if let Err(error) = joined {
                failure.get_or_insert_with(|| io::Error::other(error));
            }
        }
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while let Some(joined) = connections.join_next().await {
            if let Err(error) = joined
                && !error.is_cancelled()
            {
                failure.get_or_insert_with(|| io::Error::other(error));
            }
        }
    }
    result?;
    failure.map_or(Ok(()), Err)
}

fn authorized(headers: &http::HeaderMap) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let first = values.next();
    values.next().is_none()
        && first.is_some_and(|value| value.as_bytes() == format!("Bearer {TOKEN}").as_bytes())
}

fn reject(status: StatusCode) -> Response<ConnectRpcBody> {
    let body: &'static [u8] = if status == StatusCode::UNAUTHORIZED {
        br#"{"code":"unauthenticated","message":"fixture authorization required"}"#
    } else {
        br#"{"code":"permission_denied","message":"fixture forbids proxy and private configuration"}"#
    };
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json");
    if status == StatusCode::UNAUTHORIZED {
        response = response.header(header::WWW_AUTHENTICATE, "Bearer");
    }
    response
        .body(ConnectRpcBody::Full(Full::new(Bytes::from_static(body))))
        .unwrap()
}
