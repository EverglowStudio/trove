//! Forward unary RPCs to the authenticated NAS. A selected successful Deliver
//! sends genuine response headers and one body byte, then closes TLS.
use super::{Tls, WAIT, listen};
use bytes::Bytes;
use connectrpc::client::{ClientTransport, full_body};
use http_body_util::BodyExt;
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::mpsc,
    task::{JoinHandle, JoinSet},
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};
use weft_core::transport::Transport;

pub enum Event {
    Claim,
    Delivery {
        request: Bytes,
        reply: Bytes,
        cut: bool,
    },
}
pub struct AckProxy {
    pub port: u16,
    pub cuts: Arc<AtomicUsize>,
    events: mpsc::UnboundedReceiver<Event>,
    task: JoinHandle<()>,
}
impl AckProxy {
    pub async fn start(tls: &Tls, nas: u16) -> Self {
        #[allow(deprecated)]
        let crypto_provider = rustls::crypto::ring::default_provider();
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(crypto_provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_slice(tls.cert.as_bytes()).unwrap()],
                PrivateKeyDer::from_pem_slice(tls.key.as_bytes()).unwrap(),
            )
            .unwrap();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let accept = TlsAcceptor::from(Arc::new(config));
        let listener = listen().await;
        let port = listener.local_addr().unwrap().port();
        let upstream = tls.client(nas).connection().unwrap().0;
        let (tx, events) = mpsc::unbounded_channel();
        let cuts = Arc::new(AtomicUsize::new(0));
        let remaining = cuts.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        connections.spawn(forward(socket, accept.clone(), upstream.clone(), nas, tx.clone(), remaining.clone()));
                    }
                    Some(done) = connections.join_next() => done.unwrap().unwrap(),
                }
            }
        });
        Self {
            port,
            cuts,
            events,
            task,
        }
    }
    pub async fn event(&mut self) -> Event {
        tokio::time::timeout(WAIT, self.events.recv())
            .await
            .expect("worker acknowledgement event")
            .unwrap()
    }
    pub async fn delivery(&mut self) -> (Bytes, Bytes, bool) {
        loop {
            if let Event::Delivery {
                request,
                reply,
                cut,
            } = self.event().await
            {
                return (request, reply, cut);
            }
        }
    }
}
impl Drop for AckProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn forward(
    socket: TcpStream,
    accept: TlsAcceptor,
    upstream: Transport,
    nas: u16,
    events: mpsc::UnboundedSender<Event>,
    cuts: Arc<AtomicUsize>,
) -> io::Result<()> {
    let mut stream = BufReader::new(accept.accept(socket).await?);
    let mut line = String::new();
    if stream.read_line(&mut line).await? == 0 {
        return Ok(());
    }
    let path = line.split_ascii_whitespace().nth(1).unwrap().to_owned();
    let mut req = http::Request::post(format!("https://localhost:{nas}{path}"));
    let mut length = 0;
    loop {
        line.clear();
        stream.read_line(&mut line).await?;
        if line.trim_end().is_empty() {
            break;
        }
        let (name, value) = line.trim_end().split_once(':').unwrap();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.trim().parse().unwrap(),
            "host" | "connection" => {}
            _ => req = req.header(name, value.trim()),
        }
    }
    assert!(length <= weft_core::items::MAX_ITEM_MESSAGE);
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    let request = Bytes::from(body);
    let response = upstream
        .send(req.body(full_body(request.clone())).unwrap())
        .await
        .map_err(io::Error::other)?;
    let (parts, body) = response.into_parts();
    let reply = body.collect().await.map_err(io::Error::other)?.to_bytes();
    let cut = path.ends_with("/Deliver")
        && parts.status.is_success()
        && cuts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok();
    let mut headers = format!(
        "HTTP/1.1 {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        parts.status,
        reply.len()
    );
    for (name, value) in &parts.headers {
        if !matches!(
            name.as_str(),
            "content-length" | "transfer-encoding" | "connection"
        ) {
            headers.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
        }
    }
    headers.push_str("\r\n");
    stream.write_all(headers.as_bytes()).await?;
    stream
        .write_all(if cut { &reply[..1] } else { &reply })
        .await?;
    stream.flush().await?;
    if path.ends_with("/Deliver") && parts.status.is_success() {
        let _ = events.send(Event::Delivery {
            request,
            reply,
            cut,
        });
    } else if path.ends_with("/Claim") {
        let _ = events.send(Event::Claim);
    }
    stream.shutdown().await
}
