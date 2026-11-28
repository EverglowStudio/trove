use super::{SCOPE, Tls, WAIT, WORKER, listen};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use trove_host::subscription_pull::PullClient;
use weft_core::service::Owner;
use weft_ingest::jobs::{FileDelivery, JobLeaseProof, JobStore, PublicationReceipt};

/// Cut a real TLS connection after PostgreSQL commits and before its ACK reaches the Mac.
pub async fn interrupt_delivery(
    tls: &Tls,
    nas: &Arc<Owner>,
    port: u16,
    jobs: &JobStore,
    proof: &JobLeaseProof,
    delivery: &FileDelivery,
) -> PublicationReceipt {
    let proxy = listen().await;
    let client = PullClient::new(
        tls.client(proxy.local_addr().unwrap().port()),
        SCOPE.into(),
        nas.identity().into(),
        WORKER,
    )
    .unwrap();
    let discard = Arc::new(AtomicBool::new(false));
    let switched = discard.clone();
    let relay = tokio::spawn(async move {
        let (client, _) = proxy.accept().await?;
        let upstream = TcpStream::connect(("127.0.0.1", port)).await?;
        let (mut request, mut output) = client.into_split();
        let (mut response, mut input) = upstream.into_split();
        let forward = async {
            let mut buf = [0u8; 8192];
            loop {
                let n = response.read(&mut buf).await?;
                if n == 0 {
                    return Ok::<_, io::Error>(());
                }
                if !switched.load(Ordering::Acquire) {
                    output.write_all(&buf[..n]).await?;
                }
            }
        };
        tokio::try_join!(tokio::io::copy(&mut request, &mut input), forward)
    });

    // Complete the TLS handshake on this connection before suppressing replies.
    client.heartbeat(proof).await.unwrap();
    discard.store(true, Ordering::Release);
    let mut changes = nas.changes();
    let send = client.deliver(proof, delivery);
    tokio::pin!(send);
    let committed = async {
        loop {
            changes.borrow_and_update().as_ref().unwrap();
            if let Some(receipt) = jobs
                .target(&proof.key, &delivery.target_key)
                .await
                .unwrap()
                .publication
            {
                return receipt;
            }
            changes.changed().await.unwrap();
        }
    };
    let receipt = tokio::time::timeout(WAIT, async {
        tokio::select! {
            _ = &mut send => panic!("delivery ACK crossed the interrupted connection"),
            receipt = committed => receipt,
        }
    })
    .await
    .expect("delivery must commit without its ACK");
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
    assert!(tokio::time::timeout(WAIT, send).await.unwrap().is_err());
    receipt
}
