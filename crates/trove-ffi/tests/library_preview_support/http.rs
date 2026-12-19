use super::{TOKEN, WAIT, WORKSPACE};
use std::sync::Arc;
use tokio::{net::TcpListener, task::JoinHandle};
use trove_host::TroveHost;
use weft_core::{
    CancellationToken,
    lan::{AccessConfig, LanConfig},
};

pub struct Server {
    pub origin: String,
    stop: CancellationToken,
    task: JoinHandle<std::io::Result<()>>,
}

impl Server {
    pub async fn start(host: &Arc<TroveHost>, router: connectrpc::Router) -> Self {
        // Obtain the existing FileHost's actual FileStore through its public LAN
        // attachment API. This creates no second store or CAS writer. The HTTP
        // contract uses production authenticated loopback, not a TLS assertion.
        let certificate = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let lan = LanConfig::from_pem(
            certificate.cert.pem().as_bytes(),
            certificate.signing_key.serialize_pem().as_bytes(),
            TOKEN,
        )
        .unwrap();
        let lan = host.files().with_lan_files(lan, "trove", WORKSPACE).unwrap();
        let access = AccessConfig::new(TOKEN)
            .unwrap()
            .with_workspace_files(
                lan.file_store().unwrap(),
                host.files().owner(),
                "trove",
                WORKSPACE,
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(weft_core::lan::serve_ssh_loopback_service(
            listener,
            weft_core::rpc::configured_service(router),
            stop.clone(),
            access,
        ));
        Self { origin, stop, task }
    }

    pub fn disconnect(&self) {
        self.stop.cancel();
    }

    pub async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
