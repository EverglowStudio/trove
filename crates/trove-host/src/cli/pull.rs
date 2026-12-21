use crate::host_support::{peer, private_file};
use serde::Deserialize;
use std::sync::Arc;
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    path::{Path, PathBuf},
};
use trove_host::{
    Error, TroveHost,
    subscription_pull::{PullClient, Worker},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// Assignment workspace and worker token on the NAS.
    workspace: String,
    expected_mac_id: String,
    expected_nas_id: String,
    nas_peer: PathBuf,
    worker_token: PathBuf,
    listen: SocketAddr,
    certificate: PathBuf,
    key: PathBuf,
    mac_token: PathBuf,
    /// Owner-approved subscription sources for the local filesystem.
    #[serde(default)]
    local_roots: BTreeMap<String, PathBuf>,
}
impl Config {
    fn open(
        &self,
        owner: &str,
    ) -> Result<(PullClient, weft_core::lan::LanConfig), crate::host_support::Error> {
        if self.expected_mac_id != owner || self.expected_nas_id == owner {
            return Err(crate::host_support::Error::Invalid(
                "subscription worker identity mismatch",
            ));
        }
        let cert = private_file::read(&self.certificate, 64 * 1024, false)?;
        let key = private_file::read(&self.key, 64 * 1024, true)?;
        let token = private_file::text(&self.mac_token, 514, true)?;
        let tls = weft_core::lan::LanConfig::from_pem(&cert, &key, &token)?;
        let pair = peer::read(&self.nas_peer, &self.workspace)?;
        let worker = private_file::text(&self.worker_token, 514, true)?;
        let client = PullClient::new(
            peer::client(&pair)?,
            self.workspace.clone(),
            self.expected_nas_id.clone(),
            &worker,
        )?;
        Ok((client, tls))
    }
}

pub(super) async fn serve(
    config: &Path,
    host: &Arc<TroveHost>,
    signals: &mut weft_host::Signals,
    staging_bytes: u64,
    status: serde_json::Value,
    serving: impl Future<Output = trove_host::Result<()>>,
) -> trove_host::Result<()> {
    let result = (|| {
        let config: Config = private_file::json(config)?;
        let (client, tls) = config.open(host.files().owner().identity())?;
        let worker = Worker::new(
            host.management().clone(),
            host.files().owner(),
            client,
            config.local_roots,
            staging_bytes,
        )?;
        Ok::<_, crate::host_support::Error>((worker, tls, config.listen))
    })()
    .map_err(|_| Error::Invalid("invalid subscription worker configuration"))?;
    let (worker, tls, listen) = result;
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|e| Error::Io(Arc::new(e)))?;
    weft_host::announce(status).map_err(Error::from)?;
    let stop = tokio_util::sync::CancellationToken::new();
    let running = worker.run(listener, tls, stop.clone());
    tokio::pin!(running);
    let result = tokio::select! {
        result = &mut running => return result.map_err(Error::from),
        result = serving => result,
        _ = signals.wait() => Ok(()),
    };
    stop.cancel();
    Error::combine(result, running.await.map_err(Error::from))
}
