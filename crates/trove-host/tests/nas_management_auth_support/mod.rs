//! Synthetic inputs for the exact NAS modules; no alternate service or authorizer.
use crate::{config::Config, runtime::NasHost, transport::MANAGEMENT_HEADER};
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path, time::Duration};
use trove_management::api::{self, ManagementServiceClient};
use weft_core::{client::Client, items::ItemSpaceKey, transport::Transport};

pub const LIBRARY_TOKEN: &str = "nas-library-contract-only-0123456789abcdef";
pub const MANAGEMENT_TOKEN: &str = "nas-management-contract-only-0123456789abcdef";
pub const WRONG_TOKEN: &str = "nas-incorrect-contract-only-0123456789abcdef";
pub const WAIT: Duration = Duration::from_secs(45);
pub const WORKSPACE: &str = "nas-management-auth";

pub fn write(path: &Path, bytes: &[u8]) {
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.write_all(bytes).unwrap();
}

pub struct Input {
    pub root: tempfile::TempDir,
    pub config: Config,
    pub cert: String,
}

impl Input {
    pub fn new() -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        write(&root.path().join("cert"), cert.pem().as_bytes());
        write(
            &root.path().join("key"),
            signing_key.serialize_pem().as_bytes(),
        );
        write(
            &root.path().join("library-token"),
            format!("{LIBRARY_TOKEN}\n").as_bytes(),
        );
        write(
            &root.path().join("management-token"),
            format!("{MANAGEMENT_TOKEN}\r\n").as_bytes(),
        );
        let volume = uuid::Uuid::now_v7();
        std::fs::write(root.path().join(".trove-volume-id"), volume.to_string()).unwrap();
        let path = root.path().join("config.json");
        // Omission means the optional capability is disabled, with no secret read.
        write(
            &path,
            &serde_json::to_vec(&serde_json::json!({
                "workspace_id": WORKSPACE,
                "health_listen": "127.0.0.1:0", "volume": {"id": volume},
                "data_root": root.path().join("nas"),
                "database_url_file": root.path().join("unused-database-url"),
                "listen": "127.0.0.1:0",
                "tls_cert_file": root.path().join("cert"),
                "tls_key_file": root.path().join("key"),
                "token_file": root.path().join("library-token"),
                "staging_bytes": 1048576,
                "log_filter": "info"
            }))
            .unwrap(),
        );
        Self {
            config: {
                let mut config = Config::read(&path).unwrap();
                config.volume.test_reserve = Some(1);
                config
            },
            cert: cert.pem(),
            root,
        }
    }

    pub fn enable(&mut self) {
        self.config.management_token_file = Some(self.root.path().join("management-token"));
    }

    pub fn client(&self, nas: &NasHost, bearer: &str) -> Client {
        Client::peer(
            &format!("https://{}", nas.endpoints().unwrap().listen),
            &self.cert,
            bearer,
        )
        .unwrap()
    }
}

pub fn rpc(client: &Client, proofs: &[&str]) -> ManagementServiceClient<Transport> {
    let (transport, mut config) = client.connection().unwrap();
    for proof in proofs {
        let mut value = http::HeaderValue::from_str(proof).unwrap();
        value.set_sensitive(true);
        config = config.with_default_header(MANAGEMENT_HEADER, value);
    }
    ManagementServiceClient::new(transport, config.with_default_timeout(WAIT))
}

pub fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: WORKSPACE.into(),
    }
}

pub fn mutation() -> api::Mutation {
    api::Mutation {
        command_id: uuid::Uuid::now_v7().to_string(),
        record: Some(api::Record {
            value: Some(api::record::Value::Account(
                api::Account {
                    id: uuid::Uuid::now_v7().to_string(),
                    provider: "fixture".into(),
                    remote_id: "management-auth-contract".into(),
                    label: "Management authorization contract".into(),
                    enabled: true,
                    ..Default::default()
                }
                .into(),
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

pub async fn close(nas: &NasHost) {
    let endpoints = nas.endpoints().unwrap();
    tokio::time::timeout(WAIT, nas.close())
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::net::TcpStream::connect(endpoints.listen)
            .await
            .is_err()
    );
    assert!(
        tokio::net::UnixStream::connect(endpoints.management_socket)
            .await
            .is_err()
    );
    assert!(
        tokio::net::UnixStream::connect(endpoints.platform_socket)
            .await
            .is_err()
    );
}
