use crate::{config, host_support::private_file};
use std::{
    fs,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
pub const WAIT: Duration = Duration::from_secs(45);
pub const TOKEN: &str = "p19-contract-private-token-0123456789abcdef";

pub fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}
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
    pub config: config::Config,
    pub path: PathBuf,
    pub cert: String,
}

pub fn input(root: &Path) -> Input {
    let database_url_file = PathBuf::from(
        std::env::var_os("TROVE_TEST_DATABASE_URL_FILE")
            .expect("centrally provisioned empty isolated PostgreSQL URL file required"),
    );
    // Validate only this dedicated test input; no default or production DSN.
    let _ = private_file::read(&database_url_file, 16 * 1024, true).unwrap();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    let tls_cert_file = root.join("certificate.pem");
    let tls_key_file = root.join("key.pem");
    let token_file = root.join("token");
    write(&tls_cert_file, cert.pem().as_bytes());
    write(&tls_key_file, signing_key.serialize_pem().as_bytes());
    write(&token_file, format!("{TOKEN}\n").as_bytes());
    fs::set_permissions(&token_file, fs::Permissions::from_mode(0o400)).unwrap();
    let volume = uuid::Uuid::now_v7();
    std::fs::write(root.join(".trove-volume-id"), volume.to_string()).unwrap();
    let path = root.join("nas-config.json");
    write(
        &path,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": space().workspace_id,
            "health_listen": "127.0.0.1:0", "volume": {"id": volume},
            "data_root": root.join("nas"), "database_url_file": database_url_file,
            "listen": "127.0.0.1:0", "tls_cert_file": tls_cert_file,
            "tls_key_file": tls_key_file, "token_file": token_file,
            "staging_bytes": 16 * 1024 * 1024, "log_filter": "info", "routes": null,
        }))
        .unwrap(),
    );
    Input {
        config: {
            let mut config = config::Config::read(&path).unwrap();
            config.volume.test_reserve = Some(1);
            config
        },
        path,
        cert: cert.pem(),
    }
}

pub fn mac(root: &Path) -> trove_host::Config {
    trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: WAIT,
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub fn registration() -> trove_management::api::PluginRegistration {
    trove_management::api::PluginRegistration {
        plugin_id: weft_file_host::LOCAL_IMPORT_PLUGIN.into(),
        artifact: std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT")
            .expect("real local-import build artifact required"),
        executable: std::env::var("WEFT_LOCAL_IMPORT_EXECUTABLE")
            .expect("centrally built real local-import executable required"),
        ..Default::default()
    }
}

pub fn space() -> weft_core::items::ItemSpaceKey {
    weft_core::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "p19-contract".into(),
    }
}

pub async fn wait_item(
    owner: &std::sync::Arc<weft_core::service::Owner>,
    item_id: &str,
) -> weft_core::items::Item {
    tokio::time::timeout(WAIT, async {
        let mut changes = owner.changes();
        loop {
            changes.borrow_and_update().as_ref().unwrap();
            match owner
                .item_get(weft_core::items::GetItem {
                    space: space(),
                    item_id: item_id.into(),
                })
                .await
            {
                Ok(item) => return item,
                Err(error) if error.code == weft_core::ErrorCode::NotFound => {}
                Err(_) => panic!("local Item query failed"),
            }
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("organization Item must arrive")
}

pub fn pair_file(root: &Path, url: &str) -> PathBuf {
    pair_file_for(root, url, &space().workspace_id)
}

pub fn pair_file_for(root: &Path, url: &str, workspace: &str) -> PathBuf {
    let path = root.join("pair.json");
    write(
        &path,
        &serde_json::to_vec(&serde_json::json!({
            "workspace_id": workspace, "pairing_id": "nas",
            "base_url": url, "trusted_cert_file": root.join("certificate.pem"),
            "token_file": root.join("token"),
        }))
        .unwrap(),
    );
    path
}
