use super::{tests::mount_args_for, *};
use crate::host_support::Error as InputError;
use std::{
    fs,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
};

fn write_private(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

const PEER_WORKSPACE: &str = "fixture-peer";
const NODE: &str = "fixture-node";
fn local_workspace() -> String {
    format!("archive:{}", "a".repeat(64))
}

fn mapping(root: &Path, local: &str, remote: &str) -> PathBuf {
    let path = root.join("read.json");
    let input = serde_json::json!({
        "local_workspace_id": local, "remote_workspace_id": remote,
        "expected_node_id": NODE, "pair_file": root.join("pair.json"),
    });
    write_private(&path, &serde_json::to_vec(&input).unwrap());
    path
}

fn pair(root: &Path, workspace: &str, url: &str) {
    let input = serde_json::json!({
        "workspace_id": workspace, "pairing_id": "nas", "base_url": url,
        "trusted_cert_file": root.join("cert.pem"), "token_file": root.join("token"),
    });
    write_private(
        &root.join("pair.json"),
        &serde_json::to_vec(&input).unwrap(),
    );
}

fn credentials(root: &Path) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])
        .unwrap()
        .cert;
    write_private(&root.join("cert.pem"), cert.pem().as_bytes());
    let token = root.join("token");
    write_private(&token, format!("{}\r\n", "x".repeat(32)).as_bytes());
    fs::set_permissions(token, fs::Permissions::from_mode(0o400)).unwrap();
}

#[tokio::test]
async fn both_mount_commands_open_the_local_library_without_contacting_the_read_peer() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let local = local_workspace();
    let offline = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    offline.set_nonblocking(true).unwrap();
    credentials(root);
    pair(
        root,
        PEER_WORKSPACE,
        &format!("https://{}", offline.local_addr().unwrap()),
    );
    let path = mapping(root, &local, PEER_WORKSPACE);
    for command in ["mount-init", "mount"] {
        let args = mount_args_for(command, &local, &[]);
        let (options, _) = args.command.mount().unwrap();
        assert!(options.remote_read().await.unwrap().is_none());
        assert!(options.config(None).remote.is_none());

        let mut args = mount_args_for(
            command,
            &local,
            &["--remote-read-config", path.to_str().unwrap()],
        );
        args.data_root = Some(root.join("absent-library"));
        let (options, _) = args.command.mount().unwrap();
        let peer = options.remote_read().await.unwrap().unwrap();
        assert!(peer.metadata_route().is_none());
        let config = options.config(Some(&peer.volume));
        assert_eq!(config.workspace_id, local);
        assert!(config.remote.is_some());
        peer.volume.close().await;

        // The first startup error must come from the local library, not the offline peer.
        assert!(
            matches!(execute(args).await, Err(DaemonError::Host(Error::Files(
            weft_file_host::Error::Io(error)
        ))) if error.kind() == std::io::ErrorKind::NotFound)
        );
        assert_eq!(
            offline.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    for command in ["init", "run"] {
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/unused",
                command,
                "--remote-read-config",
                path.to_str().unwrap()
            ])
            .is_err()
        );
    }
}

#[tokio::test]
async fn mappings_fail_before_referenced_files_network_or_library_are_opened() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let local = local_workspace();
    for (configured_local, remote, error) in [
        (
            "other",
            PEER_WORKSPACE,
            "remote read mapping does not match the local Item workspace",
        ),
        (local.as_str(), local.as_str(), "invalid remote peer scope"),
    ] {
        let path = mapping(root, configured_local, remote);
        let mut args = mount_args_for(
            "mount",
            &local,
            &["--remote-read-config", path.to_str().unwrap()],
        );
        args.data_root = Some(root.join("absent-library"));
        assert!(
            matches!(execute(args).await, Err(DaemonError::RemoteRead(InputError::Invalid(reason))) if reason == error)
        );
    }
    // Ordinary Pair still requires its exact workspace before touching the absent certificate/token.
    let path = mapping(root, &local, PEER_WORKSPACE);
    assert!(matches!(
        remote_read::read(&path, &local, true),
        Err(InputError::Invalid(
            "metadata synchronization requires the mount and NAS to use the same Item workspace"
        ))
    ));
    pair(root, "wrong-peer-workspace", "https://localhost");
    assert!(matches!(
        remote_read::read(&path, &local, false),
        Err(InputError::Invalid(
            "pair and mount must use the same explicit workspace"
        ))
    ));
}

#[test]
fn insecure_or_incomplete_credentials_cannot_open_a_client() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let local = local_workspace();
    let path = mapping(root, &local, PEER_WORKSPACE);
    credentials(root);
    pair(root, PEER_WORKSPACE, "http://localhost");
    assert!(remote_read::read(&path, &local, false).is_err());
    pair(root, PEER_WORKSPACE, "https://localhost");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(remote_read::read(&path, &local, false).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::set_permissions(root.join("token"), fs::Permissions::from_mode(0o644)).unwrap();
    assert!(remote_read::read(&path, &local, false).is_err());
    fs::set_permissions(root.join("token"), fs::Permissions::from_mode(0o400)).unwrap();
    fs::write(root.join("cert.pem"), []).unwrap();
    assert!(matches!(
        remote_read::read(&path, &local, false),
        Err(InputError::Invalid(
            "an explicit trusted certificate is required"
        ))
    ));
}

#[tokio::test]
async fn a_managed_volume_requires_the_synchronized_workspace_and_a_distinct_private_capability() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    credentials(root);
    pair(root, PEER_WORKSPACE, "https://localhost");
    let path = mapping(root, PEER_WORKSPACE, PEER_WORKSPACE);
    let token = root.join("management-token");
    let mut config: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    config["management_token_file"] = serde_json::json!(&token);
    write_private(&path, &serde_json::to_vec(&config).unwrap());
    write_private(&token, "x".repeat(32).as_bytes());
    assert!(remote_read::read(&path, PEER_WORKSPACE, true).is_err());
    write_private(&token, "y".repeat(32).as_bytes());
    assert!(remote_read::read(&path, PEER_WORKSPACE, false).is_err());
    let peer = remote_read::read(&path, PEER_WORKSPACE, true).unwrap();
    assert!(peer.metadata_route().is_some());
    peer.volume.close().await;
    fs::set_permissions(&token, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(remote_read::read(&path, PEER_WORKSPACE, true).is_err());
}

#[tokio::test]
async fn invalid_json_or_missing_credentials_fail_before_opening_the_library() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let local = local_workspace();
    let endpoint = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    endpoint.set_nonblocking(true).unwrap();
    let path = mapping(root, &local, PEER_WORKSPACE);
    let valid_mapping = fs::read(&path).unwrap();
    let check = async || {
        let mut args = mount_args_for(
            "mount-init",
            &local,
            &["--remote-read-config", path.to_str().unwrap()],
        );
        args.data_root = Some(root.join("absent-library"));
        let Err(DaemonError::RemoteRead(error)) = execute(args).await else {
            panic!("invalid read configuration reached host startup");
        };
        assert!(!root.join("absent-library").exists());
        error
    };
    for invalid in [b"{".as_slice(), b"{}"] {
        write_private(&path, invalid);
        assert!(matches!(
            check().await,
            InputError::Invalid("invalid role configuration JSON")
        ));
    }
    write_private(&path, &valid_mapping);
    pair(
        root,
        PEER_WORKSPACE,
        &format!("https://{}", endpoint.local_addr().unwrap()),
    );
    let pair_path = root.join("pair.json");
    let valid_pair = fs::read(&pair_path).unwrap();
    for field in ["trusted_cert_file", "token_file"] {
        let mut incomplete: serde_json::Value = serde_json::from_slice(&valid_pair).unwrap();
        incomplete.as_object_mut().unwrap().remove(field).unwrap();
        write_private(&pair_path, &serde_json::to_vec(&incomplete).unwrap());
        assert!(matches!(
            check().await,
            InputError::Invalid("invalid role configuration JSON")
        ));
    }
    write_private(&pair_path, &valid_pair);
    // Both records are now complete and valid. The credential files are still required.
    assert!(matches!(
        check().await,
        InputError::Io {
            kind: std::io::ErrorKind::NotFound,
            ..
        }
    ));
    credentials(root);
    fs::remove_file(root.join("token")).unwrap();
    assert!(matches!(
        check().await,
        InputError::Io {
            kind: std::io::ErrorKind::NotFound,
            ..
        }
    ));
    write_private(&root.join("token"), b"");
    assert!(matches!(
        check().await,
        InputError::Invalid("invalid HTTPS peer identity, origin or credentials")
    ));
    write_private(&root.join("token"), "x".repeat(32).as_bytes());
    write_private(&root.join("cert.pem"), b"invalid nonempty certificate");
    assert!(matches!(
        check().await,
        InputError::Invalid("invalid HTTPS peer identity, origin or credentials")
    ));
    assert_eq!(
        endpoint.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}
