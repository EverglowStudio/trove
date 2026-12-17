//! Consult only the replica explicitly paired with this native installation.
//! No platform addresses, credentials, library records or file paths cross the port.
use super::*;
use serde::Deserialize;
use std::{
    fs::OpenOptions,
    io::Read,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
};
use trove_core::library::catalog::import_status::{ImportProbe, lookup};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    extension_origin: String,
    local_node_id: String,
    remote_node_ids: Vec<String>,
    socket: String,
    workspace_id: String,
}

impl Binding {
    fn load(config: &Config) -> Option<Self> {
        let path = config.directory.with_extension("catalog.json");
        let input = OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
            .open(path)
            .ok()?;
        let meta = input.metadata().ok()?;
        if !meta.is_file()
            || meta.uid() != nix::unistd::geteuid().as_raw()
            || meta.nlink() != 1
            || meta.mode() & 0o077 != 0
        {
            return None;
        }
        let mut buf = Vec::new();
        input
            .take(MAX_CONTROL_BYTES as u64 + 1)
            .read_to_end(&mut buf)
            .ok()?;
        if buf.len() > MAX_CONTROL_BYTES {
            return None;
        }
        let bound: Self = serde_json::from_slice(&buf).ok()?;
        if bound.extension_origin != config.extension_origin
            || !Path::new(&bound.socket).is_absolute()
            || bound.workspace_id.is_empty()
            || bound.remote_node_ids.len() > 32
        {
            return None;
        }
        Some(bound)
    }

    fn allows(&self, state: &BridgeStateSnapshot, target: &str) -> bool {
        state.host_connected
            && state
                .nodes
                .iter()
                .any(|n| n.kind == BridgeNodeKind::Local && n.node_id == self.local_node_id)
            && state.nodes.iter().any(|n| {
                n.online
                    && n.node_id == target
                    && n.scheduled_workspace_id
                        .as_ref()
                        .is_none_or(|id| id == &self.workspace_id)
                    && match n.kind {
                        BridgeNodeKind::Local => target == self.local_node_id,
                        BridgeNodeKind::Remote => {
                            self.remote_node_ids.iter().any(|id| id == target)
                        }
                    }
            })
    }
}

pub(in crate::native::host) struct Completed {
    owner: Uuid,
    target: String,
    id: String,
    result: Option<BridgeResult>,
}

impl BridgeHub {
    pub(in crate::native::host) fn bind_catalog(&mut self, config: &Config) {
        self.binding = Binding::load(config);
    }

    fn replica(&self, target: &str) -> Option<(Uuid, &Binding)> {
        let (owner, frame) = self.active_state.as_ref()?;
        let binding = self.binding.as_ref()?;
        if self.controller.is_none()
            || frame.expires_at_ms <= wire::now().ok()?
            || !binding.allows(&frame.state, target)
        {
            return None;
        }
        let socket = std::fs::symlink_metadata(&binding.socket).ok()?;
        (socket.file_type().is_socket()
            && socket.uid() == nix::unistd::geteuid().as_raw()
            && socket.mode() & 0o077 == 0)
            .then_some((*owner, binding))
    }

    pub(super) fn read_imports(
        &mut self,
        id: &str,
        target: &str,
        provider: &str,
        probes: &[ImportProbe],
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        let Some((owner, bound)) = self.replica(target).filter(|_| self.reads.len() < 2) else {
            return self.send_response(
                outgoing,
                BridgeResponseFrame::error(id, BridgeErrorCode::HostUnavailable, None),
            );
        };
        let (socket, workspace) = (bound.socket.clone(), bound.workspace_id.clone());
        let (id, target, provider, probes) = (
            id.to_owned(),
            target.to_owned(),
            provider.to_owned(),
            probes.to_vec(),
        );
        self.reading.insert(id.clone());
        self.reads.spawn(async move {
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                lookup(&socket, &workspace, &provider, &probes),
            )
            .await
            .ok()
            .and_then(Result::ok)
            .map(|matches| BridgeResult::ImportStatus { matches });
            Completed {
                owner,
                target,
                id,
                result,
            }
        });
        Ok(())
    }

    pub(in crate::native::host) fn finish_read(
        &mut self,
        done: Completed,
        outgoing: &mpsc::Sender<Outgoing>,
    ) -> Result<(), Error> {
        self.reading.remove(&done.id);
        let result = done
            .result
            .filter(|_| {
                self.replica(&done.target)
                    .is_some_and(|(owner, _)| owner == done.owner)
            })
            .unwrap_or(BridgeResult::Error {
                code: BridgeErrorCode::HostUnavailable,
                block_reason: None,
            });
        self.send_response(
            outgoing,
            BridgeResponseFrame {
                version: 1,
                kind: BridgeResponseKind::BridgeResponse,
                request_id: done.id,
                result,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    #[test]
    fn local_binding_is_private_and_scoped_to_the_installation() {
        let config = Config {
            directory: std::env::temp_dir().join(Uuid::now_v7().to_string()),
            extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/".into(),
        };
        let path = config.directory.with_extension("catalog.json");
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        write!(
            f,
            "{}",
            serde_json::json!({
                "workspace_id":"ws-main","extension_origin":config.extension_origin,
                "socket":"/tmp/example/platform.sock","local_node_id":"mac-local",
                "remote_node_ids":["nas-remote-1"]
            })
        )
        .unwrap();
        assert!(Binding::load(&config).is_some());
        let mut other = config.clone();
        other.extension_origin = "chrome-extension://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb/".into();
        assert!(Binding::load(&other).is_none());
        f.set_permissions(std::fs::Permissions::from_mode(0o644))
            .unwrap();
        assert!(Binding::load(&config).is_none());
        std::fs::remove_file(path).unwrap();
    }
}
