//! Explicit execution grants over the original NAS services and Pair lifetimes.
use crate::host_support::{Error, Result};
use serde::Deserialize;
use std::{collections::BTreeSet, path::PathBuf, sync::Arc};
use trove_host::{
    execution_placement::{
        ExecutionPlacement,
        control::{PlacementControl, PlacementScope},
        replication::{
            RetentionAccess, RetentionReceiver, RetentionTarget,
            control::{RemoteRetentionTarget, RetentionScope},
        },
    },
    remote_remux::RemoteRemux,
};
use trove_management::{Management, placement::MAX_SAVE_NODES, rpc::Authorizer};
use weft_core::{ConnectError, items::ItemSpaceKey, service::Owner};
use weft_ingest::IngestRuntime;

/// Presence explicitly grants local UDS and LAN bearer execution in one space.
/// Pair paths are trusted startup input and deliberately have no Debug output.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub execution_node_id: String,
    pub workspace_id: String,
    pub save_targets: Vec<SaveTarget>,
    /// An explicitly trusted processing-only Pair. Its endpoint owns no NAS Items.
    pub processing_pair_file: Option<PathBuf>,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SaveTarget {
    Local {},
    Remote { node_id: String, pair_file: PathBuf },
}

impl Config {
    pub fn validate(&self, workspace_id: &str) -> Result<()> {
        let scope = self.scope();
        scope.validate()?;
        if self.workspace_id != workspace_id {
            return Err(Error::Invalid("execution and NAS peer scopes differ"));
        }
        if self.save_targets.is_empty() || self.save_targets.len() > MAX_SAVE_NODES {
            return Err(Error::Invalid("execution requires 1 to 8 save targets"));
        }
        if self
            .processing_pair_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            return Err(Error::Invalid("processing Pair requires an absolute file"));
        }
        let mut nodes = BTreeSet::new();
        let mut paths = BTreeSet::new();
        for target in &self.save_targets {
            let node = match target {
                SaveTarget::Local {} => self.execution_node_id.as_str(),
                SaveTarget::Remote { node_id, pair_file } => {
                    RetentionScope {
                        execution_node_id: self.execution_node_id.clone(),
                        target_node_id: node_id.clone(),
                        space: scope.space.clone(),
                    }
                    .validate()?;
                    if node_id == &self.execution_node_id {
                        return Err(Error::Invalid("remote save must use a distinct node"));
                    }
                    if !pair_file.is_absolute() || !paths.insert(pair_file) {
                        return Err(Error::Invalid(
                            "execution Pair paths must be absolute and distinct",
                        ));
                    }
                    node_id.as_str()
                }
            };
            if !nodes.insert(node) {
                return Err(Error::Invalid("execution save nodes must be distinct"));
            }
        }
        Ok(())
    }

    pub fn validate_owner(&self, workspace_id: &str, owner: &Owner) -> Result<()> {
        self.validate(workspace_id)?;
        if self.execution_node_id != owner.identity() {
            return Err(Error::Invalid("execution node differs from NAS Owner"));
        }
        Ok(())
    }

    fn scope(&self) -> PlacementScope {
        PlacementScope {
            execution_node_id: self.execution_node_id.clone(),
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: self.workspace_id.clone(),
            },
        }
    }

    /// Services owns each partial Pair before save or another fallible await.
    /// Saving starts the existing metadata synchronization sync; it is not a target identity probe.
    pub async fn open_pairs(
        &self,
        owner: &Arc<Owner>,
        pairs: &mut Vec<crate::pair::Pair>,
        existing: [Option<&crate::pair::Pair>; 2],
    ) -> Result<()> {
        self.validate_owner(&self.workspace_id, owner)?;
        if !pairs.is_empty() {
            return Err(Error::Invalid("execution Pairs already opened"));
        }
        for target in &self.save_targets {
            let SaveTarget::Remote { pair_file, .. } = target else {
                continue;
            };
            let path = pair_file.clone();
            let workspace = self.workspace_id.clone();
            pairs.push(
                tokio::task::spawn_blocking(move || crate::pair::Pair::read(&path, &workspace))
                    .await??,
            );
            let (pair, earlier) = pairs.split_last().expect("new execution Pair");
            if earlier
                .iter()
                .chain(existing.iter().filter_map(|pair| *pair))
                .any(|other| other.pairing_id() == pair.pairing_id())
            {
                return Err(Error::Invalid("execution Pair IDs must be distinct"));
            }
            pair.save(owner).await?;
        }
        if let Some(path) = self.processing_pair_file.clone() {
            let workspace = self.workspace_id.clone();
            let pair =
                tokio::task::spawn_blocking(move || crate::pair::Pair::read(&path, &workspace))
                    .await??;
            pairs.push(pair);
        }
        Ok(())
    }

    /// Borrow exactly the resources already held and closed by Services.
    pub fn assemble(
        &self,
        workspace_id: &str,
        management: Arc<Management>,
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        remux: Option<Arc<RemoteRemux>>,
        pairs: &[crate::pair::Pair],
    ) -> Result<Arc<ExecutionPlacement>> {
        self.validate_owner(workspace_id, &owner)?;
        let scope = self.scope();
        let mut pairs = pairs.iter();
        let mut targets: Vec<Arc<dyn RetentionTarget>> =
            Vec::with_capacity(self.save_targets.len());
        for target in &self.save_targets {
            targets.push(match target {
                SaveTarget::Local {} => Arc::new(RetentionReceiver::new(
                    management.clone(),
                    owner.clone(),
                    RetentionAccess {
                        execution_node_id: scope.execution_node_id.clone(),
                        space: scope.space.clone(),
                        reverse_pairing_id: None,
                    },
                )?),
                SaveTarget::Remote { node_id, .. } => Arc::new(RemoteRetentionTarget::new(
                    pairs
                        .next()
                        .ok_or(Error::Invalid("execution Pair missing"))?
                        .client(),
                    RetentionScope {
                        execution_node_id: scope.execution_node_id.clone(),
                        target_node_id: node_id.clone(),
                        space: scope.space.clone(),
                    },
                )?),
            });
        }
        let mut placement = ExecutionPlacement::for_nas(management, owner, ingest, remux);
        if self.processing_pair_file.is_some() {
            let peer = pairs
                .next()
                .ok_or(Error::Invalid("missing processing Pair"))?
                .client();
            placement = placement.with_processing_peer(peer);
        }
        if pairs.next().is_some() {
            return Err(Error::Invalid("unexpected execution Pair"));
        }
        // NAS provenance keeps source release closed, even with local retention.
        Ok(Arc::new(placement.with_retention_targets(targets)?))
    }

    pub fn controls(
        &self,
        placement: Arc<ExecutionPlacement>,
        lan_authorize: Authorizer,
    ) -> Result<Controls> {
        Ok(Controls {
            local: PlacementControl::new(placement.clone(), self.scope(), local_authorizer())?,
            lan: PlacementControl::new(placement, self.scope(), lan_authorize)?,
        })
    }
}

/// The same placement and scope, with separate transport authorization boundaries.
pub struct Controls {
    pub local: PlacementControl,
    pub lan: PlacementControl,
}

/// Used only by the existing platform.sock in the private NAS directory. The
/// LAN router must use the same loaded bearer as LanConfig, never this grant.
fn local_authorizer() -> Authorizer {
    Arc::new(|context| {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            Err(ConnectError::permission_denied(
                "local NAS execution endpoint",
            ))
        } else {
            Ok(())
        }
    })
}

pub fn register(
    controls: Option<Controls>,
    local: connectrpc::Router,
    lan: connectrpc::Router,
) -> (connectrpc::Router, connectrpc::Router) {
    match controls {
        Some(controls) => (controls.local.register(local), controls.lan.register(lan)),
        None => (local, lan),
    }
}
