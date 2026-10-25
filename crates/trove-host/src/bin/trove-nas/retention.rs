//! Explicit fixed-scope retention on the original NAS Owner and LAN bearer.
use crate::host_support::{Error, Result};
use serde::Deserialize;
use std::{path::PathBuf, sync::Arc};
use subtle::ConstantTimeEq;
use trove_host::execution_placement::replication::{
    RetentionAccess, RetentionReceiver,
    control::{RetentionControl, RetentionScope},
};
use trove_management::{Management, rpc::Authorizer};
use weft_core::{ConnectError, items::ItemSpaceKey, service::Owner};

/// This opt-in grants the NAS LAN bearer control over only this source and space.
/// Paths and credentials deliberately have no Debug representation.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub execution_node_id: String,
    pub source_pair_file: PathBuf,
}

impl Config {
    pub fn validate(&self, workspace_id: &str) -> Result<()> {
        // Before opening PG there is no target identity. Reuse the typed scope
        // validator for both component shapes; the actual target is checked below.
        self.scope(workspace_id, &self.execution_node_id)
            .validate()?;
        if !self.source_pair_file.is_absolute() {
            return Err(Error::Invalid("retention Pair path must be absolute"));
        }
        Ok(())
    }

    pub fn validate_target(&self, workspace_id: &str, target_node_id: &str) -> Result<()> {
        self.validate(workspace_id)?;
        self.scope(workspace_id, target_node_id).validate()?;
        if self.execution_node_id == target_node_id {
            return Err(Error::Invalid(
                "NAS retention requires a distinct source node",
            ));
        }
        Ok(())
    }

    fn scope(&self, workspace_id: &str, target_node_id: &str) -> RetentionScope {
        RetentionScope {
            execution_node_id: self.execution_node_id.clone(),
            target_node_id: target_node_id.into(),
            space: ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: workspace_id.into(),
            },
        }
    }

    pub fn control(
        &self,
        workspace_id: &str,
        management: Arc<Management>,
        owner: Arc<Owner>,
        pair: &crate::pair::Pair,
        authorize: Authorizer,
    ) -> Result<RetentionControl> {
        self.validate_target(workspace_id, owner.identity())?;
        let access = RetentionAccess {
            execution_node_id: self.execution_node_id.clone(),
            space: self.scope(workspace_id, owner.identity()).space,
            reverse_pairing_id: Some(pair.pairing_id().to_owned()),
        };
        let receiver = RetentionReceiver::new(management, owner, access.clone())?;
        Ok(RetentionControl::new(receiver, access, authorize)?)
    }
}

/// Called only after LanConfig validated this same private token read. Do not
/// reopen the file: rotation must not split transport and control authorization.
pub(super) fn authorizer(token: &str) -> Authorizer {
    let token = token
        .strip_suffix("\r\n")
        .or_else(|| token.strip_suffix('\n'))
        .unwrap_or(token)
        .to_owned();
    Arc::new(move |context| {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "retention control cannot be forwarded",
            ));
        }
        let denied = || ConnectError::unauthenticated("NAS retention bearer required");
        let mut values = context.headers().get_all("authorization").iter();
        let value = values.next().ok_or_else(denied)?;
        if values.next().is_some() {
            return Err(denied());
        }
        let (scheme, supplied) = value
            .to_str()
            .ok()
            .and_then(|value| value.split_once(' '))
            .ok_or_else(denied)?;
        if !scheme.eq_ignore_ascii_case("Bearer")
            || !bool::from(supplied.as_bytes().ct_eq(token.as_bytes()))
        {
            return Err(denied());
        }
        Ok(())
    })
}
