//! Keep the private volume directory current even when no public Item changes.
use super::{
    Config,
    derived::{Namespace, recent},
};
use crate::{Error, Result};
use std::time::Duration;
use trove_management::Management;
use weft_file_host::{FileHost, mount::MountHost};
use weft_mount_catalog::{CatalogStore, DerivedMount, DerivedPhase, OccurrenceId};

struct Directory<'a> {
    host: &'a MountHost,
    config: &'a Config,
    catalog: CatalogStore,
    boundary: String,
}

impl Directory<'_> {
    async fn publish(&self, wanted: &recent::Revision) -> Result<()> {
        let mount = &self.config.mount_id;
        let generations = self
            .catalog
            .derived_generations(mount)
            .await
            .map_err(weft_file_host::Error::from)?;
        let current = generations
            .iter()
            .find(|row| row.boundary_id == self.boundary && row.phase == DerivedPhase::Current);
        if let Some(row) = current
            && recent::revision(&row.binding.plan).map_err(weft_file_host::Error::from)? == *wanted
        {
            return Ok(());
        }
        let parent = OccurrenceId::ROOT;
        let existing = self
            .catalog
            .applied_lookup(mount, parent, recent::NAME)
            .await
            .map_err(weft_file_host::Error::from)?;
        let expected = match (current, existing) {
            (None, None) => None,
            (Some(row), Some(entry)) if entry.canonical_item_id == row.binding.generation_id => {
                Some(entry.stamp())
            }
            _ => {
                return Err(Error::Invalid(
                    "recently deleted directory name or generation conflict",
                ));
            }
        };
        super::derived::observation::publish(
            self.host,
            uuid::Uuid::now_v7().to_string(),
            DerivedMount {
                boundary_id: self.boundary.clone(),
                parent,
                name: recent::NAME.to_owned(),
                plan: recent::plan(&self.config.workspace_id)
                    .map_err(weft_file_host::Error::from)?,
            },
            expected,
        )
        .await?;
        Ok(())
    }
}

pub(super) async fn maintain(
    files: &FileHost,
    management: &Management,
    host: &MountHost,
    config: &Config,
    namespace: &Namespace,
) -> Result<()> {
    if !namespace.manages_files() {
        return std::future::pending().await;
    }
    let key = blake3::derive_key(
        "trove:mount:recently-deleted:boundary:v1",
        config.mount_id.as_bytes(),
    );
    let directory = Directory {
        host,
        config,
        catalog: CatalogStore::new(&files.platform()),
        boundary: management.store.reserve_named_uuid(key).await?,
    };
    let mut changes = files.owner().changes();
    let mut installed = None;
    let mut failed = false;
    loop {
        changes.borrow_and_update().clone()?;
        let attempt = async {
            let (revision, interval) = namespace
                .recently_deleted_revision(&config.workspace_id)
                .await
                .map_err(weft_file_host::Error::from)?;
            if installed.as_ref() != Some(&revision) {
                directory.publish(&revision).await?;
                installed = Some(revision);
            }
            Ok::<Duration, Error>(interval)
        }
        .await;
        let delay = match attempt {
            Ok(interval) => {
                failed = false;
                interval
            }
            Err(error) => {
                if !failed {
                    tracing::warn!(target: "trove::views", category = "recently_deleted_refresh", error = super::observation::error_kind(&error));
                }
                failed = true;
                Duration::from_secs(2)
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = namespace.recent_changes.notified() => {}
            changed = changes.changed() => {
                changed.map_err(|_| Error::Invalid("library change stream closed"))?;
                tokio::time::sleep(Duration::from_millis(150).min(delay)).await;
            }
        }
    }
}
