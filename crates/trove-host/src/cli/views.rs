//! Saved View startup selections over the host's existing mount and Owner.
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use trove_core::library::Library;
use trove_host::{
    Error, Result, TroveHost,
    mount::{Mounted, derived},
};
use weft_mount_catalog::{CatalogStore, DerivedPhase, OccurrenceId, normalize_name};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Selection {
    item_id: String,
    name: String,
}

pub(super) fn parse(values: &[String]) -> Result<Vec<Selection>> {
    // The shared catalog admits at most 32 derived boundaries per mount.
    if values.len() > 32 {
        return Err(Error::Invalid("at most 32 --view selections are supported"));
    }
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    values
        .iter()
        .map(|value| {
            let (id, name) = value
                .split_once('=')
                .ok_or(Error::Invalid("--view requires ID=NAME"))?;
            let item_id = uuid::Uuid::parse_str(id)
                .map_err(|_| Error::Invalid("--view requires a saved View Item UUID"))?
                .to_string();
            if name.trim().is_empty() || name.contains('\\') || name.chars().any(char::is_control) {
                return Err(Error::Invalid("--view requires a directory component"));
            }
            let name = normalize_name(name)
                .map_err(|_| Error::Invalid("--view requires a directory component"))?;
            if !ids.insert(item_id.clone()) {
                return Err(Error::Invalid("duplicate --view Item UUID"));
            }
            if !names.insert(name.clone()) {
                return Err(Error::Invalid("duplicate --view directory name"));
            }
            Ok(Selection { item_id, name })
        })
        .collect()
}

pub(super) async fn publish(
    host: &TroveHost,
    mounted: &Mounted,
    workspace_id: &str,
    selections: &[Selection],
) -> Result<()> {
    if selections.is_empty() {
        return Ok(());
    }
    let files = host.files();
    let library = Library::local(files.owner(), workspace_id);
    let catalog = CatalogStore::open(&files.platform())
        .await
        .map_err(weft_file_host::Error::from)?;
    let mount_id = &mounted.info.session.mount_id;
    let parent = OccurrenceId(mounted.info.root.entry.occurrence_id);
    let generations = catalog
        .derived_generations(mount_id)
        .await
        .map_err(weft_file_host::Error::from)?;
    for selection in selections {
        let plan = library
            .saved_views()
            .open(selection.item_id.clone())
            .await?;
        let directory = plan.root.clone();
        let encoded =
            derived::saved_plan(&plan, &directory).map_err(weft_file_host::Error::from)?;
        let boundary_id = identity(b"boundary", mount_id, parent, &selection.item_id);
        if let Some(current) = generations.iter().find(|generation| {
            generation.boundary_id == boundary_id && generation.phase == DerivedPhase::Current
        }) {
            // The host restores and refreshes this exact saved boundary. Calling
            // publish again would acquire a new retained input and new generation,
            // even with an unchanged operation UUID. Read versions may advance;
            // the immutable program and directory identity must still match.
            if current.parent != parent
                || current.name != selection.name
                || current.binding.plan.format != encoded.format
                || current.binding.plan.digest != encoded.digest
                || current.binding.plan.root != encoded.root
            {
                return Err(Error::Invalid(
                    "--view differs from its existing mount boundary",
                ));
            }
            continue;
        }
        if generations
            .iter()
            .any(|generation| generation.boundary_id == boundary_id)
        {
            return Err(Error::Invalid("saved View publication is not settled"));
        }
        host.publish_view(derived::Publication {
            operation_id: identity(b"publication", mount_id, parent, &selection.item_id),
            boundary_id,
            parent,
            name: selection.name.clone(),
            plan,
            directory,
            expected: None,
        })
        .await?;
    }
    Ok(())
}

fn identity(domain: &[u8], mount_id: &str, parent: OccurrenceId, item_id: &str) -> String {
    let mut digest = Sha256::new();
    digest.update(b"trove-daemon:saved-view:v1\0");
    for part in [domain, mount_id.as_bytes(), item_id.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(parent.0.to_be_bytes());
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest.finalize()[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

#[cfg(test)]
#[path = "views/tests.rs"]
mod tests;
