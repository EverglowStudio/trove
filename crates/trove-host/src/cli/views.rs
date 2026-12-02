//! Saved View startup selections over the host's existing mount and Owner.
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use trove_core::library::{
    Library,
    views::{ViewLookupRequest, ViewTarget},
};
use trove_host::{
    Error, Result, TroveHost,
    mount::{Mounted, derived},
};
use weft_mount_catalog::{CatalogStore, DerivedPhase, OccurrenceId, normalize_name};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Selection {
    pub(super) item_id: String,
    name: String,
    path: Vec<String>,
}

pub(super) fn parse(values: &[String], manages_files: bool) -> Result<Vec<Selection>> {
    let available = weft_mount_catalog::MAX_DERIVED_BOUNDARIES - usize::from(manages_files);
    if values.len() > available {
        return Err(Error::Invalid(
            "selected views exceed the mount's directory limit",
        ));
    }
    let mut ids = BTreeSet::new();
    let mut names = BTreeSet::new();
    values
        .iter()
        .map(|value| {
            let (id, name) = value
                .split_once('=')
                .ok_or(Error::Invalid("--view requires ID=NAME"))?;
            let mut components = id.split('/');
            let item_id = uuid::Uuid::parse_str(components.next().unwrap_or_default())
                .map_err(|_| Error::Invalid("--view requires a saved View Item UUID"))?
                .to_string();
            let path = components
                .map(|component| {
                    if component.is_empty()
                        || component.contains('\\')
                        || component.chars().any(char::is_control)
                    {
                        return Err(Error::Invalid("--view path requires directory components"));
                    }
                    normalize_name(component)
                        .map_err(|_| Error::Invalid("--view path requires directory components"))
                })
                .collect::<Result<Vec<_>>>()?;
            if path.len() > 256 {
                return Err(Error::Invalid("--view path exceeds directory depth"));
            }
            if name.trim().is_empty() || name.contains('\\') || name.chars().any(char::is_control) {
                return Err(Error::Invalid("--view requires a directory component"));
            }
            let name = normalize_name(name)
                .map_err(|_| Error::Invalid("--view requires a directory component"))?;
            if manages_files && name == trove_host::mount::RECENTLY_DELETED_NAME {
                return Err(Error::Invalid(
                    "--view name is reserved for recently deleted files",
                ));
            }
            if !ids.insert(item_id.clone()) {
                return Err(Error::Invalid("duplicate --view Item UUID"));
            }
            if !names.insert(name.clone()) {
                return Err(Error::Invalid("duplicate --view directory name"));
            }
            Ok(Selection {
                item_id,
                name,
                path,
            })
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
        let mut directory = plan.root.clone();
        for name in &selection.path {
            let result = library
                .saved_views()
                .lookup(
                    selection.item_id.clone(),
                    ViewLookupRequest {
                        view: plan.definition.identity.clone(),
                        directory,
                        generation: plan.generation.clone(),
                        name: name.clone(),
                    },
                )
                .await?;
            let Some(entry) = result.entry else {
                return Err(Error::Invalid("--view path does not exist"));
            };
            let ViewTarget::Directory { key } = entry.target else {
                return Err(Error::Invalid("--view path is not a directory"));
            };
            directory = key;
        }
        let encoded =
            derived::saved_plan(&plan, &directory).map_err(weft_file_host::Error::from)?;
        let boundary_id = host
            .management()
            .store
            .reserve_named_uuid(identity_key(
                b"boundary",
                mount_id,
                parent,
                &selection.item_id,
            ))
            .await?;
        if let Some(current) = generations.iter().find(|generation| {
            generation.boundary_id == boundary_id && generation.phase == DerivedPhase::Current
        }) {
            // The host restores and refreshes this exact saved boundary. Calling
            // publish again would compile the current input and create a new generation,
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
            operation_id: host
                .management()
                .store
                .reserve_named_uuid(identity_key(
                    b"publication",
                    mount_id,
                    parent,
                    &selection.item_id,
                ))
                .await?,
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

fn identity_key(domain: &[u8], mount_id: &str, parent: OccurrenceId, item_id: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"trove-daemon:saved-view:v1\0");
    for part in [domain, mount_id.as_bytes(), item_id.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(parent.0.to_be_bytes());
    digest.finalize().into()
}

#[cfg(test)]
#[path = "views/tests.rs"]
mod tests;
