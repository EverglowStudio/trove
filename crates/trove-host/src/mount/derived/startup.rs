//! Resume an immutable startup candidate without entering the global refresh queue.
use super::*;
use weft_mount_catalog::{
    CatalogStore, DerivedGeneration, DerivedPhase, EntryKind, GenerationPublicationPhase,
    GenerationSwitch,
};

fn matches_boundary(row: &DerivedGeneration, desired: &DerivedMount) -> bool {
    row.boundary_id == desired.boundary_id
        && row.parent == desired.parent
        && row.name == desired.name
        && row.binding.plan.format == desired.plan.format
        && row.binding.plan.root == desired.plan.root
}

fn matches_target(
    row: &DerivedGeneration,
    desired: &DerivedMount,
    floor: &DerivedInputVersion,
) -> bool {
    matches_boundary(row, desired)
        && row.binding.plan.digest == desired.plan.digest
        && at_least(&row.binding.input, floor)
}

fn at_least(input: &DerivedInputVersion, floor: &DerivedInputVersion) -> bool {
    input.space == floor.space
        && input.version.epoch == floor.version.epoch
        && input.version.change_head >= floor.version.change_head
}

async fn verify_input(catalog: &CatalogStore, row: &DerivedGeneration) -> CatalogResult<()> {
    let input = &row.binding.input;
    let plan = decode_plan(&row.binding.plan)?;
    let live = catalog.derived_input(&input.space).await?;
    if plan.root.library != input.space
        || plan.generation.epoch != input.version.epoch
        || plan.generation.change_head != input.version.change_head
        || live.version.epoch != input.version.epoch
        || live.version.change_head < input.version.change_head
    {
        return Err(CatalogError::Conflict);
    }
    Ok(())
}

// The public directory owns the compare-and-swap stamp.
async fn anchor(
    catalog: &CatalogStore,
    mount: &str,
    current: &DerivedGeneration,
) -> CatalogResult<EntryStamp> {
    catalog
        .applied_lookup(mount, current.parent, &current.name)
        .await?
        .filter(|entry| {
            entry.kind == EntryKind::Directory
                && entry.entry_id.as_ref() == Some(&current.boundary_id)
                && entry.canonical_item_id == current.binding.generation_id
        })
        .map(|entry| entry.stamp())
        .ok_or(CatalogError::Conflict)
}

async fn verify_current(
    catalog: &CatalogStore,
    mount: &str,
    desired: &DerivedMount,
    floor: &DerivedInputVersion,
) -> CatalogResult<()> {
    let current = catalog
        .current_derived_generation(mount, &desired.boundary_id)
        .await?
        .filter(|row| matches_target(row, desired, floor))
        .ok_or(CatalogError::Conflict)?;
    verify_input(catalog, &current).await?;
    anchor(catalog, mount, &current).await?;
    if catalog
        .pending_generations(mount)
        .await?
        .iter()
        .any(|pending| pending.request.next.boundary_id == desired.boundary_id)
    {
        return Err(CatalogError::Conflict);
    }
    // Ready may predate a later pull. Preserve its immutable input and schedule
    // the delta on the newly current generation.
    catalog.dirty_derived(mount).await
}

/// Only return a stamp for a fresh compilation when no candidate exists.
pub(in crate::mount) async fn resume(
    catalog: &CatalogStore,
    mount: &str,
    previous: &DerivedGeneration,
    desired: &DerivedMount,
    publish: impl AsyncFnOnce(GenerationSwitch) -> weft_file_host::Result<GenerationPublication>,
) -> weft_file_host::Result<Option<EntryStamp>> {
    if previous.phase != DerivedPhase::Current || !matches_boundary(previous, desired) {
        return Err(CatalogError::Conflict.into());
    }
    let rows = catalog.derived_generations(mount).await?;
    let current = rows
        .iter()
        .find(|row| row.phase == DerivedPhase::Current && matches_boundary(row, desired))
        .ok_or(CatalogError::Conflict)?;
    let floor = &previous.binding.input;
    if current.binding.plan.digest == desired.plan.digest {
        verify_current(catalog, mount, desired, floor).await?;
        return Ok(None);
    }
    if current.binding.generation_id != previous.binding.generation_id
        || current.binding.plan.digest != previous.binding.plan.digest
        || !at_least(&current.binding.input, floor)
    {
        return Err(CatalogError::Conflict.into());
    }
    let stamp = match anchor(catalog, mount, current).await {
        Ok(stamp) => stamp,
        Err(CatalogError::Conflict) => {
            verify_current(catalog, mount, desired, floor).await?;
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    let Some(ready) = rows
        .iter()
        .find(|row| row.boundary_id == desired.boundary_id && row.phase == DerivedPhase::Ready)
    else {
        return Ok(Some(stamp));
    };
    if !matches_target(ready, desired, &current.binding.input) {
        return Err(CatalogError::Conflict.into());
    }
    verify_input(catalog, ready).await?;
    let next = catalog
        .generation_root(mount, &ready.binding.generation_id)
        .await?;
    if next.boundary_id != desired.boundary_id
        || next.name != desired.name
        || next.parent != desired.parent
        || next.generation_id != ready.binding.generation_id
    {
        return Err(CatalogError::Conflict.into());
    }
    let switch = GenerationSwitch {
        operation_id: uuid::Uuid::now_v7().to_string(),
        next,
        expected: Some(stamp),
    };
    match publish(switch.clone()).await {
        Ok(receipt)
            if receipt.phase == GenerationPublicationPhase::Settled
                && receipt.request == switch
                && receipt.previous.as_ref().map(|entry| entry.stamp()) == Some(stamp)
                && receipt.derived_plan.as_ref().is_some_and(|plan| {
                    plan.format == desired.plan.format
                        && plan.root == desired.plan.root
                        && plan.digest == desired.plan.digest
                }) => {}
        Ok(_) => return Err(CatalogError::Conflict.into()),
        Err(weft_file_host::Error::Publisher(weft_mount_publisher::Error::Catalog(
            CatalogError::Conflict,
        ))) if matches!(
            catalog
                .generation_publication(mount, &switch.operation_id)
                .await,
            Err(CatalogError::NotFound)
        ) =>
        {
            // A concurrent refresh won the lock before this switch was admitted.
            // Require the same target and at least this candidate's input below.
        }
        Err(error) => return Err(error),
    }
    verify_current(catalog, mount, desired, &ready.binding.input).await?;
    Ok(None)
}
