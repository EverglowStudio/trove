//! Reconcile Catalog intent independently of the durable execution queue.
use super::super::subscriptions::catalog_error;
use super::*;
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryPageRequest, ItemQueryScope, ItemReadVersion,
    catalog::{CATALOG_TYPE, SUBSCRIPTION_CONFIG_PROPERTY, SUBSCRIPTION_TYPE},
};
use weft_storage::items::ItemError;

pub(super) async fn watch(
    store: &ManagementStore,
    platform: &Store,
    workspace: &str,
    stop: &CancellationToken,
    indexes_installed: tokio::sync::oneshot::Sender<()>,
) -> Result<()> {
    let mut indexes_installed = Some(indexes_installed);
    let mut cursor = None;
    let mut timer = tokio::time::interval(Duration::from_secs(2));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            _ = timer.tick() => {}
        }
        let Ok(library) = store.library(workspace) else {
            continue;
        };
        if let Err(error) = refresh(
            store,
            platform,
            &library,
            &mut cursor,
            stop,
            &mut indexes_installed,
        )
        .await
            && !stop.is_cancelled()
            && !error.is_fenced()
        {
            Failure::record(error, "discover_subscriptions");
        }
    }
}

async fn refresh(
    store: &ManagementStore,
    platform: &Store,
    library: &Library,
    cursor: &mut Option<ItemReadVersion>,
    stop: &CancellationToken,
    indexes_installed: &mut Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<()> {
    if cursor.is_none() {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            result = store.ensure_catalog_initialized_with_platform(
                library,
                Some(platform),
                "discovery_watch",
            ) => {
                result.map_err(catalog_error)?;
            }
        }
        // No need to wait for the full subscription walk. On initialization
        // failure the next refresh still owns the signal.
        if let Some(ready) = indexes_installed.take() {
            let _ = ready.send(());
        }
    }
    let space = library.space();
    let latest = ItemReadVersion::from(&library.state().await.map_err(catalog_error)?);
    while let Some(prior) = cursor.as_ref() {
        if prior == &latest || stop.is_cancelled() {
            return Ok(());
        }
        let changes = match platform
            .item_change_summary_page(&space, prior, &latest)
            .await
        {
            Ok(Some(page)) if !page.summary.definitions_changed => page,
            // Repeatedly discarding a stale read can starve discovery on a busy writer.
            Ok(_) | Err(ItemError::StaleVersion) => break,
            Err(error) => return Err(item_error(error)),
        };
        if changes.summary.touched_types.contains(SUBSCRIPTION_TYPE) {
            for id in changes.summary.touched_item_ids {
                if stop.is_cancelled() {
                    return Ok(());
                }
                observe(store, library, &space.workspace_id, &id).await?;
            }
        }
        *cursor = Some(changes.through);
    }

    // First pass, journal gaps, epoch changes and schema changes need a complete
    // inventory. The selected flag is only a hint. Never write from a stale page.
    let mut after = String::new();
    loop {
        if stop.is_cancelled() {
            return Ok(());
        }
        // Use the platform read pool so a long list does not queue point reads on the Owner.
        let page = platform
            .item_query_page(
                &space,
                &ItemQueryPageRequest {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![CATALOG_TYPE.into(), SUBSCRIPTION_TYPE.into()],
                            properties: Vec::new(),
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    paths: vec![vec![SUBSCRIPTION_CONFIG_PROPERTY.into(), "enabled".into()]],
                    after,
                    limit: store::MAX_PAGE,
                },
            )
            .await
            .map_err(item_error)?;
        let known = states::Entity::find()
            .select_only()
            .columns([
                states::Column::SubscriptionItemId,
                states::Column::NextCheckAtMs,
            ])
            .filter(states::Column::WorkspaceId.eq(&space.workspace_id))
            // Only ordinary, unpaused schedules are determined by "enabled"
            // alone. A restored disabled item can still have a dry-run window
            // whose due time was cleared on deletion. Reconcile these under
            // the gate using the same rule as admission.
            .filter(states::Column::PausedReason.is_null())
            .filter(states::Column::BackfillWindows.eq(b"[]".to_vec()))
            .filter(
                states::Column::SubscriptionItemId
                    .is_in(page.page.entries.iter().map(|e| e.item.id.clone())),
            )
            .into_tuple::<(String, Option<i64>)>()
            .all(&store.connection)
            .await?
            .into_iter()
            .collect::<BTreeMap<_, _>>();
        for (entry, props) in page.page.entries.into_iter().zip(page.properties) {
            if stop.is_cancelled() {
                return Ok(());
            }
            let id = entry.item.id;
            let enabled = props
                .values
                .first()
                .and_then(|v| v.value.as_ref()?.as_bool());
            // observe_subscription only reconciles the presence of a due time.
            // Preparation and settlement always fetch the full current config under the gate.
            if known
                .get(&id)
                .is_some_and(|next| enabled == Some(next.is_some()))
            {
                continue;
            }
            observe(store, library, &space.workspace_id, &id).await?;
        }
        if !page.page.has_more {
            break;
        }
        after = page.page.through;
    }
    // Changes racing the scan must be replayed from its starting version.
    *cursor = Some(latest);
    Ok(())
}

fn item_error(error: ItemError) -> Error {
    match error {
        ItemError::Database(error) => error.into(),
        ItemError::Capacity => Error::Capacity,
        _ => Error::Schema,
    }
}

async fn observe(
    store: &ManagementStore,
    library: &Library,
    workspace: &str,
    id: &str,
) -> Result<()> {
    let _gate = store.subscription_gate.lock().await;
    if let Some(item) = current_subscription(library, id).await? {
        let now = store.now_ms();
        let row = store.observe_subscription(workspace, &item, now).await?;
        if row.next_check_at_ms.is_some_and(|due| due <= now) {
            store.schedule_changed.notify_one();
        }
    } else if states::Entity::find_by_id(id)
        .filter(states::Column::WorkspaceId.eq(workspace))
        .select_only()
        .column(states::Column::SubscriptionItemId)
        .into_tuple::<String>()
        .one(&store.connection)
        .await?
        .is_some()
        && store
            .deleted_subscription_run(workspace, id)
            .await?
            .is_some()
    {
        // Deletion clears inactive schedules, but only the dispatcher settles frozen commands.
        store.schedule_changed.notify_one();
    }
    Ok(())
}
