//! One node timer owns the subscription frontier. The SQL due time is the
//! occurrence identity, so a restart can replay a partially submitted check.
use super::*;
use crate::store::entities::record as rows;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QuerySelect, sea_query::Expr};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

pub(super) fn occurrence_key(
    subscription: &str,
    due: i64,
    association: &str,
    source: &str,
) -> Result<[u8; 32]> {
    Ok(blake3::derive_key(
        "trove.management.subscription-occurrence.v1",
        &store::encode(&(subscription, due, association, source))?,
    ))
}

impl Management {
    pub fn start_scheduler(self: &Arc<Self>) {
        let mut slot = self.scheduler.lock().expect("subscription scheduler");
        if slot.is_some() || self.stop.is_cancelled() {
            return;
        }
        let lifetime = self.stop.clone();
        let store = self.store.clone();
        let weak = Arc::downgrade(self);
        *slot = Some(owned(
            async move {
                let mut heap = BinaryHeap::<Reverse<(i64, i64, String)>>::new();
                let mut retries = HashMap::<String, (i64, i64)>::new();
                let mut reload = true;
                loop {
                    if lifetime.is_cancelled() {
                        return Ok(());
                    }
                    if reload {
                        let due = rows::Entity::find()
                            .select_only()
                            .column(rows::Column::NextCheckAtMs)
                            .column(rows::Column::Id)
                            .filter(rows::Column::NextCheckAtMs.is_not_null())
                            .into_tuple::<(i64, String)>()
                            .all(&store.connection)
                            .await;
                        let due = match due {
                            Ok(due) => due,
                            Err(error) => {
                                Failure::record(error.into(), "load_subscription_schedule");
                                tokio::select! {
                                    _ = lifetime.cancelled() => return Ok(()),
                                    _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                                }
                            }
                        };
                        let mut next_retries = HashMap::new();
                        heap = due
                            .into_iter()
                            .map(|(due, id)| {
                                let mut wake = due;
                                if let Some((occurrence, retry)) = retries.remove(&id)
                                    && occurrence == due
                                {
                                    wake = retry;
                                    next_retries.insert(id.clone(), (due, retry));
                                }
                                Reverse((wake, due, id))
                            })
                            .collect();
                        retries = next_retries;
                        reload = false;
                    }
                    let deadline = heap.peek().map(|Reverse((due, _, _))| {
                        Duration::from_millis((*due - now_ms()).max(0) as u64)
                    });
                    tokio::select! { biased;
                        _ = lifetime.cancelled() => return Ok(()),
                        _ = store.schedule_changed.notified() => { reload = true; }
                        _ = async { match deadline { Some(wait) => tokio::time::sleep(wait).await, None => std::future::pending().await } } => {
                            let Some(Reverse((_,due,id))) = heap.pop() else { continue };
                            let Some(management) = weak.upgrade() else { return Ok(()) };
                            retries.remove(&id);
                            match management.check_subscription(&id, due).await {
                                Ok(Some(next)) => heap.push(Reverse((next, next, id))),
                                Ok(None) | Err(Error::NotFound | Error::Disabled) => {}
                                Err(error) => {
                                    Failure::record(error, "check_subscription");
                                    // Keep the occurrence key for idempotent replay after partial submission.
                                    let retry = now_ms().saturating_add(2_000);
                                    retries.insert(id.clone(), (due, retry));
                                    heap.push(Reverse((retry, due, id)));
                                }
                            }
                        }
                    }
                }
            },
            "subscription_scheduler",
            &self.logging,
            self.first_failure.clone(),
        ));
    }

    async fn check_subscription(&self, id: &str, due: i64) -> Result<Option<i64>> {
        let record = self
            .store
            .get(Key {
                id: id.to_owned(),
                kind: "subscription".into(),
                ..Default::default()
            })
            .await?;
        let Some(record::Value::Subscription(subscription)) = record.value else {
            return Err(Error::Schema);
        };
        if !subscription.enabled {
            return Ok(None);
        }
        let mut after = String::new();
        let mut waiting_for_plugin = false;
        loop {
            let page = self
                .store
                .list(Page {
                    kind: "association".into(),
                    subscription_id: id.to_owned(),
                    after,
                    limit: store::MAX_PAGE,
                    ..Default::default()
                })
                .await?;
            for entry in page.records {
                let Some(record::Value::Association(a)) = entry.value else {
                    return Err(Error::Schema);
                };
                if !a.enabled {
                    continue;
                }
                let record = self
                    .store
                    .get(Key {
                        id: a.source_id,
                        kind: "source".into(),
                        ..Default::default()
                    })
                    .await?;
                let Some(record::Value::Source(source)) = record.value else {
                    return Err(Error::Schema);
                };
                if !source.enabled || source.execution_node_id != self.store.node_id {
                    continue;
                }
                let plugin = self
                    .plugins
                    .lock()
                    .await
                    .get(&source.provider)
                    .map(|p| p.handle.clone());
                let Some(plugin) = plugin else {
                    waiting_for_plugin = true;
                    continue;
                };
                let command = self
                    .store
                    .reserve_named_uuid(occurrence_key(id, due, &a.id, &source.id)?)
                    .await?;
                self.submit(Submit {
                    command_id: command,
                    source_id: source.id,
                    association_id: Some(a.id),
                    artifact: plugin.manifest().artifact.clone(),
                    max_file_bytes: weft_core::files::MAX_FILE_SIZE,
                    start: Some(true),
                    ..Default::default()
                })
                .await?;
            }
            if page.next.is_empty() {
                break;
            }
            after = page.next;
        }
        // Registration wakes this same heap. Keep the occurrence timestamp in SQL
        // so associations already submitted retain their command IDs on replay.
        if waiting_for_plugin {
            return Ok(None);
        }
        let seconds = subscription.check_interval_seconds.unwrap_or(3600);
        let next = now_ms().saturating_add(i64::from(seconds) * 1000);
        let saved = rows::Entity::update_many()
            .col_expr(rows::Column::NextCheckAtMs, Expr::val(next))
            .filter(rows::Column::Id.eq(id))
            .filter(rows::Column::NextCheckAtMs.eq(due))
            .exec(&self.store.connection)
            .await?;
        Ok((saved.rows_affected == 1).then_some(next))
    }
}
