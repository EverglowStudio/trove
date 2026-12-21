//! Only a validated platform attachment can lend bytes across source ledgers.
//! A match is never a discovery skip. The receiving job still publishes its
//! own target, projects metadata and settles its own checkpoint.
use super::{
    ManagementStore, map_exclusion_error, ownership::LogicalFileOwner, schema::publication_owner,
};
use crate::{runtime::scheduler::publications::resolve_target_owner, store};
use futures::future::BoxFuture;
use sea_orm::{
    ColumnTrait, Condition, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};
use trove_core::library::catalog::identity;
use weft_ingest::jobs::{JobError, JobResult, PublicationRef, SourceTarget, SubmitJob};

fn attachment(request: &SubmitJob, source: &SourceTarget) -> Option<LogicalFileOwner> {
    if source.directory
        || source.version.trim().is_empty()
        || source.public_metadata.is_empty()
        || identity::is_local_provider(&request.plugin_id)
        || identity::is_browser_provider(&request.plugin_id)
    {
        return None;
    }
    // Untrusted metadata cannot authorize reuse. Existing publication guards
    // and projection still handle malformed or missing metadata independently.
    resolve_target_owner(&request.plugin_id, None, source)
        .ok()
        .flatten()
}

pub(super) fn key(request: &SubmitJob, source: &SourceTarget) -> JobResult<Option<String>> {
    let Some(owner) = attachment(request, source) else {
        return Ok(None);
    };
    // The canonical member includes provider, account scope, work and media.
    // Source-specific target IDs and job commands can differ between entries.
    let bytes = serde_json::to_vec(&(
        "trove.attachment-reuse.v1",
        &request.key.namespace,
        &request.space.app_id,
        &request.space.workspace_id,
        &request.target_node,
        owner.source_provider,
        owner.work_key,
        owner.member_key,
        owner.variant_key,
        &source.version,
    ))
    .map_err(|_| JobError::Schema)?;
    Ok(Some(blake3::hash(&bytes).to_hex().to_string()))
}

pub(super) fn candidates<'a>(
    tx: &'a DatabaseTransaction,
    request: &'a SubmitJob,
    source: &'a SourceTarget,
) -> BoxFuture<'a, JobResult<Vec<PublicationRef>>> {
    Box::pin(async move {
        use publication_owner::Column as C;
        let Some(owner) = attachment(request, source) else {
            return Ok(Vec::new());
        };
        let workspace = &request.space.workspace_id;
        if ManagementStore::recently_deleted_excludes_variant_in_transaction(
            tx,
            workspace,
            &owner.member_key,
            &owner.variant_key,
        )
        .await
        .map_err(map_exclusion_error)?
        {
            return Ok(Vec::new());
        }

        // The publish hook reserves this indexed owner inside the same
        // transaction as the ledger object. Do not wait for catalog projection
        // or require the source job to have finished its other attachments.
        let rows = publication_owner::Entity::find()
            .filter(C::Workspace.eq(workspace))
            .filter(C::MemberKey.eq(owner.member_key))
            .filter(C::VariantKey.eq(owner.variant_key))
            .filter(C::WorkKey.eq(owner.work_key))
            .filter(C::SourceProvider.eq(owner.source_provider))
            .filter(C::Namespace.eq(&request.key.namespace))
            .filter(
                Condition::any()
                    .add(C::PublicationScope.ne(&request.publication_scope))
                    .add(C::TargetKey.ne(source.key())),
            )
            .order_by_asc(C::PublicationScope)
            .order_by_asc(C::TargetKey)
            .limit(u64::from(store::MAX_PAGE) + 1)
            .all(tx)
            .await?;
        // Never select from a truncated set. The platform verifies each
        // candidate's node, version, size and local availability.
        if rows.len() > store::MAX_PAGE as usize {
            return Ok(Vec::new());
        }
        Ok(rows
            .into_iter()
            .map(|row| PublicationRef {
                namespace: row.namespace,
                publication_scope: row.publication_scope,
                target_key: row.target_key,
            })
            .collect())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recently_deleted::{SUBSCRIBED_MEMBER_EXCLUSION, TrashScope};
    use weft_ingest::jobs::{IncrementalDiscovery, JobKey};

    fn request(scope: &str, subscription: bool) -> SubmitJob {
        SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
            publication_scope: scope.into(),
            target_node: "node-a".into(),
            plugin_id: "trove.cloud".into(),
            artifact: "v1".into(),
            space: TrashScope::library_owner("reuse-test").unwrap().space(),
            parent_item_id: None,
            source: scope.into(),
            expected_root: None,
            incremental: subscription.then_some(IncrementalDiscovery::Initial),
            name: "cloud".into(),
            max_file_bytes: 1024,
        }
    }

    fn target(work: &str, media: &str, variant: &str, account: &str) -> SourceTarget {
        SourceTarget {
            id: format!("{work}/{media}"),
            name: "same.jpg".into(),
            version: "v1".into(),
            size: Some(12),
            directory: false,
            public_metadata: serde_json::to_vec(&serde_json::json!({
                "scope_mode": "account_scoped",
                "account_scope": account,
                "work": {"external_id":{"namespace":"trove.cloud","value":work},"title":"Work"},
                "media":{"external_id":{"namespace":"trove.cloud","value":media},
                         "name":"same.jpg","kind":"image","variant_key":variant}
            }))
            .unwrap(),
        }
    }

    #[test]
    fn reuse_lock_requires_a_verified_scoped_attachment_version() {
        let mut job = request("manual", false);
        let original = target("105", "1", "original", "a");
        let expected = key(&job, &original).unwrap();
        assert!(expected.is_some());
        let mut changed = original.clone();
        changed.version = "v2".into();
        assert_ne!(key(&job, &changed).unwrap(), expected);
        changed.version.clear();
        assert_eq!(key(&job, &changed).unwrap(), None);
        for bytes in [
            Vec::new(),
            b"{}".to_vec(),
            br#"{"work":{"external_id":{"namespace":"trove.cloud","value":"105"},"title":"Work"}}"#
                .to_vec(),
        ] {
            let mut incomplete = original.clone();
            incomplete.public_metadata = bytes;
            assert_eq!(key(&job, &incomplete).unwrap(), None);
        }
        job.target_node = "node-b".into();
        assert_ne!(key(&job, &original).unwrap(), expected);
        job.plugin_id = "trove.foreign".into();
        assert_eq!(key(&job, &original).unwrap(), None);
    }

    #[tokio::test]
    async fn manual_publication_is_visible_only_to_matching_attachment_after_commit() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("reuse.sqlite").display());
        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let manual = request("manual", false);
        let mut subscription = request("subscription", true);
        let mut selected = target("105", "1", "original", "a");
        let incoming = selected.clone();
        selected.id = "capture-alias".into();
        let lock = key(&manual, &selected).unwrap();
        assert!(lock.is_some());
        assert_eq!(key(&subscription, &incoming).unwrap(), lock);
        let guard = SUBSCRIBED_MEMBER_EXCLUSION;
        let identity = (guard.identity)(&manual, &selected).unwrap().unwrap();
        let tx = store.begin().await.unwrap();
        (guard.before_publish.unwrap())(&tx, &manual, &selected, &identity)
            .await
            .unwrap();
        tx.rollback().await.unwrap();

        let tx = store.begin().await.unwrap();
        assert!(
            candidates(&tx, &subscription, &incoming)
                .await
                .unwrap()
                .is_empty()
        );
        (guard.before_publish.unwrap())(&tx, &manual, &selected, &identity)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let tx = store.begin().await.unwrap();
        let found = candidates(&tx, &subscription, &incoming).await.unwrap();
        assert_eq!(
            found,
            vec![PublicationRef {
                namespace: manual.key.namespace.clone(),
                publication_scope: manual.publication_scope.clone(),
                target_key: selected.key(),
            }]
        );
        assert!(
            candidates(&tx, &manual, &selected)
                .await
                .unwrap()
                .is_empty()
        );
        // Discovery must still visit the gap and every unselected sibling.
        for other in [
            target("101", "1", "original", "a"),
            target("105", "2", "original", "a"),
            target("105", "1", "preview", "a"),
            target("105", "1", "original", "b"),
        ] {
            assert_ne!(key(&subscription, &other).unwrap(), lock);
            assert!(
                candidates(&tx, &subscription, &other)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        subscription.space.workspace_id = "other".into();
        assert_ne!(key(&subscription, &incoming).unwrap(), lock);
        assert!(
            candidates(&tx, &subscription, &incoming)
                .await
                .unwrap()
                .is_empty()
        );
        tx.commit().await.unwrap();
    }
}
