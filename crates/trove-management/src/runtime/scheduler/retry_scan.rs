//! A terminal discovery boundary is a read optimization, never a committed watermark.
//! The normal settlement path remains the only writer of the subscription checkpoint.
use super::*;
use std::collections::BTreeSet;
use weft_ingest::jobs::{IncrementalDiscovery, JobError, PublicationRef, TargetSnapshot};

impl Management {
    /// Bound the extra work under the admission gate. Large or incomplete inventories
    /// run the full, frozen initial scan until a new complete proof is available.
    pub(in crate::runtime) async fn verified_retry_scan(
        &self,
        item: &SubscriptionItem,
        state: &states::Model,
    ) -> Result<Option<storage::RetryScan>> {
        let config = &item.subscription.config;
        if !state.checkpoint_bytes.is_empty() || config.execution_node_id != self.store.node_id {
            return Ok(None);
        }
        let retry = storage::retry_queue(state)?;
        if retry.is_empty() || retry.len() > store::MAX_PAGE as usize {
            return Ok(None);
        }
        let Some(ext) = self
            .store
            .read_subscription_ext(&state.workspace_id, &state.provider_id, &item.item_id)
            .await?
        else {
            return Ok(None);
        };
        let Some(proof) = &ext.last_run_proof else {
            return Ok(None);
        };
        if !proof.ordinary
            || proof.head_only
            || proof.succeeded
            || proof.checkpoint_settled
            || proof.account_id != config.account_ref
            || proof.execution_node_id != self.store.node_id
            || ext.pending_filter_rebind.is_some()
            || !ext.quarantined_targets.is_empty()
            || retry
                .iter()
                .any(|id| ext.completed_targets.contains_key(id))
            || ext.completed_targets.is_empty()
            || ext.completed_targets.len() > store::MAX_PAGE as usize
        {
            return Ok(None);
        }
        if let Some(id) = &config.account_ref {
            let current = self.store.credential_state(id).await?;
            if !current.present || proof.credential_revision != Some(current.revision) {
                return Ok(None);
            }
        }
        let Some(run) = runs::Entity::find_by_id(&proof.command_id)
            .one(&self.store.connection)
            .await?
        else {
            return Ok(None);
        };
        if run.subscription_item_id != item.item_id
            || run.state != "failed"
            || run.finished_at_ms.is_none()
            || !run.committed_checkpoint.is_empty()
            || storage::offered_filters(&run)?.normalized() != config.filters.normalized()
        {
            return Ok(None);
        }
        let selectors = storage::selectors(&run)?;
        let prior: serde_json::Value = if selectors.context_json.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&selectors.context_json).map_err(|_| Error::Schema)?
        };
        // A previous repair may not have re-enumerated all earlier siblings.
        // A trimmed or invalidated proof must never hide those siblings.
        let previous_skips: Vec<String> = prior
            .get("skip_keys")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| Error::Schema)?
            .unwrap_or_default();
        if previous_skips != storage::runtime_wire(state)?.skip_keys
            || prior.get("retry_scan").is_some()
                && prior["completed_target_keys"].as_array().is_none_or(|ids| {
                    ids.iter().any(|id| {
                        id.as_str().is_none_or(|key| {
                            !ext.completed_targets.contains_key(key)
                                && !retry.iter().any(|v| v == key)
                        })
                    })
                })
        {
            return Ok(None);
        }
        let key = store::job_key(&run.command_id)?;
        let jobs = self.ingest.jobs();
        let job = match jobs.query(&key).await {
            Ok(JobRecord::Full(job)) => job,
            Ok(_) | Err(JobError::NotFound) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let scope = store::jobs::publication_scope(
            &item.item_id,
            &state.provider_id,
            &state.workspace_id,
            &self.store.node_id,
        )?;
        if job.state != JobState::Failed
            || job.placements != 0
            || job.request.plugin_id != state.provider_id
            || job.request.publication_scope != scope
            || job.request.source != item.subscription.external_id.value
            || job.request.parent_item_id != config.parent_item_id
            || job.request.incremental != Some(IncrementalDiscovery::Initial)
            || job.targets > u64::from(store::MAX_PAGE)
        {
            return Ok(None);
        }
        let Some(boundary) = job.candidate_checkpoint.as_ref().filter(|v| !v.is_empty()) else {
            return Ok(None);
        };
        let targets = jobs.targets(&key, "", store::MAX_PAGE).await?;
        if !covers_scan(
            job.root_target.as_deref(),
            job.targets,
            &targets,
            &retry,
            &ext.completed_targets,
        ) {
            return Ok(None);
        }
        // Check prior siblings too: a repeated repair contains only retried/new files.
        for (id, version) in &ext.completed_targets {
            let reference = PublicationRef {
                namespace: key.namespace.clone(),
                publication_scope: scope.clone(),
                target_key: blake3::hash(id.as_bytes()).to_hex().to_string(),
            };
            let Some(object) = jobs.publication_object(&reference).await? else {
                return Ok(None);
            };
            let Some(file) = object.file else {
                return Ok(None);
            };
            if version.is_empty()
                || object.source_version != *version
                || !weft_storage::file_lifecycle::has_ready_file_in(
                    &self.store.connection,
                    &file.hash,
                    file.size,
                )
                .await?
            {
                return Ok(None);
            }
        }
        Ok(Some(storage::RetryScan {
            credential_revision: proof.credential_revision,
            command: run.command_id,
            checkpoint: boundary.clone(),
            retry,
            completed: ext.completed_targets,
            skip: state.skip_keys.clone(),
        }))
    }
}

fn covers_scan(
    root_key: Option<&str>,
    expected: u64,
    targets: &[TargetSnapshot],
    retry: &[String],
    completed: &BTreeMap<String, String>,
) -> bool {
    if expected != targets.len() as u64 {
        return false;
    }
    let Some(root) = targets
        .iter()
        .find(|t| root_key == Some(t.key.as_str()))
        .filter(|t| {
            t.source.directory && t.enumerated && t.item_id.is_some() && t.failure.is_none()
        })
    else {
        return false;
    };
    let mut holes = BTreeSet::new();
    for target in targets {
        if target.key == root.key {
            continue;
        }
        if target.source.directory || target.parent_item_id != root.item_id {
            return false;
        }
        if target.failure.is_some() {
            holes.insert(&target.source.id);
        } else if !(target.excluded || (target.projected && target.publication.is_some()))
            || completed.get(&target.source.id) != Some(&target.source.version)
        {
            return false;
        }
    }
    !holes.is_empty() && holes == retry.iter().collect::<BTreeSet<_>>()
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_ingest::jobs::{JobFailure, SourceTarget};

    fn file(id: &str) -> TargetSnapshot {
        let source = SourceTarget {
            id: id.to_owned(),
            name: id.to_owned(),
            version: "v1".into(),
            size: Some(3),
            directory: false,
            public_metadata: vec![],
        };
        TargetSnapshot {
            key: source.key(),
            name: source.name.clone(),
            source,
            parent_item_id: Some("root".into()),
            cursor: vec![],
            enumerated: false,
            item_id: None,
            edge_id: None,
            stage_name: None,
            staged_bytes: 0,
            high_water_bytes: 0,
            intent: None,
            sealed: false,
            publication: None,
            projected: false,
            excluded: false,
            failure: None,
            checkpoint_before: None,
        }
    }

    #[test]
    fn retry_scan_needs_a_terminal_root_and_exact_coverage() {
        let mut root = file("directory");
        root.source.directory = true;
        root.enumerated = true;
        root.item_id = Some("root".into());
        root.parent_item_id = None;
        let key = root.key.clone();
        let mut ok = file("ready");
        ok.excluded = true;
        let mut missing = file("hole");
        missing.failure = Some(JobFailure {
            kind: FailureKind::Capacity,
            operation: "ingest".into(),
            detail: String::new(),
        });
        let mut targets = [root, ok, missing];
        let completed = BTreeMap::from([("ready".into(), "v1".into())]);
        let valid =
            |v: &[TargetSnapshot]| covers_scan(Some(&key), 3, v, &["hole".into()], &completed);
        assert!(valid(&targets));
        assert!(!valid(&targets[..2]));
        assert!(!covers_scan(Some(&key), 3, &targets, &[], &completed));
        targets[0].enumerated = false;
        assert!(!valid(&targets));
        targets[0].enumerated = true;
        targets[1].source.version = "v2".into();
        assert!(!valid(&targets));
        targets[1].source.version = "v1".into();
        targets[1].excluded = false;
        assert!(!valid(&targets));
        targets[1].excluded = true;
        targets[2].parent_item_id = Some("other".into());
        assert!(!valid(&targets));
    }
}
