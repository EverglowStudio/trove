//! An explicit, expiring, one-shot check on the selected node. Ordinary
//! inventory has no external effects. No page or purchase is claimed here.
use super::*;
use std::{fs::File, io::Write};

#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    pub(super) request_id: String,
    pub(super) expires_at_ms: i64,
}

impl Check {
    pub(super) fn validate(&self, config: &Config) -> Result<()> {
        store::uuid(&self.request_id)?;
        if config.mode != Mode::Preview
            || config.quota_account_ref.is_none()
            || self.expires_at_ms <= 0
        {
            return Err(Error::Invalid("invalid quality allowance request"));
        }
        Ok(())
    }
}

pub(super) fn persist(
    path: &std::path::Path,
    value: &serde_json::Value,
    initial: bool,
) -> Result<bool> {
    let dir = path.parent().ok_or(Error::Schema)?;
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    serde_json::to_writer(&mut temp, value).map_err(|_| Error::Schema)?;
    temp.flush()?;
    temp.as_file().sync_all()?;
    if initial {
        if let Err(e) = temp.persist_noclobber(path) {
            if e.error.kind() == std::io::ErrorKind::AlreadyExists {
                return Ok(false);
            }
            return Err(e.error.into());
        }
    } else {
        temp.persist(path).map_err(|e| e.error)?;
    }
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    Ok(true)
}

// An instance-generation fence can still postpone an otherwise eligible
// request. Never consume the one-shot authorization while waiting for it.
pub(super) struct Receipt {
    path: PathBuf,
    claimed: bool,
    #[cfg(test)]
    after_claim: Option<crate::runtime::AsyncTestHook>,
}

impl Receipt {
    pub(super) async fn claim(&mut self, started: i64) -> Result<()> {
        let path = self.path.clone();
        self.claimed = tokio::task::spawn_blocking(move || {
            persist(
                &path,
                &serde_json::json!({"state":"unconfirmed","started_at_ms":started}),
                true,
            )
        })
        .await??;
        if !self.claimed {
            return Err(Error::Conflict);
        }
        #[cfg(test)]
        if let Some(hook) = self.after_claim.take() {
            hook().await;
        }
        Ok(())
    }

    async fn finish(self, status: serde_json::Value) -> Result<()> {
        // A preparation failure must never overwrite another owner's receipt.
        tokio::task::spawn_blocking(move || persist(&self.path, &status, !self.claimed)).await??;
        Ok(())
    }
}

impl Plan {
    pub(super) async fn check_authorized(
        &self,
        manager: &Management,
        stop: &CancellationToken,
    ) -> Result<()> {
        let check = self
            .config
            .allowance_check
            .as_ref()
            .ok_or(Error::Disabled)?;
        let root = self.root.clone();
        let current = tokio::task::spawn_blocking(move || Config::load(&root)).await??;
        if current.as_ref() != Some(&self.config)
            || stop.is_cancelled()
            || manager.store.now_ms() >= check.expires_at_ms
        {
            return Err(Error::Disabled);
        }
        Ok(())
    }

    pub(super) async fn check_allowance(
        &self,
        manager: &Management,
        library: &Library,
        reserve: u128,
        stop: &CancellationToken,
    ) -> Result<bool> {
        let config = &self.config;
        let Some(check) = &config.allowance_check else {
            return Ok(true);
        };
        let store = &manager.store;
        let path = self
            .root
            .join(format!("quality-allowance-{}.json", check.request_id));
        if store.now_ms() >= check.expires_at_ms || tokio::fs::try_exists(&path).await? {
            return Ok(true);
        }
        if store
            .quality_paused_until(&config.workspace, &config.provider, SOURCE_VARIANT)
            .await?
            .is_some()
        {
            return Ok(false);
        }
        let Some(_guards) = self.account_guards(manager, library, reserve, stop).await? else {
            return Ok(false);
        };
        self.check_authorized(manager, stop).await?;
        let mut receipt = Receipt {
            path,
            claimed: false,
            #[cfg(test)]
            after_claim: manager
                .allowance_claim_hook
                .lock()
                .expect("allowance claim")
                .take(),
        };
        // Enforce the same authorization deadline while queued for a route
        // and during the RPC. Drain cancellation before releasing either slot.
        let left = check.expires_at_ms.saturating_sub(store.now_ms());
        if left <= 0 {
            return Ok(true);
        }
        let result = {
            let cancel = stop.child_token();
            let operation = self.read_allowance(manager, &cancel, &mut receipt);
            tokio::pin!(operation);
            tokio::select! { biased;
                _ = tokio::time::sleep(Duration::from_millis(left as u64)) => {
                    cancel.cancel();
                    let _ = operation.await;
                    Err(Error::Closed)
                }
                result = &mut operation => result,
            }
        };
        let observed = store.now_ms();
        let status = match result {
            Ok(None) => return Ok(false),
            Ok(Some(value)) => {
                serde_json::json!({"state":"checked", "observed_ms":observed, "allowance":value})
            }
            Err(_) => serde_json::json!({"state":"failed", "observed_ms":observed}),
        };
        receipt.finish(status).await?;
        Ok(true)
    }
}
