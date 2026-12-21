//! An explicit, expiring, one-shot check on the selected node. Ordinary
//! inventory has no external effects. No page or purchase is claimed here.
use super::*;
use std::{fs::File, io::Write};

#[derive(Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Check {
    request_id: String,
    expires_at_ms: i64,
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

fn persist(path: &std::path::Path, value: &serde_json::Value, initial: bool) -> Result<bool> {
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

impl Plan {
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
        if store.now_ms() >= check.expires_at_ms {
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
        // Revalidate local authorization after waiting for both accounts.
        // Persist before dispatch: interruption leaves an explicit unknown
        // outcome, never an instruction to repeat the request on restart.
        let root = self.root.clone();
        let current = tokio::task::spawn_blocking(move || Config::load(&root)).await??;
        if current.as_ref() != Some(config) {
            return Ok(true);
        }
        let path = self
            .root
            .join(format!("quality-allowance-{}.json", check.request_id));
        let pending = path.clone();
        let started = store.now_ms();
        if !tokio::task::spawn_blocking(move || {
            persist(
                &pending,
                &serde_json::json!({"state":"unconfirmed", "started_at_ms":started}),
                true,
            )
        })
        .await??
            || stop.is_cancelled()
            || store.now_ms() >= check.expires_at_ms
        {
            return Ok(true);
        }
        let result = self.read_allowance(manager, stop).await;
        let observed = store.now_ms();
        let status = match result {
            Ok(value) => {
                serde_json::json!({"state":"checked", "observed_ms":observed, "allowance":value})
            }
            Err(_) => serde_json::json!({"state":"failed", "observed_ms":observed}),
        };
        tokio::task::spawn_blocking(move || persist(&path, &status, false)).await??;
        Ok(true)
    }
}
