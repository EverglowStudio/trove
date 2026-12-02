use crate::host_support::{Error, Result, private_file};
use serde::Deserialize;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub data_root: PathBuf,
    pub pair_file: PathBuf,
    pub workspace_id: String,
    pub root_item_id: String,
    pub mount_id: String,
    pub mount_path: PathBuf,
    pub volume_name: String,
    pub uid: u32,
    pub gid: u32,
    pub max_realized_entries: u64,
    pub cache_bytes: u64,
    pub cache_resident_bytes: u64,
    pub cache_blocks: usize,
    pub dirty_bytes: u64,
    pub write_sessions: u32,
    pub write_operations: u32,
    pub staging_bytes: u64,
    pub root_wait_seconds: u64,
    pub log_filter: String,
    pub writeback: Option<crate::writeback::config::MacConfig>,
}

impl Config {
    pub fn read(path: &Path) -> Result<Self> {
        let config: Self = private_file::json(path)?;
        if !config.data_root.is_absolute()
            || !config.pair_file.is_absolute()
            || !config.mount_path.is_absolute()
            || !(1..=3600).contains(&config.root_wait_seconds)
        {
            return Err(Error::Invalid(
                "absolute role paths and 1..3600 second root wait required",
            ));
        }
        if let Some(writeback) = &config.writeback {
            writeback.validate()?;
        }
        Ok(config)
    }

    pub fn host(&self) -> trove_host::Config {
        trove_host::Config {
            files: weft_file_host::Config {
                data_root: self.data_root.clone(),
                log_filter: self.log_filter.clone(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 30_000,
                    call_timeout: Duration::from_secs(3600),
                    max_staging_bytes: self.staging_bytes,
                },
            },
            routes: None,
        }
    }

    pub fn mount(&self, remote: weft_core::client::Client) -> trove_host::mount::Config {
        trove_host::mount::Config {
            workspace_id: self.workspace_id.clone(),
            root_item_id: self.root_item_id.clone(),
            mount_id: self.mount_id.clone(),
            path: self.mount_path.clone(),
            volume_name: self.volume_name.clone(),
            uid: self.uid,
            gid: self.gid,
            max_realized_entries: self.max_realized_entries,
            cache: trove_host::mount::CacheLimits {
                disk_bytes: self.cache_bytes,
                resident_bytes: self.cache_resident_bytes,
                blocks: self.cache_blocks,
            },
            writeback: trove_host::mount::WritebackLimits {
                max_dirty_bytes: self.dirty_bytes,
                max_sessions: self.write_sessions,
                max_operations_per_session: self.write_operations,
            },
            remote: Some(trove_host::mount::RemoteVolume::read_only(remote.into())),
        }
    }
}
