//! Track the initiating failure separately from each drain reply. Never format
//! source errors, which can contain SQL text or private resource identifiers.
use crate::{Error, Result};
use std::time::Instant;

pub(super) fn catalog_error_kind(error: &weft_mount_catalog::CatalogError) -> &'static str {
    use weft_mount_catalog::CatalogError as C;
    match error {
        C::Database(_) => "database",
        C::Rollback { .. } => "rollback",
        C::Capacity => "capacity",
        C::Conflict => "conflict",
        C::Closed => "closed",
        C::StaleDirectory | C::StaleNative => "stale",
        C::Item(_) => "item",
        C::Schema => "schema",
        C::Invalid => "invalid",
        C::NotFound => "not_found",
        C::PermissionDenied => "permission_denied",
        C::Unsupported => "unsupported",
        _ => "catalog",
    }
}

pub(super) fn file_error_kind(error: &weft_file_host::Error) -> &'static str {
    use weft_file_host::Error as F;
    match error {
        F::Cleanup { cause, .. } => file_error_kind(cause),
        F::Closed => "closed",
        F::Cancelled => "cancelled",
        F::Capacity => "capacity",
        F::Conflict => "conflict",
        F::Stale => "stale",
        F::ProcessIdentity => "process_identity",
        F::Disconnected => "disconnected",
        F::Native(weft_mount_bridge::MountError::Failure { code, .. }) => {
            use weft_mount_bridge::FailureCode;
            match code {
                FailureCode::Capacity => "native_capacity",
                FailureCode::Stale => "native_stale",
                FailureCode::Closed => "native_closed",
                FailureCode::DeadlineExceeded => "native_timeout",
                FailureCode::ReplyLost => "native_reply_lost",
                FailureCode::Io => "native_io",
                _ => "native",
            }
        }
        F::Database(_) => "database",
        F::Catalog(error) => catalog_error_kind(error),
        F::Cache(_) => "cache",
        F::Writeback(_) => "writeback",
        F::Publisher(_) => "publisher",
        F::Io(_) => "io",
        F::Worker(_) => "worker",
        F::Store(_) => "store",
        F::Core(_) => "core",
        _ => "file_host",
    }
}

pub(super) fn error_kind(error: &Error) -> &'static str {
    match error {
        Error::Cleanup { cause, .. } => error_kind(cause),
        Error::Files(error) => file_error_kind(error),
        Error::MountCancelled => "cancelled",
        Error::MountCommand { .. } => "mount_command",
        Error::MountMetadataRoute(_) => "metadata_route",
        Error::Invalid(_) => "invalid",
        Error::Management(_) => "management",
        Error::Io(_) => "io",
        Error::Worker(_) => "worker",
        Error::Core(_) => "core",
        _ => "host",
    }
}

pub(super) struct Shutdown {
    started: Instant,
    mount_key: u64,
    session_key: Option<u64>,
    first_error: Option<&'static str>,
    first_stage: Option<&'static str>,
}

impl Shutdown {
    pub(super) fn start(
        mount_key: u64,
        session_key: Option<u64>,
        trigger: &'static str,
        result: &Result<()>,
    ) -> Self {
        let first_error = result.as_ref().err().map(error_kind);
        tracing::info!(target: "trove::mount", operation = "shutdown", stage = "stop_admission",
            mount_key, session_key, trigger, first_error);
        Self {
            started: Instant::now(),
            mount_key,
            session_key,
            first_error,
            first_stage: first_error.map(|_| trigger),
        }
    }

    pub(super) fn begin(&self, stage: &'static str) -> Instant {
        tracing::info!(target: "trove::mount", operation = "shutdown", stage, outcome = "waiting",
            mount_key = self.mount_key, session_key = self.session_key,
            first_error = self.first_error, first_stage = self.first_stage,
            elapsed_ms = self.started.elapsed().as_millis());
        Instant::now()
    }

    pub(super) fn reply(&mut self, stage: &'static str, start: Instant, result: &Result<()>) {
        let error = result.as_ref().err().map(error_kind);
        if self.first_error.is_none() && error.is_some() {
            self.first_error = error;
            self.first_stage = Some(stage);
        }
        let cleanup_error = match result {
            Err(Error::Cleanup { cleanup, .. }) => Some(error_kind(cleanup)),
            Err(Error::Files(weft_file_host::Error::Cleanup { cleanup, .. })) => {
                Some(file_error_kind(cleanup))
            }
            _ => None,
        };
        tracing::info!(target: "trove::mount", operation = "shutdown", stage,
            outcome = if error.is_some() { "failed" } else { "ok" },
            mount_key = self.mount_key, session_key = self.session_key,
            error, cleanup_error, first_error = self.first_error, first_stage = self.first_stage,
            stage_ms = start.elapsed().as_millis(), elapsed_ms = self.started.elapsed().as_millis());
    }

    pub(super) async fn drain(
        &mut self,
        stage: &'static str,
        operation: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let start = self.begin(stage);
        let result = operation.await;
        self.reply(stage, start, &result);
        result
    }

    pub(super) fn finish(self, result: &Result<()>) {
        tracing::info!(target: "trove::mount", operation = "shutdown", stage = "complete",
            mount_key = self.mount_key, session_key = self.session_key,
            outcome = if result.is_ok() { "ok" } else { "failed" },
            first_error = self.first_error, first_stage = self.first_stage,
            elapsed_ms = self.started.elapsed().as_millis());
    }
}
