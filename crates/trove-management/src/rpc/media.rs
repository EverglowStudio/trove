use super::*;
use crate::media_schedule::{ImportCandidate, ImportState, LocalRss, MediaSchedule};
use buffa::Message;
use std::sync::OnceLock;

pub(super) struct NasImports {
    library: Authorizer,
    consumer: Box<dyn Fn() -> Option<CancellationToken> + Send + Sync>,
}

/// A request keeps its original consumer even across a same-epoch resume.
pub(super) struct ImportPermit {
    consumer: CancellationToken,
    epoch: CancellationToken,
}

impl Rpc {
    /// The exclusive listener and its consumer share one ownership epoch.
    pub fn with_nas_media_imports(
        mut self,
        library: Authorizer,
        consumer: Arc<OnceLock<CancellationToken>>,
    ) -> Self {
        let epoch = self.management.owner_epoch_token();
        self.media_imports = Some(NasImports {
            library,
            consumer: Box::new(move || {
                if epoch.is_cancelled() {
                    None
                } else {
                    consumer.get().cloned()
                }
            }),
        });
        self
    }

    /// A rolling listener survives promotion, handoff and resume. Only the
    /// current driver can grant admission, never the standby router itself.
    pub fn with_rolling_media_imports(
        mut self,
        library: Authorizer,
        consumer: tokio::sync::watch::Receiver<Option<CancellationToken>>,
    ) -> Self {
        self.media_imports = Some(NasImports {
            library,
            consumer: Box::new(move || consumer.borrow().clone()),
        });
        self
    }

    pub(super) fn authorize_import(
        &self,
        context: &RequestContext,
        workspace: &str,
    ) -> std::result::Result<ImportPermit, ConnectError> {
        self.require_subscription_run_authority(context, workspace)?;
        self.effective_workspace_scope()?;
        let imports = self
            .media_imports
            .as_ref()
            .filter(|_| !self.local_admin)
            .ok_or_else(denied)?;
        (imports.library)(context)?;
        let permit = ImportPermit {
            epoch: self.management.owner_epoch_token(),
            consumer: (imports.consumer)().ok_or_else(denied)?,
        };
        if !permit.live() {
            return Err(denied());
        }
        Ok(permit)
    }
}

fn denied() -> ConnectError {
    ConnectError::permission_denied("active NAS media service required")
}

impl ImportPermit {
    fn live(&self) -> bool {
        !self.epoch.is_cancelled() && !self.consumer.is_cancelled()
    }

    pub(super) async fn list(
        &self,
        management: &Management,
        request: ListMediaImportsRequest,
    ) -> Result<MediaImports> {
        crate::store::known_fields(&request)?;
        let _generation = management.acquire_owner_generation_guard()?;
        let _work = management.admit_work()?;
        if !self.live() {
            return Err(Error::Fenced);
        }
        let candidates =
            LocalRss::import_candidates(&management.store, &request.workspace_id).await?;
        page(candidates)
    }

    pub(super) async fn request(
        &self,
        management: &Management,
        request: RequestMediaImportRequest,
    ) -> Result<MediaImport> {
        crate::store::known_fields(&request)?;
        crate::store::uuid(&request.subscription)?;
        crate::store::uuid(&request.ticket)?;
        let _generation = management.acquire_owner_generation_guard()?;
        let _work = management.admit_work()?;
        if !self.live() {
            return Err(Error::Fenced);
        }
        let schedule = MediaSchedule::open(
            &management.store,
            &request.workspace_id,
            &request.subscription,
        )
        .await?;
        if !self.live() {
            return Err(Error::Fenced);
        }
        bounded(wire(schedule.request_episode(&request.ticket).await?))
    }
}

fn wire(candidate: ImportCandidate) -> MediaImport {
    MediaImport {
        subscription: candidate.subscription,
        title: candidate.title,
        season: candidate.season,
        number: candidate.number,
        edition: candidate.edition,
        ticket: candidate.ticket,
        state: match candidate.state {
            ImportState::Available => "available",
            ImportState::Pending => "pending",
            ImportState::Published => "published",
            ImportState::Failed => "failed",
        }
        .into(),
        ..Default::default()
    }
}

fn page(candidates: Vec<ImportCandidate>) -> Result<MediaImports> {
    if candidates.len() > 256 {
        return Err(Error::Capacity);
    }
    bounded(MediaImports {
        candidates: candidates.into_iter().map(wire).collect(),
        ..Default::default()
    })
}

fn bounded<T: Message + serde::Serialize>(message: T) -> Result<T> {
    if message.compute_size(&mut Default::default()) as usize > MAX_CONTROL_BYTES
        || serde_json::to_vec(&message)
            .map_err(|_| Error::Schema)?
            .len()
            > MAX_CONTROL_BYTES
    {
        return Err(Error::Capacity);
    }
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn imports_reject_overflow_instead_of_truncating() {
        let candidate = || ImportCandidate {
            subscription: uuid::Uuid::now_v7().to_string(),
            ticket: uuid::Uuid::now_v7().to_string(),
            title: "Series".into(),
            season: 1,
            number: 2,
            edition: "v2".into(),
            state: ImportState::Pending,
        };
        let full = page((0..256).map(|_| candidate()).collect()).unwrap();
        assert_eq!(full.candidates.len(), 256);
        assert_eq!(full.candidates[0].state, "pending");
        assert_eq!(full.candidates[0].edition, "v2");
        assert!(matches!(
            page((0..257).map(|_| candidate()).collect()),
            Err(Error::Capacity)
        ));
        let mut oversized = candidate();
        oversized.title = "a".repeat(MAX_CONTROL_BYTES);
        assert!(matches!(page(vec![oversized]), Err(Error::Capacity)));
        let mut escaped = candidate();
        escaped.title = "\"".repeat(MAX_CONTROL_BYTES / 2);
        assert!(matches!(page(vec![escaped]), Err(Error::Capacity)));
    }
}
