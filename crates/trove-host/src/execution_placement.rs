//! Bounded placement processing over the existing Management/weft-ingest/RemoteRemux owner.
pub mod control;
mod processing;
pub mod release;
pub mod replication;
pub(crate) use release::recover_prepared;

use std::sync::Arc;
use trove_management::{
    Execution, Management, Result,
    api::Start,
    placement::{PlacementIntent, PlacementKey, PlacementSnapshot},
};
use weft_core::service::Owner;
use weft_ingest::IngestRuntime;

/// The actual checked startup branch, carried only inside this product crate.
#[derive(Clone, Copy)]
pub(crate) enum CasOrigin {
    Internal,
    External,
    Nas,
}

/// Same-instance composition from the original TroveHost lifetime owners.
/// External CAS placement remains usable, but normal release stays closed.
pub struct ExecutionPlacement {
    management: Arc<Management>,
    cas_origin: CasOrigin,
    processor: Arc<processing::Processor>,
    replication: Option<Arc<replication::Replication>>,
}

impl ExecutionPlacement {
    /// Compose the original NAS services. The caller must supply one checked
    /// Management/Owner/Ingest lifetime, with its already enabled remux service.
    /// NAS provenance never passes the internal SQLite source-release gate.
    pub fn for_nas(
        management: Arc<Management>,
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        remux: Option<Arc<crate::remote_remux::RemoteRemux>>,
    ) -> Self {
        Self::new(management, owner, ingest, remux, CasOrigin::Nas)
    }

    pub(crate) fn new(
        management: Arc<Management>,
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        remux: Option<Arc<crate::remote_remux::RemoteRemux>>,
        cas_origin: CasOrigin,
    ) -> Self {
        Self {
            management,
            cas_origin,
            replication: None,
            processor: Arc::new(processing::Processor {
                owner,
                ingest,
                remux,
                #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
                processing_peer: None,
            }),
        }
    }

    /// Prefer a configured paired processing machine whenever it grants an idle slot.
    #[cfg(not(any(target_os = "ios", target_os = "tvos")))]
    pub fn with_processing_peer(mut self, peer: weft_core::client::Client) -> Self {
        Arc::make_mut(&mut self.processor).processing_peer = Some(Arc::new(
            crate::processing_worker::ProcessingPeer::new(peer),
        ));
        self
    }

    /// Supply explicit authorized target routes; this does not create an owner.
    pub fn with_retention_targets(
        mut self,
        targets: Vec<Arc<dyn replication::RetentionTarget>>,
    ) -> Result<Self> {
        self.replication = Some(Arc::new(replication::Replication::new(
            self.processor.owner.clone(),
            self.processor.clone(),
            targets,
        )?));
        Ok(self)
    }

    /// Replay admitted placements only once this host's CAS and requested processor are ready.
    pub async fn enable_recovery(&self) -> Result<()> {
        let processor = self.processor.clone();
        let replication = self.replication.as_ref().map(Arc::downgrade);
        let files = processor.owner.files().map_err(|error| {
            trove_management::Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(error)))
        })?;
        self.management
            .set_placement_recovery(Arc::new(move |snapshot| {
                processor
                    .check_capability(&snapshot.intent.processing)
                    .ok()?;
                let selected: Arc<dyn trove_management::placement::PlacementProcessor> =
                    match &replication {
                        Some(replication) => replication.upgrade()?,
                        None => processor.clone(),
                    };
                Some((selected, files.clone()))
            }))
            .await
    }

    pub async fn submit(&self, intent: PlacementIntent) -> Result<PlacementSnapshot> {
        if intent.key.execution_node_id != self.processor.owner.identity() {
            return Err(trove_management::Error::Conflict);
        }
        // A durable replay can return an already fixed artifact without tools.
        match self.management.store.placement(&intent.key).await {
            Ok(_) => {}
            Err(trove_management::Error::NotFound) => {
                self.processor.check_capability(&intent.processing)?
            }
            Err(error) => return Err(error),
        }
        self.management.submit_placement(intent).await
    }

    /// This returns the original execution observer. Its wait joins the complete
    /// download/Route/processing tail; obtain the artifact with snapshot afterward.
    pub async fn run(&self, key: &PlacementKey, start: Start) -> Result<Execution> {
        if key.execution_node_id != self.processor.owner.identity() {
            return Err(trove_management::Error::Conflict);
        }
        let processor: Arc<dyn trove_management::placement::PlacementProcessor> =
            match &self.replication {
                Some(replication) => replication.clone(),
                None => self.processor.clone(),
            };
        // Acquire from this processor's Owner before Management can admit work.
        // Neither the Host nor Management admission mutex is held across this await.
        let file_use = self
            .processor
            .owner
            .files()
            .map_err(|error| {
                trove_management::Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(error)))
            })?
            .acquire_use()
            .await
            .map_err(|error| {
                trove_management::Error::Ingest(weft_ingest::Error::Cas(Arc::new(error)))
            })?;
        self.management
            .start_placement(key, start, (processor, file_use))
            .await
    }

    pub async fn snapshot(&self, key: &PlacementKey) -> Result<PlacementSnapshot> {
        self.management.store.placement(key).await
    }

    pub async fn cancel(
        &self,
        key: &PlacementKey,
    ) -> std::result::Result<trove_management::api::Job, trove_management::Failure> {
        // Validate the owner and durable identity before signalling the original
        // command. Failure retains the original Management typed cause.
        self.management.cancel_placement(key).await
    }
}
