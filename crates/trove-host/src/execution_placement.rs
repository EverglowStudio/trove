//! Bounded placement processing over the existing Management/P12/RemoteRemux owner.
mod processing;
pub mod replication;

use std::sync::Arc;
use trove_management::{
    Execution, Management, Result,
    api::Start,
    placement::{PlacementIntent, PlacementKey, PlacementSnapshot},
};
use weft_core::service::Owner;
use weft_ingest::IngestRuntime;

/// Same-node composition only. Host/NAS construction supplies its existing
/// instances; remote control must call that node's explicitly authorized router.
pub struct ExecutionPlacement {
    management: Arc<Management>,
    processor: Arc<processing::Processor>,
    replication: Option<Arc<replication::Replication>>,
}

impl ExecutionPlacement {
    pub fn new(
        management: Arc<Management>,
        owner: Arc<Owner>,
        ingest: Arc<IngestRuntime>,
        remux: Option<Arc<crate::remote_remux::RemoteRemux>>,
    ) -> Self {
        Self {
            management,
            replication: None,
            processor: Arc::new(processing::Processor {
                owner,
                ingest,
                remux,
            }),
        }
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
        self.management.start_placement(key, start, processor).await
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
