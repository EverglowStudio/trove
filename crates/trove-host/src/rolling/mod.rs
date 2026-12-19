//! Whole-host rolling upgrade runtime for Trove NAS.
//!
//! Coordinates three decoupled components that outlive individual active host slots:
//! - [`transfer`]: Detached per-transfer workers preserving in-flight plugin streams
//!   across host cutover and exit, fenced by `<cas_root>/writer.epoch`.
//! - [`supervisor`]: Replaceable UDS supervisor spawning and reaping detached transfer
//!   workers without zombie accumulation.
//! - [`ingress`]: Stable L7 HTTP/2 + HTTP/1.1 TLS reverse proxy, client UDS forwarders,
//!   and `SCM_RIGHTS` live listener handoff for hot self-replacement.

mod common;
pub mod ingress;
pub mod supervisor;
pub mod transfer;

pub use ingress::{
    BackendHttpProtocol, BackendTarget, HandoffListenerKind, Ingress, IngressClient, IngressConfig,
    IngressError, IngressHandoffResult, IngressHandoffState, IngressRequest, IngressResponse,
    IngressStatus, IngressSwitchResult, PersistedIngressState, SlotEndpoints,
};
pub use supervisor::{
    SpawnResult, SupervisorError, SupervisorRequest, SupervisorResponse, SupervisorStatus,
    TransferSummary, WorkerSupervisor, WorkerSupervisorClient, WorkerSupervisorConfig,
};
pub use transfer::{
    TransferClient, TransferError, TransferOperation, TransferPhase, TransferPluginEndpoint,
    TransferRegistry, TransferRequest, TransferResponse, TransferSpec, TransferState,
    TransferTargetMetadata, TransferWorker,
};
