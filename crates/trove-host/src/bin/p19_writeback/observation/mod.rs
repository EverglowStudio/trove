//! Bounded, read-only observations of the original Mac FileHost and coordinator.
mod rpc;
mod window;
mod wire;

pub use super::wire::api;
use super::{invalid, mismatch, types::PeerInstance};
use crate::p19_support::{Error, Result};
use futures::{FutureExt, future::BoxFuture};
pub(super) use rpc::register;
use std::sync::{Arc, Mutex};
use weft_core::{ErrorCode, items::ItemSpaceKey};
use weft_file_host::FileHost;

type ReadCompletion = futures::future::Shared<BoxFuture<'static, Result<ReadReply>>>;

#[derive(Clone)]
enum ReadReply {
    Current(Box<api::CurrentPage>),
    Acknowledgements(api::ReadAcknowledgementsReply),
}

enum ReadRequest {
    Current(api::ReadCurrentRequest),
    Acknowledgements(api::ReadAcknowledgementsRequest),
}

#[derive(Default)]
struct Reads {
    closed: bool,
    active: Option<ReadCompletion>,
    failure: Option<Error>,
}

/// Only the role can construct, append or close this read-only product handle.
/// No query starts a receiver, acknowledges a receipt, or delays retirement.
pub struct Observation {
    files: Arc<FileHost>,
    source: PeerInstance,
    space: ItemSpaceKey,
    mount_id: String,
    window: Mutex<window::Window>,
    reads: Mutex<Reads>,
}

impl Observation {
    pub(in crate::p19_writeback) fn new(
        files: Arc<FileHost>,
        source: PeerInstance,
        space: ItemSpaceKey,
        mount_id: String,
    ) -> Arc<Self> {
        Arc::new(Self {
            files,
            source,
            space,
            mount_id,
            window: Mutex::new(window::Window::default()),
            reads: Mutex::new(Reads::default()),
        })
    }

    pub async fn read_current(
        self: &Arc<Self>,
        request: api::ReadCurrentRequest,
    ) -> Result<api::CurrentPage> {
        self.validate(request.expected_mac.as_option(), request.limit)?;
        if request
            .expected_mac
            .as_option()
            .is_none_or(|p| p.service_generation != self.source.service_generation)
        {
            return Err(mismatch());
        }
        if !request.after.is_empty() && !super::types::uuid(&request.after) {
            return Err(invalid());
        }
        wire::require_frame(&request)?;
        match self.admit(ReadRequest::Current(request))?.await? {
            ReadReply::Current(page) => Ok(*page),
            ReadReply::Acknowledgements(_) => Err(mismatch()),
        }
    }

    pub(in crate::p19_writeback) fn bound_to(
        &self,
        files: &Arc<FileHost>,
        source: &PeerInstance,
        space: &ItemSpaceKey,
        mount_id: &str,
    ) -> bool {
        Arc::ptr_eq(&self.files, files)
            && self.source == *source
            && self.space == *space
            && self.mount_id == mount_id
    }

    pub async fn read_acknowledgements(
        self: &Arc<Self>,
        request: api::ReadAcknowledgementsRequest,
    ) -> Result<api::ReadAcknowledgementsReply> {
        self.validate(request.expected_mac.as_option(), request.limit)?;
        wire::require_frame(&request)?;
        match self.admit(ReadRequest::Acknowledgements(request))?.await? {
            ReadReply::Acknowledgements(page) => Ok(page),
            ReadReply::Current(_) => Err(mismatch()),
        }
    }

    #[cfg(test)]
    pub fn current_completion_for_contract(
        &self,
    ) -> impl Future<Output = Result<api::CurrentPage>> + use<> {
        let done = self
            .reads
            .lock()
            .expect("contract read completion")
            .active
            .clone()
            .expect("admitted real read");
        async move {
            match done.await? {
                ReadReply::Current(page) => Ok(*page),
                ReadReply::Acknowledgements(_) => Err(mismatch()),
            }
        }
    }

    /// Explicit codec fault injection; the next record must still originate at
    /// the production coordinator's successful real Ready/writeback ACK boundary.
    #[cfg(test)]
    pub fn fail_next_encoding_for_contract(&self) {
        self.window
            .lock()
            .expect("contract codec fault")
            .fail_next_encoding = true;
    }

    fn validate(&self, expected: Option<&api::PeerInstance>, limit: u32) -> Result<()> {
        let expected = expected.ok_or_else(invalid)?;
        if !(1..=128).contains(&limit)
            || !super::types::component(&expected.node_id)
            || !super::types::uuid(&expected.service_generation)
        {
            return Err(invalid());
        }
        if expected.node_id != self.source.node_id {
            return Err(mismatch());
        }
        Ok(())
    }

    fn admit(self: &Arc<Self>, request: ReadRequest) -> Result<ReadCompletion> {
        let mut reads = self.reads.lock().expect("observation read admission");
        if reads.closed {
            return Err(super::cancelled());
        }
        // Poll only the retained join, never database work under this mutex.
        // This also reaps a finished task whose RPC observer disappeared.
        if let Some(done) = reads.active.as_ref()
            && let Some(result) = done.clone().now_or_never()
        {
            reads.remember(&result);
            reads.active = None;
        }
        if reads.active.is_some() {
            return Err(weft_core::ConnectError::resource_exhausted(
                "writeback observation read already active",
            )
            .into());
        }
        let owned = self.clone();
        // One request-owned task, no queue or background observation actor.
        // Its join remains owned after caller/server cancellation.
        let task = tokio::spawn(async move { owned.read(request).await });
        let done = async move { task.await? }.boxed().shared();
        reads.active = Some(done.clone());
        Ok(done)
    }

    async fn read(&self, request: ReadRequest) -> Result<ReadReply> {
        match request {
            ReadRequest::Current(request) => {
                let page = self
                    .files
                    .writeback_page(request.after, request.limit)
                    .await?;
                let page = wire::current(page, &self.source, &self.space, &self.mount_id)?;
                wire::require_frame(&page)?;
                Ok(ReadReply::Current(Box::new(page)))
            }
            ReadRequest::Acknowledgements(request) => {
                use api::read_acknowledgements_reply::Result as Value;
                let reply = if request
                    .expected_mac
                    .as_option()
                    .is_none_or(|p| p.service_generation != self.source.service_generation)
                {
                    api::ReadAcknowledgementsReply {
                        result: Some(Value::GenerationChanged(Box::new(api::GenerationChanged {
                            actual_source: Some(wire::peer(&self.source)).into(),
                            ..Default::default()
                        }))),
                        ..Default::default()
                    }
                } else {
                    // Copy only the bounded retained records. Encoding and network
                    // output do not hold the window or FileHost snapshot locks.
                    let snapshot = match self.window.lock() {
                        Ok(window) => window.snapshot()?,
                        Err(poisoned) => {
                            let mut window = poisoned.into_inner();
                            window.disable();
                            window.snapshot()?
                        }
                    };
                    snapshot.page(
                        &self.source,
                        &self.space,
                        &self.mount_id,
                        request.after_sequence,
                        request.limit,
                    )?
                };
                wire::require_frame(&reply)?;
                Ok(ReadReply::Acknowledgements(reply))
            }
        }
    }

    /// The coordinator calls this synchronously ONLY after its exact ACK await.
    /// Observation encoding/size failure never changes the successful writeback result.
    pub(in crate::p19_writeback) fn acknowledged(&self, ready: &super::types::Ready) {
        let mut window = match self.window.lock() {
            Ok(window) => window,
            Err(poisoned) => {
                let mut window = poisoned.into_inner();
                window.disable();
                return;
            }
        };
        window.append(wire::received(ready));
    }

    pub(in crate::p19_writeback) fn begin_close(&self) {
        self.reads.lock().expect("observation read close").closed = true;
    }

    pub(in crate::p19_writeback) async fn drain(&self) -> Result<()> {
        self.begin_close();
        let active = self
            .reads
            .lock()
            .expect("observation read drain")
            .active
            .clone();
        let result = match active {
            Some(active) => Some(active.await),
            None => None,
        };
        let mut reads = self.reads.lock().expect("observation read drained");
        if let Some(result) = result {
            reads.remember(&result);
        }
        reads.active = None;
        match &reads.failure {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }
}

impl Reads {
    fn remember(&mut self, result: &Result<ReadReply>) {
        let Err(error) = result else { return };
        // Invalid cursors/lifecycle probes/finite observation limits are query
        // results, not supervisor failures. Preserve unexpected owned failures.
        let expected = match error {
            Error::Connect(error) => matches!(
                error.code,
                ErrorCode::InvalidArgument
                    | ErrorCode::FailedPrecondition
                    | ErrorCode::ResourceExhausted
                    | ErrorCode::Canceled
            ),
            Error::FileHost(error) => matches!(
                error.as_ref(),
                weft_file_host::Error::Closed | weft_file_host::Error::Conflict
            ),
            _ => false,
        };
        if !expected && self.failure.is_none() {
            self.failure = Some(error.clone());
        }
    }
}
