use super::*;
use tokio::sync::{Semaphore, SemaphorePermit};

// All placement handles on this node share the same FIFO queue. Backpressure
// starts after the source run has released its provider, route and download slot.
pub(super) struct ProcessingQueue {
    waiting: Semaphore,
    workers: Semaphore,
}
impl ProcessingQueue {
    pub(super) fn new() -> Self {
        Self {
            waiting: Semaphore::new(32),
            workers: Semaphore::new(2),
        }
    }
    pub(super) async fn acquire(
        &self,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<SemaphorePermit<'_>> {
        let queue = async {
            let waiting = self.waiting.acquire().await.map_err(|_| Error::Closed)?;
            let worker = self.workers.acquire().await.map_err(|_| Error::Closed)?;
            drop(waiting);
            Ok(worker)
        };
        tokio::select! {biased;
            _=cancel.cancelled()=>Err(Error::Ingest(weft_ingest::Error::Cancelled)),
            _=shutdown.cancelled()=>Err(Error::Closed),
            result=queue=>result,
        }
    }
}
