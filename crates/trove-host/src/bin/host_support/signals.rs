use crate::host_support::{Error, Result};
use tokio::signal::unix::{Signal, SignalKind, signal};

pub struct Signals {
    interrupt: Signal,
    terminate: Signal,
}
impl Signals {
    pub fn install() -> Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())
                .map_err(|e| Error::io("install SIGINT", e))?,
            terminate: signal(SignalKind::terminate())
                .map_err(|e| Error::io("install SIGTERM", e))?,
        })
    }
    pub async fn wait(&mut self) {
        tokio::select! { _ = self.interrupt.recv() => {}, _ = self.terminate.recv() => {} }
    }
}
