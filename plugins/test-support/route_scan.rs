//! Scan fixtures acquire the same typed route as ordinary Host calls.
use std::time::Duration;
use trove_integration_protocol::{ScanStepRequest, ScanStepResponse};
use trove_integration_sdk::{CallError, Client};
use weft_plugin_host::Attempt;

pub(crate) trait RoutedScan {
    async fn scan_step_routed(
        &self,
        attempt: &Attempt,
        request: ScanStepRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<ScanStepResponse, CallError>;
}
impl RoutedScan for Client {
    async fn scan_step_routed(
        &self,
        attempt: &Attempt,
        request: ScanStepRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<ScanStepResponse, CallError> {
        let context = crate::route_fixture::bind(context, &attempt.invocation());
        self.scan_step(attempt, request, context, timeout).await
    }
}
