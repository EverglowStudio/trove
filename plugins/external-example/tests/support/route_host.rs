//! Real Host/SDK calls, with the route fixture bound to the submitted Attempt.
#![allow(dead_code)]
use std::time::Duration;
use weft_plugin_host::{Attempt, Error, PluginHandle, ReadStream};
use weft_plugin_sdk::{
    DiscoverRequest, DiscoverResponse, ReadRequest, ResolveRequest, ResolveResponse,
};

pub(crate) trait RoutedHost {
    async fn resolve_routed(
        &self,
        attempt: &Attempt,
        request: ResolveRequest,
        timeout: Duration,
    ) -> Result<ResolveResponse, Error>;
    async fn discover_routed(
        &self,
        attempt: &Attempt,
        request: DiscoverRequest,
        timeout: Duration,
    ) -> Result<DiscoverResponse, Error>;
    fn read_routed(
        &self,
        attempt: &Attempt,
        request: ReadRequest,
        timeout: Duration,
    ) -> Result<ReadStream, Error>;
}
impl RoutedHost for PluginHandle {
    async fn resolve_routed(
        &self,
        attempt: &Attempt,
        mut request: ResolveRequest,
        timeout: Duration,
    ) -> Result<ResolveResponse, Error> {
        request.context = crate::route_fixture::bind(request.context, &attempt.invocation());
        self.resolve(attempt, request, timeout).await
    }
    async fn discover_routed(
        &self,
        attempt: &Attempt,
        mut request: DiscoverRequest,
        timeout: Duration,
    ) -> Result<DiscoverResponse, Error> {
        request.context = crate::route_fixture::bind(request.context, &attempt.invocation());
        self.discover(attempt, request, timeout).await
    }
    fn read_routed(
        &self,
        attempt: &Attempt,
        mut request: ReadRequest,
        timeout: Duration,
    ) -> Result<ReadStream, Error> {
        request.context = crate::route_fixture::bind(request.context, &attempt.invocation());
        self.read(attempt, request, timeout)
    }
}
