mod subscription;

use super::*;
use weft_route::RouteStore;

impl Management {
    pub async fn routes(&self) -> Result<RouteList> {
        let catalog = self
            .platform
            .route_catalog()
            .await
            .map_err(weft_route::RouteError::from)?;
        let status = self
            .routes_runtime()
            .map(|runtime| runtime.status().borrow().clone());
        Ok(route_list(catalog, status))
    }
    fn route_runtime(&self) -> Result<&RouteRuntime> {
        self.routes_runtime()
            .map(Arc::as_ref)
            .ok_or(Error::Invalid("route runtime is not attached"))
    }
    pub async fn enable_route(&self, request: RouteEnable) -> Result<()> {
        self.route_runtime()?
            .set_enabled(request.node_id, request.enabled)
            .await?;
        Ok(())
    }
    pub async fn put_route_pool(&self, request: RoutePool) -> Result<()> {
        self.route_runtime()?
            .put_pool(weft_route::RoutePool {
                id: request.id,
                node_ids: request.node_ids,
                selected_node: request.selected_node,
            })
            .await?;
        Ok(())
    }
    pub async fn import_routes(&self, request: RouteImport) -> Result<()> {
        subscription::validated_url(&request.url)?;
        let _import = self.route_import.try_lock().map_err(|_| Error::Conflict)?;
        let port = u16::try_from(request.first_port).map_err(|_| Error::Invalid("route port"))?;
        self.route_runtime()?
            .import_subscription(request.subscription_id, request.url, request.content, port)
            .await?;
        Ok(())
    }
    pub fn log_status(&self) -> LogStatus {
        let status = self.logging.observer().status();
        if matches!(status, weft_host_logging::Status::Running) {
            tracing::dispatcher::with_default(
                &self.logging.dispatch(),
                weft_core::diagnostics::emit_snapshot,
            );
        }
        // Include losses from this export. A terminal status query must not
        // enqueue more records after the host has drained its logger.
        let counts = self.logging.counts();
        let state = match status {
            weft_host_logging::Status::Running => "running",
            weft_host_logging::Status::Closing => "closing",
            weft_host_logging::Status::Closed(_) => "closed",
            weft_host_logging::Status::Failed(_) => "failed",
        };
        LogStatus {
            state: state.into(),
            dropped: counts.dropped,
            oversized: counts.oversized,
            io_errors: counts.io_errors,
            process_session: operations::PROCESS_SESSION.clone(),
            sampled_at_ms: self.store.now_ms(),
            host_run_id: self.logging.run_id().to_string(),
            ..Default::default()
        }
    }
    pub fn set_log_filter(&self, request: LogFilter) -> Result<LogStatus> {
        self.logging.set_filter(&request.filter)?;
        Ok(self.log_status())
    }
    pub(crate) fn dispatch(&self) -> tracing::Dispatch {
        self.logging.dispatch()
    }
}

fn route_list(
    catalog: weft_route::RouteCatalogState,
    status: Option<weft_route::RouteStatus>,
) -> RouteList {
    RouteList {
        candidate_pending: catalog.candidate.is_some(),
        subscriptions: catalog
            .active
            .subscriptions
            .iter()
            .map(|subscription| RouteSubscriptionSummary {
                node_count: catalog
                    .active
                    .nodes
                    .iter()
                    .filter(|node| node.subscription_id == subscription.id)
                    .count() as u32,
                id: subscription.id.clone(),
                ..Default::default()
            })
            .collect(),
        nodes: catalog
            .active
            .nodes
            .into_iter()
            .map(|node| RouteNode {
                name: weft_route::public_route_name(&node, &catalog.active.subscriptions)
                    .unwrap_or_default()
                    .to_owned(),
                id: node.id,
                subscription_id: node.subscription_id,
                enabled: node.enabled,
                ..Default::default()
            })
            .collect(),
        pools: catalog
            .active
            .pools
            .into_iter()
            .map(|pool| RoutePool {
                id: pool.id,
                node_ids: pool.node_ids,
                selected_node: pool.selected_node,
                ..Default::default()
            })
            .collect(),
        direct_enabled: catalog.active.direct_enabled,
        generation: catalog.generation,
        active: status.as_ref().map_or(0, |s| s.active_leases as u64),
        queued: status.as_ref().map_or(0, |s| s.queued_leases as u64),
        closed: status.as_ref().is_none_or(|s| s.closed),
        failure: status.and_then(|s| s.failure).map(|e| e.to_string()),
        ..Default::default()
    }
}
