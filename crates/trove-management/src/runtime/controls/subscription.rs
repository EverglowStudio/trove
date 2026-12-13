//! Private, one-shot route feed retrieval through an explicitly chosen host lease.
use super::*;
use tracing::instrument::WithSubscriber;
use url::Url;
use weft_route::{
    AcquireRoute, MAX_SUBSCRIPTION_BYTES, RouteCatalog, RouteEndpoint, RouteError, RouteSelection,
    parse_subscription, validate_route_id,
};

const DEADLINE: Duration = Duration::from_secs(20);
const USER_AGENT: &str = "clash-verge/v2.4.0";

pub(super) fn validated_url(raw: &str) -> Result<Url> {
    let invalid = || Error::Invalid("invalid route subscription URL");
    let authority = raw
        .strip_prefix("https://")
        .ok_or_else(invalid)?
        .split(['/', '?', '#'])
        .next()
        .ok_or_else(invalid)?;
    if raw.len() > 8192
        || authority.is_empty()
        || authority.contains('@')
        || authority.ends_with(':')
        || raw.contains('\\')
        || raw.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(invalid());
    }
    // The URL parser normally repairs malformed escapes and other syntax
    // violations. Reject these before sending a request.
    let violation = std::cell::Cell::new(false);
    let url = Url::options()
        .syntax_violation_callback(Some(&|_| violation.set(true)))
        .parse(raw)
        .map_err(|_| invalid())?;
    if violation.get()
        || url.scheme() != "https"
        || url.host().is_none()
        || url.port() == Some(0)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(url)
}

fn selection(route: Option<&RouteChoice>) -> Result<RouteSelection> {
    let route = route.ok_or(Error::Invalid("explicit route required"))?;
    store::known_fields(route)?;
    match &route.selection {
        Some(route_choice::Selection::Direct(true)) => Ok(RouteSelection::Direct),
        Some(route_choice::Selection::Node(id)) if id != "direct" => {
            validate_route_id(id).map_err(RouteError::from)?;
            Ok(RouteSelection::Node(id.clone()))
        }
        _ => Err(Error::Invalid("select direct or an existing route node")),
    }
}

fn stored_feed(catalog: &RouteCatalog, id: &str) -> Result<(String, u16)> {
    let subscription = catalog
        .subscriptions
        .iter()
        .find(|sub| sub.id == id)
        .ok_or(Error::NotFound)?;
    let first_port = catalog
        .nodes
        .iter()
        .filter(|node| node.subscription_id == id)
        .map(|node| node.mixed_port)
        .min()
        .ok_or(Error::Schema)?;
    Ok((subscription.url.clone(), first_port))
}

impl Management {
    pub async fn subscribe_routes(&self, request: RouteSubscribe) -> Result<()> {
        store::known_fields(&request)?;
        let port = u16::try_from(request.first_port)
            .ok()
            .filter(|port| *port != 0)
            .ok_or(Error::Invalid("route port"))?;
        self.fetch_routes(
            request.subscription_id,
            Some((request.url, port)),
            selection(request.route.as_option())?,
        )
        .await
    }

    pub async fn refresh_routes(&self, request: RouteRefresh) -> Result<()> {
        store::known_fields(&request)?;
        self.fetch_routes(
            request.subscription_id,
            None,
            selection(request.route.as_option())?,
        )
        .await
    }

    async fn fetch_routes(
        &self,
        id: String,
        new_feed: Option<(String, u16)>,
        via: RouteSelection,
    ) -> Result<()> {
        let _work = self.admit_work()?;
        validate_route_id(&id).map_err(RouteError::from)?;
        let runtime = self.route_runtime()?;
        // Serialize only feed replacements. Enable/disable and pool controls
        // remain available throughout the download, including lease revocation.
        let _import = self.route_import.try_lock().map_err(|_| Error::Conflict)?;
        let state = self
            .platform
            .route_catalog()
            .await
            .map_err(RouteError::from)?;
        let catalog = state.candidate.as_ref().unwrap_or(&state.active);
        let (url, port) = match new_feed {
            Some(_) if catalog.subscriptions.iter().any(|sub| sub.id == id) => {
                return Err(Error::Conflict);
            }
            Some(feed) => feed,
            None => stored_feed(catalog, &id)?,
        };
        let parsed = validated_url(&url)?;
        let content = download(runtime, via, parsed, &self.stop).await?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        // Recheck after I/O in case a local platform admin changed the feed.
        let latest = self
            .platform
            .route_catalog()
            .await
            .map_err(RouteError::from)?;
        let current = latest.candidate.as_ref().unwrap_or(&latest.active);
        if catalog.subscriptions.iter().find(|sub| sub.id == id)
            != current.subscriptions.iter().find(|sub| sub.id == id)
        {
            return Err(Error::Conflict);
        }
        if !replacement_changed(current, &id, &url, &content, port)? {
            return Ok(());
        }
        // The actor reparses against its latest candidate and drains old leases
        // before activation. Never stage a snapshot taken before network I/O.
        runtime.import_subscription(id, url, content, port).await?;
        Ok(())
    }
}

fn replacement_changed(
    catalog: &RouteCatalog,
    id: &str,
    url: &str,
    content: &[u8],
    port: u16,
) -> Result<bool> {
    let next = parse_subscription(catalog, id, url, content, port)?;
    // Pools are not the only references. Provider overrides, Catalog policies
    // and frozen jobs may each name an individual node, even while disabled.
    if catalog
        .nodes
        .iter()
        .any(|old| old.subscription_id == id && !next.nodes.iter().any(|new| new.id == old.id))
    {
        return Err(Error::Conflict);
    }
    // Identical documents do not need a new engine generation or a drain.
    Ok(catalog.subscriptions.iter().find(|sub| sub.id == id)
        != next.subscriptions.iter().find(|sub| sub.id == id))
}

async fn download(
    runtime: &RouteRuntime,
    via: RouteSelection,
    url: Url,
    stop: &CancellationToken,
) -> Result<Vec<u8>> {
    let deadline = tokio::time::Instant::now() + DEADLINE;
    let request = AcquireRoute {
        plugin_id: "trove.route-subscription".into(),
        request_id: uuid::Uuid::now_v7().to_string(),
        attempt: 1,
        selection: via,
    };
    let permit = tokio::time::timeout_at(deadline, runtime.acquire(request, stop.clone()))
        .await
        .map_err(|_| RouteError::Subscription)??;
    let revoked = permit.cancellation();
    let fetch =
        get_document(&permit.lease().endpoint, url).with_subscriber(tracing::Dispatch::none());
    let result = tokio::select! { biased;
        _ = stop.cancelled() => Err(Error::Closed),
        _ = revoked.cancelled() => Err(RouteError::Cancelled.into()),
        result = tokio::time::timeout_at(deadline, fetch) => result.unwrap_or_else(|_| Err(RouteError::Subscription.into())),
    };
    Error::combine(
        result,
        permit.release_and_retire().await.map_err(Error::from),
    )
}

async fn get_document(endpoint: &RouteEndpoint, url: Url) -> Result<Vec<u8>> {
    // RouteClient follows cross-origin redirects, so bind reqwest directly to
    // the issued endpoint and reject all redirects for this secret-bearing GET.
    let mut builder = reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .timeout(DEADLINE);
    if let RouteEndpoint::Mixed { address } = endpoint {
        let proxy = reqwest::Proxy::all(format!("http://{address}"))
            .map_err(|_| RouteError::Subscription)?
            .no_proxy(None);
        builder = builder.proxy(proxy);
    }
    let client = builder.build().map_err(|_| RouteError::Subscription)?;
    let response = request(&client, url)
        .send()
        .await
        .map_err(|_| RouteError::Subscription)?;
    read_document(response).await
}

fn request(client: &reqwest::Client, url: Url) -> reqwest::RequestBuilder {
    client
        .get(url)
        .header(reqwest::header::USER_AGENT, USER_AGENT)
}

async fn read_document(mut response: reqwest::Response) -> Result<Vec<u8>> {
    if response.status() != reqwest::StatusCode::OK
        || response
            .content_length()
            .is_some_and(|n| n > MAX_SUBSCRIPTION_BYTES as u64)
    {
        return Err(RouteError::Subscription.into());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| RouteError::Subscription)?
    {
        if chunk.len() > MAX_SUBSCRIPTION_BYTES - bytes.len() {
            return Err(RouteError::Subscription.into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests;
