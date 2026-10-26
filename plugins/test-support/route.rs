//! Invocation-bound route fixtures. No production format adapters live here.
#![allow(dead_code)]
use serde_json::{Value, json};
use weft_plugin_sdk::{Call, CancellationToken, Invocation, ProgressReporter};
use weft_route_client::{RouteEndpoint, RouteLease};

pub(crate) fn direct(plugin: &str) -> Value {
    serde_json::to_value(RouteLease {
        plugin_id: plugin.into(),
        request_id: "fixture-request".into(),
        attempt: 1,
        lease_id: "fixture-route".into(),
        node_id: "direct".into(),
        node_revision: "direct-v1".into(),
        engine_generation: 1,
        endpoint: RouteEndpoint::Direct,
    })
    .unwrap()
}

/// The fixture server supplies its origin; only its socket address is leased.
pub(crate) fn mixed(plugin: &str, origin: &str) -> Value {
    let address = origin
        .split_once("://")
        .expect("fixture origin")
        .1
        .trim_end_matches('/')
        .parse()
        .expect("literal fixture socket address");
    let mut lease: RouteLease = serde_json::from_value(direct(plugin)).unwrap();
    lease.node_id = "fixture-node".into();
    lease.node_revision = "fixture-revision".into();
    lease.endpoint = RouteEndpoint::Mixed { address };
    serde_json::to_value(lease).unwrap()
}

pub(crate) fn call(cancelled: CancellationToken) -> Call {
    let invocation = Invocation {
        request_id: "fixture-request".into(),
        attempt: 1,
        lease_id: 1,
        instance_id: "fixture-instance".into(),
        ..Default::default()
    };
    Call {
        progress: ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled,
    }
}

/// Model a host acquiring a lease for this call. Preserve deliberately malformed contexts
/// and endpoint/plugin fields so the provider still performs their admission checks.
pub(crate) fn bind(bytes: Vec<u8>, invocation: &Invocation) -> Vec<u8> {
    let Ok(mut value) = serde_json::from_slice::<Value>(&bytes) else {
        return bytes;
    };
    let Some(route) = value.get_mut("route").and_then(Value::as_object_mut) else {
        return bytes;
    };
    if !route.contains_key("lease_id") {
        return bytes;
    }
    route.insert("request_id".into(), json!(invocation.request_id));
    route.insert("attempt".into(), json!(invocation.attempt));
    serde_json::to_vec(&value).unwrap()
}

/// Direct SDK fixtures explicitly acquire a route for the actual call too.
pub(crate) trait RoutedPlugin: weft_plugin_sdk::Plugin {
    async fn resolve_routed(
        &self,
        call: Call,
        mut request: weft_plugin_sdk::ResolveRequest,
    ) -> Result<weft_plugin_sdk::ResolveResponse, weft_plugin_sdk::ConnectError> {
        request.context = bind(request.context, &call.invocation);
        self.resolve(call, request).await
    }
    async fn discover_routed(
        &self,
        call: Call,
        mut request: weft_plugin_sdk::DiscoverRequest,
    ) -> Result<weft_plugin_sdk::DiscoverResponse, weft_plugin_sdk::ConnectError> {
        request.context = bind(request.context, &call.invocation);
        self.discover(call, request).await
    }
    async fn read_routed(
        &self,
        call: Call,
        mut request: weft_plugin_sdk::ReadRequest,
    ) -> Result<weft_plugin_sdk::PluginStream, weft_plugin_sdk::ConnectError> {
        request.context = bind(request.context, &call.invocation);
        self.read(call, request).await
    }
}
impl<T: weft_plugin_sdk::Plugin> RoutedPlugin for T {}

pub(crate) fn wire_resolve(
    mut request: weft_plugin_sdk::ResolveRequest,
) -> weft_plugin_sdk::ResolveRequest {
    let invocation = request.invocation.as_option().unwrap().clone();
    request.context = bind(request.context, &invocation);
    request
}
pub(crate) fn wire_discover(
    mut request: weft_plugin_sdk::DiscoverRequest,
) -> weft_plugin_sdk::DiscoverRequest {
    let invocation = request.invocation.as_option().unwrap().clone();
    request.context = bind(request.context, &invocation);
    request
}
pub(crate) fn wire_read(mut request: weft_plugin_sdk::ReadRequest) -> weft_plugin_sdk::ReadRequest {
    let invocation = request.invocation.as_option().unwrap().clone();
    request.context = bind(request.context, &invocation);
    request
}

/// Exercise the production parser, without the fixture's invocation binding step.
pub(crate) fn assert_admission(
    plugin: &str,
    mut context: Value,
    parse: impl Fn(&[u8], &Call) -> Result<(), weft_plugin_sdk::ConnectError>,
) {
    use weft_plugin_sdk::ErrorCode;
    let call = call(CancellationToken::new());
    let check = |value: &Value, call: &Call| parse(&serde_json::to_vec(value).unwrap(), call);
    context["route"] = direct(plugin);
    check(&context, &call).unwrap();
    context["route"] = mixed(plugin, "http://127.0.0.1:7890");
    check(&context, &call).unwrap();
    context["route"] = mixed(plugin, "http://[::1]:7890");
    check(&context, &call).unwrap();
    for (field, value) in [
        ("plugin_id", json!("other.plugin")),
        ("request_id", json!("other-request")),
        ("attempt", json!(2)),
    ] {
        let mut invalid = context.clone();
        invalid["route"][field] = value;
        assert_eq!(
            check(&invalid, &call).unwrap_err().code,
            ErrorCode::PermissionDenied,
            "{field}"
        );
    }
    for route in [
        json!({"kind":"direct"}),
        json!({"kind":"proxy","url":"http://127.0.0.1:7890"}),
    ] {
        let mut invalid = context.clone();
        invalid["route"] = route;
        assert_eq!(
            check(&invalid, &call).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    for address in ["192.0.2.1:7890", "127.0.0.1:0"] {
        let mut invalid = context.clone();
        invalid["route"]["endpoint"]["address"] = json!(address);
        assert_eq!(
            check(&invalid, &call).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    for (field, value) in [
        ("lease_id", json!("")),
        ("engine_generation", json!(0)),
        ("attempt", json!(0)),
    ] {
        let mut invalid = context.clone();
        invalid["route"][field] = value;
        assert_eq!(
            check(&invalid, &call).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    let mut invalid = context.clone();
    invalid["route"]["extra"] = json!(true);
    assert_eq!(
        check(&invalid, &call).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    context["route"] = direct(plugin);
    context["route"]["node_revision"] = json!("wrong-direct-revision");
    assert_eq!(
        check(&context, &call).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    context["route"] = direct(plugin);
    call.cancelled.cancel();
    assert_eq!(
        check(&context, &call).unwrap_err().code,
        ErrorCode::Canceled
    );
}
