use crate::protocol::{self, *};
use std::{result::Result, time::Duration};
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{ActionRequest, Invocation};

#[derive(Debug, Clone)]
pub struct CallCorrelation {
    /// Caller request identity; lease_id is zero before the original host Open.
    pub requested_invocation: Invocation,
    pub delivered_invocation: Option<Invocation>,
    pub request_digest: Option<Digest>,
    pub dispatch: Option<DispatchCorrelation>,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum CallFailure {
    #[error("integration protocol validation failed: {0}")]
    Protocol(#[source] protocol::Error),
    #[error("plugin call failed: {0}")]
    Transport(#[source] weft_plugin_host::Error),
}

/// Any error after the actor's fence remains uncertain. Only a validated typed
/// DispatchOutcome::NotSent can assert ExecuteNotStarted; strings never do.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{source}")]
pub struct CallError {
    pub correlation: Box<CallCorrelation>,
    #[source]
    pub source: CallFailure,
}

#[derive(Clone)]
pub struct Client {
    handle: PluginHandle,
    descriptor: Descriptor,
}
impl Client {
    /// Exactly one Describe on the supplied handle. This does not register,
    /// spawn, retry or reconnect a provider under a different lease.
    pub async fn attach(
        handle: PluginHandle,
        describe_attempt: &Attempt,
        timeout: Duration,
    ) -> Result<Self, CallError> {
        let expected = ProviderIdentity {
            provider_id: handle.manifest().plugin_id.clone(),
            artifact: handle.manifest().artifact.clone(),
        };
        let response = invoke(
            &handle,
            None,
            describe_attempt,
            Request::Describe(DescribeRequest { expected }),
            Vec::new(),
            timeout,
        )
        .await?;
        let Response::Describe(descriptor) = response else {
            unreachable!("invoke checks response method")
        };
        Ok(Self { handle, descriptor })
    }
    pub fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }
    pub fn handle(&self) -> &PluginHandle {
        &self.handle
    }

    pub async fn session(
        &self,
        attempt: &Attempt,
        request: SessionRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<SessionResponse, CallError> {
        let value = invoke(
            &self.handle,
            Some(&self.descriptor),
            attempt,
            Request::Session(request),
            context,
            timeout,
        )
        .await?;
        let Response::Session(value) = value else {
            unreachable!("invoke checks response method")
        };
        Ok(value)
    }
    pub async fn account_inventory(
        &self,
        attempt: &Attempt,
        request: InventoryRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<InventoryResponse, CallError> {
        let response = invoke(
            &self.handle,
            Some(&self.descriptor),
            attempt,
            Request::AccountInventory(request),
            context,
            timeout,
        )
        .await?;
        let Response::AccountInventory(value) = response else {
            unreachable!("invoke checks response method")
        };
        Ok(value)
    }
    pub async fn quote(
        &self,
        attempt: &Attempt,
        request: QuoteRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<QuoteResponse, CallError> {
        let value = invoke(
            &self.handle,
            Some(&self.descriptor),
            attempt,
            Request::Quote(request),
            context,
            timeout,
        )
        .await?;
        let Response::Quote(value) = value else {
            unreachable!("invoke checks response method")
        };
        Ok(value)
    }
    pub async fn dispatch(
        &self,
        attempt: &Attempt,
        request: DispatchRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<DispatchResponse, CallError> {
        let value = invoke(
            &self.handle,
            Some(&self.descriptor),
            attempt,
            Request::Dispatch(request),
            context,
            timeout,
        )
        .await?;
        let Response::Dispatch(value) = value else {
            unreachable!("invoke checks response method")
        };
        Ok(value)
    }
    pub async fn inspect_external(
        &self,
        attempt: &Attempt,
        request: InspectExternalRequest,
        context: Vec<u8>,
        timeout: Duration,
    ) -> Result<InspectExternalResponse, CallError> {
        let value = invoke(
            &self.handle,
            Some(&self.descriptor),
            attempt,
            Request::InspectExternal(request),
            context,
            timeout,
        )
        .await?;
        let Response::InspectExternal(value) = value else {
            unreachable!("invoke checks response method")
        };
        Ok(value)
    }
}

async fn invoke(
    handle: &PluginHandle,
    descriptor: Option<&Descriptor>,
    attempt: &Attempt,
    request: Request,
    context: Vec<u8>,
    timeout: Duration,
) -> Result<Response, CallError> {
    let mut correlation = CallCorrelation {
        requested_invocation: attempt.invocation(),
        delivered_invocation: None,
        request_digest: None,
        dispatch: match &request {
            Request::Dispatch(r) => Some(r.dispatch.clone()),
            Request::InspectExternal(r) => Some(r.accepted.dispatch.clone()),
            _ => None,
        },
    };
    let protocol_error = |source, correlation: &CallCorrelation| CallError {
        correlation: Box::new(correlation.clone()),
        source: CallFailure::Protocol(source),
    };
    let transport_error = |source, correlation: &CallCorrelation| CallError {
        correlation: Box::new(correlation.clone()),
        source: CallFailure::Transport(source),
    };
    attempt
        .ensure_current()
        .map_err(|e| transport_error(e, &correlation))?;
    if !handle.manifest().capabilities.iter().any(|c| c == "action") {
        return Err(protocol_error(
            protocol::Error::Unsupported("manifest action"),
            &correlation,
        ));
    }
    if let Some(descriptor) = descriptor {
        if descriptor.provider.provider_id != handle.manifest().plugin_id
            || descriptor.provider.artifact != handle.manifest().artifact
        {
            return Err(protocol_error(
                protocol::Error::Mismatch("manifest descriptor"),
                &correlation,
            ));
        }
        validate_request(&request, descriptor).map_err(|e| protocol_error(e, &correlation))?;
    }
    let envelope = RequestEnvelope {
        version: VERSION,
        context_digest: digest_bytes(&context),
        request,
    };
    let payload = encode_request(&envelope).map_err(|e| protocol_error(e, &correlation))?;
    let expected_digest = digest(&envelope).map_err(|e| protocol_error(e, &correlation))?;
    correlation.request_digest = Some(expected_digest);
    // The original host owns Open, cancellation, cleanup, deadline and delivery
    // fencing. This is the only transport call, including for external Dispatch.
    let result = handle
        .action(
            attempt,
            ActionRequest {
                action: ACTION.into(),
                payload,
                context,
                ..Default::default()
            },
            timeout,
        )
        .await
        .map_err(|e| transport_error(e, &correlation))?;
    correlation.delivered_invocation = result.invocation.as_option().cloned();
    let response = decode_response(&result.payload).map_err(|e| protocol_error(e, &correlation))?;
    if response.request_digest != expected_digest {
        return Err(protocol_error(
            protocol::Error::Mismatch("request digest echo"),
            &correlation,
        ));
    }
    let actual_descriptor = match (descriptor, &response.response) {
        (Some(d), _) => d,
        (None, Response::Describe(d)) => d,
        _ => {
            return Err(protocol_error(
                protocol::Error::Mismatch("Describe response"),
                &correlation,
            ));
        }
    };
    validate_response(&envelope.request, &response.response, actual_descriptor)
        .map_err(|e| protocol_error(e, &correlation))?;
    attempt
        .ensure_current()
        .map_err(|e| transport_error(e, &correlation))?;
    Ok(response.response)
}
