use crate::{Integration, protocol::*};
use std::result::Result;
use weft_plugin_sdk::{
    ActionRequest, ActionResponse, Call, ConnectError, check_action_request, check_action_response,
    check_echo,
};

fn input_error(error: Error) -> ConnectError {
    match error {
        Error::Unsupported(_) => ConnectError::unimplemented("unsupported integration contract"),
        Error::Limit(_) => ConnectError::resource_exhausted("integration bound exceeded"),
        Error::Mismatch(_) => ConnectError::failed_precondition("integration association mismatch"),
        Error::Invalid(_) | Error::Encoding(_) => {
            ConnectError::invalid_argument("invalid integration input")
        }
    }
}

/// Delegate to this from the existing Plugin::action. No new tasks, guard,
/// registry, server or cleanup hook is created. Business errors stay business
/// errors; the original runtime invokes Plugin::finish_call after this drops.
pub async fn dispatch<P: Integration>(
    provider: &P,
    call: Call,
    request: ActionRequest,
) -> Result<ActionResponse, ConnectError> {
    check_action_request(&request)?;
    if request.action != ACTION {
        return Err(ConnectError::unimplemented(
            "integration action unavailable",
        ));
    }
    check_echo(request.invocation.as_option(), &call.invocation)?;
    if call.invocation.lease_id == 0 || call.invocation.instance_id.is_empty() {
        return Err(ConnectError::failed_precondition(
            "integration requires an open exact lease",
        ));
    }
    let envelope = decode_request(&request.payload).map_err(input_error)?;
    if envelope.context_digest != digest_bytes(&request.context) {
        return Err(ConnectError::failed_precondition(
            "integration context mismatch",
        ));
    }
    let descriptor = provider.descriptor();
    validate_request(&envelope.request, &descriptor).map_err(input_error)?;
    let request_digest = digest(&envelope).map_err(input_error)?;
    let invocation = call.invocation.clone();
    let response = match envelope.request.clone() {
        Request::Describe(_) => Response::Describe(descriptor.clone()),
        Request::Session(value) => {
            Response::Session(provider.session(call, value, request.context).await?)
        }
        Request::Quote(value) => {
            Response::Quote(provider.quote(call, value, request.context).await?)
        }
        Request::Dispatch(value) => {
            Response::Dispatch(provider.dispatch(call, value, request.context).await?)
        }
        Request::InspectExternal(value) => Response::InspectExternal(
            provider
                .inspect_external(call, value, request.context)
                .await?,
        ),
        Request::AccountInventory(value) => {
            if call.account_ref() != Some(value.access.account.id.to_string().as_str()) {
                return Err(ConnectError::unauthenticated(
                    "inventory requires a lease for the requested account",
                ));
            }
            Response::AccountInventory(
                provider
                    .account_inventory(call, value, request.context)
                    .await?,
            )
        }
    };
    validate_response(&envelope.request, &response, &descriptor)
        .map_err(|_| ConnectError::data_loss("invalid integration response"))?;
    let payload = encode_response(&ResponseEnvelope {
        version: VERSION,
        request_digest,
        response,
    })
    .map_err(|_| ConnectError::resource_exhausted("integration response bound exceeded"))?;
    let response = ActionResponse {
        invocation: Some(invocation).into(),
        payload,
        ..Default::default()
    };
    check_action_response(&response)?;
    Ok(response)
}
