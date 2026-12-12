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
        Request::LookupMetadata(value) => {
            verify_metadata_lookup_lease(&descriptor, &call, &value, &request.context)?;
            Response::LookupMetadata(
                provider
                    .lookup_metadata(call, value, request.context)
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

fn verify_metadata_lookup_lease(
    descriptor: &Descriptor,
    call: &Call,
    request: &MetadataLookupRequest,
    context: &[u8],
) -> Result<(), ConnectError> {
    if call.cancelled.is_cancelled() {
        return Err(ConnectError::canceled(
            "metadata lookup invocation cancelled",
        ));
    }
    let spec = descriptor
        .capability(Capability::MetadataLookup)
        .map_err(input_error)?;
    let CapabilitySpec::MetadataLookup {
        version, auth_mode, ..
    } = spec
    else {
        return Err(ConnectError::unimplemented(
            "metadata lookup capability unavailable",
        ));
    };
    match &request.binding {
        ExecutionBinding::Account(binding) => {
            if *auth_mode == MetadataLookupAuthMode::Anonymous {
                return Err(ConnectError::unimplemented(
                    "metadata lookup does not accept account binding",
                ));
            }
            if binding.capability_version != *version || binding.provider != descriptor.provider {
                return Err(ConnectError::failed_precondition(
                    "metadata lookup account binding mismatch",
                ));
            }
            if call.account_ref() != Some(binding.account.id.to_string().as_str()) {
                return Err(ConnectError::unauthenticated(
                    "metadata lookup requires a lease for the requested account",
                ));
            }
            let route = crate::route::extract_route_lease(context).map_err(|_| {
                ConnectError::failed_precondition("metadata lookup requires a valid route lease")
            })?;
            crate::route::verify_route_for_invocation(
                &route,
                &descriptor.provider.provider_id,
                &call.invocation,
            )
            .map_err(|_| {
                ConnectError::failed_precondition("metadata lookup route lease mismatch")
            })?;
        }
        ExecutionBinding::Anonymous(binding) => {
            if *auth_mode == MetadataLookupAuthMode::RequiredAccount {
                return Err(ConnectError::unimplemented(
                    "metadata lookup requires account binding",
                ));
            }
            if call.account_ref().is_some() {
                return Err(ConnectError::failed_precondition(
                    "anonymous metadata lookup must not carry an account lease",
                ));
            }
            if binding.workspace_id.is_empty() || binding.capability_version != *version {
                return Err(ConnectError::failed_precondition(
                    "anonymous metadata lookup binding mismatch",
                ));
            }
            let route = crate::route::decode_anonymous_route_context(context).map_err(|_| {
                ConnectError::failed_precondition(
                    "anonymous metadata lookup requires a route-only lease",
                )
            })?;
            crate::route::verify_route_for_invocation(
                &route,
                &descriptor.provider.provider_id,
                &call.invocation,
            )
            .map_err(|_| {
                ConnectError::failed_precondition("anonymous metadata lookup route lease mismatch")
            })?;
            let actual_digest = crate::route::route_lease_digest(&route).map_err(|_| {
                ConnectError::failed_precondition("anonymous metadata lookup route lease invalid")
            })?;
            if actual_digest != binding.route_digest {
                return Err(ConnectError::failed_precondition(
                    "anonymous metadata lookup route digest mismatch",
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::{
        CancellationToken, ErrorCode, Invocation, ProgressReporter,
        route::{RouteEndpoint, RouteLease},
    };

    struct DefaultIntegration(MetadataLookupAuthMode);

    impl Integration for DefaultIntegration {
        fn descriptor(&self) -> Descriptor {
            let fmt = Format {
                name: "fixture.ext".into(),
                version: 1,
            };
            Descriptor {
                version: VERSION,
                provider: ProviderIdentity {
                    provider_id: "fixture.default".into(),
                    artifact: "v1".into(),
                },
                identity_format: fmt.clone(),
                account_format: fmt.clone(),
                capabilities: vec![CapabilitySpec::MetadataLookup {
                    version: VERSION,
                    formats: vec![fmt],
                    key_kinds: vec![MetadataLookupKeyKind::Url],
                    max_batch_size: 10,
                    url_patterns: vec![],
                    auth_mode: self.0,
                    rule_version: "v1".into(),
                }],
            }
        }
    }

    fn route_for(request_id: &str) -> RouteLease {
        RouteLease {
            plugin_id: "fixture.default".into(),
            request_id: request_id.into(),
            attempt: 1,
            lease_id: uuid::Uuid::now_v7().to_string(),
            node_id: "direct".into(),
            node_revision: "direct-v1".into(),
            engine_generation: 1,
            endpoint: RouteEndpoint::Direct,
        }
    }

    fn call_for(request_id: &str, account_ref: Option<&str>) -> Call {
        let invocation = Invocation {
            request_id: request_id.into(),
            attempt: 1,
            instance_id: "inst-1".into(),
            lease_id: 7,
            account_ref: account_ref.map(str::to_owned),
            ..Default::default()
        };
        let progress = ProgressReporter::new(invocation.clone()).unwrap();
        Call {
            invocation,
            cancelled: CancellationToken::new(),
            progress,
        }
    }

    fn action_for(call: &Call, request: Request, context: Vec<u8>) -> ActionRequest {
        let env = RequestEnvelope {
            version: VERSION,
            context_digest: digest_bytes(&context),
            request,
        };
        ActionRequest {
            invocation: Some(call.invocation.clone()).into(),
            action: ACTION.into(),
            payload: encode_request(&env).unwrap(),
            context,
            ..Default::default()
        }
    }

    fn anon_request(route_digest: Digest) -> Request {
        Request::LookupMetadata(MetadataLookupRequest {
            binding: ExecutionBinding::Anonymous(AnonymousBinding {
                workspace_id: "ws-1".into(),
                route_digest,
                capability_version: VERSION,
            }),
            queries: vec![MetadataLookupQuery {
                query_id: "q1".into(),
                key: MetadataLookupKey::Url {
                    url: "https://catalog.example.test/item/1".into(),
                },
                requested_fields: vec![],
                max_candidates: 1,
            }],
            max_response_bytes: DEFAULT_METADATA_RESPONSE_BYTES,
        })
    }

    #[tokio::test]
    async fn default_integration_lookup_metadata_returns_unimplemented() {
        let provider = DefaultIntegration(MetadataLookupAuthMode::Anonymous);
        let route = route_for("req-unimpl");
        let (ctx, digest) = crate::encode_anonymous_route_context(&route).unwrap();
        let call = call_for("req-unimpl", None);
        let action = action_for(&call, anon_request(digest), ctx);
        let err = dispatch(&provider, call, action).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);
    }

    #[tokio::test]
    async fn dispatch_rejects_anonymous_lookup_with_account_ref_or_wrong_route_digest() {
        let provider = DefaultIntegration(MetadataLookupAuthMode::OptionalAccount);
        let route = route_for("req-bad-acct");
        let (ctx, digest) = crate::encode_anonymous_route_context(&route).unwrap();

        // Carrying an account_ref on an anonymous binding must fail closed.
        let call = call_for("req-bad-acct", Some("01900000-0000-7000-8000-000000000001"));
        let action = action_for(&call, anon_request(digest), ctx.clone());
        let err = dispatch(&provider, call, action).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FailedPrecondition);

        // Mismatched route_digest must fail closed.
        let call = call_for("req-bad-acct", None);
        let action = action_for(&call, anon_request(digest_bytes(b"other-route")), ctx);
        let err = dispatch(&provider, call, action).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::FailedPrecondition);

        // RequiredAccount capability rejects Anonymous binding.
        let req_acct_provider = DefaultIntegration(MetadataLookupAuthMode::RequiredAccount);
        let route2 = route_for("req-need-acct");
        let (ctx2, digest2) = crate::encode_anonymous_route_context(&route2).unwrap();
        let call2 = call_for("req-need-acct", None);
        let action2 = action_for(&call2, anon_request(digest2), ctx2);
        let err = dispatch(&req_acct_provider, call2, action2)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Unimplemented);

        // Fabricated non-UUID route lease_id must be rejected.
        let mut forged = route_for("req-forged");
        forged.lease_id = "forged-lease-1".into();
        let forged_digest = crate::protocol::route_lease_digest(&forged).unwrap();
        let forged_ctx = serde_json::to_vec(&serde_json::json!({"route": forged})).unwrap();
        let call_forged = call_for("req-forged", None);
        let action_forged = action_for(&call_forged, anon_request(forged_digest), forged_ctx);
        let err = dispatch(&provider, call_forged, action_forged)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::FailedPrecondition);

        // Cancelled invocation (e.g. after host route permit revocation) must be rejected.
        let route_cancelled = route_for("req-cancelled");
        let (ctx_cancelled, digest_cancelled) =
            crate::encode_anonymous_route_context(&route_cancelled).unwrap();
        let call_cancelled = call_for("req-cancelled", None);
        call_cancelled.cancelled.cancel();
        let action_cancelled = action_for(
            &call_cancelled,
            anon_request(digest_cancelled),
            ctx_cancelled,
        );
        let err = dispatch(&provider, call_cancelled, action_cancelled)
            .await
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::Canceled);
    }
}
