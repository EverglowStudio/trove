use trove_integration_protocol::*;
use uuid::Uuid;

fn format(name: &str) -> Format {
    Format {
        name: name.into(),
        version: 1,
    }
}
fn descriptor() -> Descriptor {
    Descriptor {
        version: VERSION,
        provider: ProviderIdentity {
            provider_id: "contract".into(),
            artifact: "build-1".into(),
        },
        identity_format: format("object"),
        account_format: format("account"),
        capabilities: vec![
            CapabilitySpec::Session {
                version: VERSION,
                refresh: false,
                formats: vec![format("state")],
            },
            CapabilitySpec::ExternalOperation {
                version: VERSION,
                formats: vec![format("state")],
                reference_formats: vec![format("reference")],
            },
        ],
    }
}
fn execution(capability: Capability) -> Execution {
    let binding = FrozenBinding {
        workspace_id: "workspace-a".into(),
        node_id: "owner-1234".into(),
        provider: descriptor().provider,
        source: RecordRef {
            id: Uuid::from_u128(1),
            revision: 2,
        },
        account: RecordRef {
            id: Uuid::from_u128(2),
            revision: 3,
        },
        remote_account: (capability == Capability::ExternalOperation).then(|| RemoteAccount {
            reference: TypedRef {
                format: format("account"),
                key: "actual-owner".into(),
            },
            revision: 1,
        }),
        credential_revision: 4,
        subscription: None,
        association: None,
        selection_digest: digest_bytes(b"selected"),
        identity_format: format("object"),
        capability,
        capability_version: VERSION,
        state_format: format("state"),
    };
    let scope = binding_digest(&binding).unwrap();
    Execution {
        binding,
        source: StatePart::new(format("state"), scope, b"source".to_vec()).unwrap(),
        selection: StatePart::new(format("state"), scope, b"selected".to_vec()).unwrap(),
    }
}
#[test]
fn sessions_and_external_operations_reject_legacy_record_references() {
    let descriptor = descriptor();
    for capability in [Capability::Session, Capability::ExternalOperation] {
        let mut input = execution(capability);
        validate_execution(&input, capability, &descriptor).unwrap();
        let reference = input.binding.source.clone();
        for (subscription, association) in [
            (Some(reference.clone()), None),
            (None, Some(reference.clone())),
            (Some(reference.clone()), Some(reference.clone())),
        ] {
            input.binding.subscription = subscription;
            input.binding.association = association;
            let scope = binding_digest(&input.binding).unwrap();
            input.source.scope = scope;
            input.selection.scope = scope;
            assert!(matches!(
                validate_execution(&input, capability, &descriptor),
                Err(Error::Invalid(_))
            ));
        }
    }
}

#[test]
fn bounded_opaque_canonical_roundtrip_and_unknown_contracts() {
    let part = StatePart::new(
        format("state"),
        Digest::default(),
        vec![255; MAX_STATE_BYTES],
    )
    .unwrap();
    part.validate(Digest::default()).unwrap();
    assert!(
        StatePart::new(
            format("state"),
            Digest::default(),
            vec![0; MAX_STATE_BYTES + 1]
        )
        .is_err()
    );
    assert!(
        Material::new(
            format("state"),
            Digest::default(),
            vec![0; MAX_MATERIAL_BYTES + 1]
        )
        .is_err()
    );
    let mut damaged = part.clone();
    damaged.bytes[0] ^= 1;
    assert!(damaged.validate(Digest::default()).is_err());
    damaged = part.clone();
    damaged.length -= 1;
    assert!(damaged.validate(Digest::default()).is_err());
    assert!(part.validate(digest_bytes(b"wrong-scope")).is_err());
    assert!(matches!(
        decode_request(&vec![b' '; MAX_PAYLOAD_BYTES + 1]),
        Err(Error::Limit(_))
    ));
    let value = RequestEnvelope {
        version: VERSION,
        context_digest: digest_bytes(b"private"),
        request: Request::Describe(DescribeRequest {
            expected: descriptor().provider,
        }),
    };
    let encoded = encode_request(&value).unwrap();
    assert_eq!(
        encode_request(&decode_request(&encoded).unwrap()).unwrap(),
        encoded
    );
    assert_eq!(digest(&value).unwrap(), digest_bytes(&encoded));
    let mut unknown_method = serde_json::to_value(&value).unwrap();
    unknown_method["request"]["method"] = "future_method".into();
    assert!(decode_request(&serde_json::to_vec(&unknown_method).unwrap()).is_err());
    let mut unknown = value;
    unknown.version = VERSION + 1;
    assert!(encode_request(&unknown).is_err());

    let mut retired_descriptor = serde_json::to_value(descriptor()).unwrap();
    retired_descriptor["capabilities"] = serde_json::json!([{
        "kind": "scan", "version": VERSION, "mode": "incremental", "formats": [format("state")],
    }]);
    assert!(serde_json::from_value::<Descriptor>(retired_descriptor).is_err());
}

fn quoted() -> (QuoteRequest, QuoteProposal) {
    let execution = execution(Capability::ExternalOperation);
    let binding = binding_digest(&execution.binding).unwrap();
    let origin = MaterialOrigin {
        provider: descriptor().provider,
        source: execution.binding.source.clone(),
        account: execution.binding.account.clone(),
        selection_id: Uuid::from_u128(7),
    };
    let selection = SelectedMaterial {
        material: Material::new(
            format("state"),
            material_origin_scope(&origin).unwrap(),
            b"producer-selection".to_vec(),
        )
        .unwrap(),
        selected: TypedRef {
            format: format("reference"),
            key: "one-share".into(),
        },
        origin,
    };
    let operation = OperationRef {
        id: Uuid::from_u128(8),
        key: selection.selected.clone(),
    };
    let request = QuoteRequest {
        execution,
        operation: operation.clone(),
        operation_revision: 2,
        selection,
        previous_confirmation: None,
    };
    let material =
        Material::new(format("state"), binding, b"exact-provider-body".to_vec()).unwrap();
    let proposal = QuoteProposal {
        binding_digest: binding,
        operation,
        operation_revision: 2,
        quote_id: Uuid::from_u128(9),
        selection_digest: digest(&request.selection).unwrap(),
        request_digest: digest(&material).unwrap(),
        request: material.clone(),
        confirmation: material,
        previous_confirmation: None,
    };
    (request, proposal)
}

#[test]
fn consent_quote_and_later_fence_revisions_bind_exact_material_without_host_body_edits() {
    let (quoted, proposal) = quoted();
    validate_response(
        &Request::Quote(quoted.clone()),
        &Response::Quote(QuoteResponse {
            proposal: proposal.clone(),
        }),
        &descriptor(),
    )
    .unwrap();
    let consent = Consent {
        confirmation_id: Uuid::from_u128(10),
        operation_revision: 2,
        quote_digest: digest(&proposal).unwrap(),
        request_digest: proposal.request_digest,
        confirmation_digest: digest(&proposal.confirmation).unwrap(),
        previous_confirmation: None,
    };
    let dispatch = DispatchCorrelation {
        binding_digest: proposal.binding_digest,
        operation: proposal.operation.clone(),
        expected_revision: 3,
        fence_revision: 4,
        fence_id: Uuid::from_u128(11),
        quote_id: proposal.quote_id,
        quote_digest: consent.quote_digest,
        request_digest: proposal.request_digest,
        consent_digest: digest(&consent).unwrap(),
        previous_confirmation: None,
    };
    let request = DispatchRequest {
        execution: quoted.execution,
        quote: proposal,
        consent,
        dispatch,
    };
    validate_request(&Request::Dispatch(request.clone()), &descriptor()).unwrap();
    let response = DispatchResponse {
        dispatch: request.dispatch.clone(),
        outcome: DispatchOutcome::Unknown { evidence: None },
    };
    validate_response(
        &Request::Dispatch(request.clone()),
        &Response::Dispatch(response.clone()),
        &descriptor(),
    )
    .unwrap();
    let mut wrong = response;
    wrong.dispatch.fence_id = Uuid::from_u128(99);
    assert!(
        validate_response(
            &Request::Dispatch(request.clone()),
            &Response::Dispatch(wrong),
            &descriptor()
        )
        .is_err()
    );
    let mut wrong = request;
    wrong.quote.request.bytes.push(b'!');
    assert!(validate_request(&Request::Dispatch(wrong), &descriptor()).is_err());
}

#[test]
fn metadata_lookup_anonymous_and_account_bindings_roundtrip_and_bound_response() {
    let mut d = descriptor();
    d.capabilities.push(CapabilitySpec::AccountInventory {
        version: VERSION,
        formats: vec![format("state")],
        collections: vec![InventoryCollection {
            id: "follows".into(),
            mode: InventoryMode::Remote,
        }],
        cancellation: false,
        whoami: false,
    });
    d.capabilities.push(CapabilitySpec::MetadataLookup {
        version: VERSION,
        formats: vec![format("state")],
        key_kinds: vec![
            MetadataLookupKeyKind::CanonicalExternalId,
            MetadataLookupKeyKind::Url,
            MetadataLookupKeyKind::ContentHash,
        ],
        max_batch_size: 50,
        url_patterns: vec!["https://archive.example.test/items/*".into()],
        auth_mode: MetadataLookupAuthMode::OptionalAccount,
        rule_version: "2026.12.10".into(),
    });
    d.validate().unwrap();

    let route_digest = route_lease_digest(&("direct", "lease-1")).unwrap();
    let anon_binding = ExecutionBinding::Anonymous(AnonymousBinding {
        workspace_id: "workspace-a".into(),
        route_digest,
        capability_version: VERSION,
    });
    assert_eq!(
        execution_binding_digest(&anon_binding).unwrap(),
        anonymous_binding_digest(&AnonymousBinding {
            workspace_id: "workspace-a".into(),
            route_digest,
            capability_version: VERSION,
        })
        .unwrap()
    );

    let req = Request::LookupMetadata(MetadataLookupRequest {
        binding: anon_binding,
        queries: vec![
            MetadataLookupQuery {
                query_id: "q-0".into(),
                key: MetadataLookupKey::Url {
                    url: "https://archive.example.test/items/1".into(),
                },
                requested_fields: vec!["title".into(), "tags".into()],
                max_candidates: 2,
            },
            MetadataLookupQuery {
                query_id: "q-1".into(),
                key: MetadataLookupKey::ContentHash {
                    algorithm: "sha256".into(),
                    digest: "ab".repeat(32),
                },
                requested_fields: vec![],
                max_candidates: 1,
            },
        ],
        max_response_bytes: MIN_METADATA_RESPONSE_BYTES,
    });
    let env = RequestEnvelope {
        version: VERSION,
        context_digest: digest_bytes(b"{\"route\":{}}"),
        request: req.clone(),
    };
    let encoded = encode_request(&env).unwrap();
    assert_eq!(decode_request(&encoded).unwrap(), env);
    validate_request(&req, &d).unwrap();

    // Unsupported key kind fails validation.
    let mut bad_key = req.clone();
    if let Request::LookupMetadata(ref mut lookup) = bad_key {
        lookup.queries[0].key = MetadataLookupKey::ReleaseCode {
            code: "REL-001".into(),
            hints: None,
        };
    }
    assert!(matches!(
        validate_request(&bad_key, &d),
        Err(Error::Unsupported(_))
    ));

    // Oversized response beyond request.max_response_bytes fails validation.
    let oversized_resp = Response::LookupMetadata(MetadataLookupResponse {
        entries: vec![MetadataLookupEntry {
            query_id: "q-0".into(),
            status: MetadataLookupStatus::Verified,
            candidates: vec![MetadataCandidate {
                canonical_external_id: "item:1".into(),
                entity_kind: MetadataEntityKind::Work,
                confidence_bps: 9000,
                matched_key: MetadataLookupKeyKind::Url,
                source_tier: MetadataSourceTier::Official,
                provenance: MetadataProvenance {
                    provider_id: d.provider.provider_id.clone(),
                    endpoint_kind: "api".into(),
                    fetched_at_ms: 1_765_000_000_000,
                    canonical_url: None,
                    raw_ref: None,
                },
                metadata: NormalizedMetadataPatch {
                    title: Some("Oversized".into()),
                    body_text: Some("z".repeat(MIN_METADATA_RESPONSE_BYTES as usize)),
                    body_format: Some("plain".into()),
                    ..Default::default()
                },
                field_confidence_bps: Default::default(),
            }],
            retry_after_ms: None,
            auth_required: false,
            diagnostic: None,
            rule_version: "2026.12.10".into(),
        }],
        truncated: true,
        next_query_index: Some(1),
    });
    assert!(matches!(
        validate_response(&req, &oversized_resp, &d),
        Err(Error::Limit(_))
    ));
}
