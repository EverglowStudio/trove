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
            CapabilitySpec::Scan {
                version: VERSION,
                mode: ScanMode::Incremental,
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
fn only_scan_accepts_subscription_or_association_bindings() {
    let mut descriptor = descriptor();
    descriptor.capabilities.push(CapabilitySpec::Session {
        version: VERSION,
        refresh: false,
        formats: vec![format("state")],
    });
    let reference = RecordRef {
        id: Uuid::from_u128(3),
        revision: 1,
    };
    for capability in [
        Capability::Session,
        Capability::ExternalOperation,
        Capability::Scan,
    ] {
        for (subscription, association) in [
            (None, None),
            (Some(reference.clone()), None),
            (None, Some(reference.clone())),
            (Some(reference.clone()), Some(reference.clone())),
        ] {
            let mut input = execution(capability);
            let accepts =
                capability == Capability::Scan || subscription.is_none() && association.is_none();
            input.binding.subscription = subscription;
            input.binding.association = association;
            let scope = binding_digest(&input.binding).unwrap();
            input.source.scope = scope;
            input.selection.scope = scope;
            let result = validate_execution(&input, capability, &descriptor);
            if accepts {
                result.unwrap();
            } else {
                assert!(matches!(
                    result,
                    Err(Error::Invalid(
                        "session and external operations require a one-time source"
                    ))
                ));
            }
        }
    }
}

fn scan() -> ScanStepRequest {
    let execution = execution(Capability::Scan);
    let run = RunPin {
        run_id: Uuid::from_u128(3),
        binding_digest: binding_digest(&execution.binding).unwrap(),
        heads: vec![
            HeadPin {
                slot: 0,
                scope_id: Uuid::from_u128(4),
                old_revision: 7,
            },
            HeadPin {
                slot: 1,
                scope_id: Uuid::from_u128(5),
                old_revision: 0,
            },
        ],
    };
    ScanStepRequest {
        execution,
        run,
        step: 0,
        previous_digest: Digest::default(),
        continuation: None,
        evidence: None,
        run_input: None,
    }
}
fn response(input: &ScanStepRequest) -> ScanStepResponse {
    ScanStepResponse {
        run_id: input.run.run_id,
        binding_digest: input.run.binding_digest,
        step: input.step,
        previous_digest: input.previous_digest,
        page_part: None,
        seal_page: None,
        records: vec![],
        decisions: vec![],
        candidate_entries: vec![],
        candidate_headers: vec![],
        continuation: None,
        next: ScanNext::Continue,
    }
}
fn record(input: &ScanStepRequest, ordinal: u64) -> RecordRow {
    RecordRow {
        ordinal,
        page: PageKey {
            lane: "feed".into(),
            number: 0,
        },
        position: ordinal as u32,
        source_key: "same-object".into(),
        source_version: "summary-v1".into(),
        metadata: StatePart::new(
            format("state"),
            run_scope(&input.run).unwrap(),
            b"fact".to_vec(),
        )
        .unwrap(),
    }
}
fn decision(row: &RecordRow) -> Decision {
    Decision {
        record: row.ordinal,
        outcome: PreparedOutcome::MetadataOnly {
            evidence: EvidenceRef::Record {
                ordinal: row.ordinal,
                digest: digest(row).unwrap(),
            },
        },
    }
}
fn check(input: &ScanStepRequest, output: ScanStepResponse) -> Result<()> {
    validate_response(
        &Request::ScanStep(input.clone()),
        &Response::ScanStep(output),
        &descriptor(),
    )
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
    let mut unknown = value;
    unknown.version = VERSION + 1;
    assert!(encode_request(&unknown).is_err());
    assert!(decode_request(br#"{"version":1,"context_digest":[0],"request":{"method":"future_method","value":{}}}"#).is_err());
}

#[test]
fn head_scope_survives_run_and_credential_changes_without_rebinding_old_state() {
    let first = scan();
    let mut second = first.clone();
    second.execution.binding.credential_revision += 1;
    second.run.run_id = Uuid::from_u128(9);
    second.run.binding_digest = binding_digest(&second.execution.binding).unwrap();
    second.run.heads[0].old_revision += 1;
    assert_ne!(
        run_scope(&first.run).unwrap(),
        run_scope(&second.run).unwrap()
    );
    assert_eq!(
        head_scope(&first.run.heads[0]).unwrap(),
        head_scope(&second.run.heads[0]).unwrap()
    );
    let old = StatePart::new(
        format("state"),
        head_scope(&first.run.heads[0]).unwrap(),
        b"head".to_vec(),
    )
    .unwrap();
    old.validate(head_scope(&second.run.heads[0]).unwrap())
        .unwrap();
    assert!(old.validate(run_scope(&second.run).unwrap()).is_err());
    let mut bad = first.execution.clone();
    bad.binding.node_id = "node/invalid".into();
    assert!(validate_execution(&bad, Capability::Scan, &descriptor()).is_err());
    validate_request(&Request::ScanStep(first), &descriptor()).unwrap(); // No fabricated remote session.
}

#[test]
fn candidate_headers_are_atomic_step_data_and_prepared_may_keep_all_or_some_heads() {
    let input = scan();
    let mut output = response(&input);
    let header = StatePart::new(
        format("state"),
        head_scope(&input.run.heads[0]).unwrap(),
        b"first-high".to_vec(),
    )
    .unwrap();
    output.records.push(record(&input, 0));
    output.candidate_headers.push(CandidateHeader {
        head: 0,
        value: header.clone(),
    });
    check(&input, output.clone()).unwrap();
    output
        .candidate_headers
        .push(output.candidate_headers[0].clone());
    assert!(check(&input, output).is_err());
    for candidates in [
        vec![],
        vec![CandidateDigest::new(0).unwrap().seal(header).unwrap()],
    ] {
        let mut output = response(&input);
        output.next = ScanNext::Prepared {
            seal: PreparedSeal {
                page_count: 0,
                record_count: 0,
                records_and_decisions_digest: PreparedDigest::new().unwrap().finish().unwrap(),
                candidates,
            },
        };
        check(&input, output).unwrap();
    }
}

#[test]
fn each_evidence_scope_matches_point_keyset_pending_step_and_old_revision() {
    let mut input = scan();
    input.step = 1;
    let pending = EvidenceRequest {
        run_id: input.run.run_id,
        binding_digest: input.run.binding_digest,
        pending_step: 0,
        read: EvidenceRead::OldCheckpoint {
            head: input.run.heads[0].clone(),
            read: StateRead::Header,
        },
    };
    input.evidence = Some(EvidenceReply {
        request: pending.clone(),
        result: EvidenceResult::Found {
            row: EvidenceRow::HeadHeader {
                head: 0,
                value: StatePart::new(
                    format("state"),
                    head_scope(&input.run.heads[0]).unwrap(),
                    vec![],
                )
                .unwrap(),
            },
        },
    });
    validate_request(&Request::ScanStep(input.clone()), &descriptor()).unwrap();
    if let EvidenceRead::OldCheckpoint { head, .. } =
        &mut input.evidence.as_mut().unwrap().request.read
    {
        head.old_revision += 1;
    }
    assert!(validate_request(&Request::ScanStep(input.clone()), &descriptor()).is_err());
    let mut pending = pending;
    pending.read = EvidenceRead::RunRecord {
        read: RecordRead::SourceKey {
            key: "same-object".into(),
            after: None,
            limit: 2,
        },
    };
    let rows = (0..2)
        .map(|n| EvidenceRow::Record {
            row: record(&input, n),
            decision: None,
            outcome: None,
        })
        .collect();
    input.evidence = Some(EvidenceReply {
        request: pending,
        result: EvidenceResult::Page {
            rows,
            end: PageEnd::More { after: 1 },
        },
    });
    validate_request(&Request::ScanStep(input.clone()), &descriptor()).unwrap(); // Both occurrences survive.
    input.evidence.as_mut().unwrap().request.pending_step = 1;
    assert!(validate_request(&Request::ScanStep(input.clone()), &descriptor()).is_err());
    input.evidence.as_mut().unwrap().request.pending_step = 0;
    input.evidence.as_mut().unwrap().result = EvidenceResult::Page {
        rows: vec![],
        end: PageEnd::More { after: 1 },
    };
    assert!(validate_request(&Request::ScanStep(input.clone()), &descriptor()).is_err());
    input.evidence.as_mut().unwrap().request.read = EvidenceRead::RunPage {
        page: record(&input, 0).page,
        read: PageRead::Point { index: 2 },
    };
    input.evidence.as_mut().unwrap().result = EvidenceResult::Missing;
    validate_request(&Request::ScanStep(input.clone()), &descriptor()).unwrap();
    input.evidence.as_mut().unwrap().result = EvidenceResult::Page {
        rows: vec![],
        end: PageEnd::End,
    };
    assert!(validate_request(&Request::ScanStep(input), &descriptor()).is_err());
}

#[test]
fn fragmented_page_and_later_decisions_use_one_ordered_digest_implementation() {
    let input = scan();
    let rows = [record(&input, 0), record(&input, 1)];
    let part = PagePart {
        page: rows[0].page.clone(),
        index: 0,
        value: rows[0].metadata.clone(),
    };
    let mut a = PageDigest::new(part.page.clone(), 0).unwrap();
    a.push_part(&part).unwrap();
    for row in &rows {
        a.push_record(row).unwrap();
    }
    let mut b = PageDigest::new(part.page.clone(), 0).unwrap();
    b.push_record(&rows[0]).unwrap();
    b.push_part(&part).unwrap();
    b.push_record(&rows[1]).unwrap();
    assert_eq!(a.seal().unwrap(), b.seal().unwrap());
    assert!(b.push_record(&rows[1]).is_err());
    let mut fold = PreparedDigest::new().unwrap();
    for row in &rows {
        fold.push(row, &decision(row)).unwrap();
    }
    assert_eq!(fold.count(), 2);
    assert_ne!(
        fold.finish().unwrap(),
        PreparedDigest::new().unwrap().finish().unwrap()
    );
    let mut output = response(&input);
    output.records = rows.to_vec();
    output.page_part = Some(part);
    output.seal_page = Some(a.seal().unwrap());
    check(&input, output).unwrap();
    let mut later = response(&input);
    later.decisions = rows.iter().map(decision).collect();
    check(&input, later).unwrap(); // Actor checks these refer to accepted rows.
}

#[test]
fn historical_publication_matches_final_decision_and_keeps_observation_version() {
    let mut input = scan();
    input.step = 1;
    let row = record(&input, 0);
    let decision = Decision {
        record: 0,
        outcome: PreparedOutcome::Publish {
            target: weft_plugin_sdk::Target {
                id: row.source_key.clone(),
                version: "detail-v2".into(),
                directory: true,
                ..Default::default()
            },
        },
    };
    let proof = PublishedProof {
        version: VERSION,
        namespace: "trove".into(),
        command_id: "original-job".into(),
        request_digest: digest_bytes(b"original request"),
        target_key: "target-key".into(),
        publication_scope: "stable-scope".into(),
        canonical_id: row.source_key.clone(),
        object_revision: 1,
        item_id: "original-item".into(),
        source_version: "detail-v2".into(),
        intent_digest: digest_bytes(b"original pin/content"),
        kind: PublishedKind::Folder,
        file: None,
        effect: PublicationEffect::Unchanged,
        item_receipt: None,
    };
    input.evidence = Some(EvidenceReply {
        request: EvidenceRequest {
            run_id: input.run.run_id,
            binding_digest: input.run.binding_digest,
            pending_step: 0,
            read: EvidenceRead::RunRecord {
                read: RecordRead::Point { ordinal: 0 },
            },
        },
        result: EvidenceResult::Found {
            row: EvidenceRow::Record {
                row,
                decision: Some(decision),
                outcome: Some(RecordedOutcome::Published { proof }),
            },
        },
    });
    validate_request(&Request::ScanStep(input.clone()), &descriptor()).unwrap();
    if let EvidenceResult::Found {
        row:
            EvidenceRow::Record {
                outcome: Some(RecordedOutcome::Published { proof }),
                ..
            },
    } = &mut input.evidence.as_mut().unwrap().result
    {
        proof.source_version = "summary-v1".into();
    }
    assert!(validate_request(&Request::ScanStep(input), &descriptor()).is_err());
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
fn scan_run_input_is_required_nullable_and_part_of_the_exact_envelope() {
    let mut input = scan();
    for present in [false, true] {
        input.run_input = present.then(|| {
            StatePart::new(
                format("state"),
                run_scope(&input.run).unwrap(),
                b"upper-100".to_vec(),
            )
            .unwrap()
        });
        let envelope = RequestEnvelope {
            version: VERSION,
            context_digest: digest_bytes(b"context"),
            request: Request::ScanStep(input.clone()),
        };
        validate_request(&envelope.request, &descriptor()).unwrap();
        let bytes = encode_request(&envelope).unwrap();
        assert_eq!(decode_request(&bytes).unwrap(), envelope);
        assert_eq!(digest(&envelope).unwrap(), digest_bytes(&bytes));
        let json = serde_json::to_value(&envelope).unwrap();
        assert_eq!(json["request"]["value"]["run_input"].is_null(), !present);
        for missing in [true, false] {
            let mut bad = json.clone();
            let object = bad["request"]["value"].as_object_mut().unwrap();
            if missing {
                object.remove("run_input");
            } else {
                object.insert("unknown".into(), serde_json::json!(true));
            }
            assert!(decode_request(&serde_json::to_vec(&bad).unwrap()).is_err());
        }
    }
    let before = digest(&input).unwrap();
    input.run_input = Some(
        StatePart::new(
            format("state"),
            run_scope(&input.run).unwrap(),
            b"upper-101".to_vec(),
        )
        .unwrap(),
    );
    assert_ne!(digest(&input).unwrap(), before);
}

#[test]
fn scan_run_input_uses_declared_format_run_scope_and_original_state_budget() {
    let mut input = scan();
    input.run_input = Some(
        StatePart::new(
            format("state"),
            run_scope(&input.run).unwrap(),
            vec![0; MAX_STATE_BYTES],
        )
        .unwrap(),
    );
    validate_request(&Request::ScanStep(input.clone()), &descriptor()).unwrap();
    for variant in 0..6 {
        let mut bad = input.clone();
        let part = bad.run_input.as_mut().unwrap();
        match variant {
            0 => part.format = format("undeclared"),
            1 => part.scope = binding_digest(&bad.execution.binding).unwrap(),
            2 => part.length -= 1,
            3 => part.digest = Digest::default(),
            4 => {
                part.bytes.push(0);
                part.length = part.bytes.len() as u32;
                part.digest = digest_bytes(&part.bytes);
            }
            _ => bad.run.run_id = Uuid::now_v7(),
        }
        assert!(validate_request(&Request::ScanStep(bad), &descriptor()).is_err());
    }
}
