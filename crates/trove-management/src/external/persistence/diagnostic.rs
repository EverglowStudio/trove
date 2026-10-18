//! Read-only, allowlisted projection of completed dispatch facts.
use super::*;
use entities::dispatch;
use serde::Deserialize;

pub(super) async fn load(
    db: &impl ConnectionTrait,
    row: &operation::Model,
) -> Result<Option<DispatchDiagnostic>> {
    // A pending fence may complete after the operation read. Completed dispatch
    // rows are immutable, so only read one already complete in that snapshot.
    if row.phase == Phase::DispatchFenced.as_str() {
        return Ok(None);
    }
    let Some(id) = &row.last_dispatch else {
        return Ok(None);
    };
    let saved = dispatch::Entity::find_by_id(id.clone())
        .filter(dispatch::Column::NodeId.eq(&row.node_id))
        .filter(dispatch::Column::OperationId.eq(&row.id))
        .one(db)
        .await?
        .ok_or(Error::Schema)?;
    match (saved.outcome.as_deref(), saved.uncertainty.as_deref()) {
        (Some(bytes), None) => {
            let response: wire::DispatchResponse = decode(bytes)?;
            if response.dispatch.fence_id.to_string() != saved.id
                || response.dispatch.operation != operation_ref(row)?
                || outcome_phase(&response.outcome).as_str() != saved.phase
            {
                return Err(Error::Schema);
            }
            Ok(Some(project_outcome(&row.provider, &response.outcome)))
        }
        (None, Some(reason)) if saved.phase == Phase::Unknown.as_str() => {
            let reason = match reason {
                "lost_completion" => DispatchReason::LostCompletion,
                "invalid_completion" => DispatchReason::InvalidCompletion,
                "recovered_fence" => DispatchReason::RecoveredFence,
                _ => return Err(Error::Schema),
            };
            Ok(Some(DispatchDiagnostic {
                state: Phase::Unknown,
                reason: Some(reason),
                http_status: None,
            }))
        }
        _ => Err(Error::Schema),
    }
}

// Unknown fields, including the request and any provider text, are ignored.
// This private type cannot serialize or expose those bytes through the DTO.
#[derive(Deserialize)]
struct ProviderReceipt {
    fact: DispatchReason,
    status: Option<u16>,
}

pub(crate) fn project_outcome(
    provider: &str,
    outcome: &wire::DispatchOutcome,
) -> DispatchDiagnostic {
    let state = outcome_phase(outcome);
    let mut result = DispatchDiagnostic {
        state,
        reason: None,
        http_status: None,
    };
    let material = match outcome {
        wire::DispatchOutcome::Accepted { receipt, .. }
        | wire::DispatchOutcome::NeedConfirm { receipt }
        | wire::DispatchOutcome::Rejected { receipt } => Some(receipt),
        wire::DispatchOutcome::NotSent {
            proof: wire::NotSentProof::ExecuteNotStarted { evidence },
        } => Some(evidence),
        wire::DispatchOutcome::Unknown { evidence } => evidence.as_ref(),
    };
    let Some(material) = material else {
        return result;
    };
    let expected_format = format!("{provider}.receipt.v1");
    if (material.format.name != expected_format && material.format.name != "trove.receipt.v1")
        || material.format.version != 1
    {
        return result;
    }
    let Ok(receipt) = serde_json::from_slice::<ProviderReceipt>(&material.bytes) else {
        return result;
    };
    let allowed = match (state, receipt.fact) {
        (
            Phase::Unknown,
            DispatchReason::InvalidJson
            | DispatchReason::InvalidTaskShape
            | DispatchReason::SourceMismatch,
        ) => receipt
            .status
            .is_some_and(|status| (200..300).contains(&status)),
        (Phase::Accepted, DispatchReason::Accepted)
        | (Phase::NeedConfirm, DispatchReason::NeedConfirm)
        | (Phase::Rejected, DispatchReason::Rejected)
        | (
            Phase::NotSent,
            DispatchReason::Cancelled
            | DispatchReason::TransportSetup
            | DispatchReason::InvalidInput
            | DispatchReason::InvalidContextBeforeExecute,
        )
        | (
            Phase::Unknown,
            DispatchReason::Transport
            | DispatchReason::Unreadable
            | DispatchReason::CancelledAfterSend
            | DispatchReason::AmbiguousResponse,
        ) => true,
        _ => false,
    };
    if allowed
        && receipt
            .status
            .is_none_or(|status| (100..=599).contains(&status))
    {
        result.reason = Some(receipt.fact);
        result.http_status = receipt.status;
    }
    result
}
