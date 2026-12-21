//! Read-only quality allowance. Never prepare a target or start a transfer.
use super::*;
use weft_plugin_host::Error as HostError;
use weft_plugin_sdk::{ActionRequest, ActionResponse};
use weft_route::RouteLease;

const ACTION: &str = "trove.quality_allowance.v2";
const EXPIRY_KEY: &str = "allowance_expires_at_ms";
const MAX_PAYLOAD: usize = 512;

pub(super) async fn snapshots(
    store: &ManagementStore,
    config: &Config,
    budget: &str,
) -> Result<Credentials> {
    // Read both revisions under the same fence. Never hold it during the RPC.
    let tx = store.begin().await?;
    let result = async {
        ManagementStore::lock(&tx).await?;
        Ok(Credentials {
            content: store
                .credential_snapshot_in(&tx, &config.account_ref, &config.provider)
                .await?,
            budget: Some(
                store
                    .credential_snapshot_in(&tx, budget, &config.provider)
                    .await?,
            ),
        })
    }
    .await;
    store::finish(tx, result).await
}

fn account(snapshot: &store::CredentialSnapshot) -> Result<serde_json::Map<String, Value>> {
    let input = store::credential_context(&snapshot.payload)?;
    if input.is_empty()
        || [
            EXPIRY_KEY,
            "skip_keys",
            "retry_keys",
            "completed_target_keys",
            "filters",
            "since_id",
            "capture",
        ]
        .iter()
        .any(|key| input.contains_key(*key))
    {
        return Err(Error::Invalid("invalid quality account context"));
    }
    Ok(input)
}

pub(super) fn request(
    credentials: &Credentials,
    route: &RouteLease,
    expires_at_ms: i64,
) -> Result<ActionRequest> {
    let mut input = account(&credentials.content)?;
    let budget = account(credentials.budget.as_ref().ok_or(Error::Disabled)?)?;
    input.insert("quality_account".into(), Value::Object(budget));
    input.insert(EXPIRY_KEY.into(), Value::from(expires_at_ms));
    input.insert(
        "route".into(),
        serde_json::to_value(route).map_err(|_| Error::Schema)?,
    );
    Ok(ActionRequest {
        action: ACTION.into(),
        context: trove_integration_protocol::encode_bounded(&input, store::MAX_CONTEXT_BYTES)?,
        ..Default::default()
    })
}

pub(super) fn safe_error(error: Error) -> Error {
    match error {
        Error::Plugin(_) | Error::Catalog(_) => Error::Plugin(
            connectrpc::ConnectError::new(error.code(), "quality allowance failed").into(),
        ),
        other => other,
    }
}

impl Admission {
    pub(super) fn action_error(&self, error: HostError) -> Error {
        // Observe only the primary failure, even if the SDK also failed to drain.
        let mut primary = &error;
        while let HostError::CallCleanup { cause, .. } | HostError::CallObservation { cause, .. } =
            primary
        {
            primary = cause.as_ref();
        }
        if let HostError::Rpc(rpc) | HostError::RemoteTimeout(rpc) = primary {
            self.failed(rpc);
        }
        safe_error(error.into())
    }

    pub(super) fn start_action(
        &self,
        store: &ManagementStore,
        expires_at_ms: i64,
        stop: &CancellationToken,
        revoked: &CancellationToken,
    ) -> Result<()> {
        // Weft's Action has no DataCallPolicy hook. Recheck the host deadline
        // and cancellation after admission, before charging either window.
        self.admit().map_err(HostError::from)?;
        if stop.is_cancelled() || revoked.is_cancelled() {
            return Err(Error::Closed);
        }
        if store.now_ms() >= expires_at_ms {
            return Err(Error::Disabled);
        }
        self.dispatched();
        Ok(())
    }
}

impl Allowance {
    pub(super) fn decode(response: ActionResponse) -> Result<Self> {
        // The SDK has already checked the request, account, instance and lease echo.
        store::known_fields(&response)?;
        let invocation = response.invocation.as_option().ok_or(Error::Schema)?;
        store::known_fields(invocation)?;
        if invocation.discovery_listing
            || invocation.lease_id == 0
            || invocation.account_ref.is_none()
            || response.payload.len() > MAX_PAYLOAD
        {
            return Err(Error::Schema);
        }
        // Struct deserializers also accept positional arrays. This wire format
        // requires a compact object with no string-valued data.
        if response.payload.first() != Some(&b'{')
            || response.payload.iter().any(u8::is_ascii_whitespace)
        {
            return Err(Error::Schema);
        }
        let value: Self = serde_json::from_slice(&response.payload).map_err(|_| Error::Schema)?;
        if value.version != 2
            || !value.same_member
            || value.views_reserve != 10_000
            || value.views_used > value.views_limit
            || value.views_limit < value.views_reserve
            || value.balance_unit == 0
        {
            return Err(Error::Schema);
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests;
