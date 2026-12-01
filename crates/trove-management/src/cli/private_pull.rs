use super::{output, private_input};
use connectrpc::ErrorCode;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use trove_management::{
    account_private::{
        APP_ID, CREDENTIAL_RESOURCE, GrantRequest, IssuerAck, PullKey, PullReceipt, WORKSPACE_ID,
    },
    api::PrivateAccountInput,
    rpc,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    management_socket: PathBuf,
    binding_id: String,
    expected_revision: u64,
    destination_node: String,
    destination_workspace: String,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Problem {
    InvalidInput,
    PermissionDenied,
    Conflict,
    Unavailable,
    DeadlineExceeded,
    FailedPrecondition,
    NotFound,
    Unsupported,
    InvalidReceipt,
    Interrupted,
    Internal,
}

impl Problem {
    pub(super) fn rpc(error: connectrpc::ConnectError) -> Self {
        match error.code {
            ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => Self::PermissionDenied,
            ErrorCode::Aborted => Self::Conflict,
            ErrorCode::FailedPrecondition => Self::FailedPrecondition,
            ErrorCode::NotFound => Self::NotFound,
            ErrorCode::InvalidArgument => Self::InvalidInput,
            ErrorCode::DeadlineExceeded => Self::DeadlineExceeded,
            ErrorCode::Unavailable | ErrorCode::ResourceExhausted => Self::Unavailable,
            ErrorCode::Unimplemented => Self::Unsupported,
            ErrorCode::DataLoss => Self::InvalidReceipt,
            ErrorCode::Canceled => Self::Interrupted,
            _ => Self::Internal,
        }
    }

    pub(super) fn report(self) {
        eprintln!("{}", serde_json::json!({"state":"failed","code":self}));
    }
}

fn canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value)
}

fn owner(value: &str) -> bool {
    value.strip_prefix("owner-").is_some_and(canonical_uuid)
}

fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn cursor(value: &weft_account_private::PrivateCursor) -> bool {
    canonical_uuid(&value.epoch) && value.position <= i64::MAX as u64
}

pub(super) fn issuer_receipt(bytes: &[u8], request: &GrantRequest) -> Result<IssuerAck, Problem> {
    if bytes.len() > 2048 {
        return Err(Problem::InvalidReceipt);
    }
    let receipt: IssuerAck = serde_json::from_slice(bytes).map_err(|_| Problem::InvalidReceipt)?;
    let p = &receipt.progress;
    let ack_valid = match (&p.acknowledged, &p.acknowledged_digest) {
        (Some(at), Some(value)) => cursor(at) && at.position > 0 && digest(value),
        (None, None) => p.status != weft_account_private::PrivateSyncStatus::Synced,
        _ => false,
    };
    if !owner(&receipt.owner)
        || !owner(&p.peer_id)
        || p.peer_id != request.peer_id
        || !canonical_uuid(&p.scope.account_id)
        || p.scope.account_id != request.account_id
        || p.scope.space.app_id != APP_ID
        || p.scope.space.workspace_id != WORKSPACE_ID
        || p.resource != CREDENTIAL_RESOURCE
        || !ack_valid
        || !p.remote_checkpoint.as_ref().is_none_or(cursor)
    {
        return Err(Problem::InvalidReceipt);
    }
    Ok(receipt)
}

impl Input {
    fn checked(self) -> Result<(PathBuf, PrivateAccountInput), Problem> {
        if !self.management_socket.is_absolute()
            || !canonical_uuid(&self.binding_id)
            || !owner(&self.destination_node)
            || self.expected_revision == 0
            || self.expected_revision > i64::MAX as u64
            || (weft_core::peer::PeerScope {
                app_id: APP_ID.into(),
                workspace_id: self.destination_workspace.clone(),
            })
            .validate()
            .is_err()
        {
            return Err(Problem::InvalidInput);
        }
        let key = PullKey {
            binding_id: self.binding_id,
            expected_revision: self.expected_revision,
            destination_node: self.destination_node,
            destination_workspace: self.destination_workspace,
        };
        Ok((
            self.management_socket,
            PrivateAccountInput {
                private_json: serde_json::to_vec(&key).map_err(|_| Problem::InvalidInput)?,
                ..Default::default()
            },
        ))
    }
}

async fn round(socket: &Path, key: &PrivateAccountInput) -> Result<PullReceipt, Problem> {
    let client = rpc::connect(socket).await.map_err(Problem::rpc)?;
    let reply = client
        .sync_private_pull(key.clone())
        .await
        .map_err(Problem::rpc)?
        .into_owned();
    decode_receipt(&reply.private_json)
}

fn decode_receipt(bytes: &[u8]) -> Result<PullReceipt, Problem> {
    if bytes.len() > 1024 {
        return Err(Problem::InvalidReceipt);
    }
    let receipt: PullReceipt =
        serde_json::from_slice(bytes).map_err(|_| Problem::InvalidReceipt)?;
    if receipt.confirmed > 1
        || !cursor(&receipt.through)
        || receipt.confirmed != 0 && receipt.applied.is_none()
        || receipt.applied.as_ref().is_some_and(|a| {
            a.epoch != receipt.through.epoch
                || a.position == 0
                || a.position > receipt.through.position
                || !digest(&a.digest)
        })
    {
        return Err(Problem::InvalidReceipt);
    }
    Ok(receipt)
}

async fn drive(socket: &Path, key: &PrivateAccountInput, watch: bool) -> Result<(), Problem> {
    const INITIAL: Duration = Duration::from_millis(250);
    const MAX_DELAY: Duration = Duration::from_secs(10);
    let mut delay = INITIAL;
    let mut superseded = 0;
    loop {
        match round(socket, key).await {
            Ok(receipt) if !receipt.has_more => {
                let state = if receipt.confirmed == 0 {
                    "idle"
                } else {
                    "confirmed"
                };
                output(
                    &serde_json::json!({"state":state,"confirmed":receipt.confirmed,
                    "applied":receipt.applied,"through":receipt.through}),
                )
                .map_err(|_| Problem::Interrupted)?;
                if !watch {
                    return Ok(());
                }
                superseded = 0;
                delay = INITIAL;
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
            Ok(_) => {
                if !watch {
                    superseded += 1;
                    if superseded == 8 {
                        return Err(Problem::Conflict);
                    }
                }
            }
            Err(
                problem @ (Problem::Unavailable | Problem::DeadlineExceeded | Problem::Conflict),
            ) if watch => {
                eprintln!("{}", serde_json::json!({"state":"retrying","code":problem}));
            }
            Err(problem) => return Err(problem),
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_DELAY);
    }
}

pub(super) async fn run(path: Option<&Path>, watch: bool) -> Result<(), Problem> {
    let bytes =
        private_input(path.filter(|p| *p != Path::new("-"))).map_err(|_| Problem::InvalidInput)?;
    let input: Input = serde_json::from_slice(&bytes).map_err(|_| Problem::InvalidInput)?;
    let (socket, key) = input.checked()?;
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| Problem::Internal)?;
    tokio::select! {
        biased;
        _ = term.recv() => Err(Problem::Interrupted),
        _ = tokio::signal::ctrl_c() => Err(Problem::Interrupted),
        result = drive(&socket, &key, watch) => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn returns_only_the_validated_applied_entry_and_scan_cursor() {
        let epoch = uuid::Uuid::now_v7().to_string();
        let mut reply = json!({"confirmed":0,"has_more":false,"through":{"epoch":epoch,"position":9},
            "applied":{"epoch":epoch,"position":2,"digest":"a".repeat(64)}});
        let decode = |r: &serde_json::Value| decode_receipt(&serde_json::to_vec(r).unwrap());
        assert_eq!(decode(&reply).unwrap().applied.unwrap().position, 2);
        for (field, value) in [
            ("epoch", json!("private")),
            ("digest", json!("private")),
            ("position", json!(10)),
        ] {
            let mut malformed = reply.clone();
            malformed["applied"][field] = value;
            assert!(matches!(decode(&malformed), Err(Problem::InvalidReceipt)));
        }
        reply["context"] = json!("private");
        assert!(matches!(decode(&reply), Err(Problem::InvalidReceipt)));
    }
}
