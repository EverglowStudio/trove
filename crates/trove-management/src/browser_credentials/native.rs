//! One explicit native handoff followed by the original Management credential CAS.

use std::path::PathBuf;

use tokio_util::sync::CancellationToken;
use trove_browser_contract::{CredentialRefreshReceipt, MAX_LIFETIME_MS};
use trove_browser_helper::native::{Client, Config, Selection};

use super::{Error, Outcome, Result, now, outcome, prepare_target, write_refresh};
use crate::rpc::UnixClient;

#[derive(Clone)]
pub struct NativeConfig {
    pub account_id: String,
    pub extension_origin: String,
    pub directory: PathBuf,
    pub page_url: String,
    /// The authorized browser profile and its exact current tab, never guessed.
    pub selected: Selection,
}

/// The caller owns this future through completion, including after cancellation.
/// No material is written to a file, printed, retried or saved in a second store.
/// A lost Management reply remains unconfirmed; saving never authenticates a user.
pub async fn refresh_native(
    client: &UnixClient,
    config: NativeConfig,
    stop: &CancellationToken,
) -> Result<CredentialRefreshReceipt> {
    if stop.is_cancelled() {
        return Err(Error::Native(
            trove_browser_helper::native::Error::Cancelled,
        ));
    }
    let target = prepare_target(client, &config.account_id, MAX_LIFETIME_MS).await?;
    let request_id = uuid::Uuid::new_v4().to_string();
    let browser = Client::new(Config {
        directory: config.directory,
        extension_origin: config.extension_origin,
    })
    .map_err(Error::Native)?;
    let refresh = browser
        .credentials(
            &request_id,
            &config.page_url,
            target.expires_at_ms,
            target.clone(),
            &config.selected,
            stop,
        )
        .await
        .map_err(Error::Native)?;
    let outcome = if stop.is_cancelled() {
        Outcome::Cancelled
    } else if now()? >= target.expires_at_ms {
        Outcome::Rejected {
            code: super::ReceiptCode::DeadlineExceeded,
        }
    } else {
        // Once dispatched, cancellation must not drop the RPC or start a retry.
        match write_refresh(client, &target, refresh).await {
            Ok(revision) => Outcome::Updated {
                credential_revision: revision.to_string(),
            },
            Err(error) => outcome(&error),
        }
    };
    Ok(CredentialRefreshReceipt {
        version: 1,
        request_id,
        session_id: target.session_id,
        expires_at_ms: target.expires_at_ms,
        outcome,
    })
}
