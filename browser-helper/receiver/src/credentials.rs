//! One credential slot sharing the receiver's admission mutex and notification.

use std::{sync::Arc, time::Duration};

use axum::{
    body::to_bytes,
    extract::Request,
    http::{HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
};
use trove_browser_contract::{
    CredentialRefresh, CredentialRefreshCode, CredentialRefreshOutcome, CredentialRefreshReceipt,
    CredentialTarget, VERSION,
    credential::{MAX_CREDENTIAL_BYTES, validate_uuid},
    unix_ms,
};

use crate::{CancellationToken, Config, Error, Receiver};

pub const CREDENTIAL_PATH: &str = "/v1/browser/credentials";
pub const CREDENTIAL_TARGET_PATH: &str = "/v1/browser/credential-target";

pub(super) struct Entry {
    digest: blake3::Hash,
    receipt: CredentialRefreshReceipt,
    request: Option<CredentialRefresh>,
}

impl Entry {
    pub(super) fn is_writing(&self) -> bool {
        matches!(self.receipt.outcome, CredentialRefreshOutcome::Writing)
    }

    pub(super) fn expire_pending(&mut self, now_ms: u64) -> bool {
        if self
            .request
            .as_ref()
            .is_some_and(|request| request.expires_at_ms <= now_ms)
        {
            self.request = None;
            self.receipt.outcome = CredentialRefreshOutcome::Rejected {
                code: CredentialRefreshCode::DeadlineExceeded,
            };
            return true;
        }
        false
    }
}

impl Receiver {
    pub fn new_credentials(config: Config, target: CredentialTarget) -> Result<Arc<Self>, Error> {
        Self::configured(config, Some(target))
    }

    pub fn credential_target(&self, now_ms: u64) -> Result<CredentialTarget, Error> {
        self.active(now_ms)?;
        Ok(self.fixed_credential_target()?.clone())
    }

    pub fn accept_credentials(
        &self,
        request: CredentialRefresh,
        now_ms: u64,
    ) -> Result<CredentialRefreshReceipt, Error> {
        self.active(now_ms)?;
        let target = self.fixed_credential_target()?;
        // Compare every typed field before freshness validation. Only the original
        // accepted payload may retrieve its receipt after its capture window ends.
        let bytes = serde_json::to_vec(&request).map_err(|_| Error::Invalid)?;
        if bytes.len() > MAX_CREDENTIAL_BYTES {
            return Err(Error::TooLarge);
        }
        let digest = blake3::hash(&bytes);
        drop(bytes);
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        if let Some(entry) = &mut entries.credentials {
            if entry.receipt.request_id != request.request_id || entry.digest != digest {
                return Err(Error::Conflict);
            }
            entry.expire_pending(now_ms);
            return Ok(entry.receipt.clone());
        }
        if entries.sealed {
            return Err(Error::Closed);
        }
        request.validate(now_ms)?;
        if request.session_id != target.session_id || request.provider != target.provider {
            return Err(Error::Forbidden);
        }
        if request.expires_at_ms > target.expires_at_ms {
            return Err(Error::Capture(trove_browser_contract::Error::Expired));
        }
        request.validate_for(target, now_ms)?;
        let receipt = CredentialRefreshReceipt {
            version: VERSION,
            request_id: request.request_id.clone(),
            session_id: target.session_id.clone(),
            expires_at_ms: target.expires_at_ms,
            outcome: CredentialRefreshOutcome::Accepted,
        };
        entries.credentials = Some(Entry {
            digest,
            receipt: receipt.clone(),
            request: Some(request),
        });
        drop(entries);
        self.pending.notify_waiters();
        Ok(receipt)
    }

    /// Observe without reserving. A used slot cannot accept another request, so
    /// Writing/terminal returns None. Cancellation only detaches this observer.
    pub async fn next_credentials(
        &self,
        stop: &CancellationToken,
    ) -> Result<Option<CredentialRefreshReceipt>, Error> {
        let target = self.fixed_credential_target()?;
        loop {
            if stop.is_cancelled() {
                return Ok(None);
            }
            let notified = self.pending.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let remaining = {
                let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
                if stop.is_cancelled() {
                    return Ok(None);
                }
                let now_ms = unix_ms()?;
                self.active(now_ms)?;
                if let Some(entry) = &mut entries.credentials {
                    entry.expire_pending(now_ms);
                    return Ok(entry.request.as_ref().map(|_| entry.receipt.clone()));
                }
                if entries.sealed {
                    return Ok(None);
                }
                Duration::from_millis(target.expires_at_ms - now_ms)
            };
            tokio::select! { biased;
                _ = stop.cancelled() => return Ok(None),
                _ = notified => {},
                _ = tokio::time::sleep(remaining) => {},
            }
        }
    }

    /// Transfer the only inbox copy to the host. No secret remains in status.
    pub fn claim_credentials(&self, id: &str, now_ms: u64) -> Result<CredentialRefresh, Error> {
        self.active(now_ms)?;
        self.fixed_credential_target()?;
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        let entry = entries
            .credentials
            .as_mut()
            .filter(|entry| entry.receipt.request_id == id)
            .ok_or(Error::NotFound)?;
        entry.expire_pending(now_ms);
        let request = entry.request.take().ok_or(Error::Conflict)?;
        entry.receipt.outcome = CredentialRefreshOutcome::Writing;
        drop(entries);
        self.pending.notify_waiters();
        Ok(request)
    }

    /// Finish once using the owner's actual result, even after authorization expiry.
    pub fn finish_credentials(
        &self,
        id: &str,
        outcome: CredentialRefreshOutcome,
    ) -> Result<CredentialRefreshReceipt, Error> {
        let target = self.fixed_credential_target()?;
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        let entry = entries
            .credentials
            .as_mut()
            .filter(|entry| entry.receipt.request_id == id)
            .ok_or(Error::NotFound)?;
        if !entry.is_writing() {
            return Err(Error::Conflict);
        }
        outcome.validate_finish(&target.credential_revision)?;
        entry.receipt.outcome = outcome;
        let receipt = entry.receipt.clone();
        drop(entries);
        self.pending.notify_waiters();
        Ok(receipt)
    }

    pub fn credential_receipt(
        &self,
        id: &str,
        now_ms: u64,
    ) -> Result<CredentialRefreshReceipt, Error> {
        self.active(now_ms)?;
        self.fixed_credential_target()?;
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        let entry = entries
            .credentials
            .as_mut()
            .filter(|entry| entry.receipt.request_id == id)
            .ok_or(Error::NotFound)?;
        entry.expire_pending(now_ms);
        Ok(entry.receipt.clone())
    }

    /// Cancel only Accepted. Admission sealing and joining Writing are host duties.
    pub fn cancel_pending_credentials(&self) -> Result<(), Error> {
        self.fixed_credential_target()?;
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        if let Some(entry) = &mut entries.credentials
            && entry.request.take().is_some()
        {
            entry.receipt.outcome = CredentialRefreshOutcome::Cancelled;
        }
        drop(entries);
        self.pending.notify_waiters();
        Ok(())
    }

    fn fixed_credential_target(&self) -> Result<&CredentialTarget, Error> {
        self.credential_target.as_ref().ok_or(Error::Forbidden)
    }

    pub(super) async fn dispatch_credentials(&self, request: Request) -> Result<Response, Error> {
        self.active(unix_ms()?)?;
        let path = request.uri().path().to_owned();
        let id = path.strip_prefix("/v1/browser/credentials/");
        let allowed = if path == CREDENTIAL_PATH {
            Method::POST
        } else if path == CREDENTIAL_TARGET_PATH || id.is_some_and(|id| validate_uuid(id).is_ok()) {
            Method::GET
        } else {
            return Err(Error::NotFound);
        };
        // Chrome extension GETs with host permission can omit Origin. Only reads
        // allow that omission; authorize still requires the live capture bearer.
        let valid_origin = {
            let mut origins = request.headers().get_all("origin").iter();
            match origins.next() {
                Some(origin) => {
                    origin.as_bytes() == self.origin.as_bytes() && origins.next().is_none()
                }
                None => request.method() == Method::GET && allowed == Method::GET,
            }
        };
        if !valid_origin {
            return Err(Error::Forbidden);
        }
        if request.method() == Method::OPTIONS {
            if request
                .headers()
                .get("access-control-request-method")
                .and_then(|value| value.to_str().ok())
                != Some(allowed.as_str())
            {
                return Err(Error::Forbidden);
            }
            let mut response = StatusCode::NO_CONTENT.into_response();
            response.headers_mut().insert(
                "access-control-allow-methods",
                HeaderValue::from_static(if allowed == Method::GET {
                    "GET"
                } else {
                    "POST"
                }),
            );
            response.headers_mut().insert(
                "access-control-allow-headers",
                HeaderValue::from_static("authorization, content-type"),
            );
            return Ok(response);
        }
        self.authorize(&request, false)?;
        if request.method() != allowed {
            return Err(Error::Forbidden);
        }
        if allowed == Method::GET {
            let now_ms = unix_ms()?;
            return if path == CREDENTIAL_TARGET_PATH {
                Ok(axum::Json(self.credential_target(now_ms)?).into_response())
            } else {
                Ok(
                    axum::Json(self.credential_receipt(id.ok_or(Error::Invalid)?, now_ms)?)
                        .into_response(),
                )
            };
        }
        if request
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            != Some("application/json")
        {
            return Err(Error::Invalid);
        }
        let bytes = to_bytes(request.into_body(), MAX_CREDENTIAL_BYTES)
            .await
            .map_err(|_| Error::TooLarge)?;
        // Do not reject an original replay only because its capture window elapsed.
        // Unknown/missing fields and the body limit are checked before admission.
        let value = serde_json::from_slice(&bytes).map_err(|_| Error::Invalid)?;
        let receipt = self.accept_credentials(value, unix_ms()?)?;
        Ok((StatusCode::ACCEPTED, axum::Json(receipt)).into_response())
    }
}
