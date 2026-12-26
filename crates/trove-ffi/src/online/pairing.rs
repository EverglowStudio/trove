//! A public invitation grants nothing. Only a confirmed, authenticated local
//! enrollment can start bidirectional Item sync. Management is never requested.
use super::{LibraryError, TroveMediaBrowser};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use weft_core::{
    CancellationToken, ErrorCode, PairingRecord, PairingRoute, client::Client, items::ItemSpaceKey,
    lan::single_certificate_der, task::Owned,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Invitation {
    workspace_id: String,
    pairing_id: String,
    base_url: String,
    trusted_cert_pem: String,
}

#[cfg_attr(feature = "apple-bindings", derive(uniffi::Object))]
pub struct TroveMediaPairing {
    browser: TroveMediaBrowser,
    public: PairingRecord,
    fingerprint: String,
    consumed: AtomicBool,
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaBrowser {
    /// Only the local owner can preview a single, explicitly trusted HTTPS root.
    /// No token, host lookup, network request or persistent write at this step.
    pub fn preview_pairing(
        &self,
        invitation: String,
    ) -> Result<Arc<TroveMediaPairing>, LibraryError> {
        if self.library.is_closed() || self.lock().closed {
            return Err(LibraryError::Closed);
        }
        if self.library.is_remote_media() || self.library.native_host().is_none() {
            return Err(LibraryError::PermissionDenied);
        }
        if invitation.len() > 96 * 1024 {
            return Err(LibraryError::InvalidInput);
        }
        let invite: Invitation =
            serde_json::from_str(&invitation).map_err(|_| LibraryError::InvalidInput)?;
        if invite.workspace_id != self.library.workspace_id() {
            return Err(LibraryError::PermissionDenied);
        }
        let public = PairingRecord {
            id: invite.pairing_id,
            app_id: "trove".into(),
            workspace_id: invite.workspace_id,
            base_url: invite.base_url,
            trusted_cert_pem: invite.trusted_cert_pem,
            bearer_token: String::new(),
            route: PairingRoute::Https,
            enabled: true,
        };
        public
            .validate_endpoint()
            .map_err(|_| LibraryError::InvalidInput)?;
        let der = single_certificate_der(public.trusted_cert_pem.as_bytes())?;
        Ok(Arc::new(TroveMediaPairing {
            browser: self.clone(),
            public,
            fingerprint: format!("{:X}", Sha256::digest(der)),
            consumed: AtomicBool::new(false),
        }))
    }
}

#[cfg_attr(feature = "apple-bindings", uniffi::export)]
impl TroveMediaPairing {
    pub fn pairing_id(&self) -> String {
        self.public.id.clone()
    }
    pub fn workspace(&self) -> String {
        self.public.workspace_id.clone()
    }
    pub fn origin(&self) -> String {
        self.public.base_url.clone()
    }
    pub fn fingerprint(&self) -> String {
        self.fingerprint.clone()
    }

    /// A dismissed approval cancels the probe. Once a write starts it must
    /// finish under the browser's drain guard, even if the caller goes away.
    pub async fn confirm(&self, library_token: String) -> Result<(), LibraryError> {
        if self.consumed.swap(true, Ordering::AcqRel) {
            return Err(LibraryError::Cancelled);
        }
        let mut record = self.public.clone();
        record.bearer_token = library_token;
        record.validate().map_err(|_| LibraryError::InvalidInput)?;
        let browser = self.browser.clone();
        let stop = CancellationToken::new();
        let _cancel = stop.clone().drop_guard();
        Owned::observe(
            async move { Box::pin(enroll(browser, record, stop)).await },
            || Err(LibraryError::Worker),
        )
        .wait()
        .await
    }
}

async fn enroll(
    browser: TroveMediaBrowser,
    record: PairingRecord,
    stop: CancellationToken,
) -> Result<(), LibraryError> {
    let _grant = browser.authority.enter().await?;
    // The shelf and its Library can close in either order. The native Client
    // must drain this worker before the borrowed or owned Host is released.
    let _child = browser
        .library
        .client()
        .child_guard()
        .map_err(|_| LibraryError::Closed)?;
    let library_stop = browser.library.media_stop();
    if browser.lock().closed || browser.library.is_closed() {
        return Err(LibraryError::Closed);
    }
    let host = browser
        .library
        .native_host()
        .ok_or(LibraryError::PermissionDenied)?;
    let owner = host.files().owner();
    match owner
        .paired_record(&record.app_id, &record.workspace_id, &record.id)
        .await
    {
        Err(error) if error.code == ErrorCode::NotFound => {}
        Ok(_) => return Err(LibraryError::VersionChanged),
        Err(error) => return Err(error.into()),
    }
    let peer = Client::peer(
        &record.base_url,
        &record.trusted_cert_pem,
        &record.bearer_token,
    )?;
    let scope = ItemSpaceKey {
        app_id: record.app_id.clone(),
        workspace_id: record.workspace_id.clone(),
    };
    let result = tokio::select! {
        biased;
        _ = library_stop.cancelled() => Err(LibraryError::Cancelled),
        _ = browser.pairing_stop.cancelled() => Err(LibraryError::Cancelled),
        _ = stop.cancelled() => Err(LibraryError::Cancelled),
        reply = tokio::time::timeout(Duration::from_secs(12), peer.item_state(scope.clone())) =>
            reply.map_err(|_| LibraryError::Unavailable).and_then(|r| r.map_err(LibraryError::from)),
    };
    peer.close().await;
    if result?.key != scope {
        return Err(LibraryError::PermissionDenied);
    }
    if stop.is_cancelled() || browser.lock().closed || browser.library.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    owner.create_item_pairing(record).await.map_err(|error| {
        if error.code == ErrorCode::AlreadyExists {
            LibraryError::VersionChanged
        } else {
            error.into()
        }
    })?;
    Ok(())
}
