//! A Session command shares external admission, completion, cancellation and close.
use super::*;
use crate::session::{InspectSession, SessionReceipt, additional_context, inspect_request};

impl Management {
    pub async fn inspect_session(
        &self,
        input: InspectSession,
    ) -> std::result::Result<SessionReceipt, Failure> {
        let admit = || {
            inspect_request(&input.request)?;
            additional_context(&input.context)?;
            let fingerprint = digest(&(
                "inspect_session",
                input.command_id,
                &input.request,
                &input.route,
            ))?;
            self.external_admit(
                input.command_id,
                None,
                fingerprint,
                Command::Session(Box::new(input)),
            )
        };
        session_reply(admit().map_err(|e| Failure::record(e, "session_admission"))?).await
    }

    /// Explicit cancellation drains the same call; dropping an observer does not.
    pub async fn cancel_session(
        &self,
        command_id: Uuid,
    ) -> std::result::Result<SessionReceipt, Failure> {
        let done = {
            let admission = self.admission.lock().expect("management admission");
            admission
                .external
                .active
                .get(&command_id)
                .filter(|value| value.session)
                .map(|value| {
                    value.cancel.cancel();
                    value.done.clone()
                })
        }
        .ok_or_else(|| Failure::record(Error::NotFound, "session_cancel"))?;
        session_reply(done).await
    }
}

async fn session_reply(done: Completion<Reply>) -> std::result::Result<SessionReceipt, Failure> {
    match done.await? {
        Reply::Session(value) => Ok(*value),
        _ => Err(Failure::record(Error::Schema, "session_reply")),
    }
}

impl Worker {
    pub(super) async fn inspect_session(&self, input: InspectSession) -> Result<SessionReceipt> {
        inspect_request(&input.request)?;
        additional_context(&input.context)?;
        if self.cancel.is_cancelled() {
            return Err(Error::Closed);
        }
        let before = self.store.session_snapshot(&input.request).await?;
        let client = self
            .client(&input.request.execution.binding.provider.provider_id)
            .await?;
        wire::validate_request(
            &wire::Request::Session(input.request.clone()),
            client.descriptor(),
        )?;
        let attempt = Attempt::new(input.command_id.to_string(), 1)?;
        // Only the exact stored payload can authenticate. Empty additional
        // context is checked above, so it cannot fill missing credential keys.
        let (context, permit) = self
            .route_context(
                &input.request.execution.binding.provider.provider_id,
                store::json_context(&before.credentials.payload)?,
                &input.route,
                attempt.invocation(),
                self.cancel.clone(),
            )
            .await?;
        let result = async {
            // Describe and route acquisition can wait. Recheck after those
            // waits so a superseded snapshot cannot initiate user-info.
            let ready = self.store.session_snapshot(&input.request).await?;
            if before.remote_id != ready.remote_id
                || before.credentials.payload != ready.credentials.payload
            {
                return Err(Error::Conflict);
            }
            let response = self
                .call(
                    &attempt,
                    &permit,
                    client.session(
                        &attempt,
                        input.request.clone(),
                        context,
                        Duration::from_secs(30),
                    ),
                )
                .await?;
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            wire::validate_response(
                &wire::Request::Session(input.request.clone()),
                &wire::Response::Session(response.clone()),
                client.descriptor(),
            )?;
            let after = self.store.session_snapshot(&input.request).await?;
            if before.remote_id != after.remote_id
                || before.credentials.payload != after.credentials.payload
            {
                return Err(Error::Conflict);
            }
            let remote_account = match &response.observation {
                wire::SessionObservation::Authenticated {
                    remote_account,
                    renewal: None,
                    ..
                } => {
                    if remote_account.key != after.remote_id {
                        return Err(Error::Conflict);
                    }
                    Some(wire::RemoteAccount {
                        reference: remote_account.clone(),
                        revision: after.credentials.credential_revision,
                    })
                }
                wire::SessionObservation::Unauthenticated { .. } => None,
                _ => return Err(Error::Invalid("Inspect cannot renew credentials")),
            };
            if self.cancel.is_cancelled() || permit.cancellation().is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            Ok(SessionReceipt {
                response,
                remote_account,
            })
        }
        .await;
        // SDK call finish and SQL postcheck precede route release. Preserve
        // the original cause alongside any independent release failure.
        Error::combine(result, permit.release().await.map_err(Error::from))
    }
}
