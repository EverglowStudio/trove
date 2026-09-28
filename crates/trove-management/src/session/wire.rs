//! Field-by-field projection using the existing Integration common mappings.
use super::{InspectSession, SessionReceipt};
use crate::{Error, Result, api as a, store};
use trove_integration_protocol as p;
use uuid::Uuid;

pub(crate) fn command_id(value: a::SessionId) -> Result<Uuid> {
    store::uuid(&value.command_id)?;
    let id =
        Uuid::parse_str(&value.command_id).map_err(|_| Error::Invalid("session command ID"))?;
    if id.is_nil() {
        return Err(Error::Invalid("nil session command ID"));
    }
    Ok(id)
}

impl TryFrom<a::SessionInspect> for InspectSession {
    type Error = Error;
    fn try_from(value: a::SessionInspect) -> Result<Self> {
        super::additional_context(&value.context)?;
        let request = p::SessionRequest {
            execution: value
                .execution
                .into_option()
                .ok_or(Error::Invalid("session execution"))?
                .try_into()?,
            mode: p::SessionMode::Inspect,
        };
        super::inspect_request(&request)?;
        Ok(Self {
            command_id: command_id(a::SessionId {
                command_id: value.command_id,
                ..Default::default()
            })?,
            request,
            route: value
                .route
                .into_option()
                .ok_or(Error::Invalid("session route"))?,
            context: value.context,
        })
    }
}

impl From<SessionReceipt> for a::SessionReceipt {
    fn from(value: SessionReceipt) -> Self {
        use a::session_inspection::Observation;
        let observation = match value.response.observation {
            p::SessionObservation::Authenticated {
                remote_account,
                facts,
                ..
            } => Observation::Authenticated(
                a::SessionAuthenticated {
                    remote_account: Some(remote_account.into()).into(),
                    facts: Some(facts.into()).into(),
                    ..Default::default()
                }
                .into(),
            ),
            p::SessionObservation::Unauthenticated { reason } => {
                Observation::Unauthenticated(match reason {
                    p::SessionRejection::MissingCredentials => 1.into(),
                    p::SessionRejection::Expired => 2.into(),
                    p::SessionRejection::Rejected => 3.into(),
                })
            }
        };
        Self {
            response: Some(a::SessionInspection {
                binding_digest: Some(value.response.binding_digest.into()).into(),
                observation: Some(observation),
                ..Default::default()
            })
            .into(),
            remote_account: value.remote_account.map(Into::into).into(),
            ..Default::default()
        }
    }
}

impl TryFrom<a::SessionReceipt> for SessionReceipt {
    type Error = Error;
    fn try_from(value: a::SessionReceipt) -> Result<Self> {
        use a::session_inspection::Observation;
        let response = value
            .response
            .into_option()
            .ok_or(Error::Invalid("session response"))?;
        let observation = match response
            .observation
            .ok_or(Error::Invalid("session observation"))?
        {
            Observation::Authenticated(value) => p::SessionObservation::Authenticated {
                remote_account: value
                    .remote_account
                    .into_option()
                    .ok_or(Error::Invalid("session account"))?
                    .try_into()?,
                facts: value
                    .facts
                    .into_option()
                    .ok_or(Error::Invalid("session facts"))?
                    .try_into()?,
                renewal: None,
            },
            Observation::Unauthenticated(reason) => p::SessionObservation::Unauthenticated {
                reason: match reason.to_i32() {
                    1 => p::SessionRejection::MissingCredentials,
                    2 => p::SessionRejection::Expired,
                    3 => p::SessionRejection::Rejected,
                    _ => return Err(Error::Invalid("session rejection")),
                },
            },
        };
        let remote_account: Option<p::RemoteAccount> = value
            .remote_account
            .into_option()
            .map(TryInto::try_into)
            .transpose()?;
        match (&observation, &remote_account) {
            (
                p::SessionObservation::Authenticated {
                    remote_account: reference,
                    ..
                },
                Some(account),
            ) if reference == &account.reference && account.revision > 0 => {}
            (p::SessionObservation::Unauthenticated { .. }, None) => {}
            _ => return Err(Error::Conflict),
        }
        Ok(Self {
            response: p::SessionResponse {
                binding_digest: response
                    .binding_digest
                    .into_option()
                    .ok_or(Error::Invalid("session binding"))?
                    .try_into()?,
                mode: p::SessionMode::Inspect,
                observation,
            },
            remote_account,
        })
    }
}
