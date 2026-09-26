use super::*;
use crate::library::preview::api as preview_pb;

impl TryFrom<pb::RemoteRemuxOperation> for RemoteRemuxOperation {
    type Error = ConnectError;
    fn try_from(value: pb::RemoteRemuxOperation) -> Result<Self, Self::Error> {
        checked(&value, MAX_CONTROL_BYTES)?;
        let result = Self {
            producer_node_id: value.producer_node_id,
            operation_id: value.operation_id,
            request: match value.request.ok_or_else(missing)? {
                pb::remote_remux_operation::Request::Probe(value) => {
                    RemoteRemuxRequest::Probe((*value).try_into()?)
                }
                pb::remote_remux_operation::Request::Remux(value) => {
                    RemoteRemuxRequest::Remux((*value).try_into()?)
                }
            },
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<RemoteRemuxOperation> for pb::RemoteRemuxOperation {
    type Error = ConnectError;
    fn try_from(value: RemoteRemuxOperation) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            producer_node_id: value.producer_node_id,
            operation_id: value.operation_id,
            request: Some(match value.request {
                RemoteRemuxRequest::Probe(value) => {
                    pb::remote_remux_operation::Request::Probe(Box::new(value.try_into()?))
                }
                RemoteRemuxRequest::Remux(value) => {
                    pb::remote_remux_operation::Request::Remux(Box::new(value.try_into()?))
                }
            }),
            ..Default::default()
        };
        checked(&result, MAX_CONTROL_BYTES)?;
        Ok(result)
    }
}

// Keep preview's existing finite code conversion and ordered cleanup validation authoritative.
impl TryFrom<pb::PreviewFailure> for PreviewFailure {
    type Error = ConnectError;
    fn try_from(value: pb::PreviewFailure) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        if value.cleanup.len() >= MAX_FAILURE_CAUSES {
            return Err(ConnectError::resource_exhausted(
                "remote remux failure cause budget",
            ));
        }
        preview_pb::PreviewFailure {
            primary: value.primary.to_i32().into(),
            cleanup: value
                .cleanup
                .into_iter()
                .map(|code| code.to_i32().into())
                .collect(),
            ..Default::default()
        }
        .try_into()
    }
}

impl TryFrom<PreviewFailure> for pb::PreviewFailure {
    type Error = ConnectError;
    fn try_from(value: PreviewFailure) -> Result<Self, Self::Error> {
        let value = preview_pb::PreviewFailure::try_from(value)?;
        Ok(Self {
            primary: value.primary.to_i32().into(),
            cleanup: value
                .cleanup
                .into_iter()
                .map(|code| code.to_i32().into())
                .collect(),
            ..Default::default()
        })
    }
}

impl TryFrom<pb::RemoteRemuxFinished> for RemoteRemuxFinished {
    type Error = ConnectError;
    fn try_from(value: pb::RemoteRemuxFinished) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        let result = Self {
            operation: value
                .operation
                .into_option()
                .ok_or_else(missing)?
                .try_into()?,
            outcome: match value.outcome.ok_or_else(missing)? {
                pb::remote_remux_finished::Outcome::Probed(value) => {
                    Ok(RemoteRemuxResult::Probed((*value).try_into()?))
                }
                pb::remote_remux_finished::Outcome::Ready(value) => {
                    Ok(RemoteRemuxResult::Ready((*value).try_into()?))
                }
                pb::remote_remux_finished::Outcome::Failed(value) => Err((*value).try_into()?),
            },
        };
        result.validate()?;
        Ok(result)
    }
}

impl TryFrom<RemoteRemuxFinished> for pb::RemoteRemuxFinished {
    type Error = ConnectError;
    fn try_from(value: RemoteRemuxFinished) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            operation: Some(value.operation.try_into()?).into(),
            outcome: Some(match value.outcome {
                Ok(RemoteRemuxResult::Probed(value)) => {
                    pb::remote_remux_finished::Outcome::Probed(Box::new(value.try_into()?))
                }
                Ok(RemoteRemuxResult::Ready(value)) => {
                    pb::remote_remux_finished::Outcome::Ready(Box::new(value.try_into()?))
                }
                Err(value) => {
                    pb::remote_remux_finished::Outcome::Failed(Box::new(value.try_into()?))
                }
            }),
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}

impl TryFrom<pb::RemoteRemuxEvent> for RemoteRemuxEvent {
    type Error = ConnectError;
    fn try_from(value: pb::RemoteRemuxEvent) -> Result<Self, Self::Error> {
        checked(&value, MAX_FRAME_BYTES)?;
        Ok(match value.event.ok_or_else(missing)? {
            pb::remote_remux_event::Event::Accepted(value) => Self::Accepted((*value).try_into()?),
            pb::remote_remux_event::Event::Finished(value) => {
                Self::Finished(Box::new((*value).try_into()?))
            }
        })
    }
}

impl TryFrom<RemoteRemuxEvent> for pb::RemoteRemuxEvent {
    type Error = ConnectError;
    fn try_from(value: RemoteRemuxEvent) -> Result<Self, Self::Error> {
        value.validate()?;
        let result = Self {
            event: Some(match value {
                RemoteRemuxEvent::Accepted(value) => {
                    pb::remote_remux_event::Event::Accepted(Box::new(value.try_into()?))
                }
                RemoteRemuxEvent::Finished(value) => {
                    pb::remote_remux_event::Event::Finished(Box::new((*value).try_into()?))
                }
            }),
            ..Default::default()
        };
        checked(&result, MAX_FRAME_BYTES)?;
        Ok(result)
    }
}
