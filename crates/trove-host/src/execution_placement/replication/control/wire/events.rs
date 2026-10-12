use super::*;

impl TryFrom<pb::Accepted> for Accepted {
    type Error = ConnectError;
    fn try_from(v: pb::Accepted) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            request: v.request.into_option().ok_or_else(missing)?.try_into()?,
            run_id: v.run_id,
        };
        value.validate()?;
        Ok(value)
    }
}
impl TryFrom<Accepted> for pb::Accepted {
    type Error = ConnectError;
    fn try_from(v: Accepted) -> Result<Self, Self::Error> {
        v.validate()?;
        let value = Self {
            request: Some(v.request.try_into()?).into(),
            run_id: v.run_id,
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::Failure> for ControlFailure {
    type Error = ConnectError;
    fn try_from(v: pb::Failure) -> Result<Self, Self::Error> {
        checked(&v)?;
        if v.cleanup.len() > 31 {
            return Err(ConnectError::resource_exhausted("retention failure budget"));
        }
        let value = Self {
            error_id: v.error_id,
            primary: records::kind(v.primary)?,
            cleanup: v
                .cleanup
                .into_iter()
                .map(records::kind)
                .collect::<Result<_, _>>()?,
        };
        value.validate()?;
        Ok(value)
    }
}
impl TryFrom<ControlFailure> for pb::Failure {
    type Error = ConnectError;
    fn try_from(v: ControlFailure) -> Result<Self, Self::Error> {
        v.validate()?;
        Ok(Self {
            error_id: v.error_id,
            primary: records::kind_wire(v.primary),
            cleanup: v.cleanup.into_iter().map(records::kind_wire).collect(),
            ..Default::default()
        })
    }
}
impl TryFrom<pb::Finished> for Finished {
    type Error = ConnectError;
    fn try_from(v: pb::Finished) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            accepted: v.accepted.into_option().ok_or_else(missing)?.try_into()?,
            outcome: match v.outcome.ok_or_else(missing)? {
                pb::finished::Outcome::Retained(v) => Ok((*v).try_into()?),
                pb::finished::Outcome::Failed(v) => Err((*v).try_into()?),
            },
        };
        value.validate()?;
        Ok(value)
    }
}
impl TryFrom<Finished> for pb::Finished {
    type Error = ConnectError;
    fn try_from(v: Finished) -> Result<Self, Self::Error> {
        v.validate()?;
        let value = Self {
            accepted: Some(v.accepted.try_into()?).into(),
            outcome: Some(match v.outcome {
                Ok(v) => pb::finished::Outcome::Retained(pb::RetentionRecord::try_from(v)?.into()),
                Err(v) => pb::finished::Outcome::Failed(pb::Failure::try_from(v)?.into()),
            }),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
