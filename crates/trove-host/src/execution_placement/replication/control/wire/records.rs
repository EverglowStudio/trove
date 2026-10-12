use super::*;

macro_rules! category {
    ($decode:ident, $encode:ident, $wire:ident, $domain:ident, $($n:literal => $variant:ident),+ $(,)?) => {
        pub(super) fn $decode(v: buffa::EnumValue<pb::$wire>) -> Result<$domain, ConnectError> {
            match v.to_i32() { $($n => Ok($domain::$variant),)+ _ => Err(missing()) }
        }
        pub(super) fn $encode(v: $domain) -> buffa::EnumValue<pb::$wire> {
            (match v { $($domain::$variant => $n,)+ }).into()
        }
    };
}
category!(phase, phase_wire, RetentionPhase, RetentionPhase, 1 => Intent, 2 => Receiving, 3 => Verifying, 4 => Retained, 5 => Failed, 6 => Cancelled);
category!(kind, kind_wire, RetentionFailure, RetentionFailure, 1 => Conflict, 2 => PermissionDenied, 3 => Unauthenticated, 4 => NotFound, 5 => Unavailable, 6 => DeadlineExceeded, 7 => Integrity, 8 => Capacity, 9 => Cancelled, 10 => Storage);

impl TryFrom<pb::RetentionReceipt> for RetentionReceipt {
    type Error = ConnectError;
    fn try_from(v: pb::RetentionReceipt) -> Result<Self, Self::Error> {
        checked(&v)?;
        Ok(Self {
            key: v.key.into_option().ok_or_else(missing)?.try_into()?,
            request_digest: v.request_digest,
            retained_revision: v.retained_revision,
            item_id: v.item_id,
            file: file(v.file.into_option().ok_or_else(missing)?)?,
            space_epoch: v.space_epoch,
            applied: version(v.applied)?,
        })
    }
}
impl TryFrom<RetentionReceipt> for pb::RetentionReceipt {
    type Error = ConnectError;
    fn try_from(v: RetentionReceipt) -> Result<Self, Self::Error> {
        let value = Self {
            key: Some(v.key.try_into()?).into(),
            request_digest: v.request_digest,
            retained_revision: v.retained_revision,
            item_id: v.item_id,
            file: Some(v.file.into()).into(),
            space_epoch: v.space_epoch,
            applied: version_wire(v.applied),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::RetentionRecord> for RetentionRecord {
    type Error = ConnectError;
    fn try_from(v: pb::RetentionRecord) -> Result<Self, Self::Error> {
        checked(&v)?;
        let value = Self {
            request: v.request.into_option().ok_or_else(missing)?.try_into()?,
            request_digest: v.request_digest,
            revision: v.revision,
            phase: phase(v.phase)?,
            retained: v
                .retained
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
            first_error: v.first_error.map(kind).transpose()?,
        };
        value.validate().map_err(failure::connect)?;
        Ok(value)
    }
}
impl TryFrom<RetentionRecord> for pb::RetentionRecord {
    type Error = ConnectError;
    fn try_from(v: RetentionRecord) -> Result<Self, Self::Error> {
        v.validate().map_err(failure::connect)?;
        let value = Self {
            request: Some(v.request.try_into()?).into(),
            request_digest: v.request_digest,
            revision: v.revision,
            phase: phase_wire(v.phase),
            retained: v.retained.map(TryInto::try_into).transpose()?.into(),
            first_error: v.first_error.map(kind_wire),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
