use super::*;

macro_rules! category {
    ($decode:ident, $encode:ident, $wire:path, $domain:ident, $($n:literal => $variant:ident),+ $(,)?) => {
        fn $decode(v: buffa::EnumValue<$wire>) -> Result<$domain, ConnectError> {
            match v.to_i32() { $($n => Ok($domain::$variant),)+ _ => Err(missing()) }
        }
        fn $encode(v: $domain) -> buffa::EnumValue<$wire> {
            (match v { $($domain::$variant => $n,)+ }).into()
        }
    };
}
category!(phase, phase_wire, pb::SavePhase, SaveState, 1 => Pending, 2 => Ensuring, 3 => Retained, 4 => Failed, 5 => Cancelled);
category!(kind, kind_wire, retention::RetentionFailure, RetentionFailure, 1 => Conflict, 2 => PermissionDenied, 3 => Unauthenticated, 4 => NotFound, 5 => Unavailable, 6 => DeadlineExceeded, 7 => Integrity, 8 => Capacity, 9 => Cancelled, 10 => Storage);
category!(refusal, refusal_wire, pb::ReleaseRefusal, Refusal, 1 => TargetsNotFresh, 2 => LocalRetention, 3 => Selected, 4 => SharedReference, 5 => RecoveryObligation, 6 => Busy, 7 => Conflict, 8 => CoverageUnproven, 9 => RecoveryRequired, 10 => Integrity, 11 => Storage, 12 => Cancelled, 13 => Closed, 14 => Capacity);

impl TryFrom<pb::SaveTarget> for SaveTargetState {
    type Error = ConnectError;
    fn try_from(v: pb::SaveTarget) -> Result<Self, Self::Error> {
        checked(&v)?;
        Ok(Self {
            node_id: v.node_id,
            state: phase(v.phase)?,
            request_digest: v.request_digest,
            receipt: v.receipt.into_option().map(TryInto::try_into).transpose()?,
            first_error: v.first_error.map(kind).transpose()?,
        })
    }
}
impl TryFrom<SaveTargetState> for pb::SaveTarget {
    type Error = ConnectError;
    fn try_from(v: SaveTargetState) -> Result<Self, Self::Error> {
        let value = Self {
            node_id: v.node_id,
            phase: phase_wire(v.state),
            request_digest: v.request_digest,
            receipt: v.receipt.map(TryInto::try_into).transpose()?.into(),
            first_error: v.first_error.map(kind_wire),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::ReleaseRecord> for ReleaseRecord {
    type Error = ConnectError;
    fn try_from(v: pb::ReleaseRecord) -> Result<Self, Self::Error> {
        checked(&v)?;
        if v.receipts.len() > MAX_SAVE_NODES {
            return Err(missing());
        }
        Ok(Self {
            key: v.key.into_option().ok_or_else(missing)?.try_into()?,
            placement_digest: v.placement_digest,
            p12_digest: v.p12_digest,
            output: v.output.into_option().ok_or_else(missing)?.try_into()?,
            space_epoch: v.space_epoch,
            receipts: v
                .receipts
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            first_error: v.first_error.map(refusal).transpose()?,
            last_refusal: v.last_refusal.map(refusal).transpose()?,
        })
    }
}
impl TryFrom<ReleaseRecord> for pb::ReleaseRecord {
    type Error = ConnectError;
    fn try_from(v: ReleaseRecord) -> Result<Self, Self::Error> {
        if v.receipts.len() > MAX_SAVE_NODES {
            return Err(missing());
        }
        let value = Self {
            key: Some(v.key.try_into()?).into(),
            placement_digest: v.placement_digest,
            p12_digest: v.p12_digest,
            output: Some(v.output.try_into()?).into(),
            space_epoch: v.space_epoch,
            receipts: v
                .receipts
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            first_error: v.first_error.map(refusal_wire),
            last_refusal: v.last_refusal.map(refusal_wire),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
impl TryFrom<pb::Release> for ReleaseState {
    type Error = ConnectError;
    fn try_from(v: pb::Release) -> Result<Self, Self::Error> {
        checked(&v)?;
        Ok(match v.state.ok_or_else(missing)? {
            pb::release::State::Pending(v) => {
                checked(v.as_ref())?;
                Self::Pending
            }
            pb::release::State::Prepared(v) => Self::Prepared(Box::new((*v).try_into()?)),
            pb::release::State::Released(v) => Self::Released(Box::new((*v).try_into()?)),
        })
    }
}
impl TryFrom<ReleaseState> for pb::Release {
    type Error = ConnectError;
    fn try_from(v: ReleaseState) -> Result<Self, Self::Error> {
        let state = match v {
            ReleaseState::Pending => pb::release::State::Pending(pb::Empty::default().into()),
            ReleaseState::Prepared(v) => {
                pb::release::State::Prepared(pb::ReleaseRecord::try_from(*v)?.into())
            }
            ReleaseState::Released(v) => {
                pb::release::State::Released(pb::ReleaseRecord::try_from(*v)?.into())
            }
        };
        let value = Self {
            state: Some(state),
            ..Default::default()
        };
        checked(&value)?;
        Ok(value)
    }
}
