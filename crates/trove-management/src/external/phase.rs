use crate::{Error, Result};

pub(crate) use trove_integration_protocol::ExternalState as Phase;

/// Store transitions use the one public state enum, not a second wire model.
pub(crate) trait PhaseExt: Sized {
    fn parse(value: &str) -> Result<Self>;
    fn as_str(&self) -> &'static str;
    fn allows_new_quote(self) -> bool;
    fn has_dispatch(self) -> bool;
    fn allows_successor_dispatch(self) -> bool;
}

impl PhaseExt for Phase {
    fn parse(value: &str) -> Result<Self> {
        match value {
            "selected" => Ok(Self::Selected),
            "quoted" => Ok(Self::Quoted),
            "dispatch_fenced" => Ok(Self::DispatchFenced),
            "accepted" => Ok(Self::Accepted),
            "need_confirm" => Ok(Self::NeedConfirm),
            "rejected" => Ok(Self::Rejected),
            "not_sent" => Ok(Self::NotSent),
            "unknown" => Ok(Self::Unknown),
            "withdrawn" => Ok(Self::Withdrawn),
            _ => Err(Error::Schema),
        }
    }

    fn as_str(&self) -> &'static str {
        match self {
            Self::Selected => "selected",
            Self::Quoted => "quoted",
            Self::DispatchFenced => "dispatch_fenced",
            Self::Accepted => "accepted",
            Self::NeedConfirm => "need_confirm",
            Self::Rejected => "rejected",
            Self::NotSent => "not_sent",
            Self::Unknown => "unknown",
            Self::Withdrawn => "withdrawn",
        }
    }

    fn allows_new_quote(self) -> bool {
        matches!(self, Self::Selected | Self::Quoted | Self::NotSent)
    }

    fn has_dispatch(self) -> bool {
        matches!(
            self,
            Self::DispatchFenced
                | Self::Accepted
                | Self::NeedConfirm
                | Self::Rejected
                | Self::NotSent
                | Self::Unknown
        )
    }

    fn allows_successor_dispatch(self) -> bool {
        matches!(self, Self::NotSent | Self::NeedConfirm)
    }
}
