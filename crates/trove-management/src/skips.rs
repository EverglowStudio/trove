//! Public projections contain fixed codes and counters only.
use crate::{Error, Result, api};
use weft_plugin_sdk::SkipCounts;

pub(crate) fn wire(counts: &SkipCounts) -> Vec<api::DiscoverySkip> {
    counts
        .iter()
        .map(|(unit, reason, count)| api::DiscoverySkip {
            unit: Some((unit as i32).into()),
            reason: Some((reason as i32).into()),
            count,
            ..Default::default()
        })
        .collect()
}

pub(crate) fn from_wire(total: u64, counts: &[api::DiscoverySkip]) -> Result<SkipCounts> {
    let entries = counts
        .iter()
        .map(|entry| {
            Ok(weft_plugin_sdk::DiscoverySkip {
                unit: entry.unit.ok_or(Error::Schema)?.to_i32().into(),
                reason: entry.reason.ok_or(Error::Schema)?.to_i32().into(),
                count: entry.count,
                ..Default::default()
            })
        })
        .collect::<Result<Vec<_>>>()?;
    SkipCounts::from_page(total, &entries).map_err(|_| Error::Schema)
}

impl api::SubscriptionHistoryProgress {
    /// Attribute aggregate-only history to Unknown and reject inconsistent groups.
    pub fn normalized_skip_counts(&self) -> Result<Vec<api::DiscoverySkip>> {
        Ok(wire(&from_wire(self.skipped, &self.skip_counts)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use buffa::Enumeration;

    #[test]
    fn management_and_provider_codes_are_identical_and_unknown_is_explicit() {
        for unit in weft_plugin_sdk::SkipUnit::values() {
            for reason in weft_plugin_sdk::SkipReason::values() {
                let mut counts = SkipCounts::default();
                counts.add(*unit, *reason, 1).unwrap();
                let encoded = wire(&counts);
                let json = serde_json::to_value(&encoded[0]).unwrap();
                assert_eq!(json["unit"], unit.proto_name());
                assert_eq!(json["reason"], reason.proto_name());
                assert_eq!(from_wire(1, &encoded).unwrap(), counts);
            }
        }
        assert!(from_wire(2, &wire(&SkipCounts::unknown(1))).is_err());
    }
}
