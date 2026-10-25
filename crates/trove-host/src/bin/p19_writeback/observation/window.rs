use super::{api, wire};
use crate::{
    p19_support::Result,
    p19_writeback::{CONTROL_BYTES, invalid, types::PeerInstance},
};
use std::collections::VecDeque;
use weft_core::items::ItemSpaceKey;

const MAX_RECORDS: usize = 128;
const MAX_BYTES: usize = 4 * 1024 * 1024;
// More than the maximum scoped identity, cursors and gap envelope in either
// format. Every complete reply is also measured exactly before returning it.
const ENVELOPE_RESERVE: usize = 4096;

#[derive(Default)]
pub(super) struct Window {
    entries: VecDeque<(api::AcknowledgedObservation, usize)>,
    bytes: usize,
    floor: u64,
    head: u64,
    disabled: bool,
    #[cfg(test)]
    pub(super) fail_next_encoding: bool,
}

pub(super) struct Snapshot {
    entries: Vec<api::AcknowledgedObservation>,
    floor: u64,
    head: u64,
}

impl Window {
    pub(super) fn append(&mut self, received: api::ReceivedPublished) {
        let Some(sequence) = self.next_sequence() else {
            return;
        };
        #[cfg(test)]
        if std::mem::take(&mut self.fail_next_encoding) {
            self.forget();
            return;
        }
        let entry = api::AcknowledgedObservation {
            sequence,
            received: Some(received).into(),
            ..Default::default()
        };
        let Some(size) =
            wire::frame_size(&entry).filter(|size| *size <= CONTROL_BYTES - ENVELOPE_RESERVE)
        else {
            // The writeback already committed. Do not propagate an observation codec/size
            // failure into business retry or fabricate a partial receipt.
            self.forget();
            return;
        };
        while self.entries.len() >= MAX_RECORDS || self.bytes + size > MAX_BYTES {
            let Some((old, charged)) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= charged;
            self.floor = old.sequence;
        }
        self.bytes += size;
        self.entries.push_back((entry, size));
    }

    fn next_sequence(&mut self) -> Option<u64> {
        if self.disabled {
            return None;
        }
        match self.head.checked_add(1) {
            Some(sequence) => {
                self.head = sequence;
                Some(sequence)
            }
            None => {
                self.disable();
                None
            }
        }
    }

    fn forget(&mut self) {
        self.entries.clear();
        self.bytes = 0;
        self.floor = self.head;
    }

    pub(super) fn disable(&mut self) {
        self.forget();
        self.disabled = true;
    }

    pub(super) fn snapshot(&self) -> Result<Snapshot> {
        if self.disabled {
            return Err(weft_core::ConnectError::resource_exhausted(
                "writeback observation sequence unavailable",
            )
            .into());
        }
        Ok(Snapshot {
            entries: self
                .entries
                .iter()
                .map(|(entry, _)| entry.clone())
                .collect(),
            floor: self.floor,
            head: self.head,
        })
    }
}

impl Snapshot {
    pub(super) fn page(
        self,
        source: &PeerInstance,
        space: &ItemSpaceKey,
        mount_id: &str,
        after: u64,
        limit: u32,
    ) -> Result<api::ReadAcknowledgementsReply> {
        if after > self.head {
            return Err(invalid());
        }
        let mut page = api::AcknowledgementsPage {
            source: Some(wire::peer(source)).into(),
            space: Some(wire::space(space)).into(),
            mount_id: mount_id.into(),
            floor: self.floor,
            head: self.head,
            through: after.max(self.floor),
            exhausted: after.max(self.floor) == self.head,
            gap: (after < self.floor)
                .then_some(api::ObservationGap {
                    requested_after: after,
                    unavailable_through: self.floor,
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        };
        for entry in self
            .entries
            .into_iter()
            .filter(|entry| entry.sequence > after)
            .take(limit as usize)
        {
            let previous = page.through;
            page.through = entry.sequence;
            page.exhausted = page.through == self.head;
            page.entries.push(entry);
            if wire::frame_size(&reply(page.clone())).is_none() {
                page.entries.pop();
                page.through = previous;
                page.exhausted = false;
                if page.entries.is_empty() {
                    return Err(weft_core::ConnectError::resource_exhausted(
                        "writeback observation entry exceeds frame",
                    )
                    .into());
                }
                break;
            }
        }
        Ok(reply(page))
    }
}

fn reply(page: api::AcknowledgementsPage) -> api::ReadAcknowledgementsReply {
    api::ReadAcknowledgementsReply {
        result: Some(api::read_acknowledgements_reply::Result::Page(Box::new(
            page,
        ))),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Arithmetic boundary only: no Ready, writeback publication or ACK is fabricated.
    #[test]
    fn observation_sequence_never_wraps_or_reopens() {
        let mut window = Window {
            head: u64::MAX - 1,
            floor: u64::MAX - 1,
            ..Default::default()
        };
        assert_eq!(window.next_sequence(), Some(u64::MAX));
        assert_eq!(window.next_sequence(), None);
        assert_eq!(window.next_sequence(), None);
        assert_eq!(window.head, u64::MAX);
        assert_eq!(window.floor, u64::MAX);
        assert!(window.entries.is_empty());
        assert!(window.snapshot().is_err());
    }
}
