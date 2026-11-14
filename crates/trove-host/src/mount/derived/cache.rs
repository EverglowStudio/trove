use super::{DerivedBinding, DerivedDirectory, DerivedPlan, RetainedItemInput};
use std::{collections::VecDeque, mem::size_of, sync::Arc};
use weft_storage::items::{ItemReadVersion, ItemSpaceKey};

const MAX_PAGES: usize = 64;
const MAX_ENTRIES: usize = 2048;
const MAX_KEY_BYTES: usize = 256 * 1024;
const MAX_BYTES: usize = 8 * 1024 * 1024;

/// Exact wire bytes, not the saved definition digest (which survives refresh).
/// Tagged values aren't needed: each variable part has a length in a fixed
/// field order, including both directory keys. Oversized keys bypass the cache.
pub(super) fn key(
    binding: &DerivedBinding,
    directory: &DerivedDirectory,
    after: &str,
    limit: u32,
) -> Option<Box<[u8]>> {
    // Destructure the entire DTOs so a new binding field cannot silently
    // become an unkeyed input to a previously admitted page.
    let DerivedBinding {
        generation_id,
        input,
        plan,
    } = binding;
    let RetainedItemInput {
        database_id,
        space,
        version,
        retention_id,
    } = input;
    let ItemSpaceKey {
        app_id,
        workspace_id,
    } = space;
    let ItemReadVersion { epoch, change_head } = version;
    let DerivedPlan {
        format,
        bytes: plan_bytes,
        digest,
        root: DerivedDirectory { key: root },
    } = plan;
    let DerivedDirectory { key: path } = directory;
    let parts: [&[u8]; 11] = [
        generation_id.as_bytes(),
        database_id.as_bytes(),
        app_id.as_bytes(),
        workspace_id.as_bytes(),
        epoch.as_bytes(),
        retention_id.as_bytes(),
        plan_bytes,
        digest.as_bytes(),
        root,
        path,
        after.as_bytes(),
    ];
    let len = parts.iter().try_fold(16usize, |len, part| {
        len.checked_add(4)?
            .checked_add(part.len())
            .filter(|len| *len <= MAX_KEY_BYTES)
    })?;
    let mut bytes = Vec::with_capacity(len);
    bytes.extend_from_slice(&change_head.to_le_bytes());
    bytes.extend_from_slice(&format.to_le_bytes());
    bytes.extend_from_slice(&limit.to_le_bytes());
    for part in parts {
        bytes.extend_from_slice(&(part.len() as u32).to_le_bytes());
        bytes.extend_from_slice(part);
    }
    Some(bytes.into_boxed_slice())
}

struct Page {
    key: Box<[u8]>,
    bytes: Arc<[u8]>,
    entries: usize,
}

// Account for the entire bounded queue up front in the byte budget. Charge both
// exact-size slices and Arc's two reference counts; no DTO spare capacities,
// unbounded hash buckets, or count-only allowance for oversized pages.
const PAYLOAD_BYTES: usize =
    MAX_BYTES - size_of::<Pages>() - MAX_PAGES * (size_of::<Page>() + 2 * size_of::<usize>());

pub(super) struct Pages {
    queue: VecDeque<Page>,
    bytes: usize,
    entries: usize,
}

impl Default for Pages {
    fn default() -> Self {
        Self {
            queue: VecDeque::with_capacity(MAX_PAGES),
            bytes: 0,
            entries: 0,
        }
    }
}

impl Pages {
    pub(super) fn get(&mut self, key: &[u8]) -> Option<Arc<[u8]>> {
        let i = self.queue.iter().position(|p| p.key.as_ref() == key)?;
        let page = self.queue.remove(i)?;
        let bytes = page.bytes.clone();
        self.queue.push_back(page);
        Some(bytes)
    }

    pub(super) fn insert(&mut self, key: Box<[u8]>, bytes: Vec<u8>, entries: usize) {
        if entries == 0
            || entries > MAX_ENTRIES
            || key.len() > MAX_KEY_BYTES
            || bytes.len() > PAYLOAD_BYTES - key.len()
            || self.queue.iter().any(|p| p.key == key)
        {
            return;
        }
        let charge = key.len() + bytes.len();
        while self.queue.len() >= MAX_PAGES
            || self.bytes + charge > PAYLOAD_BYTES
            || self.entries + entries > MAX_ENTRIES
        {
            let page = self
                .queue
                .pop_front()
                .expect("nonempty cache exceeds budget");
            self.bytes -= page.key.len() + page.bytes.len();
            self.entries -= page.entries;
        }
        self.bytes += charge;
        self.entries += entries;
        self.queue.push_back(Page {
            key,
            bytes: bytes.into(),
            entries,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(i: usize) -> Box<[u8]> {
        i.to_le_bytes().to_vec().into_boxed_slice()
    }

    #[test]
    fn page_and_member_limits_evict_the_least_recently_read_page() {
        // Model 64 one-entry pages, then 16 full (128-entry) pages:
        // either bound must work on its own.
        for (capacity, entries) in [(MAX_PAGES, 1), (MAX_ENTRIES / 128, 128)] {
            let mut pages = Pages::default();
            for i in 0..capacity {
                pages.insert(id(i), vec![2; 8], entries);
            }
            assert!(pages.get(&id(0)).is_some());
            pages.insert(id(capacity), vec![3; 8], entries);
            assert!(pages.get(&id(1)).is_none());
            assert!(pages.get(&id(0)).is_some());
            assert!(pages.get(&id(capacity)).is_some());
            assert_eq!(pages.queue.len(), capacity);
            assert_eq!(pages.entries, capacity * entries);
        }
    }

    #[test]
    fn bytes_bound_includes_keys_and_results_and_declined_pages_do_not_evict() {
        let mut pages = Pages::default();
        let body = PAYLOAD_BYTES / 3;
        // Three payloads alone fit. Counting their keys must evict the first.
        for i in 0..3 {
            pages.insert(id(i), vec![0; body], 1);
        }
        assert!(pages.get(&id(0)).is_none());
        assert!(pages.get(&id(2)).is_some());
        pages.insert(id(3), vec![1], 0);
        pages.insert(vec![1; MAX_KEY_BYTES + 1].into_boxed_slice(), vec![1], 1);
        assert_eq!(pages.queue.len(), 2);
        assert_eq!(pages.bytes, 2 * (body + size_of::<usize>()));
        assert!(pages.get(&id(1)).is_some());
    }
}
