//! One cursor per published list. Consumers joining between commits obtain a reset.

use rust_state::{Delta, ListUpdate, RevisionError};
use std::collections::BTreeSet;

#[derive(Clone, Debug)]
pub struct RowProjection<T> {
    cursor: Option<(u64, u64)>,
    rows: Vec<T>,
}

impl<T> Default for RowProjection<T> {
    fn default() -> Self {
        Self {
            cursor: None,
            rows: Vec::new(),
        }
    }
}

impl<T: Clone + PartialEq> RowProjection<T> {
    pub fn reset(&self) -> Option<ListUpdate<String, T>> {
        self.cursor.map(|(generation, revision)| ListUpdate::Reset {
            generation,
            revision,
            rows: self.rows.clone(),
        })
    }

    /// Accept only forward publication revisions within a source generation.
    /// A dropped publication requires a full reset even if its rows did not change.
    pub fn update(
        &mut self,
        generation: u64,
        revision: u64,
        rows: &[T],
        key: impl Fn(&T) -> String,
    ) -> Result<Option<ListUpdate<String, T>>, RevisionError> {
        if let Some((current, base)) = self.cursor {
            if generation < current {
                return Err(RevisionError::WrongGeneration);
            }
            if generation == current {
                if revision <= base {
                    return Ok(None);
                }
                if base.checked_add(1) == Some(revision) {
                    let delta = Delta::between(generation, base, &self.rows, revision, rows, key)?;
                    // Keep the allocation and payloads of unchanged rows.
                    self.rows.truncate(rows.len());
                    for (old, new) in self.rows.iter_mut().zip(rows) {
                        if old != new {
                            old.clone_from(new);
                        }
                    }
                    self.rows.extend_from_slice(&rows[self.rows.len()..]);
                    self.cursor = Some((generation, revision));
                    return Ok(Some(ListUpdate::Patch(delta)));
                }
            }
        }
        let mut keys = BTreeSet::new();
        if rows.iter().any(|row| !keys.insert(key(row))) {
            return Err(RevisionError::DuplicateKey);
        }
        self.rows = rows.to_vec();
        self.cursor = Some((generation, revision));
        Ok(self.reset())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_deltas_round_trip_and_reset_on_a_skipped_publication() {
        let mut source = RowProjection::default();
        let mut revision = 0;
        let mut rows = vec![];
        let key = |row: &(&str, u8)| row.0.to_owned();
        let first = source
            .update(1, 2, &[("a", 1), ("b", 2)], key)
            .unwrap()
            .unwrap();
        assert!(first.apply(1, &mut revision, &mut rows, key).unwrap());
        let update = source
            .update(1, 3, &[("b", 2), ("a", 4)], key)
            .unwrap()
            .unwrap();
        assert!(matches!(update, ListUpdate::Patch(_)));
        assert!(update.apply(1, &mut revision, &mut rows, key).unwrap());
        assert_eq!(rows, [("b", 2), ("a", 4)]);
        assert!(!update.apply(1, &mut revision, &mut rows, key).unwrap());
        assert!(source.update(1, 3, &rows, key).unwrap().is_none());
        assert_eq!(
            source.update(1, 4, &[("a", 1), ("a", 2)], key),
            Err(RevisionError::DuplicateKey)
        );
        assert!(matches!(
            source.reset(),
            Some(ListUpdate::Reset { revision: 3, .. })
        ));
        assert!(matches!(
            source.update(1, 5, &rows, key),
            Ok(Some(ListUpdate::Reset { revision: 5, .. }))
        ));
        assert!(matches!(
            source.update(2, 1, &[], key),
            Ok(Some(ListUpdate::Reset { generation: 2, .. }))
        ));
        assert_eq!(
            source.update(1, 6, &rows, key),
            Err(RevisionError::WrongGeneration)
        );
    }
}
