use super::{
    LibraryThumbnailPhase as Phase, LibraryThumbnailRow, LibraryThumbnailsCloseReport,
    LibraryThumbnailsView, TroveLibraryThumbnail, output::Output,
};
use crate::library::{LibraryEntry, LibraryError, LibraryItemKind};
use std::sync::Arc;
use weft_core::CancellationToken;
use weft_core::task::{Completion, Owned};

pub(in crate::library) type Result<T> = std::result::Result<T, LibraryError>;

pub(in crate::library) struct Row {
    pub id: u64,
    pub source: LibraryEntry,
    pub phase: Phase,
    pub error: Option<LibraryError>,
    pub output: Option<Arc<TroveLibraryThumbnail>>,
}

pub(in crate::library) struct Active {
    pub row: u64,
    pub cancel: CancellationToken,
}

pub(in crate::library) struct Thumbnails {
    pub epoch: u64,
    pub revision: u64,
    pub pending: bool,
    pub closing: bool,
    pub rows: Vec<Row>,
    pub active: Option<Active>,
    pub draining: Vec<Arc<Output>>,
    pub report: LibraryThumbnailsCloseReport,
    pub media_failed: bool,
    pub done: Owned<LibraryThumbnailsCloseReport>,
    complete: Option<Completion<LibraryThumbnailsCloseReport>>,
    next_row: u64,
}

impl Default for Thumbnails {
    fn default() -> Self {
        let (complete, done) = Owned::channel(CancellationToken::new(), lost_report);
        Self {
            epoch: 0,
            revision: 0,
            pending: false,
            closing: false,
            rows: Vec::new(),
            active: None,
            draining: Vec::new(),
            report: empty_report(),
            media_failed: false,
            done,
            complete: Some(complete),
            next_row: 0,
        }
    }
}

impl Thumbnails {
    pub fn validated(&mut self, proof: Result<crate::library::directory::Rows>) {
        match proof {
            Ok(rows) => {
                for (id, result) in rows {
                    match result {
                        Ok(source) => {
                            if let Some(row) = self.rows.iter_mut().find(|row| row.id == id) {
                                row.source = source;
                            }
                        }
                        Err(error) => self.fail_row(id, error),
                    }
                }
            }
            Err(error) => {
                let ids: Vec<_> = self.rows.iter().map(|row| row.id).collect();
                for id in ids {
                    self.fail_row(id, error);
                }
            }
        }
    }

    pub fn view(&self) -> LibraryThumbnailsView {
        LibraryThumbnailsView {
            visible_epoch: self.epoch,
            page_revision: self.revision,
            validation_pending: self.pending,
            closing: self.closing,
            rows: self
                .rows
                .iter()
                .map(|row| LibraryThumbnailRow {
                    source: row.source.clone(),
                    phase: row.phase,
                    error: row.error,
                })
                .collect(),
        }
    }

    pub fn install(&mut self, revision: u64, entries: Vec<LibraryEntry>) -> Result<u64> {
        if self.closing {
            return Err(LibraryError::Busy);
        }
        // Only a completed lifetime can reset its retained report. Existing
        // observers retain the old completion even after a new window starts.
        if self.done.completed().is_some() {
            if !self.report.operation_settled {
                return Err(LibraryError::Unavailable);
            }
            let (complete, done) = Owned::channel(CancellationToken::new(), lost_report);
            self.complete = Some(complete);
            self.done = done;
            self.report = empty_report();
            self.media_failed = false;
        }
        let same = self.rows.len() == entries.len()
            && self
                .rows
                .iter()
                .zip(&entries)
                .all(|(a, b)| same_source(&a.source, b));
        let epoch = if same {
            self.epoch
        } else {
            self.epoch.checked_add(1).ok_or(LibraryError::Worker)?
        };
        let new_count = entries
            .iter()
            .filter(|entry| !self.rows.iter().any(|row| same_source(&row.source, entry)))
            .count() as u64;
        self.next_row
            .checked_add(new_count)
            .ok_or(LibraryError::Worker)?;
        let mut old = std::mem::take(&mut self.rows);
        for source in entries {
            let row =
                if let Some(index) = old.iter().position(|row| same_source(&row.source, &source)) {
                    let mut row = old.remove(index);
                    row.source = source;
                    if row.output.as_ref().is_some_and(|output| {
                        matches!(
                            output.inner.media.session.inner.snapshot().phase,
                            weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
                        )
                    }) {
                        self.retire(&mut row, LibraryError::Closed);
                        row.phase = Phase::Pending;
                        row.error = None;
                    }
                    if row.phase == Phase::Failed {
                        row.phase = Phase::Pending;
                        row.error = None;
                    }
                    row
                } else {
                    self.next_row += 1;
                    Row {
                        id: self.next_row,
                        source,
                        phase: Phase::Pending,
                        error: None,
                        output: None,
                    }
                };
            self.rows.push(row);
        }
        for mut row in old {
            self.retire(&mut row, LibraryError::Cancelled);
        }
        if let Some(active) = &self.active
            && !self.rows.iter().any(|row| row.id == active.row)
        {
            active.cancel.cancel();
        }
        self.epoch = epoch;
        self.revision = revision;
        Ok(epoch)
    }

    fn retire(&mut self, row: &mut Row, error: LibraryError) {
        if let Some(output) = row.output.take() {
            output.inner.seal(error);
            self.draining.push(output.inner.clone());
        }
    }

    pub fn withdraw(&mut self) {
        if self.closing || self.done.completed().is_some() && self.rows.is_empty() {
            return;
        }
        self.closing = true;
        self.epoch = self.epoch.saturating_add(1);
        if let Some(active) = &self.active {
            active.cancel.cancel();
        }
        for mut row in std::mem::take(&mut self.rows) {
            self.retire(&mut row, LibraryError::Cancelled);
        }
    }

    /// Seal before publishing Yielded, so UI can release leases before the join.
    pub fn yield_last(&mut self) -> Option<Arc<Output>> {
        let row = self
            .rows
            .iter_mut()
            .rev()
            .find(|row| row.output.is_some())?;
        let output = row.output.take()?.inner.clone();
        output.seal(LibraryError::Cancelled);
        row.phase = Phase::Yielded;
        row.error = None;
        self.draining.push(output.clone());
        Some(output)
    }

    pub fn fail_row(&mut self, id: u64, error: LibraryError) {
        if let Some(row) = self.rows.iter_mut().find(|row| row.id == id) {
            if let Some(output) = row.output.take() {
                output.inner.seal(error);
                self.draining.push(output.inner.clone());
            }
            row.phase = Phase::Failed;
            row.error = Some(error);
        }
        if let Some(active) = &self.active
            && active.row == id
        {
            active.cancel.cancel();
        }
    }

    pub fn publish_close(&mut self) {
        if let Some(complete) = self.complete.take() {
            complete.finish(self.report.clone());
        }
    }

    pub fn finish_close(&mut self) {
        if self.closing && self.active.is_none() && self.draining.is_empty() {
            self.closing = false;
            self.report.media_drained = !self.media_failed;
            self.publish_close();
        }
    }
}

fn lost_report() -> LibraryThumbnailsCloseReport {
    LibraryThumbnailsCloseReport {
        first_error: Some(LibraryError::Worker),
        cleanup_errors: Vec::new(),
        operation_settled: false,
        media_drained: false,
    }
}

pub(in crate::library) fn empty_report() -> LibraryThumbnailsCloseReport {
    LibraryThumbnailsCloseReport {
        first_error: None,
        cleanup_errors: Vec::new(),
        operation_settled: true,
        media_drained: false,
    }
}

impl LibraryThumbnailsCloseReport {
    pub(in crate::library) fn record(&mut self, error: LibraryError) {
        if self.first_error.is_none() {
            self.first_error = Some(error);
        } else if self.cleanup_errors.len() < 32 {
            self.cleanup_errors.push(error);
        }
    }
}

pub(in crate::library) fn same_source(a: &LibraryEntry, b: &LibraryEntry) -> bool {
    a.item_id == b.item_id && a.entry_id == b.entry_id && a.kind == b.kind && a.file == b.file
}

pub(in crate::library) fn validate_entries(entries: &[LibraryEntry]) -> Result<()> {
    if entries.len() > 4 {
        return Err(LibraryError::InvalidInput);
    }
    for (index, entry) in entries.iter().enumerate() {
        if entry.kind != LibraryItemKind::File
            || entry.file.is_none()
            || entries[..index]
                .iter()
                .any(|other| other.item_id == entry.item_id && other.entry_id == entry.entry_id)
        {
            return Err(LibraryError::InvalidInput);
        }
    }
    Ok(())
}
