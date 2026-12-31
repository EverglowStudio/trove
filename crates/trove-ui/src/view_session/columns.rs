use super::*;

/// One column inside `ColumnNavigator` with an independent bounded 3-page sliding window (A02/E02).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnState {
    pub column_index: usize,
    pub title: String,
    pub path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_key: Option<DirectoryKey>,
    /// Canonical Rust directory identity key matching `column_directory_identity_key` (P1-16).
    #[serde(default)]
    pub directory_identity_key: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub generation: u64,
    pub rows: Vec<ViewRow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    /// Forward pagination cursor (`next_cursor`) of the trailing resident page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub has_more: bool,
    /// Backward pagination cursor (`prev_cursor`) for reloading an evicted top page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_cursor: Option<String>,
    #[serde(default)]
    pub has_prev: bool,
    /// Zero-based page index of the first page currently resident in this column's 3-page window.
    #[serde(default)]
    pub window_start_index: usize,
    /// Number of resident pages currently retained in this column (`<= MAX_RESIDENT_PAGES`).
    #[serde(default)]
    pub resident_page_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<ViewAnchor>,
    pub loading: bool,
    #[serde(skip)]
    pub pending_task: Option<TaskId>,
    #[serde(skip)]
    pub pending_prev_task: Option<TaskId>,
    /// Expected `(task_id, new_page_index, start_cursor)` for the in-flight forward page request
    /// so stale-boundary replies from concurrent Next+Prev fetches are safely discarded (A02/E02).
    #[serde(skip)]
    pub(super) pending_next_expected: Option<(TaskId, usize, Option<String>)>,
    /// Expected `(task_id, target_page_index, start_cursor)` for the in-flight backward page request.
    #[serde(skip)]
    pub(super) pending_prev_expected: Option<(TaskId, usize, Option<String>)>,
    #[serde(skip)]
    pub(super) pages: VecDeque<ResidentPage>,
    #[serde(skip)]
    pub(super) page_checkpoints: VecDeque<Option<String>>,
    #[serde(skip)]
    pub(super) checkpoint_base_index: usize,
}

impl ColumnState {
    pub(super) fn new_empty(
        column_index: usize,
        title: String,
        path: Vec<String>,
        directory_key: Option<DirectoryKey>,
        generation: u64,
        loading: bool,
    ) -> Self {
        let mut col = Self {
            column_index,
            title,
            path,
            directory_key,
            directory_identity_key: String::new(),
            generation,
            rows: Vec::new(),
            selection: None,
            cursor: None,
            has_more: false,
            prev_cursor: None,
            has_prev: false,
            window_start_index: 0,
            resident_page_count: 0,
            anchor: None,
            loading,
            pending_task: None,
            pending_prev_task: None,
            pending_next_expected: None,
            pending_prev_expected: None,
            pages: VecDeque::new(),
            page_checkpoints: VecDeque::new(),
            checkpoint_base_index: 0,
        };
        col.refresh_directory_identity_key();
        col
    }

    pub(super) fn refresh_directory_identity_key(&mut self) {
        self.directory_identity_key = column_directory_identity_key(self);
    }

    pub(super) fn clear_pending_tasks(&mut self) {
        self.pending_task = None;
        self.pending_prev_task = None;
        self.pending_next_expected = None;
        self.pending_prev_expected = None;
        self.loading = false;
    }

    // Late successes and failures must agree on which boundary is still current.
    pub(super) fn take_page_task(
        &mut self,
        id: TaskId,
        generation: u64,
    ) -> Option<PageRequestDirection> {
        if self.generation != generation {
            return None;
        }
        if self.pending_prev_task == Some(id) {
            self.pending_prev_task = None;
            self.loading = self.pending_task.is_some();
            let (task, target, cursor) = self.pending_prev_expected.take()?;
            return (task == id
                && self.window_start_index > self.checkpoint_base_index
                && self.window_start_index - 1 == target
                && self.checkpoint(target) == Some(cursor))
            .then_some(PageRequestDirection::Prev);
        }
        if self.pending_task != Some(id) {
            return None;
        }
        self.pending_task = None;
        self.loading = self.pending_prev_task.is_some();
        match self.pending_next_expected.take() {
            None => Some(PageRequestDirection::Initial),
            Some((task, end, cursor)) => (task == id
                && self.window_start_index.saturating_add(self.pages.len()) == end
                && self.cursor == cursor)
                .then_some(PageRequestDirection::Next),
        }
    }

    pub(super) fn record_checkpoint(&mut self, page_index: usize, start_cursor: Option<String>) {
        if page_index < self.checkpoint_base_index {
            return;
        }
        let rel = page_index - self.checkpoint_base_index;
        if rel < self.page_checkpoints.len() {
            self.page_checkpoints[rel] = start_cursor;
            return;
        }
        while self.page_checkpoints.len() < rel {
            self.page_checkpoints.push_back(None);
        }
        self.page_checkpoints.push_back(start_cursor);
        while self.page_checkpoints.len() > MAX_COLUMN_CHECKPOINTS {
            self.page_checkpoints.pop_front();
            self.checkpoint_base_index = self.checkpoint_base_index.saturating_add(1);
        }
    }

    pub(super) fn checkpoint(&self, page_index: usize) -> Option<Option<String>> {
        if page_index < self.checkpoint_base_index {
            return None;
        }
        self.page_checkpoints
            .get(page_index - self.checkpoint_base_index)
            .cloned()
    }

    pub(super) fn sync_from_pages(&mut self) {
        self.rows = self
            .pages
            .iter()
            .flat_map(|p| p.rows.iter().cloned())
            .collect();
        self.resident_page_count = self.pages.len();
        self.has_prev = self.window_start_index > self.checkpoint_base_index;
        self.prev_cursor = if self.has_prev {
            self.checkpoint(self.window_start_index - 1).flatten()
        } else {
            None
        };
        if let Some(back) = self.pages.back() {
            self.cursor = back.next_cursor.clone();
            self.has_more = back.has_more;
        } else {
            self.cursor = None;
            self.has_more = false;
        }
    }

    pub(super) fn apply_loaded_page(
        &mut self,
        direction: PageRequestDirection,
        mut page: ResidentPage,
    ) -> Vec<String> {
        let mut evicted_row_ids = Vec::new();
        match direction {
            PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                self.pages.clear();
                self.page_checkpoints.clear();
                self.checkpoint_base_index = 0;
                self.window_start_index = 0;
                self.record_checkpoint(0, None);
                page.has_previous = false;
                page.prev_cursor = None;
                if !page.rows.is_empty() {
                    self.pages.push_back(page);
                }
            }
            PageRequestDirection::Next => {
                let new_page_idx = self.window_start_index.saturating_add(self.pages.len());
                let start_cursor = self
                    .pages
                    .back()
                    .and_then(|p| p.next_cursor.clone())
                    .or_else(|| self.cursor.clone());
                self.record_checkpoint(new_page_idx, start_cursor);
                self.pages.push_back(page);
                while self.pages.len() > MAX_RESIDENT_PAGES {
                    if let Some(evicted) = self.pages.pop_front() {
                        self.window_start_index = self.window_start_index.saturating_add(1);
                        evicted_row_ids.extend(evicted.rows.into_iter().map(|r| r.row_id));
                    }
                }
                let has_prev = self.window_start_index > self.checkpoint_base_index;
                let prev_cursor = if has_prev {
                    self.checkpoint(self.window_start_index - 1).flatten()
                } else {
                    None
                };
                if let Some(front) = self.pages.front_mut() {
                    front.has_previous = has_prev;
                    front.prev_cursor = prev_cursor;
                }
            }
            PageRequestDirection::Prev => {
                if self.window_start_index > self.checkpoint_base_index {
                    self.window_start_index -= 1;
                }
                page.has_previous = self.window_start_index > self.checkpoint_base_index;
                page.prev_cursor = if page.has_previous {
                    self.checkpoint(self.window_start_index - 1).flatten()
                } else {
                    None
                };
                page.has_more = true;
                self.pages.push_front(page);
                while self.pages.len() > MAX_RESIDENT_PAGES {
                    if let Some(evicted) = self.pages.pop_back() {
                        evicted_row_ids.extend(evicted.rows.into_iter().map(|r| r.row_id));
                    }
                }
                if let Some(back) = self.pages.back_mut() {
                    back.has_more = true;
                }
            }
        }
        self.sync_from_pages();
        evicted_row_ids
    }

    pub(super) fn restore_pages_window(
        &mut self,
        pages: VecDeque<ResidentPage>,
        window_start_index: usize,
        page_checkpoints: VecDeque<Option<String>>,
        checkpoint_base_index: usize,
    ) {
        self.pages = pages;
        self.window_start_index = window_start_index;
        self.page_checkpoints = page_checkpoints;
        self.checkpoint_base_index = checkpoint_base_index;
        if self.page_checkpoints.is_empty() {
            self.checkpoint_base_index = 0;
            self.window_start_index = 0;
            self.record_checkpoint(0, None);
            let next_cursors: Vec<(usize, String)> = self
                .pages
                .iter()
                .enumerate()
                .filter_map(|(idx, p)| p.next_cursor.clone().map(|next| (idx + 1, next)))
                .collect();
            for (page_idx, next) in next_cursors {
                self.record_checkpoint(page_idx, Some(next));
            }
        }
        self.sync_from_pages();
    }

    pub(super) fn update_work_rating_in_place(
        &mut self,
        work_id: &str,
        new_rating100: Option<i64>,
        new_version: Option<&ItemVersion>,
        show_rating_field: bool,
    ) -> bool {
        let mut touched = false;
        for page in &mut self.pages {
            for row in &mut page.rows {
                if update_row_rating_in_place(
                    row,
                    work_id,
                    new_rating100,
                    new_version,
                    show_rating_field,
                ) {
                    touched = true;
                }
            }
        }
        for row in &mut self.rows {
            if update_row_rating_in_place(
                row,
                work_id,
                new_rating100,
                new_version,
                show_rating_field,
            ) {
                touched = true;
            }
        }
        touched
    }
}

pub(super) fn update_row_rating_in_place(
    row: &mut ViewRow,
    work_id: &str,
    new_rating100: Option<i64>,
    new_version: Option<&ItemVersion>,
    show_rating_field: bool,
) -> bool {
    if row.work_id.as_deref() != Some(work_id) {
        return false;
    }
    row.current_rating100 = new_rating100;
    if let Some(ver) = new_version {
        row.work_version = Some(ver.clone());
    }
    let mut updated_rating = false;
    for field in &mut row.fields {
        if field.key == "work.rating100"
            || field.key == "dir.rating100"
            || field.key == "search.rating100"
        {
            updated_rating = true;
            field.value = match new_rating100 {
                Some(v) => FieldDisplayValue::Rating100 { value: v },
                None => FieldDisplayValue::Empty,
            };
        }
    }
    // Only project a rating display field when the active view/search displays rating;
    // NEVER inject a hidden `work.rating100` column into custom views that hide it!
    if !updated_rating
        && show_rating_field
        && let Some(v) = new_rating100
    {
        let key = if row.row_id.starts_with("search:") {
            "search.rating100"
        } else {
            "work.rating100"
        };
        row.fields.push(RowFieldValue {
            key: key.into(),
            format: FieldFormat::Rating,
            value: FieldDisplayValue::Rating100 { value: v },
        });
    }
    true
}

/// Snapshot of `ColumnNavigator` including narrow-mode breadcrumb collapse.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnNavigatorSnapshot {
    pub breadcrumb_collapsed_ancestors: Vec<String>,
    pub visible_column_indices: Vec<usize>,
    pub columns: Vec<ColumnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspector_file: Option<Box<ViewRow>>,
}

/// Parameters for loading a newly opened Miller column.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenedColumnRequest {
    pub column_index: usize,
    pub path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory_key: Option<DirectoryKey>,
}

/// Result of selecting an entry inside a `ColumnNavigator`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ColumnSelectOutcome {
    pub cancelled_tasks: Vec<TaskId>,
    pub opened_column: Option<OpenedColumnRequest>,
}

/// Multi-column Miller-columns navigation state (A02).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnNavigator {
    pub columns: Vec<ColumnState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inspector_file: Option<Box<ViewRow>>,
    pub min_column_width: f64,
    pub inspector_column_width: f64,
}

impl ColumnNavigator {
    pub fn new(
        root_title: impl Into<String>,
        root_path: Vec<String>,
        root_key: Option<DirectoryKey>,
    ) -> Self {
        Self {
            columns: vec![ColumnState::new_empty(
                0,
                root_title.into(),
                root_path,
                root_key,
                1,
                false,
            )],
            inspector_file: None,
            min_column_width: 220.0,
            inspector_column_width: 280.0,
        }
    }

    pub fn current_path(&self) -> Vec<String> {
        self.columns
            .last()
            .map(|c| c.path.clone())
            .unwrap_or_default()
    }

    /// Select an entry inside `column_index`.
    /// - Directory: truncates ONLY right descendants (`> column_index`), cancelling their tasks,
    ///   and appends a new child column with bumped generation.
    /// - File: truncates right descendants and shows the file in the right inspector column.
    ///
    /// Returns cancelled descendant tasks and any newly opened child column request.
    pub fn select_entry(
        &mut self,
        column_index: usize,
        row_id: &str,
        next_generation: u64,
    ) -> ColumnSelectOutcome {
        if column_index >= self.columns.len() {
            return ColumnSelectOutcome::default();
        }
        let chosen = self.columns[column_index]
            .rows
            .iter()
            .find(|r| r.row_id == row_id)
            .cloned();
        let Some(row) = chosen else {
            return ColumnSelectOutcome::default();
        };

        self.columns[column_index].selection = Some(row.row_id.clone());
        self.columns[column_index].anchor = Some(ViewAnchor {
            row_id: row.row_id.clone(),
            last_known_keys: (!row.sort_keys.is_empty()).then(|| row.sort_keys.clone()),
        });

        let mut cancelled_tasks = Vec::new();
        while self.columns.len() > column_index + 1 {
            if let Some(popped) = self.columns.pop() {
                if let Some(task) = popped.pending_task {
                    cancelled_tasks.push(task);
                }
                if let Some(task) = popped.pending_prev_task {
                    cancelled_tasks.push(task);
                }
            }
        }

        let is_dir = row.binding.as_ref().is_some_and(|b| b.is_directory);
        if is_dir {
            self.inspector_file = None;
            let mut next_path = self.columns[column_index].path.clone();
            next_path.push(row.title.clone());
            let dir_key = row.binding.as_ref().and_then(|b| b.directory_key.clone());
            let new_idx = column_index + 1;
            self.columns.push(ColumnState::new_empty(
                new_idx,
                row.title,
                next_path.clone(),
                dir_key.clone(),
                next_generation,
                true,
            ));
            ColumnSelectOutcome {
                cancelled_tasks,
                opened_column: Some(OpenedColumnRequest {
                    column_index: new_idx,
                    path: next_path,
                    directory_key: dir_key,
                }),
            }
        } else {
            // File selected: show in adjacent right inspector column without replacing parent columns.
            self.inspector_file = Some(Box::new(row));
            ColumnSelectOutcome {
                cancelled_tasks,
                opened_column: None,
            }
        }
    }

    /// Navigate back one column, restoring the parent column's selection and anchor (A02).
    pub fn go_back(&mut self) -> (Option<TaskId>, Option<ViewAnchor>) {
        let (cancelled, anchor) = self.go_back_all_cancelled();
        (cancelled.into_iter().next(), anchor)
    }

    pub(super) fn go_back_all_cancelled(&mut self) -> (Vec<TaskId>, Option<ViewAnchor>) {
        if self.inspector_file.take().is_some() {
            let anchor = self.columns.last().and_then(|c| c.anchor.clone());
            return (Vec::new(), anchor);
        }
        if self.columns.len() <= 1 {
            return (
                Vec::new(),
                self.columns.first().and_then(|c| c.anchor.clone()),
            );
        }
        let mut cancelled = Vec::new();
        if let Some(popped) = self.columns.pop() {
            if let Some(task) = popped.pending_task {
                cancelled.push(task);
            }
            if let Some(task) = popped.pending_prev_task {
                cancelled.push(task);
            }
        }
        let parent_anchor = self.columns.last().and_then(|c| c.anchor.clone());
        (cancelled, parent_anchor)
    }

    /// Compute visible columns and collapsed ancestor breadcrumbs for `available_width`.
    /// Collapses farthest ancestors first while ALWAYS keeping the active column + inspector!
    pub fn snapshot(&self, available_width: f64) -> ColumnNavigatorSnapshot {
        let inspector_reserve = if self.inspector_file.is_some() {
            self.inspector_column_width
        } else {
            0.0
        };
        let remaining_for_cols = (available_width - inspector_reserve).max(self.min_column_width);
        let max_visible_cols =
            ((remaining_for_cols / self.min_column_width).floor() as usize).max(1);
        let total = self.columns.len();
        let collapsed_count = total.saturating_sub(max_visible_cols);

        let breadcrumb_collapsed_ancestors = self.columns[..collapsed_count]
            .iter()
            .map(|c| c.title.clone())
            .collect();
        let visible_column_indices = (collapsed_count..total).collect();

        let mut columns = self.columns.clone();
        for col in &mut columns {
            col.refresh_directory_identity_key();
        }
        ColumnNavigatorSnapshot {
            breadcrumb_collapsed_ancestors,
            visible_column_indices,
            columns,
            inspector_file: self.inspector_file.clone(),
        }
    }
}

impl ViewSession {
    pub(super) fn select_column_entry(
        &mut self,
        column_index: &usize,
        row_id: &str,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        if self.uses_projected_column() {
            if *column_index == 0
                && let Some(row) = self.find_row(row_id).cloned()
            {
                self.selection = Some(row.row_id.clone());
                self.anchor = Some(ViewAnchor {
                    row_id: row.row_id,
                    last_known_keys: (!row.sort_keys.is_empty()).then_some(row.sort_keys),
                });
                self.revision = self.revision.saturating_add(1);
            }
            return;
        }
        if !self
            .column_navigator
            .as_ref()
            .and_then(|nav| nav.columns.get(*column_index))
            .is_some_and(|col| col.rows.iter().any(|row| row.row_id == row_id))
        {
            return;
        }
        if self.column_recovery.take().is_some() {
            cx.cancel_slot(&mut self.primary_query_slot);
            self.directory_retries = 0;
        }
        let next_gen = self.bump_generation(cx);
        let directory_mount = self.directory_mount.clone().map(Box::new);
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        let outcome = nav.select_entry(*column_index, row_id, next_gen);
        for task_id in outcome.cancelled_tasks {
            cx.cancel(task_id);
        }
        if let Some(opened) = outcome.opened_column {
            let new_idx = opened.column_index;
            self.active_directory_key = opened.directory_key.clone();
            self.restored_path = opened.path.clone();
            // Flat layouts share the active directory. The parent keeps its own window
            // in the navigator while the child loads, including when the child is empty.
            self.selection = None;
            self.anchor = None;
            self.pages.clear();
            self.total_rows = 0;
            self.phase = ViewPhase::Loading;
            let task = cx.run(ViewWork::LoadColumnPage {
                session_id: self.session_id.clone(),
                column_index: new_idx,
                column_generation: next_gen,
                path: opened.path,
                directory_key: opened.directory_key,
                directory_mount,
                direction: PageRequestDirection::Initial,
                cursor: None,
                limit: VIEW_PAGE_SIZE,
            });
            if let Some(col) = nav.columns.get_mut(new_idx) {
                col.pending_task = Some(task);
            }
        } else if let Some(col) = nav.columns.get(*column_index) {
            self.active_directory_key = col.directory_key.clone();
            self.restored_path = col.path.clone();
            self.selection = col.selection.clone();
            self.anchor = col.anchor.clone();
            self.directory_window_start_index = col.window_start_index;
            self.directory_checkpoints = col.page_checkpoints.clone();
            self.directory_checkpoint_base_index = col.checkpoint_base_index;
            if !col.pages.is_empty() {
                self.pages = col.pages.clone();
                self.total_rows = col.rows.len() as u64;
                self.phase = ViewPhase::Ready;
            }
        }
    }

    pub(super) fn column_back(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.search.is_active {
            return;
        }
        let cancelled_recovery = self.column_recovery.take().is_some();
        if cancelled_recovery {
            cx.cancel_slot(&mut self.primary_query_slot);
            self.directory_retries = 0;
            self.bump_generation(cx);
        }
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        let previous_depth = nav.columns.len();
        let (cancelled, parent_anchor) = nav.go_back_all_cancelled();
        for task_id in cancelled {
            cx.cancel(task_id);
        }
        if let Some(anchor) = parent_anchor {
            self.selection = Some(anchor.row_id.clone());
            self.anchor = Some(anchor);
        }
        if let Some(active) = nav.columns.last() {
            self.active_directory_key = active.directory_key.clone();
            self.restored_path = active.path.clone();
            self.directory_window_start_index = active.window_start_index;
            self.directory_checkpoints = active.page_checkpoints.clone();
            self.directory_checkpoint_base_index = active.checkpoint_base_index;
            if !active.pages.is_empty() {
                self.pages = active.pages.clone();
                self.total_rows = active.rows.len() as u64;
                if nav.columns.len() < previous_depth || cancelled_recovery {
                    self.phase = if active.rows.is_empty() {
                        ViewPhase::Empty
                    } else {
                        ViewPhase::Ready
                    };
                }
            }
        }
        self.revision = self.revision.saturating_add(1);
    }

    pub(super) fn request_column_page(
        &mut self,
        column_index: &usize,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        if self.column_recovery.is_some() {
            return;
        }
        if self.uses_projected_column() {
            if *column_index == 0 {
                self.request_next_page(cx);
            }
            return;
        }
        let directory_mount = self.directory_mount.clone().map(Box::new);
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        let Some(col) = nav.columns.get_mut(*column_index) else {
            return;
        };
        if !col.has_more || col.pending_task.is_some() {
            return;
        }
        let expected_end = col.window_start_index.saturating_add(col.pages.len());
        let expected_cursor = col.cursor.clone();
        col.loading = true;
        let task = cx.run(ViewWork::LoadColumnPage {
            session_id: self.session_id.clone(),
            column_index: *column_index,
            column_generation: col.generation,
            path: col.path.clone(),
            directory_key: col.directory_key.clone(),
            directory_mount,
            direction: PageRequestDirection::Next,
            cursor: expected_cursor.clone(),
            limit: VIEW_PAGE_SIZE,
        });
        col.pending_task = Some(task);
        col.pending_next_expected = Some((task, expected_end, expected_cursor));
    }

    pub(super) fn request_prev_column_page(
        &mut self,
        column_index: &usize,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        if self.column_recovery.is_some() {
            return;
        }
        if self.uses_projected_column() {
            if *column_index == 0 {
                self.request_prev_page(cx);
            }
            return;
        }
        let directory_mount = self.directory_mount.clone().map(Box::new);
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        let Some(col) = nav.columns.get_mut(*column_index) else {
            return;
        };
        if !col.has_prev
            || col.pending_prev_task.is_some()
            || col.window_start_index <= col.checkpoint_base_index
        {
            return;
        }
        let target_page_idx = col.window_start_index - 1;
        let Some(start_cursor) = col.checkpoint(target_page_idx) else {
            return;
        };
        col.loading = true;
        let task = cx.run(ViewWork::LoadColumnPage {
            session_id: self.session_id.clone(),
            column_index: *column_index,
            column_generation: col.generation,
            path: col.path.clone(),
            directory_key: col.directory_key.clone(),
            directory_mount,
            direction: PageRequestDirection::Prev,
            cursor: start_cursor.clone(),
            limit: VIEW_PAGE_SIZE,
        });
        col.pending_prev_task = Some(task);
        col.pending_prev_expected = Some((task, target_page_idx, start_cursor));
    }
    pub(super) fn finish_column(
        &mut self,
        id: &TaskId,
        reply: &ViewReply,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        match reply {
            ViewReply::ColumnPageLoaded {
                column_index,
                column_generation,
                direction,
                rows,
                next_cursor,
                has_more,
                ..
            } => {
                if self.search.is_active {
                    return;
                }
                if let Some(nav) = &mut self.column_navigator {
                    let is_active_column = *column_index + 1 == nav.columns.len();
                    let Some(col) = nav.columns.get_mut(*column_index) else {
                        return;
                    };
                    let Some(effective_dir) = col.take_page_task(*id, *column_generation) else {
                        return;
                    };
                    if direction.as_ref().is_some_and(|dir| *dir != effective_dir) {
                        return;
                    }
                    let loaded_page = ResidentPage {
                        sections: Vec::new(),
                        rows: rows.clone(),
                        next_cursor: next_cursor.clone(),
                        prev_cursor: None,
                        has_more: *has_more,
                        has_previous: false,
                        verified_definition_version: None,
                    };
                    let evicted_row_ids = col.apply_loaded_page(effective_dir, loaded_page);
                    if !evicted_row_ids.is_empty() {
                        cx.fact(ViewFact::PagesEvicted {
                            session_id: self.session_id.clone(),
                            evicted_row_ids,
                        });
                    }
                    if is_active_column && !self.search.is_active {
                        self.pages = col.pages.clone();
                        self.directory_window_start_index = col.window_start_index;
                        self.directory_checkpoints = col.page_checkpoints.clone();
                        self.directory_checkpoint_base_index = col.checkpoint_base_index;
                        self.total_rows = col.rows.len() as u64;
                        self.phase = if self.pages.iter().all(|p| p.rows.is_empty()) {
                            ViewPhase::Empty
                        } else {
                            ViewPhase::Ready
                        };
                    }
                    self.revision = self.revision.saturating_add(1);
                    self.evaluate_pending_column_restore(cx);
                }
            }
            ViewReply::ColumnFailed {
                column_index,
                column_generation,
                error,
            } => {
                if self.search.is_active {
                    return;
                }
                let Some(col) = self
                    .column_navigator
                    .as_mut()
                    .and_then(|nav| nav.columns.get_mut(*column_index))
                else {
                    return;
                };
                // A live denial still revokes access even if the opposite page moved the boundary.
                if col.generation == *column_generation
                    && (col.pending_task == Some(*id) || col.pending_prev_task == Some(*id))
                    && matches!(
                        error.code,
                        UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                    )
                {
                    self.handle_authorization_revoked(cx);
                    return;
                }
                let Some(direction) = col.take_page_task(*id, *column_generation) else {
                    return;
                };
                if error.code == UiErrorCode::VersionChanged
                    && matches!(self.spec.source, ViewSource::Directory { .. })
                    && self.reopen_directory(Some(*column_index), direction, cx)
                {
                    return;
                }
                self.phase = ViewPhase::Error {
                    error: error.clone(),
                };
                self.revision = self.revision.saturating_add(1);
            }
            _ => unreachable!("reply routed to wrong view child"),
        }
    }
}
