use super::*;

impl ViewSession {
    pub(super) fn reset_search_checkpoints(&mut self) {
        self.search_checkpoints.clear();
        self.search_checkpoint_base_index = 0;
        self.search_window_start_index = 0;
    }

    pub(super) fn record_search_checkpoint(
        &mut self,
        page_index: usize,
        start_cursor: Option<String>,
    ) {
        if page_index < self.search_checkpoint_base_index {
            return;
        }
        let rel = page_index - self.search_checkpoint_base_index;
        if rel < self.search_checkpoints.len() {
            self.search_checkpoints[rel] = start_cursor;
            return;
        }
        while self.search_checkpoints.len() < rel {
            self.search_checkpoints.push_back(None);
        }
        self.search_checkpoints.push_back(start_cursor);
        while self.search_checkpoints.len() > MAX_SEARCH_CHECKPOINTS {
            self.search_checkpoints.pop_front();
            self.search_checkpoint_base_index = self.search_checkpoint_base_index.saturating_add(1);
        }
    }

    pub(super) fn search_checkpoint(&self, page_index: usize) -> Option<Option<String>> {
        if page_index < self.search_checkpoint_base_index {
            return None;
        }
        self.search_checkpoints
            .get(page_index - self.search_checkpoint_base_index)
            .cloned()
    }

    pub(super) fn cancel_column_tasks(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        for col in &mut nav.columns {
            let had_in_flight = col.pending_task.is_some() || col.pending_prev_task.is_some();
            if let Some(task) = col.pending_task.take() {
                cx.cancel(task);
            }
            if let Some(task) = col.pending_prev_task.take() {
                cx.cancel(task);
            }
            col.clear_pending_tasks();
            if had_in_flight {
                col.generation = col.generation.saturating_add(1);
            }
        }
    }

    pub(super) fn dispatch_search(
        &mut self,
        cursor: Option<String>,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        self.cancel_page_slots(cx);
        self.reset_search_checkpoints();
        self.search_rating_mutated = false;
        let generation = self.bump_generation(cx);
        self.phase = ViewPhase::Loading;
        let work = ViewWork::ExecuteSearch {
            session_id: self.session_id.clone(),
            generation,
            text: self.search.query_text.clone(),
            scope: self.scope.clone(),
            direction: PageRequestDirection::Initial,
            cursor,
            limit: VIEW_PAGE_SIZE,
            reanchor_after_row_id: None,
            reanchor_page_index: None,
        };
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    // Flat sources share the session's resident window across layouts. Only
    // directories have independent ancestor columns and mount checkpoints.
    pub(super) fn uses_projected_column(&self) -> bool {
        self.search.is_active || matches!(self.spec.source, ViewSource::Works)
    }

    pub(super) fn projected_column_navigator(
        &self,
        rows: &[ViewRow],
        has_previous: bool,
        has_next: bool,
    ) -> ColumnNavigatorSnapshot {
        let mut col = ColumnState::new_empty(
            0,
            if self.search.is_active {
                format!("Search: {}", self.search.query_text)
            } else {
                self.spec.name.clone()
            },
            Vec::new(),
            None,
            self.generation,
            matches!(self.phase, ViewPhase::Loading) || self.recovery.is_some(),
        );
        col.rows = rows.to_vec();
        col.selection = self.selection.clone();
        col.anchor = self.anchor.clone();
        col.has_prev = has_previous;
        col.has_more = has_next;
        col.prev_cursor = self.pages.front().and_then(|p| p.prev_cursor.clone());
        col.cursor = self.pages.back().and_then(|p| p.next_cursor.clone());
        if self.search.is_active {
            col.window_start_index = self.search_window_start_index;
        }
        col.resident_page_count = self.pages.len();
        let inspector_file = self
            .selection
            .as_deref()
            .and_then(|sel| rows.iter().find(|r| r.row_id == sel))
            .filter(|r| !r.binding.as_ref().is_some_and(|b| b.is_directory))
            .cloned()
            .map(Box::new);
        ColumnNavigatorSnapshot {
            breadcrumb_collapsed_ancestors: Vec::new(),
            visible_column_indices: vec![0],
            columns: vec![col],
            inspector_file,
        }
    }

    pub(super) fn enter_search(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if !self.search.is_active && self.search.restore_context.is_none() {
            let path = self.current_path();
            self.search.restore_context = Some(SearchRestoreContext {
                path,
                query_override: self.query_override.clone(),
                selection: self.selection.clone(),
                anchor: self.anchor.clone(),
                layout: self.layout,
            });
            // Cancel & clear any in-flight column page tasks BEFORE saving so exiting
            // search NEVER resurrects stale `pending_task`/`pending_prev_task` handles!
            self.cancel_column_tasks(cx);
            self.search_saved_column_navigator = self.column_navigator.clone();
            self.search_saved_directory_key = self.active_directory_key.clone();
        }
        self.search.input_expanded = true;
        self.revision = self.revision.saturating_add(1);
    }

    pub(super) fn update_search_text(&mut self, text: &str, cx: &mut Context<ViewWork, ViewFact>) {
        if self.search.restore_context.is_none() {
            let path = self.current_path();
            self.search.restore_context = Some(SearchRestoreContext {
                path,
                query_override: self.query_override.clone(),
                selection: self.selection.clone(),
                anchor: self.anchor.clone(),
                layout: self.layout,
            });
            self.cancel_column_tasks(cx);
            self.search_saved_column_navigator = self.column_navigator.clone();
            self.search_saved_directory_key = self.active_directory_key.clone();
        }
        self.search.is_active = true;
        self.search.input_expanded = true;
        self.search.query_text = text.to_owned();
        if text.trim().is_empty() {
            cx.cancel_slot(&mut self.primary_query_slot);
            self.cancel_page_slots(cx);
            self.reset_search_checkpoints();
            self.pages.clear();
            self.total_rows = 0;
            self.phase = ViewPhase::Idle;
            self.bump_generation(cx);
        } else {
            self.dispatch_search(None, cx);
        }
    }

    pub(super) fn exit_search(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        cx.cancel_slot(&mut self.primary_query_slot);
        self.cancel_page_slots(cx);
        self.reset_search_checkpoints();
        self.search.is_active = false;
        self.search.input_expanded = false;
        self.search.query_text.clear();
        self.search.readiness = SearchReadinessPhase::Ready;
        self.search_rating_mutated = false;
        let was_stale = std::mem::take(&mut self.underlying_view_stale);
        if let Some(mut saved_nav) = self.search_saved_column_navigator.take() {
            for col in &mut saved_nav.columns {
                col.clear_pending_tasks();
            }
            self.column_navigator = Some(saved_nav);
        }
        self.active_directory_key = self.search_saved_directory_key.take();
        let restored = self.search.restore_context.take();
        if let Some(ctx) = restored {
            self.query_override = ctx.query_override;
            self.restored_path = ctx.path;
            self.selection = ctx.selection.clone();
            self.anchor = ctx.anchor.clone();
            self.layout = ctx.layout;
            let dir = match ctx.anchor {
                Some(mut anchor) => {
                    if was_stale {
                        anchor.last_known_keys = None;
                    }
                    PageRequestDirection::Relocate { anchor }
                }
                None => PageRequestDirection::Initial,
            };
            self.dispatch_primary_query(dir, cx);
            cx.fact(ViewFact::SearchExitedRestored {
                session_id: self.session_id.clone(),
                restored_selection: ctx.selection,
            });
        } else {
            self.dispatch_primary_query(PageRequestDirection::Initial, cx);
            cx.fact(ViewFact::SearchExitedRestored {
                session_id: self.session_id.clone(),
                restored_selection: self.selection.clone(),
            });
        }
    }
}
