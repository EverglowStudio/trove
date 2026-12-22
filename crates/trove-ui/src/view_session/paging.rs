use super::*;

impl ViewSession {
    pub(super) fn reset_directory_checkpoints(&mut self) {
        self.directory_checkpoints.clear();
        self.directory_checkpoint_base_index = 0;
        self.directory_window_start_index = 0;
    }

    pub(super) fn record_directory_checkpoint(
        &mut self,
        page_index: usize,
        start_cursor: Option<String>,
    ) {
        if page_index < self.directory_checkpoint_base_index {
            return;
        }
        let rel = page_index - self.directory_checkpoint_base_index;
        if rel < self.directory_checkpoints.len() {
            self.directory_checkpoints[rel] = start_cursor;
            return;
        }
        while self.directory_checkpoints.len() < rel {
            self.directory_checkpoints.push_back(None);
        }
        self.directory_checkpoints.push_back(start_cursor);
        while self.directory_checkpoints.len() > MAX_COLUMN_CHECKPOINTS {
            self.directory_checkpoints.pop_front();
            self.directory_checkpoint_base_index =
                self.directory_checkpoint_base_index.saturating_add(1);
        }
    }

    pub(super) fn directory_checkpoint(&self, page_index: usize) -> Option<Option<String>> {
        if page_index < self.directory_checkpoint_base_index {
            return None;
        }
        self.directory_checkpoints
            .get(page_index - self.directory_checkpoint_base_index)
            .cloned()
    }

    pub(super) fn request_next_page(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        let Some(cursor) = self
            .pages
            .back()
            .filter(|p| p.has_more)
            .and_then(|p| p.next_cursor.clone())
        else {
            return;
        };
        // Dedup identical `(Next, cursor)` and NEVER cancel `prev_page_slot`!
        if self
            .next_page_slot
            .as_ref()
            .is_some_and(|(existing, _)| *existing == cursor)
        {
            return;
        }
        if let Some((_, old_next)) = self.next_page_slot.take() {
            cx.cancel(old_next);
        }
        let work = if self.search.is_active {
            let reanchor_after_row_id = self
                .pages
                .back()
                .and_then(|p| p.rows.last())
                .map(|r| r.row_id.clone());
            ViewWork::ExecuteSearch {
                session_id: self.session_id.clone(),
                generation: self.generation,
                text: self.search.query_text.clone(),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Next,
                cursor: Some(cursor.clone()),
                limit: VIEW_PAGE_SIZE,
                reanchor_after_row_id,
                reanchor_page_index: None,
            }
        } else {
            let effective = self.effective_spec();
            let display_fields = self.requested_display_fields(&effective);
            let batch_member_ids = self.batch_member_ids();
            ViewWork::QueryPage {
                session_id: self.session_id.clone(),
                view_id: self.view_id.clone(),
                generation: self.generation,
                spec: Box::new(effective),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Next,
                cursor: Some(cursor.clone()),
                expected_read_version: self.read_version.clone(),
                limit: VIEW_PAGE_SIZE,
                display_fields,
                directory_mount: self.directory_mount.clone().map(Box::new),
                directory_key: self.active_directory_key.clone(),
                batch_member_ids,
            }
        };
        let id = cx.run(work);
        self.next_page_slot = Some((cursor, id));
    }

    pub(super) fn request_prev_page(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.search.is_active {
            if self.search_window_start_index <= self.search_checkpoint_base_index {
                return;
            }
            let target_page_idx = self.search_window_start_index - 1;
            let Some(checkpoint_cursor) = self.search_checkpoint(target_page_idx) else {
                return;
            };
            let slot_key = format!("search-prev:{target_page_idx}");
            if self
                .prev_page_slot
                .as_ref()
                .is_some_and(|(existing, _)| *existing == slot_key)
            {
                return;
            }
            if let Some((_, old_prev)) = self.prev_page_slot.take() {
                cx.cancel(old_prev);
            }
            let work = ViewWork::ExecuteSearch {
                session_id: self.session_id.clone(),
                generation: self.generation,
                text: self.search.query_text.clone(),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Prev,
                cursor: checkpoint_cursor,
                limit: VIEW_PAGE_SIZE,
                reanchor_after_row_id: None,
                reanchor_page_index: Some(target_page_idx),
            };
            let id = cx.run(work);
            self.prev_page_slot = Some((slot_key, id));
            return;
        }
        if matches!(self.spec.source, ViewSource::Directory { .. }) {
            if self.directory_window_start_index <= self.directory_checkpoint_base_index {
                return;
            }
            let target_page_idx = self.directory_window_start_index - 1;
            let Some(checkpoint_cursor) = self.directory_checkpoint(target_page_idx) else {
                return;
            };
            let slot_key = format!("dir-prev:{target_page_idx}");
            if self
                .prev_page_slot
                .as_ref()
                .is_some_and(|(existing, _)| *existing == slot_key)
            {
                return;
            }
            if let Some((_, old_prev)) = self.prev_page_slot.take() {
                cx.cancel(old_prev);
            }
            let effective = self.effective_spec();
            let display_fields = self.requested_display_fields(&effective);
            let batch_member_ids = self.batch_member_ids();
            let work = ViewWork::QueryPage {
                session_id: self.session_id.clone(),
                view_id: self.view_id.clone(),
                generation: self.generation,
                spec: Box::new(effective),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Prev,
                cursor: checkpoint_cursor,
                expected_read_version: self.read_version.clone(),
                limit: VIEW_PAGE_SIZE,
                display_fields,
                directory_mount: self.directory_mount.clone().map(Box::new),
                directory_key: self.active_directory_key.clone(),
                batch_member_ids,
            };
            let id = cx.run(work);
            self.prev_page_slot = Some((slot_key, id));
            return;
        }
        let Some(cursor) = self
            .pages
            .front()
            .filter(|p| p.has_previous)
            .and_then(|p| p.prev_cursor.clone())
        else {
            return;
        };
        // Dedup identical `(Prev, cursor)` and NEVER cancel `next_page_slot`!
        if self
            .prev_page_slot
            .as_ref()
            .is_some_and(|(existing, _)| *existing == cursor)
        {
            return;
        }
        if let Some((_, old_prev)) = self.prev_page_slot.take() {
            cx.cancel(old_prev);
        }
        let effective = self.effective_spec();
        let display_fields = self.requested_display_fields(&effective);
        let batch_member_ids = self.batch_member_ids();
        let work = ViewWork::QueryPage {
            session_id: self.session_id.clone(),
            view_id: self.view_id.clone(),
            generation: self.generation,
            spec: Box::new(effective),
            scope: self.scope.clone(),
            direction: PageRequestDirection::Prev,
            cursor: Some(cursor.clone()),
            expected_read_version: self.read_version.clone(),
            limit: VIEW_PAGE_SIZE,
            display_fields,
            directory_mount: self.directory_mount.clone().map(Box::new),
            directory_key: self.active_directory_key.clone(),
            batch_member_ids,
        };
        let id = cx.run(work);
        self.prev_page_slot = Some((cursor, id));
    }

    pub(super) fn stitched_sections_and_rows(&self) -> (Vec<SectionSnapshot>, Vec<ViewRow>) {
        let mut sections = Vec::new();
        let mut rows = Vec::new();
        let mut last_section_paths: BTreeMap<usize, Vec<String>> = BTreeMap::new();
        for (page_idx, page) in self.pages.iter().enumerate() {
            for sec in &page.sections {
                // Stitch adjacent pages cleanly without duplicating a continuing section header!
                let duplicate_continuation = page_idx > 0
                    && sec.continued_from_previous
                    && last_section_paths
                        .get(&sec.level)
                        .is_some_and(|prev| *prev == sec.path);
                if !duplicate_continuation {
                    sections.push(sec.clone());
                }
                last_section_paths.insert(sec.level, sec.path.clone());
            }
            rows.extend(page.rows.iter().cloned());
        }
        (sections, rows)
    }

    pub(super) fn dispatch_primary_query(
        &mut self,
        direction: PageRequestDirection,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        self.cancel_page_slots(cx);
        self.reset_search_checkpoints();
        let generation = self.bump_generation(cx);
        self.phase = ViewPhase::Loading;
        let effective = self.effective_spec();
        let display_fields = self.requested_display_fields(&effective);
        let batch_member_ids = self.batch_member_ids();
        let work = ViewWork::QueryPage {
            session_id: self.session_id.clone(),
            view_id: self.view_id.clone(),
            generation,
            spec: Box::new(effective),
            scope: self.scope.clone(),
            direction,
            cursor: None,
            expected_read_version: None,
            limit: VIEW_PAGE_SIZE,
            display_fields,
            directory_mount: self.directory_mount.clone().map(Box::new),
            directory_key: self.active_directory_key.clone(),
            batch_member_ids,
        };
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    pub(super) fn evict_front_if_needed(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        let is_directory =
            !self.search.is_active && matches!(self.spec.source, ViewSource::Directory { .. });
        while self.pages.len() > MAX_RESIDENT_PAGES {
            if let Some(evicted) = self.pages.pop_front() {
                if self.search.is_active {
                    self.search_window_start_index =
                        self.search_window_start_index.saturating_add(1);
                } else if is_directory {
                    self.directory_window_start_index =
                        self.directory_window_start_index.saturating_add(1);
                }
                let dir_has_prev =
                    self.directory_window_start_index > self.directory_checkpoint_base_index;
                let dir_prev_cursor = if is_directory && dir_has_prev {
                    self.directory_checkpoint(self.directory_window_start_index - 1)
                        .flatten()
                } else {
                    None
                };
                if let Some(first) = self.pages.front_mut() {
                    if self.search.is_active {
                        first.has_previous =
                            self.search_window_start_index > self.search_checkpoint_base_index;
                    } else if is_directory {
                        first.has_previous = dir_has_prev;
                        first.prev_cursor = dir_prev_cursor;
                    } else {
                        first.has_previous = true;
                    }
                }
                let evicted_row_ids = evicted.rows.into_iter().map(|r| r.row_id).collect();
                cx.fact(ViewFact::PagesEvicted {
                    session_id: self.session_id.clone(),
                    evicted_row_ids,
                });
            }
        }
    }

    pub(super) fn evict_back_if_needed(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        while self.pages.len() > MAX_RESIDENT_PAGES {
            if let Some(evicted) = self.pages.pop_back() {
                if let Some(last) = self.pages.back_mut() {
                    last.has_more = true;
                }
                let evicted_row_ids = evicted.rows.into_iter().map(|r| r.row_id).collect();
                cx.fact(ViewFact::PagesEvicted {
                    session_id: self.session_id.clone(),
                    evicted_row_ids,
                });
            }
        }
    }

    pub(super) fn retire_page_slot(&mut self, id: &TaskId) {
        if self.primary_query_slot == Some(*id) {
            self.primary_query_slot = None;
        }
        if self
            .next_page_slot
            .as_ref()
            .is_some_and(|(_, tid)| tid == id)
        {
            self.next_page_slot = None;
        }
        if self
            .prev_page_slot
            .as_ref()
            .is_some_and(|(_, tid)| tid == id)
        {
            self.prev_page_slot = None;
        }
    }
    pub(super) fn finish_page(
        &mut self,
        id: &TaskId,
        reply: &ViewReply,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        match reply {
            ViewReply::PageLoaded {
                generation,
                direction,
                read_version,
                page,
                total_rows,
                anchor_row_id,
                directory_mount,
            } => {
                self.retire_page_slot(id);
                if *generation != self.generation {
                    return;
                }
                self.read_version = Some(read_version.clone());
                if self.definition_version.is_none()
                    && let Some(ver) = page.verified_definition_version.clone()
                {
                    self.definition_version = Some(ver);
                }
                self.total_rows = *total_rows;
                self.refresh_notice = None;
                self.last_refresh_error = None;
                self.underlying_view_stale = false;
                if let Some(mount) = directory_mount {
                    self.directory_mount = Some((**mount).clone());
                }
                let is_directory = matches!(self.spec.source, ViewSource::Directory { .. });
                match direction {
                    PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                        self.pages.clear();
                        if is_directory {
                            self.reset_directory_checkpoints();
                            self.record_directory_checkpoint(0, None);
                        }
                        if !page.rows.is_empty() {
                            self.pages.push_back(page.clone());
                        }
                        if let Some(nav) = &mut self.column_navigator {
                            if nav.columns.len() == 1 && self.active_directory_key.is_none() {
                                if let Some(mount) = &self.directory_mount {
                                    nav.columns[0].directory_key =
                                        Some(mount.effective_root.clone());
                                }
                                nav.columns[0]
                                    .apply_loaded_page(PageRequestDirection::Initial, page.clone());
                                nav.columns[0].loading = false;
                            } else if let Some(active) = nav.columns.last_mut()
                                && active.directory_key == self.active_directory_key
                            {
                                active
                                    .apply_loaded_page(PageRequestDirection::Initial, page.clone());
                                active.loading = false;
                            }
                        }
                        if let Some(anc_id) = anchor_row_id
                            && let Some(row) = self.find_row(anc_id)
                        {
                            self.anchor = Some(ViewAnchor {
                                row_id: row.row_id.clone(),
                                last_known_keys: (!row.sort_keys.is_empty())
                                    .then(|| row.sort_keys.clone()),
                            });
                        }
                    }
                    PageRequestDirection::Next => {
                        if is_directory {
                            let new_page_idx = self
                                .directory_window_start_index
                                .saturating_add(self.pages.len());
                            let start_cursor =
                                self.pages.back().and_then(|p| p.next_cursor.clone());
                            self.record_directory_checkpoint(new_page_idx, start_cursor);
                        }
                        self.pages.push_back(page.clone());
                        self.evict_front_if_needed(cx);
                        if let Some(nav) = &mut self.column_navigator {
                            let is_root = nav.columns.len() == 1;
                            if let Some(active) = nav.columns.last_mut()
                                && (is_root || active.directory_key == self.active_directory_key)
                            {
                                active.restore_pages_window(
                                    self.pages.clone(),
                                    self.directory_window_start_index,
                                    self.directory_checkpoints.clone(),
                                    self.directory_checkpoint_base_index,
                                );
                            }
                        }
                    }
                    PageRequestDirection::Prev => {
                        let mut restored_page = page.clone();
                        if is_directory {
                            if self.directory_window_start_index
                                > self.directory_checkpoint_base_index
                            {
                                self.directory_window_start_index -= 1;
                            }
                            restored_page.has_previous = self.directory_window_start_index
                                > self.directory_checkpoint_base_index;
                            restored_page.prev_cursor = if restored_page.has_previous {
                                self.directory_checkpoint(self.directory_window_start_index - 1)
                                    .flatten()
                            } else {
                                None
                            };
                            restored_page.has_more = true;
                        }
                        self.pages.push_front(restored_page);
                        self.evict_back_if_needed(cx);
                        if let Some(nav) = &mut self.column_navigator {
                            let is_root = nav.columns.len() == 1;
                            if let Some(active) = nav.columns.last_mut()
                                && (is_root || active.directory_key == self.active_directory_key)
                            {
                                active.restore_pages_window(
                                    self.pages.clone(),
                                    self.directory_window_start_index,
                                    self.directory_checkpoints.clone(),
                                    self.directory_checkpoint_base_index,
                                );
                            }
                        }
                    }
                }
                self.phase = if self.pages.iter().all(|p| p.rows.is_empty()) {
                    ViewPhase::Empty
                } else {
                    ViewPhase::Ready
                };
                self.revision = self.revision.saturating_add(1);
            }
            ViewReply::SearchLoaded {
                generation,
                direction,
                readiness,
                read_version,
                page,
                total_rows,
            } => {
                self.retire_page_slot(id);
                // Strictly drop late replies from older search generations!
                if *generation != self.generation || !self.search.is_active {
                    return;
                }
                self.search.readiness = *readiness;
                if let Some(rv) = read_version {
                    self.read_version = Some(rv.clone());
                }
                self.total_rows = *total_rows;
                match direction {
                    PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                        self.pages.clear();
                        self.reset_search_checkpoints();
                        self.record_search_checkpoint(0, None);
                        if !page.rows.is_empty() {
                            let mut first = page.clone();
                            first.has_previous = false;
                            self.pages.push_back(first);
                        }
                    }
                    PageRequestDirection::Next => {
                        let new_page_idx = self
                            .search_window_start_index
                            .saturating_add(self.pages.len());
                        let start_cursor = self
                            .pages
                            .back()
                            .and_then(|p| p.next_cursor.clone())
                            .or_else(|| page.prev_cursor.clone());
                        self.record_search_checkpoint(new_page_idx, start_cursor);
                        self.pages.push_back(page.clone());
                        self.evict_front_if_needed(cx);
                        if let Some(front) = self.pages.front_mut() {
                            front.has_previous =
                                self.search_window_start_index > self.search_checkpoint_base_index;
                        }
                    }
                    PageRequestDirection::Prev => {
                        if self.search_window_start_index > self.search_checkpoint_base_index {
                            self.search_window_start_index -= 1;
                        }
                        let mut restored = page.clone();
                        restored.has_previous =
                            self.search_window_start_index > self.search_checkpoint_base_index;
                        restored.has_more = true;
                        self.pages.push_front(restored);
                        self.evict_back_if_needed(cx);
                    }
                }
                let has_rows = self.pages.iter().any(|p| !p.rows.is_empty());
                // Distinguish IndexPreparing / IndexCatchingUp from genuine zero hits (A04)!
                self.phase = match (readiness, has_rows) {
                    (SearchReadinessPhase::Preparing, false) => ViewPhase::IndexPreparing,
                    (SearchReadinessPhase::CatchingUp, false) => ViewPhase::IndexCatchingUp,
                    (SearchReadinessPhase::Ready, false) => ViewPhase::Empty,
                    (_, true) => ViewPhase::Ready,
                };
                self.revision = self.revision.saturating_add(1);
            }
            ViewReply::Failed {
                generation,
                direction: _,
                error,
            } => {
                self.retire_page_slot(id);
                if *generation != self.generation {
                    return;
                }
                if matches!(
                    error.code,
                    UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                ) {
                    self.handle_authorization_revoked(cx);
                    return;
                }
                self.phase = match error.code {
                    UiErrorCode::Unavailable => ViewPhase::Disconnected,
                    UiErrorCode::VersionChanged | UiErrorCode::Conflict => {
                        self.refresh_notice = Some(RefreshNotice::CursorInvalidated);
                        ViewPhase::Stale
                    }
                    _ => ViewPhase::Error {
                        error: error.clone(),
                    },
                };
                self.revision = self.revision.saturating_add(1);
            }
            _ => unreachable!("reply routed to wrong view child"),
        }
    }
}
