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

    pub(super) fn uses_view_cursor(&self) -> bool {
        !self.search.is_active
            && matches!(self.spec.source, ViewSource::Works | ViewSource::Similar)
    }

    pub(super) fn continuation_blocked(&self) -> bool {
        self.column_recovery.is_some()
            || self.uses_view_cursor()
                && (self.primary_query_slot.is_some() || matches!(self.phase, ViewPhase::Stale))
    }

    pub(super) fn next_cursor(&self) -> Option<&str> {
        self.pages
            .back()
            .filter(|p| p.has_more)?
            .next_cursor
            .as_deref()
    }

    pub(super) fn request_next_page(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.continuation_blocked() {
            return;
        }
        let Some(cursor) = self.next_cursor().map(str::to_owned) else {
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
            self.page_work(
                PageRequestDirection::Next,
                Some(cursor.clone()),
                self.read_version.clone(),
            )
        };
        let id = cx.run(work);
        self.next_page_slot = Some((cursor, id));
    }

    pub(super) fn previous_page(&self) -> Option<PreviousPage> {
        if self.search.is_active {
            let index = self.search_window_start_index.checked_sub(1)?;
            Some(PreviousPage {
                cursor: self.search_checkpoint(index)?,
                checkpoint: Some(index),
            })
        } else if matches!(self.spec.source, ViewSource::Directory { .. }) {
            let index = self.directory_window_start_index.checked_sub(1)?;
            Some(PreviousPage {
                cursor: self.directory_checkpoint(index)?,
                checkpoint: Some(index),
            })
        } else {
            let first = self.pages.front().filter(|p| p.has_previous)?;
            Some(PreviousPage {
                cursor: Some(first.prev_cursor.clone()?),
                checkpoint: None,
            })
        }
    }

    pub(super) fn request_prev_page(&mut self, cx: &mut Context<ViewWork, ViewFact>) {
        if self.continuation_blocked() {
            return;
        }
        let Some(target) = self.previous_page() else {
            return;
        };
        if self
            .prev_page_slot
            .as_ref()
            .is_some_and(|(pending, _)| *pending == target)
        {
            return;
        }
        if let Some((_, old_prev)) = self.prev_page_slot.take() {
            cx.cancel(old_prev);
        }
        let work = if self.search.is_active {
            ViewWork::ExecuteSearch {
                session_id: self.session_id.clone(),
                generation: self.generation,
                text: self.search.query_text.clone(),
                scope: self.scope.clone(),
                direction: PageRequestDirection::Prev,
                cursor: target.cursor.clone(),
                limit: VIEW_PAGE_SIZE,
                reanchor_after_row_id: None,
                reanchor_page_index: target.checkpoint,
            }
        } else {
            self.page_work(
                PageRequestDirection::Prev,
                target.cursor.clone(),
                self.read_version.clone(),
            )
        };
        self.prev_page_slot = Some((target, cx.run(work)));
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
        self.cancel_column_tasks(cx);
        self.reset_search_checkpoints();
        self.bump_generation(cx);
        self.phase = ViewPhase::Loading;
        self.run_primary_page(direction, None, None, cx);
    }

    pub(super) fn run_primary_page(
        &mut self,
        direction: PageRequestDirection,
        cursor: Option<String>,
        expected_read_version: Option<ItemReadVersion>,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let work = self.page_work(direction, cursor, expected_read_version);
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    pub(super) fn page_work(
        &self,
        direction: PageRequestDirection,
        cursor: Option<String>,
        expected_read_version: Option<ItemReadVersion>,
    ) -> ViewWork {
        let effective = self.effective_spec();
        let display_fields = self.requested_display_fields(&effective);
        let batch_member_ids = self.batch_member_ids();
        ViewWork::QueryPage {
            session_id: self.session_id.clone(),
            view_id: self.view_id.clone(),
            generation: self.generation,
            spec: Box::new(effective),
            scope: self.scope.clone(),
            direction,
            cursor,
            expected_read_version,
            limit: VIEW_PAGE_SIZE,
            display_fields,
            directory_mount: self.directory_mount.clone().map(Box::new),
            directory_key: self.active_directory_key.clone(),
            batch_member_ids,
        }
    }

    pub(super) fn take_page_slot(&mut self, id: TaskId, direction: &PageRequestDirection) -> bool {
        // Always release the completed task, even across generations. The
        // opposite direction may have evicted its boundary at the same version.
        match direction {
            PageRequestDirection::Next => self
                .next_page_slot
                .take_if(|(_, task)| *task == id)
                .is_some_and(|(cursor, _)| self.next_cursor() == Some(cursor.as_str())),
            PageRequestDirection::Prev => self
                .prev_page_slot
                .take_if(|(_, task)| *task == id)
                .is_some_and(|(target, _)| self.previous_page() == Some(target)),
            _ => false,
        }
    }

    pub(super) fn reopen_directory(
        &mut self,
        column_index: Option<usize>,
        direction: PageRequestDirection,
        cx: &mut Context<ViewWork, ViewFact>,
    ) -> bool {
        if self.directory_retries >= 3 {
            return false;
        }
        let attempt = self.directory_retries + 1;
        self.cancel_page_slots(cx);
        self.cancel_column_tasks(cx);
        self.bump_generation(cx);
        self.directory_retries = attempt;
        // A child refresh replaces the mount used by every ancestor, including
        // page-zero checkpoints with no cursor to detect an obsolete generation.
        if let Some(nav) = &self.column_navigator
            && let Some(active) = nav.columns.last()
            && (column_index.is_some() || active.column_index > 0)
        {
            let requested = column_index.unwrap_or(active.column_index);
            let columns = nav
                .columns
                .iter()
                .map(|old| {
                    ColumnState::new_empty(
                        old.column_index,
                        old.title.clone(),
                        old.path.clone(),
                        old.directory_key.clone(),
                        self.generation,
                        false,
                    )
                })
                .collect();
            self.run_column_recovery(
                ColumnRecovery {
                    requested,
                    direction,
                    mount: None,
                    columns,
                    index: 0,
                    target_end: None,
                },
                cx,
            );
        } else {
            self.run_primary_page(direction, None, None, cx);
        }
        true
    }

    fn run_column_recovery(
        &mut self,
        recovery: ColumnRecovery,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let col = &recovery.columns[recovery.index];
        // Only the first read opens the mount. Even the first page of each subsequent
        // directory must use that exact generation, with an empty start cursor.
        let direction = if recovery.mount.is_none() {
            PageRequestDirection::Initial
        } else {
            PageRequestDirection::Next
        };
        let version = recovery.mount.as_ref().map(|mount| ItemReadVersion {
            epoch: mount.generation.epoch.clone(),
            change_head: mount.generation.change_head,
        });
        let mut work = self.page_work(direction, col.cursor.clone(), version);
        if let ViewWork::QueryPage {
            directory_mount,
            directory_key,
            ..
        } = &mut work
        {
            *directory_mount = recovery.mount.clone().map(Box::new);
            *directory_key = col.directory_key.clone();
        }
        self.column_recovery = Some(recovery);
        cx.run_latest(&mut self.primary_query_slot, work);
    }

    fn receive_column_recovery(
        &mut self,
        mut recovery: ColumnRecovery,
        page: &ResidentPage,
        version: &ItemReadVersion,
        mount: Option<&DirectoryMountContext>,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let Some(mount) = mount.filter(|m| {
            m.generation.change_head == version.change_head
                && m.generation.epoch == version.epoch
                && recovery
                    .mount
                    .as_ref()
                    .is_none_or(|expected| expected == *m)
        }) else {
            self.directory_retries = 0;
            self.phase = ViewPhase::Stale;
            self.last_refresh_error =
                Some(UiError::version_changed("inconsistent directory mount"));
            self.refresh_notice = Some(RefreshNotice::CursorInvalidated);
            self.revision = self.revision.saturating_add(1);
            return;
        };
        recovery.mount.get_or_insert_with(|| mount.clone());
        let Some(nav) = &mut self.column_navigator else {
            return;
        };
        let index = recovery.index;
        let col = &mut recovery.columns[index];
        let old = &nav.columns[index];
        let direction = if col.pages.is_empty() {
            PageRequestDirection::Initial
        } else {
            PageRequestDirection::Next
        };
        col.apply_loaded_page(direction, page.clone());

        // Directory pages are forward-only. Rebuild checkpoints from the start and
        // follow the old window's leading row if inserts have shifted its page.
        let end = col.window_start_index + col.pages.len();
        let mut count = old.pages.len();
        if index == recovery.requested {
            match recovery.direction {
                PageRequestDirection::Next => count += 1,
                PageRequestDirection::Prev => count = count.saturating_sub(1),
                _ => {}
            }
        }
        let requested_end = old.window_start_index + count.max(1);
        let target = recovery.target_end.get_or_insert(requested_end);
        if let Some(first) = old.rows.first()
            && page.rows.iter().any(|row| row.row_id == first.row_id)
        {
            // Never chase a moving boundary beyond one additional resident window.
            *target =
                (end.saturating_sub(1) + count.max(1)).min(requested_end + MAX_RESIDENT_PAGES);
        }
        // A selected parent is also the route back into the child. A prepend
        // can move it past the old window even when the leading row stayed put.
        let seek_parent = index < recovery.requested
            && end >= *target
            && end < requested_end + MAX_RESIDENT_PAGES
            && old.selection.as_ref().is_some_and(|selected| {
                old.rows.iter().any(|row| &row.row_id == selected)
                    && !col.rows.iter().any(|row| &row.row_id == selected)
            });
        if col.has_more && (end < *target || seek_parent) {
            self.run_column_recovery(recovery, cx);
            return;
        }
        col.selection = old.selection.clone();
        col.anchor = old.anchor.clone();
        if index + 1 < recovery.columns.len() {
            recovery.index += 1;
            recovery.target_end = None;
            self.run_column_recovery(recovery, cx);
            return;
        }
        let retained: BTreeSet<_> = recovery
            .columns
            .iter()
            .flat_map(|col| col.rows.iter().map(|r| &r.row_id))
            .collect();
        let evicted_row_ids: Vec<_> = nav
            .columns
            .iter()
            .flat_map(|col| &col.rows)
            .filter(|row| !retained.contains(&row.row_id))
            .map(|row| row.row_id.clone())
            .collect();
        nav.columns = recovery.columns;
        let active = &nav.columns[index];
        if let Some(file) = &nav.inspector_file {
            nav.inspector_file = active
                .rows
                .iter()
                .find(|r| r.row_id == file.row_id)
                .cloned()
                .map(Box::new);
        }
        self.pages = active.pages.clone();
        self.directory_window_start_index = active.window_start_index;
        self.directory_checkpoints = active.page_checkpoints.clone();
        self.directory_checkpoint_base_index = active.checkpoint_base_index;
        self.total_rows = active.rows.len() as u64;
        self.directory_mount = recovery.mount;
        self.directory_retries = 0;
        self.last_refresh_error = None;
        if matches!(self.refresh_notice, Some(RefreshNotice::CursorInvalidated)) {
            self.refresh_notice = None;
        }
        self.accept_read_version(version);
        self.phase = if self.pages.is_empty() {
            ViewPhase::Empty
        } else {
            ViewPhase::Ready
        };
        self.revision = self.revision.saturating_add(1);
        if !evicted_row_ids.is_empty() {
            cx.fact(ViewFact::PagesEvicted {
                session_id: self.session_id.clone(),
                evicted_row_ids,
            });
        }
    }

    fn recover_page(
        &mut self,
        forward: bool,
        attempts: u8,
        cx: &mut Context<ViewWork, ViewFact>,
    ) -> bool {
        if attempts > 3 {
            return false;
        }
        let edge = if forward {
            self.pages.back().and_then(|p| p.rows.last())
        } else {
            self.pages.front().and_then(|p| p.rows.first())
        };
        let Some(anchor) = edge.map(row_anchor) else {
            return false;
        };
        let start = self.browsing_start.take();
        self.cancel_page_slots(cx);
        self.browsing_start = start;
        self.bump_generation(cx);
        self.recovery = Some(PageRecovery {
            forward,
            attempts,
            version: None,
            pages: VecDeque::new(),
            neighbor: None,
        });
        self.run_primary_page(PageRequestDirection::Relocate { anchor }, None, None, cx);
        true
    }

    fn trim_before_start(&self, page: &mut ResidentPage) {
        let Some(start) = &self.browsing_start else {
            return;
        };
        let offset = page
            .rows
            .iter()
            .position(|r| r.row_id == start.row_id)
            .or_else(|| {
                let keys = start.last_known_keys.as_ref()?;
                let index = page.rows.partition_point(|r| r.sort_keys < *keys);
                (index > 0).then_some(index)
            });
        if let Some(offset) = offset {
            page.rows.drain(..offset);
            page.sections
                .retain(|s| page.rows.iter().any(|r| r.group_path.starts_with(&s.path)));
            page.has_previous = false;
            page.prev_cursor = None;
        }
    }

    fn receive_recovery_page(
        &mut self,
        mut recovery: PageRecovery,
        reply: &ViewReply,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        let ViewReply::PageLoaded {
            direction,
            read_version: version,
            page,
            anchor_row_id,
            total_rows,
            ..
        } = reply
        else {
            unreachable!()
        };
        let anchor_id = anchor_row_id.as_deref();
        let mut page = page.clone();
        if recovery.version.as_ref().is_some_and(|v| v != version) {
            if self.recover_page(recovery.forward, recovery.attempts + 1, cx) {
                return;
            }
            self.refresh_notice
                .get_or_insert(RefreshNotice::CursorInvalidated);
            self.phase = ViewPhase::Stale;
            self.revision = self.revision.saturating_add(1);
            return;
        }
        recovery.version = Some(version.clone());
        self.trim_before_start(&mut page);
        // Keep the whole relocated page, including the unvisited suffix/prefix.
        // Only cross the next cursor immediately if the boundary is at the edge.
        let mut follow = None;
        if let PageRequestDirection::Relocate { anchor } = direction {
            recovery.neighbor = anchor_id.map(str::to_owned);
            if recovery.forward {
                if page.rows.last().is_some_and(|r| r.row_id == anchor.row_id) {
                    follow = page
                        .next_cursor
                        .clone()
                        .map(|c| (PageRequestDirection::Next, c));
                }
            } else if page
                .rows
                .first()
                .is_some_and(|r| Some(r.row_id.as_str()) == anchor_id)
            {
                follow = page
                    .prev_cursor
                    .clone()
                    .map(|c| (PageRequestDirection::Prev, c));
            }
        }
        if !page.rows.is_empty() {
            if matches!(direction, PageRequestDirection::Prev) {
                recovery.pages.push_front(page);
            } else {
                recovery.pages.push_back(page);
            }
        } else if let Some(front) = recovery.pages.front_mut() {
            front.has_previous = false;
            front.prev_cursor = None;
        }
        // Restore context on the other side of the boundary for scroll compensation.
        if follow.is_none() && recovery.pages.len() < MAX_RESIDENT_PAGES {
            let far = if recovery.forward {
                self.pages.front().and_then(|p| p.rows.first())
            } else {
                self.pages.back().and_then(|p| p.rows.last())
            };
            if far.is_some_and(|old| {
                !recovery
                    .pages
                    .iter()
                    .flat_map(|p| &p.rows)
                    .any(|r| r.row_id == old.row_id)
            }) {
                follow = if recovery.forward {
                    recovery
                        .pages
                        .front()
                        .and_then(|p| p.prev_cursor.clone())
                        .map(|c| (PageRequestDirection::Prev, c))
                } else {
                    recovery
                        .pages
                        .back()
                        .and_then(|p| p.next_cursor.clone())
                        .map(|c| (PageRequestDirection::Next, c))
                };
            }
        }
        if let Some((dir, cursor)) = follow {
            self.recovery = Some(recovery);
            self.run_primary_page(dir, Some(cursor), Some(version.clone()), cx);
            return;
        }

        let old = std::mem::replace(&mut self.pages, recovery.pages);
        let retained: BTreeSet<_> = self
            .pages
            .iter()
            .flat_map(|p| &p.rows)
            .map(|r| r.row_id.as_str())
            .collect();
        let evicted_row_ids: Vec<_> = old
            .into_iter()
            .flat_map(|p| p.rows)
            .filter(|r| !retained.contains(r.row_id.as_str()))
            .map(|r| r.row_id)
            .collect();
        if !evicted_row_ids.is_empty() {
            cx.fact(ViewFact::PagesEvicted {
                session_id: self.session_id.clone(),
                evicted_row_ids,
            });
        }
        self.anchor = self
            .anchor
            .as_ref()
            .and_then(|a| self.find_row(&a.row_id))
            .or_else(|| self.visible_row_ids.iter().find_map(|id| self.find_row(id)))
            .or_else(|| {
                recovery
                    .neighbor
                    .as_deref()
                    .and_then(|id| self.find_row(id))
            })
            .map(row_anchor);
        if self.refresh_notice.is_none() {
            self.refresh_notice = Some(RefreshNotice::NewItemsAvailable {
                version: version.clone(),
            });
        }
        self.accept_read_version(version);
        self.total_rows = *total_rows;
        self.phase = if self.pages.is_empty() {
            ViewPhase::Empty
        } else {
            ViewPhase::Ready
        };
        self.last_refresh_error = None;
        self.revision = self.revision.saturating_add(1);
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
                let continuation = self.take_page_slot(*id, direction);
                if *generation != self.generation {
                    return;
                }
                if self.primary_query_slot == Some(*id) {
                    self.primary_query_slot = None;
                    if let Some(recovery) = self.column_recovery.take() {
                        self.receive_column_recovery(
                            recovery,
                            page,
                            read_version,
                            directory_mount.as_deref(),
                            cx,
                        );
                        return;
                    }
                    self.directory_retries = 0;
                    if let Some(recovery) = self.recovery.take() {
                        self.receive_recovery_page(recovery, reply, cx);
                        return;
                    }
                } else if !continuation {
                    return;
                } else if self.uses_view_cursor()
                    && self.read_version.as_ref() != Some(read_version)
                {
                    self.recover_page(matches!(direction, PageRequestDirection::Next), 1, cx);
                    return;
                }
                if self.definition_version.is_none()
                    && let Some(ver) = page.verified_definition_version.clone()
                {
                    self.definition_version = Some(ver);
                }
                self.total_rows = *total_rows;
                // Only replacing the window can satisfy a refresh notice.
                if !continuation {
                    self.refresh_notice = None;
                }
                self.accept_read_version(read_version);
                self.last_refresh_error = None;
                self.underlying_view_stale = false;
                if let Some(mount) = directory_mount {
                    self.directory_mount = Some((**mount).clone());
                }
                let is_directory = matches!(self.spec.source, ViewSource::Directory { .. });
                match direction {
                    PageRequestDirection::Initial | PageRequestDirection::Relocate { .. } => {
                        self.pages.clear();
                        if self.uses_view_cursor() && !page.has_previous {
                            self.browsing_start = page.rows.first().map(row_anchor);
                        }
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
                                    nav.columns[0].refresh_directory_identity_key();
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
                        self.trim_before_start(&mut restored_page);
                        if !restored_page.rows.is_empty() {
                            self.pages.push_front(restored_page);
                            self.evict_back_if_needed(cx);
                        } else if let Some(first) = self.pages.front_mut() {
                            first.has_previous = false;
                            first.prev_cursor = None;
                        }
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
                self.evaluate_pending_column_restore(cx);
            }
            ViewReply::SearchLoaded {
                generation,
                direction,
                readiness,
                read_version,
                page,
                total_rows,
            } => {
                if self.primary_query_slot == Some(*id) {
                    self.primary_query_slot = None;
                } else if !self.take_page_slot(*id, direction) {
                    return;
                }
                // Strictly drop late replies from older search generations!
                if *generation != self.generation || !self.search.is_active {
                    return;
                }
                self.search.readiness = *readiness;
                if let Some(rv) = read_version {
                    self.accept_read_version(rv);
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
                direction,
                error,
            } => {
                let continuation = direction
                    .as_ref()
                    .is_some_and(|dir| self.take_page_slot(*id, dir));
                if *generation != self.generation {
                    return;
                }
                let primary = self.primary_query_slot == Some(*id);
                let recovery = if primary {
                    self.primary_query_slot = None;
                    self.recovery.take()
                } else {
                    None
                };
                if matches!(
                    error.code,
                    UiErrorCode::PermissionDenied | UiErrorCode::Unauthenticated
                ) {
                    self.handle_authorization_revoked(cx);
                    return;
                }
                if !primary && !continuation && direction.is_some() {
                    return;
                }
                if primary
                    && !self.search.is_active
                    && matches!(self.spec.source, ViewSource::Directory { .. })
                {
                    let recovery = self.column_recovery.take();
                    if error.code == UiErrorCode::VersionChanged
                        && let Some(direction) = direction
                    {
                        let (index, original) = match recovery {
                            Some(r) => (Some(r.requested), r.direction),
                            None => (None, direction.clone()),
                        };
                        if self.reopen_directory(index, original, cx) {
                            return;
                        }
                    }
                    self.directory_retries = 0;
                    self.last_refresh_error = Some(error.clone());
                }
                if error.code == UiErrorCode::VersionChanged && self.uses_view_cursor() {
                    let retry = recovery.map(|r| (r.forward, r.attempts + 1)).or_else(|| {
                        continuation
                            .then_some((matches!(direction, Some(PageRequestDirection::Next)), 1))
                    });
                    if let Some((forward, attempts)) = retry
                        && self.recover_page(forward, attempts, cx)
                    {
                        return;
                    }
                }
                self.phase = match error.code {
                    UiErrorCode::Unavailable => ViewPhase::Disconnected,
                    UiErrorCode::VersionChanged | UiErrorCode::Conflict => {
                        self.refresh_notice
                            .get_or_insert(RefreshNotice::CursorInvalidated);
                        ViewPhase::Stale
                    }
                    _ => ViewPhase::Error {
                        error: error.clone(),
                    },
                };
                if primary {
                    // ApplyRefresh hid the notice, but the previous page is still loaded.
                    self.reconcile_pending_observation();
                }
                self.revision = self.revision.saturating_add(1);
            }
            _ => unreachable!("reply routed to wrong view child"),
        }
    }
}
