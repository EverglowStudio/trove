use super::*;

/// Device-local List column definition (persisted per device, NEVER overwritten by narrow collapse).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListColumnSpec {
    pub field_key: String,
    pub label: String,
    pub width: f64,
    pub min_width: f64,
    pub sortable: bool,
    /// Lower priority number stays visible longer in compact mode:
    /// 0 = title, 1 = rating, 2 = mediaCount, 3 = latestImport/time, 4+ = secondary.
    pub compact_priority: u8,
}

/// Persisted device-local List column preferences (A08).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListColumnPreferences {
    pub columns: Vec<ListColumnSpec>,
}

impl Default for ListColumnPreferences {
    fn default() -> Self {
        Self::default_works_list()
    }
}

impl ListColumnPreferences {
    pub fn default_works_list() -> Self {
        Self {
            columns: vec![
                ListColumnSpec {
                    field_key: "work.title".into(),
                    label: "Title".into(),
                    width: 240.0,
                    min_width: 160.0,
                    sortable: true,
                    compact_priority: 0,
                },
                ListColumnSpec {
                    field_key: "work.rating100".into(),
                    label: "Rating".into(),
                    width: 96.0,
                    min_width: 80.0,
                    sortable: true,
                    compact_priority: 1,
                },
                ListColumnSpec {
                    field_key: "work.mediaCount".into(),
                    label: "Items".into(),
                    width: 72.0,
                    min_width: 60.0,
                    sortable: true,
                    compact_priority: 2,
                },
                ListColumnSpec {
                    field_key: "work.latestImport".into(),
                    label: "Imported".into(),
                    width: 132.0,
                    min_width: 110.0,
                    sortable: true,
                    compact_priority: 3,
                },
                ListColumnSpec {
                    field_key: "work.source".into(),
                    label: "Source".into(),
                    width: 100.0,
                    min_width: 84.0,
                    sortable: true,
                    compact_priority: 4,
                },
            ],
        }
    }

    pub(super) fn search_results() -> Self {
        Self {
            columns: [
                ("search.title", "Title", 240.0, 160.0, 0),
                ("search.rating100", "Rating", 110.0, 88.0, 1),
                ("search.kind", "Kind", 110.0, 88.0, 2),
                ("search.snippet", "Snippet", 240.0, 120.0, 3),
            ]
            .into_iter()
            .map(
                |(key, label, width, min_width, compact_priority)| ListColumnSpec {
                    field_key: key.into(),
                    label: label.into(),
                    width,
                    min_width,
                    sortable: false,
                    compact_priority,
                },
            )
            .collect(),
        }
    }

    pub fn min_wide_width(&self) -> f64 {
        self.columns.iter().map(|c| c.min_width).sum()
    }

    /// Compute effective wide vs compact column layout for `available_width` without
    /// mutating `self.columns` order or widths (A08).
    pub fn layout_for_width(&self, available_width: f64) -> ListColumnsLayoutSnapshot {
        let min_wide = self.min_wide_width();
        if available_width + 1e-6 >= min_wide {
            return ListColumnsLayoutSnapshot {
                is_compact: false,
                show_sticky_header: true,
                available_width,
                min_wide_width: min_wide,
                visible_columns: self.columns.clone(),
                overflow_to_inspector: Vec::new(),
            };
        }

        // Compact single-row mode: preserve title + rating first, then count, then time.
        let mut by_priority: Vec<(usize, &ListColumnSpec)> =
            self.columns.iter().enumerate().collect();
        by_priority.sort_by_key(|(idx, col)| (col.compact_priority, *idx));

        let mut used = 0.0;
        let mut chosen_indices = Vec::new();
        let mut overflow = Vec::new();
        for (idx, col) in by_priority {
            if col.compact_priority <= 1 || used + col.min_width <= available_width {
                used += col.min_width;
                chosen_indices.push(idx);
            } else {
                overflow.push(col.field_key.clone());
            }
        }
        chosen_indices.sort_unstable();
        let visible_columns = chosen_indices
            .into_iter()
            .map(|idx| self.columns[idx].clone())
            .collect();

        ListColumnsLayoutSnapshot {
            is_compact: true,
            show_sticky_header: false,
            available_width,
            min_wide_width: min_wide,
            visible_columns,
            overflow_to_inspector: overflow,
        }
    }

    /// Build default list column preferences tailored to `spec.presentation.fields` (A05).
    pub fn for_spec(spec: &ViewSpec) -> Self {
        Self::default_works_list().normalized_for_spec(spec)
    }

    /// Normalize column preferences against `spec.presentation.fields` (A05):
    /// - When `spec.presentation.fields` is non-empty, ONLY fields declared on the view
    ///   definition are kept, preserving device-local widths and relative ordering for allowed columns.
    /// - When `spec.presentation.fields` is empty, returns `self` unchanged.
    pub fn normalized_for_spec(&self, spec: &ViewSpec) -> Self {
        if spec.presentation.fields.is_empty() {
            return self.clone();
        }

        let allowed_keys: BTreeSet<&str> = spec
            .presentation
            .fields
            .iter()
            .map(|f| f.key.as_str())
            .collect();
        let registry = FieldRegistry::builtin();
        let source_kind = spec.source.kind();

        let mut columns: Vec<ListColumnSpec> = self
            .columns
            .iter()
            .filter(|col| allowed_keys.contains(col.field_key.as_str()))
            .cloned()
            .collect();
        let mut present: BTreeSet<String> =
            columns.iter().map(|col| col.field_key.clone()).collect();

        for (idx, field) in spec.presentation.fields.iter().enumerate() {
            if !present.insert(field.key.clone()) {
                continue;
            }
            let desc = registry.get(source_kind, &field.key);
            let label = match field.key.as_str() {
                "work.title" | "file.title" => "Title".to_owned(),
                "dir.name" => "Name".to_owned(),
                "work.rating100" | "dir.rating100" | "search.rating100" => "Rating".to_owned(),
                "work.mediaCount" => "Items".to_owned(),
                "work.latestImport" => "Imported".to_owned(),
                "work.publishedAt" => "Published".to_owned(),
                "work.contentCreated" => "Created".to_owned(),
                "work.source" | "work.sourceProvider" => "Source".to_owned(),
                "dir.kind" => "Kind".to_owned(),
                "dir.mtime" => "Modified".to_owned(),
                "dir.fileSize" => "Size".to_owned(),
                _ => field.key.clone(),
            };
            let sortable = desc.is_some_and(|d| d.capabilities.sort);
            let (width, min_width, compact_priority) = match field.key.as_str() {
                "work.title" | "file.title" | "dir.name" => (240.0, 160.0, 0),
                "work.rating100" | "dir.rating100" | "search.rating100" => (110.0, 88.0, 1),
                "work.mediaCount" => (90.0, 72.0, 2),
                "dir.kind" => (110.0, 88.0, 2),
                "work.latestImport" | "work.publishedAt" | "work.contentCreated" | "dir.mtime" => {
                    (140.0, 100.0, 3)
                }
                _ => (120.0, 88.0, u8::try_from(4 + idx).unwrap_or(u8::MAX)),
            };
            columns.push(ListColumnSpec {
                field_key: field.key.clone(),
                label,
                width,
                min_width,
                sortable,
                compact_priority,
            });
        }

        Self { columns }
    }

    /// Project the effective List column layout honoring `spec.presentation.fields` (A05).
    pub fn layout_for_spec_and_width(
        &self,
        spec: &ViewSpec,
        available_width: f64,
    ) -> ListColumnsLayoutSnapshot {
        self.normalized_for_spec(spec)
            .layout_for_width(available_width)
    }
}

/// Computed List header/column layout for the current pane width.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListColumnsLayoutSnapshot {
    pub is_compact: bool,
    pub show_sticky_header: bool,
    pub available_width: f64,
    pub min_wide_width: f64,
    pub visible_columns: Vec<ListColumnSpec>,
    pub overflow_to_inspector: Vec<String>,
}

impl ViewSession {
    pub(super) fn switch_layout(
        &mut self,
        layout: &ViewLayout,
        cx: &mut Context<ViewWork, ViewFact>,
    ) {
        // Preserves scope, groups, orders, active directory scope, ancestor columns,
        // selection, and anchor across List / Gallery / Column switches (A02/A07)!
        let supported =
            ViewCapabilities::for_source(self.spec.source.kind(), self.has_random_order())
                .supported_layouts;
        if !supported.contains(layout) {
            return;
        }
        let prev_layout = self.layout;
        if prev_layout != *layout {
            cx.fact(ViewFact::LayoutChanged { layout: *layout });
        }
        self.layout = *layout;
        if self.uses_projected_column() {
            self.revision = self.revision.saturating_add(1);
            return;
        }
        if *layout == ViewLayout::Column {
            if self.column_navigator.is_none() {
                let root_path = if !self.restored_path.is_empty() {
                    self.restored_path.clone()
                } else {
                    match &self.spec.source {
                        trove_core::library::views::ViewSource::Directory { subroot, .. } => {
                            subroot.clone()
                        }
                        _ => Vec::new(),
                    }
                };
                let root_key = self.active_directory_key.clone().or_else(|| {
                    self.directory_mount
                        .as_ref()
                        .map(|m| m.effective_root.clone())
                });
                let mut nav = ColumnNavigator::new(self.spec.name.clone(), root_path, root_key);
                if !self.pages.is_empty()
                    && let Some(root) = nav.columns.first_mut()
                {
                    root.restore_pages_window(
                        self.pages.clone(),
                        self.directory_window_start_index,
                        self.directory_checkpoints.clone(),
                        self.directory_checkpoint_base_index,
                    );
                    root.selection = self.selection.clone();
                    root.anchor = self.anchor.clone();
                }
                self.column_navigator = Some(nav);
            } else if let Some(nav) = &mut self.column_navigator
                && let Some(active) = nav.columns.last_mut()
            {
                if !self.pages.is_empty()
                    && (active.pages.is_empty() || prev_layout != ViewLayout::Column)
                {
                    active.restore_pages_window(
                        self.pages.clone(),
                        self.directory_window_start_index,
                        self.directory_checkpoints.clone(),
                        self.directory_checkpoint_base_index,
                    );
                }
                if self.selection.is_some() {
                    active.selection = self.selection.clone();
                }
                if self.anchor.is_some() {
                    active.anchor = self.anchor.clone();
                }
                if let Some(sel) = active.selection.as_deref()
                    && let Some(row) = active.rows.iter().find(|r| r.row_id == sel)
                    && !row.binding.as_ref().is_some_and(|b| b.is_directory)
                {
                    nav.inspector_file = Some(Box::new(row.clone()));
                }
            }
        } else if prev_layout == ViewLayout::Column
            && let Some(nav) = &self.column_navigator
            && let Some(active) = nav.columns.last()
        {
            // Leaving Column -> List / Gallery: preserve full ancestor chain AND
            // bounded 3-page window checkpoints (`window_start_index`, `prev_cursor`,
            // `has_prev`) so returning to Column or scrolling up NEVER loses evicted pages!
            self.active_directory_key = active.directory_key.clone();
            self.restored_path = active.path.clone();
            self.directory_window_start_index = active.window_start_index;
            self.directory_checkpoints = active.page_checkpoints.clone();
            self.directory_checkpoint_base_index = active.checkpoint_base_index;
            if active.selection.is_some() {
                self.selection = active.selection.clone();
            }
            if active.anchor.is_some() {
                self.anchor = active.anchor.clone();
            }
            if !active.pages.is_empty() {
                self.pages = active.pages.clone();
                if let Some(front) = self.pages.front_mut() {
                    front.has_previous = active.has_prev;
                    front.prev_cursor = active.prev_cursor.clone();
                }
                self.phase = if self.pages.iter().all(|p| p.rows.is_empty()) {
                    ViewPhase::Empty
                } else {
                    ViewPhase::Ready
                };
            } else if !active.rows.is_empty() {
                self.pages.clear();
                self.pages.push_back(ResidentPage {
                    sections: Vec::new(),
                    rows: active.rows.clone(),
                    next_cursor: active.cursor.clone(),
                    prev_cursor: active.prev_cursor.clone(),
                    has_more: active.has_more,
                    has_previous: active.has_prev,
                    verified_definition_version: None,
                });
                self.phase = ViewPhase::Ready;
            } else if active.directory_key.is_some() && self.directory_mount.is_some() {
                let dir = match self.anchor.clone() {
                    Some(anchor) => PageRequestDirection::Relocate { anchor },
                    None => PageRequestDirection::Initial,
                };
                self.dispatch_primary_query(dir, cx);
                return;
            }
        }
        self.revision = self.revision.saturating_add(1);
    }
}
