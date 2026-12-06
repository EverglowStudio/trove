use super::*;
use crate::library::catalog::facts::{DEFAULT_VARIANT_KEY, SOURCE_PROVIDER};
use unicode_normalization::{UnicodeNormalization, is_nfc};

/// Maximum entries materialized in a single code-narrowed slice during `date-type`
/// cold lookup or partial-page collision resolution.
const DATE_SLICE_LIMIT: usize = 4096;

/// Deterministic collision ordering key for `date-type` siblings:
/// `(first_import_ms ASC, artifact_id ASC, variant_key ASC, identity ASC)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct DateCollisionKey {
    pub first_import_ms: i64,
    pub artifact_id: String,
    pub variant_key: String,
    pub identity: String,
}

impl DateCollisionKey {
    pub(super) fn for_entry(entry: &ViewEntry) -> Result<Self, ConnectError> {
        let identity = identity_key(entry)?;
        Ok(Self {
            first_import_ms: entry.mtime_ns.unwrap_or(i64::MAX),
            artifact_id: String::new(),
            variant_key: String::new(),
            identity,
        })
    }

    pub(super) fn for_representation(
        entry: &ViewEntry,
        first_import_ms: Option<i64>,
        artifact_id: String,
        variant_key: Option<String>,
    ) -> Result<Self, ConnectError> {
        Ok(Self {
            first_import_ms: first_import_ms.unwrap_or(i64::MAX),
            artifact_id,
            variant_key: variant_key.unwrap_or_else(|| DEFAULT_VARIANT_KEY.to_owned()),
            identity: identity_key(entry)?,
        })
    }
}

pub(super) struct ExecutedEntry {
    pub entry: ViewEntry,
    pub collision_key: Option<DateCollisionKey>,
    /// True when `entry.name` was percent-escaped by `readable_names` / `file_names`
    /// and should be decoded to literal NFC in `date-type` directories.
    /// False when already rendered as literal NFC (dynamic `date-type` templates,
    /// calendar labels, or fixed branch names).
    pub escaped: bool,
}

impl ExecutedEntry {
    pub(super) fn plain(entry: ViewEntry, escaped: bool) -> Self {
        Self {
            entry,
            collision_key: None,
            escaped,
        }
    }
}

pub(super) fn enabled(plan: &ViewPlan) -> bool {
    plan.definition.identity.id == presets::DATE_TYPE_VIEW
        || node_uses_date_templates(&plan.definition.tree)
}

fn node_uses_date_templates(node: &Node) -> bool {
    match &node.operation {
        Operation::Branch { branches, .. } => branches
            .iter()
            .any(|branch| node_uses_date_templates(&branch.next)),
        Operation::Group {
            key: Grouping::NamedRelation { name, .. },
            next,
            ..
        }
        | Operation::OptionalLevel {
            key: Grouping::NamedRelation { name, .. },
            next,
        } => date_layout::is_date_work_template(name) || node_uses_date_templates(next),
        Operation::Group { next, .. } | Operation::OptionalLevel { next, .. } => {
            node_uses_date_templates(next)
        }
        Operation::Adaptive { flat, split, .. } => {
            node_uses_date_templates(flat) || node_uses_date_templates(split)
        }
        Operation::Representations { name, .. } | Operation::ExpandWork { name, .. } => {
            date_layout::is_date_flat_template(name)
        }
        Operation::Members { name, open } => {
            date_layout::is_date_work_template(name)
                || date_layout::is_date_flat_template(name)
                || matches!(open, MemberOpen::Directory { next } if node_uses_date_templates(next))
        }
        Operation::PreserveSourceTree { .. }
        | Operation::LocationTree { .. }
        | Operation::Occurrences { .. } => false,
    }
}

pub(super) fn normalize(value: &mut String) {
    if !is_nfc(value) {
        *value = value.nfc().collect();
    }
}

fn unescape_to_literal(key: &str) -> String {
    if !key.contains('%') && is_nfc(key) {
        return key.into();
    }
    let decoded = readable_names::unescape(key)
        .unwrap_or_else(|_| key.to_owned())
        .nfc()
        .collect::<String>();
    if decoded.is_empty()
        || matches!(decoded.as_str(), "." | "..")
        || decoded.starts_with(".weft-publish-")
        || decoded.contains(['/', '\0'])
    {
        key.into()
    } else {
        decoded
    }
}

/// Assign clean, deterministic sibling names for a `date-type` directory:
/// - Literal sibling names (e.g. a real `clip (2).jpg`) claim their spelling first.
/// - Colliding siblings are sorted by `(first_import_ms ASC, artifact_id ASC, variant_key ASC, identity ASC)`.
/// - Subsequent siblings take ` (2)` / ` (3)` ... strictly within 255 UTF-8 bytes NFC (zero `__8hex` / `~2`).
pub(super) fn assign_materialized(entries: &mut [ExecutedEntry]) -> Result<(), ConnectError> {
    let mut buckets = BTreeMap::<String, Vec<usize>>::new();
    for (slot, item) in entries.iter_mut().enumerate() {
        if item.escaped {
            item.entry.name = unescape_to_literal(&item.entry.name);
            item.escaped = false;
        } else {
            normalize(&mut item.entry.name);
        }
        buckets
            .entry(item.entry.name.clone())
            .or_default()
            .push(slot);
    }
    let mut occupied = buckets.keys().cloned().collect::<BTreeSet<_>>();
    for (base, slots) in buckets {
        if slots.len() < 2 {
            continue;
        }
        let mut ordered = BTreeMap::new();
        for slot in slots {
            let key = match &entries[slot].collision_key {
                Some(key) => key.clone(),
                None => DateCollisionKey::for_entry(&entries[slot].entry)?,
            };
            if ordered.insert(key, slot).is_some() {
                return Err(plan::invalid("duplicate date directory entry identity"));
            }
        }
        let mut number = 2u32;
        for slot in ordered.into_values().skip(1) {
            let is_dir = matches!(entries[slot].entry.target, ViewTarget::Directory { .. });
            loop {
                let candidate = numbered(&base, number, is_dir)?;
                number = number.checked_add(1).ok_or_else(name_capacity)?;
                if occupied.insert(candidate.clone()) {
                    entries[slot].entry.name = candidate;
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Split an extension only for files with a clean ASCII alphanumeric extension,
/// never splitting `[yy-mm-dd HH.MM]` timestamps or `{code}.{scope}` prefixes
/// on directories or extensionless files.
fn split_date_extension(base: &str, is_dir: bool) -> (&str, &str) {
    if is_dir {
        return (base, "");
    }
    match date_layout::split_ascii_extension(base) {
        Some((stem, _)) => (stem, &base[stem.len()..]),
        None => (base, ""),
    }
}

fn numbered(base: &str, number: u32, is_dir: bool) -> Result<String, ConnectError> {
    let (stem, extension) = split_date_extension(base, is_dir);
    let suffix = format!(" ({number})");
    let budget = 255usize
        .checked_sub(extension.len() + suffix.len())
        .ok_or_else(name_capacity)?;
    Ok(format!(
        "{}{suffix}{extension}",
        &stem[..stem.floor_char_boundary(budget)]
    ))
}

/// Extract `{code}` from `{code}.{scope} ...` when the name starts with a valid
/// provider code prefix followed by `.`.
fn extract_code_prefix(name: &str) -> Option<&str> {
    let (code, _) = name.split_once('.')?;
    if code.is_empty()
        || code.len() > 64
        || !code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
    {
        return None;
    }
    Some(code)
}

fn provider_filter_for_code(
    code: &str,
    providers: &[presets::ProviderViewSpec],
) -> Option<ItemPredicate> {
    let mut predicates = Vec::new();
    let mut seen = BTreeSet::new();
    if code == "lc" && seen.insert("local") {
        predicates.push(presets::property(SOURCE_PROVIDER, "local"));
    }
    for spec in providers {
        if names::date_code_for_provider(Some(&spec.id), providers) == code
            && seen.insert(spec.id.as_str())
        {
            predicates.push(presets::property(SOURCE_PROVIDER, &spec.id));
        }
    }
    if code == "unknown-source" {
        predicates.push(ItemPredicate::PropertyState {
            property: SOURCE_PROVIDER.into(),
            state: crate::library::ItemPropertyState::Missing,
        });
    } else if seen.insert(code) {
        predicates.push(presets::property(SOURCE_PROVIDER, code));
    }
    if predicates.is_empty() {
        None
    } else {
        Some(plan::predicate_or(predicates))
    }
}

fn has_creator_group_arm(node: &Node) -> bool {
    match &node.operation {
        Operation::Branch {
            branches,
            directories: false,
        } => branches.iter().any(|b| has_creator_group_arm(&b.next)),
        Operation::Group {
            key: Grouping::Relation { .. },
            ..
        }
        | Operation::OptionalLevel {
            key: Grouping::Relation { .. },
            ..
        } => true,
        _ => false,
    }
}

fn is_dynamic_date_node(node: &Node) -> bool {
    match &node.operation {
        Operation::Branch {
            branches,
            directories: false,
        } => branches.iter().any(|b| is_dynamic_date_node(&b.next)),
        Operation::Group {
            key: Grouping::NamedRelation { name, .. },
            ..
        } => date_layout::is_date_work_template(name),
        Operation::Representations { name, .. } | Operation::ExpandWork { name, .. } => {
            date_layout::is_date_flat_template(name)
        }
        Operation::Adaptive { flat, split, .. } => {
            is_dynamic_date_node(flat) || is_dynamic_date_node(split)
        }
        _ => false,
    }
}

impl<R: ViewRead> Views<'_, R> {
    /// Materialize a code-narrowed (or directory-scoped) slice of a `date-type`
    /// directory and run `assign_materialized` so partial `page` and cold `lookup`
    /// produce 100% byte-identical names to `materialize_directory`.
    pub(super) async fn date_resolved_slice(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        code_prefix: Option<&str>,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan,
            directory,
            node,
        } = context;
        let mut slice_selection = selection.clone();
        if let Some(code) = code_prefix
            && !has_creator_group_arm(node)
            && let Some(filter) = provider_filter_for_code(code, &plan.definition.providers)
        {
            slice_selection.narrow_units(filter);
        }
        let mut entries = Vec::new();
        let mut after = String::new();
        loop {
            let (page, through, has_more) = self
                .execute_entries(
                    plan,
                    directory,
                    node,
                    slice_selection.clone(),
                    after.clone(),
                    128,
                )
                .await?;
            if entries.len() + page.len() > DATE_SLICE_LIMIT {
                return Err(name_capacity());
            }
            entries.extend(page);
            if !has_more {
                break;
            }
            if through.is_empty() || through == after {
                return Err(plan::invalid("date slice cursor did not advance"));
            }
            after = through;
        }
        assign_materialized(&mut entries)?;
        Ok(entries.into_iter().map(|item| item.entry).collect())
    }

    pub(super) async fn date_page_resolve(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        executed: &mut [ExecutedEntry],
        complete: bool,
    ) -> Result<(), ConnectError> {
        if complete {
            return assign_materialized(executed);
        }
        // Group entries by `{code}` prefix so each provider slice is materialized
        // at most once per partial page.
        let mut by_code = BTreeMap::<Option<String>, Vec<usize>>::new();
        for (slot, item) in executed.iter().enumerate() {
            let literal = if item.escaped {
                unescape_to_literal(&item.entry.name)
            } else {
                item.entry.name.nfc().collect()
            };
            let code = if is_dynamic_date_node(context.node) && !has_creator_group_arm(context.node)
            {
                extract_code_prefix(&literal).map(str::to_owned)
            } else {
                None
            };
            by_code.entry(code).or_default().push(slot);
        }
        for (code, slots) in by_code {
            let resolved =
                Box::pin(self.date_resolved_slice(context, selection, code.as_deref())).await?;
            let by_id: BTreeMap<String, String> = resolved
                .into_iter()
                .map(|entry| Ok((identity_key(&entry)?, entry.name)))
                .collect::<Result<_, ConnectError>>()?;
            for slot in slots {
                let id = identity_key(&executed[slot].entry)?;
                executed[slot].entry.name = by_id.get(&id).cloned().ok_or_else(plan::stale)?;
                executed[slot].escaped = false;
            }
        }
        Ok(())
    }

    pub(super) async fn date_lookup(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        name: &str,
    ) -> Result<Option<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan: _,
            directory,
            node,
        } = context;
        // Calendar days and fixed top-level branches (`video`, `other`) keep
        // O(1) / indexed lookup directly.
        match &node.operation {
            Operation::Group {
                key: Grouping::Calendar { granularity },
                next,
                ..
            } => {
                let Ok(key) = parse_calendar(name, *granularity) else {
                    return Ok(None);
                };
                if read::calendar_name(key) != name {
                    return Ok(None);
                }
                let mut narrowed = selection.clone();
                narrow(
                    &mut narrowed,
                    &Grouping::Calendar {
                        granularity: *granularity,
                    },
                    &GroupValue::Date { key },
                )?;
                if self.reader.count(narrowed, 1).await?.value == 0 {
                    return Ok(None);
                }
                return Ok(Some(directory_entry_with_mtime(
                    plan::child_key(directory, node, GroupValue::Date { key }, next),
                    name.to_owned(),
                    date_layout::calendar_mtime_ns(key),
                )));
            }
            Operation::Branch {
                branches,
                directories: true,
            } => {
                let inherited_mtime = inherited_calendar_mtime(directory);
                for branch in branches {
                    if branch.label == name {
                        return Ok(Some(directory_entry_with_mtime(
                            plan::child_key(
                                directory,
                                node,
                                GroupValue::Branch {
                                    id: branch.id.clone(),
                                },
                                &branch.next,
                            ),
                            branch.label.clone(),
                            inherited_mtime,
                        )));
                    }
                }
                return Ok(None);
            }
            _ => {}
        }
        let code = if is_dynamic_date_node(node) && !has_creator_group_arm(node) {
            extract_code_prefix(name)
        } else {
            None
        };
        let slice = Box::pin(self.date_resolved_slice(context, selection, code)).await?;
        Ok(slice.into_iter().find(|entry| entry.name == name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file_entry(
        id: &str,
        name: &str,
        first_import_ms: i64,
        artifact: &str,
        variant: &str,
        escaped: bool,
    ) -> ExecutedEntry {
        let item = crate::library::ItemSummary {
            id: id.into(),
            kind: crate::library::ItemContentKind::File,
            types: Vec::new(),
            title: name.into(),
            file: None,
            alive: true,
        };
        let entry = ViewEntry {
            identity: EntryIdentity::Representation {
                work: "work-1".into(),
                artifact: artifact.into(),
                binding: id.into(),
                file: id.into(),
                alias: None,
            },
            name: name.into(),
            target: ViewTarget::File { item },
            field_used: None,
            date_family: None,
            mtime_ns: None,
        };
        let key = DateCollisionKey::for_representation(
            &entry,
            Some(first_import_ms),
            artifact.into(),
            Some(variant.into()),
        )
        .unwrap();
        ExecutedEntry {
            entry,
            collision_key: Some(key),
            escaped,
        }
    }

    #[test]
    fn reserves_literal_parenthesized_name_and_orders_by_import_artifact_variant() {
        let mut entries = [
            file_entry(
                "b-late",
                "lc.org [26-03-14 12.00] clip.jpg",
                2000,
                "art-1",
                "original",
                false,
            ),
            file_entry(
                "b-early-resized",
                "lc.org [26-03-14 12.00] clip.jpg",
                1000,
                "art-1",
                "resized",
                false,
            ),
            file_entry(
                "b-early-orig",
                "lc.org [26-03-14 12.00] clip.jpg",
                1000,
                "art-1",
                "original",
                false,
            ),
            file_entry(
                "b-literal",
                "lc.org [26-03-14 12.00] clip (2).jpg",
                3000,
                "art-9",
                "original",
                false,
            ),
        ];
        assign_materialized(&mut entries).unwrap();
        let names: Vec<_> = entries.into_iter().map(|e| e.entry.name).collect();
        // Order: (1000, art-1, original) -> base; (1000, art-1, resized) -> skips (2) -> (3);
        // (2000, art-1, original) -> (4); literal (2) stays intact!
        assert_eq!(
            names,
            [
                "lc.org [26-03-14 12.00] clip (4).jpg",
                "lc.org [26-03-14 12.00] clip (3).jpg",
                "lc.org [26-03-14 12.00] clip.jpg",
                "lc.org [26-03-14 12.00] clip (2).jpg",
            ]
        );
    }

    #[test]
    fn directory_collisions_never_split_on_timestamp_or_code_dots() {
        let make_dir = |id: &str, mtime: i64| {
            let key = DirectoryKey {
                library: crate::library::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "w".into(),
                },
                view: "trove:date_type".into(),
                node: "n".into(),
                groups: vec![GroupBinding {
                    node: "g".into(),
                    value: GroupValue::Item { id: id.into() },
                }],
            };
            ExecutedEntry::plain(
                directory_entry_with_mtime(
                    key,
                    "px.artist [26-03-14 12.30] title".into(),
                    Some(mtime),
                ),
                false,
            )
        };
        let mut entries = [make_dir("w2", 200), make_dir("w1", 100)];
        assign_materialized(&mut entries).unwrap();
        assert_eq!(entries[1].entry.name, "px.artist [26-03-14 12.30] title");
        assert_eq!(
            entries[0].entry.name,
            "px.artist [26-03-14 12.30] title (2)"
        );
    }
}
