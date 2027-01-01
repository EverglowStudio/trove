use super::*;
use crate::library::catalog::facts::{DEFAULT_VARIANT_KEY, SOURCE_PROVIDER};
use unicode_normalization::{UnicodeNormalization, is_nfc};

/// Safety cap on identical colliding siblings sharing the exact same rendered
/// base name inside one directory (unrelated siblings stream unboundedly).
/// Aligned with `materialize::DEFAULT_MATERIALIZE_MAX_ENTRIES` so `page`,
/// `lookup`, and `materialize_directory_bounded` enforce the same ceiling.
pub(super) const MAX_IDENTICAL_BASE_COLLISIONS: usize =
    materialize::DEFAULT_MATERIALIZE_MAX_ENTRIES as usize;

/// Upper bound on raw lookup input bytes accepted before NFC normalization.
/// Any valid 255-byte NFC string expands to at most 3x (765 bytes) in NFD, so
/// 1024 bytes safely guards against unbounded allocations while permitting all
/// decomposed lookups whose NFC form fits within 255 bytes.
pub(super) const MAX_RAW_LOOKUP_COMPONENT_BYTES: usize = 1024;

/// Deterministic collision ordering key for `date-type` siblings:
/// `(timestamp_ns ASC, artifact_id ASC, variant_key ASC, identity ASC)`.
///
/// Unifies regular items (`entry.mtime_ns` in nanoseconds) and representations
/// (`first_import_ms * 1_000_000` in nanoseconds) onto a single lossless
/// nanosecond timeline so mixed directories compare chronologically.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(super) struct DateCollisionKey {
    pub timestamp_ns: i128,
    pub artifact_id: String,
    pub variant_key: String,
    pub identity: String,
}

impl DateCollisionKey {
    pub(super) fn for_entry(entry: &ViewEntry) -> Result<Self, ConnectError> {
        let identity = identity_key(entry)?;
        Ok(Self {
            timestamp_ns: entry.mtime_ns.map(i128::from).unwrap_or(i128::MAX),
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
        let timestamp_ns = first_import_ms
            .map(|ms| i128::from(ms) * 1_000_000)
            .or_else(|| entry.mtime_ns.map(i128::from))
            .unwrap_or(i128::MAX);
        Ok(Self {
            timestamp_ns,
            artifact_id,
            variant_key: variant_key.unwrap_or_else(|| DEFAULT_VARIANT_KEY.to_owned()),
            identity: identity_key(entry)?,
        })
    }
}

#[derive(Clone)]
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

    pub(super) fn normalize_literal(&mut self) {
        if self.escaped {
            let is_dir = matches!(self.entry.target, ViewTarget::Directory { .. });
            self.entry.name = unescape_to_literal(&self.entry.name, is_dir);
            self.escaped = false;
        } else {
            normalize(&mut self.entry.name);
        }
    }
}

pub(super) fn is_date_type(plan: &ViewPlan) -> bool {
    plan.definition.identity.id == presets::DATE_TYPE_VIEW
        || node_uses_date_templates(&plan.definition.tree)
}

/// Enable clean NFC human-readable naming for every user-facing derived view
/// (`date-type`, `native`, `imported-file`, `rated`, and custom views),
/// keeping only pure hex `FileHash` views (such as `_objects`) on the lossless
/// hash lookup path.
pub(super) fn clean_nfc_enabled(plan: &ViewPlan) -> bool {
    plan.definition.uses_clean_names()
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
        Operation::Group { next, .. }
        | Operation::OptionalLevel { next, .. }
        | Operation::ClusterBuckets { next, .. } => node_uses_date_templates(next),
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
        | Operation::Occurrences { .. }
        | Operation::ClusterMembers { .. } => false,
    }
}

pub(super) fn normalize(value: &mut String) {
    if !is_nfc(value) {
        *value = value.nfc().collect();
    }
}

/// Validate and (for clean-NFC modes) normalize a lookup path component before
/// enforcing the 255-byte UTF-8 filename limit. Shared by stateless
/// `Views::lookup` and indexed `MaterializedDirectory::lookup_name` so both
/// validate and match decomposed inputs identically.
pub(super) fn normalize_lookup_component<'a>(
    name: &'a str,
    clean_nfc: bool,
) -> Result<std::borrow::Cow<'a, str>, ConnectError> {
    if name.is_empty() || name.contains(['/', '\0']) {
        return Err(plan::invalid("invalid lookup component"));
    }
    if clean_nfc {
        if name.len() > MAX_RAW_LOOKUP_COMPONENT_BYTES {
            return Err(plan::invalid("invalid lookup component"));
        }
        let normalized = date_layout::normalized_component(name);
        if normalized.is_empty() || normalized.len() > 255 || normalized.contains(['/', '\0']) {
            return Err(plan::invalid("invalid lookup component"));
        }
        Ok(normalized)
    } else {
        if name.len() > 255 {
            return Err(plan::invalid("invalid lookup component"));
        }
        Ok(std::borrow::Cow::Borrowed(name))
    }
}

fn unescape_to_literal(key: &str, is_dir: bool) -> String {
    let decoded = if key.contains('%') {
        readable_names::unescape(key).unwrap_or_else(|_| key.to_owned())
    } else {
        key.to_owned()
    };
    let cleaned = if is_dir {
        date_layout::clean_directory_component(&decoded)
    } else {
        date_layout::clean_file_component(&decoded)
    };
    cleaned.unwrap_or_else(|_| {
        if is_dir {
            "untitled".into()
        } else {
            "unknown-file".into()
        }
    })
}

/// Assign clean, deterministic sibling names for a clean-NFC directory:
/// - Literal sibling names (e.g. a real `clip (2).jpg`) claim their spelling first.
/// - Colliding siblings are sorted by `(timestamp_ns ASC, artifact_id ASC, variant_key ASC, identity ASC)`.
/// - Subsequent siblings take ` (2)` / ` (3)` ... within 255 UTF-8 bytes in NFC and NFD.
pub(super) fn assign_materialized(entries: &mut [ExecutedEntry]) -> Result<(), ConnectError> {
    let mut buckets = BTreeMap::<String, Vec<usize>>::new();
    for (slot, item) in entries.iter_mut().enumerate() {
        item.normalize_literal();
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
pub(super) fn split_date_extension(base: &str, is_dir: bool) -> (&str, &str) {
    if is_dir {
        return (base, "");
    }
    match date_layout::split_ascii_extension(base) {
        Some((stem, _)) => (stem, &base[stem.len()..]),
        None => (base, ""),
    }
}

/// Append a collision disambiguation suffix ` (N)` before the file extension
/// while keeping both NFC and NFD UTF-8 components strictly within
/// `DATE_FINAL_NAME_BUDGET_BYTES` (255 bytes). Bases within the 245-byte
/// `DATE_LEAF_BUDGET_BYTES` preserve their full stem for suffixes up to 10 bytes
/// (` (2)` -> 249B through ` (9999999)` -> 255B); longer suffixes trim the stem
/// on a UTF-8 scalar boundary and guarantee a non-empty NFC result <= 255 bytes.
pub(super) fn numbered(base: &str, number: u32, is_dir: bool) -> Result<String, ConnectError> {
    let base = date_layout::normalized_component(base);
    let (stem, extension) = split_date_extension(&base, is_dir);
    let prefix = numbered_stem(stem, extension, number);
    if prefix.is_empty() {
        return Err(name_capacity());
    }
    Ok(format!("{prefix} ({number}){extension}"))
}

fn numbered_stem<'a>(stem: &'a str, extension: &str, number: u32) -> &'a str {
    let suffix_bytes = " (0)".len() + number.ilog10() as usize;
    let budget = date_layout::DATE_FINAL_NAME_BUDGET_BYTES - extension.len() - suffix_bytes;
    date_layout::component_prefix(stem, budget)
}

/// Extract `{code}` from `{code}.{scope} ...` when the prefix unambiguously
/// identifies a provider code. Matches the longest configured code first and
/// refuses to split blindly at the first `.` when multiple dots make the code
/// vs scope boundary ambiguous (e.g. unregistered dotted provider IDs).
fn extract_code_prefix<'a>(
    name: &'a str,
    providers: &[presets::ProviderViewSpec],
) -> Option<&'a str> {
    let head = name.split([' ', '[']).next().unwrap_or(name);
    let mut best_known: Option<usize> = None;
    for candidate in ["lc", "unknown-source"].into_iter().chain(
        providers
            .iter()
            .map(|spec| names::date_code_for_provider(Some(&spec.id), providers)),
    ) {
        if !candidate.is_empty()
            && head.starts_with(candidate)
            && head.as_bytes().get(candidate.len()) == Some(&b'.')
            && best_known.is_none_or(|len| candidate.len() > len)
        {
            best_known = Some(candidate.len());
        }
    }
    if let Some(len) = best_known {
        let rest = &head[len + 1..];
        if !rest.contains('.') {
            return Some(&name[..len]);
        }
        // Additional dots in `head` could belong to an unregistered dotted
        // provider sharing this prefix; avoid over-narrowing.
        return None;
    }
    let (code, rest) = head.split_once('.')?;
    if rest.contains('.')
        || code.is_empty()
        || code.len() > 64
        || !code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
    {
        return None;
    }
    Some(&name[..code.len()])
}

/// If `name` carries a canonical collision ordinal ` (N)` (`N >= 2`) immediately
/// before its extension, return `(stem_prefix, extension, N)`.
pub(super) fn strip_collision_ordinal(name: &str, is_dir: bool) -> Option<(&str, &str, u32)> {
    let (stem, extension) = split_date_extension(name, is_dir);
    let inner = stem.strip_suffix(')')?;
    let (prefix, digits) = inner.rsplit_once(" (")?;
    if prefix.is_empty()
        || digits.is_empty()
        || digits.starts_with('0')
        || !digits.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let number: u32 = digits.parse().ok()?;
    (number >= 2).then_some((prefix, extension, number))
}

pub(super) fn normalized_literal(item: &ExecutedEntry) -> String {
    let is_dir = matches!(item.entry.target, ViewTarget::Directory { .. });
    if item.escaped {
        unescape_to_literal(&item.entry.name, is_dir)
    } else {
        date_layout::normalized_component(&item.entry.name).into_owned()
    }
}

fn matches_numbered_stem(stem: &str, (prefix, ext, number): (&str, &str, u32)) -> bool {
    stem == prefix || (stem.starts_with(prefix) && numbered_stem(stem, ext, number) == prefix)
}

fn candidate_matches_base_prefix(literal: &str, is_dir: bool, target: (&str, &str, u32)) -> bool {
    let (stem, ext) = split_date_extension(literal, is_dir);
    ext == target.1 && matches_numbered_stem(stem, target)
}

fn ordinal_parts_may_share_base(a: (&str, &str, u32), b: (&str, &str, u32)) -> bool {
    if a.1 == b.1 {
        return matches_numbered_stem(a.0, b) || matches_numbered_stem(b.0, a);
    }
    // Cross-mode match: a directory and a file sharing `"foo.mp4"` produce
    // `"foo.mp4 (N)"` and `"foo (N).mp4"` from the same base bucket.
    let a_full = format!("{}{}", a.0, a.1);
    let b_full = format!("{}{}", b.0, b.1);
    a_full == b_full || matches_numbered_stem(&b_full, a) || matches_numbered_stem(&a_full, b)
}

enum ResolveTargets<'a> {
    PageBases(&'a BTreeSet<String>),
    LookupName(&'a str),
}

impl ResolveTargets<'_> {
    fn wants_bucket(&self, literal: &str, _is_dir: bool) -> bool {
        match self {
            Self::PageBases(bases) => bases.contains(literal),
            Self::LookupName(name) => {
                if literal == *name {
                    return true;
                }
                for mode_dir in [false, true] {
                    if let Some(target) = strip_collision_ordinal(name, mode_dir)
                        && candidate_matches_base_prefix(literal, mode_dir, target)
                    {
                        return true;
                    }
                }
                false
            }
        }
    }

    fn reserves_slot(&self, literal: &str, _is_dir: bool) -> bool {
        for lit_dir in [false, true] {
            let Some(target) = strip_collision_ordinal(literal, lit_dir) else {
                continue;
            };
            let matched = match self {
                Self::PageBases(bases) => bases
                    .iter()
                    .any(|base| candidate_matches_base_prefix(base, lit_dir, target)),
                Self::LookupName(name) => {
                    candidate_matches_base_prefix(name, lit_dir, target)
                        || [false, true].into_iter().any(|name_dir| {
                            strip_collision_ordinal(name, name_dir)
                                .is_some_and(|lookup| ordinal_parts_may_share_base(target, lookup))
                        })
                }
            };
            if matched {
                return true;
            }
        }
        false
    }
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

// Prefixed video leaves cannot collide with the preset's fixed folder.
// Opening it or paging past it should not scan every video on a wide day.
fn fixed_date_other(context: DirectoryRead<'_>, name: &str) -> Option<DirectoryKey> {
    if name == "other"
        && context.directory.groups.len() == 1
        && context.plan.has_partitioned_import_days(&context.plan.root)
    {
        date_other_key(context.directory, context.node)
    } else {
        None
    }
}

impl<R: ViewRead> Views<'_, R> {
    /// Stream a code-narrowed (or directory-scoped) slice of a `date-type`
    /// directory and resolve only the targeted collision buckets so arbitrarily
    /// wide days (> 4,096 entries) resolve in bounded memory with names 100%
    /// byte-identical to `assign_materialized`.
    async fn date_resolve_targets(
        &self,
        context: DirectoryRead<'_>,
        selection: &Selection,
        code_prefix: Option<&str>,
        targets: ResolveTargets<'_>,
        times: EntryTimes,
    ) -> Result<Vec<ViewEntry>, ConnectError> {
        let DirectoryRead { plan, node, .. } = context;
        let mut slice_selection = selection.clone();
        if let Some(code) = code_prefix
            && !has_creator_group_arm(node)
            && let Some(filter) = provider_filter_for_code(code, &plan.definition.providers)
        {
            slice_selection.narrow_units(filter);
        }
        let mut buckets = BTreeMap::<String, Vec<ExecutedEntry>>::new();
        let mut occupied = BTreeSet::<String>::new();
        let mut after = String::new();
        loop {
            let (page, through, has_more) = self
                .execute_entries(context, slice_selection.clone(), after.clone(), 128, times)
                .await?;
            for mut item in page {
                let literal = normalized_literal(&item);
                let is_dir = matches!(item.entry.target, ViewTarget::Directory { .. });
                if targets.reserves_slot(&literal, is_dir) {
                    occupied.insert(literal.clone());
                }
                if targets.wants_bucket(&literal, is_dir) {
                    item.entry.name = literal.clone();
                    item.escaped = false;
                    occupied.insert(literal.clone());
                    let bucket = buckets.entry(literal).or_default();
                    if bucket.len() >= MAX_IDENTICAL_BASE_COLLISIONS {
                        return Err(name_capacity());
                    }
                    bucket.push(item);
                }
            }
            if !has_more {
                break;
            }
            if through.is_empty() || through == after {
                return Err(plan::invalid("date slice cursor did not advance"));
            }
            after = through;
        }
        let mut resolved = Vec::new();
        for (base, mut items) in buckets {
            if items.len() < 2 {
                resolved.extend(items.into_iter().map(|item| item.entry));
                continue;
            }
            let mut ordered = BTreeMap::new();
            for (slot, item) in items.iter().enumerate() {
                let key = match &item.collision_key {
                    Some(key) => key.clone(),
                    None => DateCollisionKey::for_entry(&item.entry)?,
                };
                if ordered.insert(key, slot).is_some() {
                    return Err(plan::invalid("duplicate date directory entry identity"));
                }
            }
            let mut number = 2u32;
            for slot in ordered.into_values().skip(1) {
                let is_dir = matches!(items[slot].entry.target, ViewTarget::Directory { .. });
                loop {
                    let candidate = numbered(&base, number, is_dir)?;
                    number = number.checked_add(1).ok_or_else(name_capacity)?;
                    if occupied.insert(candidate.clone()) {
                        items[slot].entry.name = candidate;
                        break;
                    }
                }
            }
            resolved.extend(items.into_iter().map(|item| item.entry));
        }
        Ok(resolved)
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
        // Group entries by `{code}` prefix so each provider slice is streamed
        // at most once per partial page.
        let mut by_code = BTreeMap::<Option<String>, (Vec<usize>, BTreeSet<String>)>::new();
        for (slot, item) in executed.iter().enumerate() {
            let literal = normalized_literal(item);
            if fixed_date_other(context, &literal).is_some() {
                continue;
            }
            let code = if is_dynamic_date_node(context.node) && !has_creator_group_arm(context.node)
            {
                extract_code_prefix(&literal, &context.plan.definition.providers).map(str::to_owned)
            } else {
                None
            };
            let entry = by_code.entry(code).or_default();
            entry.0.push(slot);
            entry.1.insert(literal);
        }
        for (code, (slots, bases)) in by_code {
            let resolved = Box::pin(self.date_resolve_targets(
                context,
                selection,
                code.as_deref(),
                ResolveTargets::PageBases(&bases),
                EntryTimes::Required,
            ))
            .await?;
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
        times: EntryTimes,
    ) -> Result<Option<ViewEntry>, ConnectError> {
        let DirectoryRead {
            plan: _,
            directory,
            node,
        } = context;
        if let Some(key) = fixed_date_other(context, name) {
            return Ok(Some(directory_entry_with_mtime(
                key,
                name.to_owned(),
                inherited_calendar_mtime(directory),
            )));
        }
        // Calendar groups and fixed directory branches support direct lookup.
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
            Operation::ClusterBuckets {
                key_path,
                bucket_size,
                next,
            } => {
                let Some((start, end)) = plan::parse_cluster_bucket_range(name, *bucket_size)
                else {
                    return Ok(None);
                };
                if !Box::pin(self.cluster_bucket_exists(selection, key_path, start, end)).await? {
                    return Ok(None);
                }
                return Ok(Some(directory_entry_with_mtime(
                    plan::child_key(
                        directory,
                        node,
                        GroupValue::Scalar {
                            value: crate::library::ItemScalar::String(name.to_owned()),
                        },
                        next,
                    ),
                    name.to_owned(),
                    inherited_calendar_mtime(directory),
                )));
            }
            Operation::Branch {
                branches,
                directories: true,
            } => {
                let inherited_mtime = inherited_calendar_mtime(directory);
                let mut entries = Vec::new();
                for (index, branch) in branches.iter().enumerate() {
                    if !Box::pin(self.branch_directory_visible(selection, branches, index)).await? {
                        continue;
                    }
                    entries.push(ExecutedEntry::plain(
                        directory_entry_with_mtime(
                            plan::child_key(
                                directory,
                                node,
                                GroupValue::Branch {
                                    id: branch.id.clone(),
                                },
                                &branch.next,
                            ),
                            date_layout::clean_directory_component(&branch.label)?,
                            inherited_mtime,
                        ),
                        false,
                    ));
                }
                assign_materialized(&mut entries)?;
                return Ok(entries
                    .into_iter()
                    .map(|item| item.entry)
                    .find(|entry| entry.name == name));
            }
            _ => {}
        }
        let code = if is_dynamic_date_node(node) && !has_creator_group_arm(node) {
            extract_code_prefix(name, &context.plan.definition.providers)
        } else {
            None
        };
        let slice = Box::pin(self.date_resolve_targets(
            context,
            selection,
            code,
            ResolveTargets::LookupName(name),
            times,
        ))
        .await?;
        Ok(slice.into_iter().find(|entry| entry.name == name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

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

    #[test]
    fn extract_code_prefix_handles_dotted_configured_and_unregistered_providers() {
        let make_spec = |id: &str, label: &str, short_code: &str| presets::ProviderViewSpec {
            id: id.into(),
            label: label.into(),
            short_code: Some(short_code.into()),
            layout: presets::NativeViewLayout::CreatorWorks,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_source_label: None,
            date_creator_split_at: None,
        };
        let providers = vec![
            make_spec("org.feed", "Org Feed", "org.feed"),
            make_spec("short", "Short", "sh"),
        ];
        // Simple configured code narrows cleanly.
        assert_eq!(
            extract_code_prefix("sh.alice [26-03-14 12.00] clip.mp4", &providers),
            Some("sh")
        );
        // Dotted configured code matches longest configured code instead of truncating at first dot.
        assert_eq!(
            extract_code_prefix("org.feed.alice [26-03-14 12.00] clip.mp4", &providers),
            Some("org.feed")
        );
        // Unregistered dotted provider (multiple dots with no configured code match) refuses to over-narrow.
        assert_eq!(
            extract_code_prefix(
                "fixture.provider.alice [26-03-14 12.00] clip.mp4",
                &providers
            ),
            None
        );
        // Built-in local code still narrows cleanly.
        assert_eq!(
            extract_code_prefix("lc.album [26-03-14 12.00] clip.mp4", &providers),
            Some("lc")
        );
    }

    fn listing_stub(total: usize) -> impl ViewRead {
        listing_with_groups(total, vec!["remote".into()], None)
    }

    fn listing_with_groups(
        total: usize,
        groups: Vec<String>,
        time_reads: Option<&Cell<usize>>,
    ) -> impl ViewRead {
        use crate::library::ItemQueryOrder;
        use weft_core::items::{DateCount, DateMember, DateMemberPage, ItemReadVersion};

        struct ListingStub<'a> {
            total: usize,
            groups: Vec<String>,
            time_reads: Option<&'a Cell<usize>>,
        }

        impl ViewRead for ListingStub<'_> {
            async fn occurrences(
                &self,
                _: Selection,
                _: Vec<ItemQueryOrder>,
                _: Option<FileNamePredicate>,
                _: String,
                _: u32,
            ) -> Result<OccurrencePage, ConnectError> {
                unimplemented!()
            }
            async fn state(&self) -> Result<ViewReadState, ConnectError> {
                Ok(ViewReadState {
                    space: crate::library::ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: "large-day".into(),
                    },
                    version: ItemReadVersion {
                        epoch: "epoch-1".into(),
                        change_head: 1,
                    },
                })
            }
            async fn groups(
                &self,
                _: Selection,
                _: Grouping,
                _: Option<DateGroupKey>,
                _: crate::library::ItemSortDirection,
                after: String,
                limit: u32,
            ) -> Result<GroupPage, ConnectError> {
                let start = if after.is_empty() {
                    0
                } else {
                    after.parse::<usize>().unwrap()
                };
                let end = (start + limit as usize).min(self.groups.len());
                Ok(GroupPage {
                    entries: self.groups[start..end]
                        .iter()
                        .map(|title| GroupRow {
                            key: GroupValue::Scalar {
                                value: crate::library::ItemScalar::String(title.clone()),
                            },
                            title: title.clone(),
                        })
                        .collect(),
                    through: end.to_string(),
                    has_more: end < self.groups.len(),
                })
            }
            async fn group_latest_mtimes(
                &self,
                _: &Selection,
                _: &Grouping,
                values: &[GroupValue],
            ) -> Result<BTreeMap<String, i64>, ConnectError> {
                let reads = self
                    .time_reads
                    .expect("unexpected semantic group time query");
                reads.set(reads.get() + values.len());
                // Reverse input order so a collision must use time, not listing order.
                Ok(values
                    .iter()
                    .rev()
                    .enumerate()
                    .map(|(i, key)| (serde_json::to_string(key).unwrap(), i as i64 + 1))
                    .collect())
            }
            async fn members(
                &self,
                _: Selection,
                _: Vec<ItemQueryOrder>,
                after: String,
                limit: u32,
            ) -> Result<DateMemberPage, ConnectError> {
                let start: usize = if after.is_empty() {
                    0
                } else {
                    after.parse().unwrap()
                };
                let end = (start + limit as usize).min(self.total);
                let entries = (start..end)
                    .map(|idx| {
                        // Entries 4400, 4401, 4402 collide on the same base title; 4403 reserves " (2)".
                        let title = match idx {
                            4400..=4402 => "Repeated Title".to_owned(),
                            4403 => "Repeated Title (2)".to_owned(),
                            _ => format!("Unique Entry {idx:05}"),
                        };
                        DateMember {
                            item: crate::library::ItemSummary {
                                id: format!("00000000-0000-4000-8000-{idx:012}"),
                                kind: crate::library::ItemContentKind::Metadata,
                                types: vec![crate::library::catalog::WORK_TYPE.into()],
                                title,
                                file: None,
                                alive: true,
                            },
                            field_used: None,
                            family: None,
                        }
                    })
                    .collect();
                let has_more = end < self.total;
                Ok(DateMemberPage {
                    entries,
                    through: if has_more {
                        end.to_string()
                    } else {
                        String::new()
                    },
                    has_more,
                })
            }
            async fn count(&self, _: Selection, _: u32) -> Result<DateCount, ConnectError> {
                unimplemented!()
            }
            async fn properties(
                &self,
                owners: Vec<PropertyOwner>,
                _: &ViewGeneration,
            ) -> Result<Vec<PropertyRow>, ConnectError> {
                Ok(owners
                    .into_iter()
                    .map(|owner| {
                        let PropertyOwner::Item { ref id } = owner else {
                            unreachable!()
                        };
                        let idx: i64 = id.rsplit('-').next().unwrap().parse().unwrap();
                        let mut props = crate::library::ItemProperties::new();
                        props.insert(SOURCE_PROVIDER.into(), serde_json::json!("local"));
                        props.insert(
                            crate::library::catalog::facts::TimeField::FirstImport
                                .property()
                                .into(),
                            serde_json::json!(1_700_000_000_000_i64 + idx),
                        );
                        PropertyRow {
                            owner,
                            properties: props,
                        }
                    })
                    .collect())
            }
            async fn creator_names(
                &self,
                _: &Selection,
                owners: &[(String, String)],
            ) -> Result<BTreeMap<String, Option<String>>, ConnectError> {
                Ok(owners
                    .iter()
                    .map(|(id, _)| (id.clone(), Some("alice".into())))
                    .collect())
            }
            async fn representations(
                &self,
                _: Selection,
                _: RepresentationPolicy,
                _: Option<FileNamePredicate>,
                _: String,
                _: u32,
            ) -> Result<RepresentationPage, ConnectError> {
                unimplemented!()
            }
            async fn bindings(
                &self,
                _: Selection,
                _: BindingPolicy,
                _: Option<FileNamePredicate>,
                _: String,
                _: u32,
            ) -> Result<RepresentationPage, ConnectError> {
                unimplemented!()
            }
            async fn source_tree(
                &self,
                _: Selection,
                _: SourceTree,
                _: Option<SourceTreePosition>,
                _: Option<SourceTreeIdentity>,
                _: String,
                _: u32,
            ) -> Result<SourceTreePage, ConnectError> {
                unimplemented!()
            }
            async fn group_name_candidates(
                &self,
                _: Selection,
                _: Grouping,
                _: String,
            ) -> Result<Vec<GroupRow>, ConnectError> {
                unimplemented!()
            }
            async fn namespace_name_candidates(
                &self,
                _: Selection,
                _: SourceTree,
                _: String,
            ) -> Result<Vec<SourceTreeRow>, ConnectError> {
                unimplemented!()
            }
        }

        ListingStub {
            total,
            groups,
            time_reads,
        }
    }

    async fn saved_native<R: ViewRead>(reader: &R) -> (Views<'_, R>, ViewPlan) {
        let definition = presets::native();
        let views = Views::new(
            reader,
            presets::registry().unwrap(),
            vec![definition.clone()],
        )
        .unwrap();
        let plan = views.open(&definition.identity).await.unwrap();
        (Views::from_saved(reader, plan.clone()).unwrap(), plan)
    }

    #[tokio::test]
    async fn native_lookup_preserves_group_time_for_unique_names() {
        let reads = Cell::new(0);
        let reader = listing_with_groups(0, vec!["remote".into()], Some(&reads));
        let (views, plan) = saved_native(&reader).await;
        let found = views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity,
                directory: plan.root,
                generation: plan.generation,
                name: "remote".into(),
            })
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(found.mtime_ns, Some(1));
        assert_eq!(reads.get(), 1);
    }

    #[tokio::test]
    async fn native_subroot_orders_nfc_collisions_by_time_and_reserves_literal_suffixes() {
        let reads = Cell::new(0);
        let decomposed = "Cafe\u{301}";
        let reader = listing_with_groups(
            0,
            vec![decomposed.into(), "Café".into(), "Café (2)".into()],
            Some(&reads),
        );
        let (views, plan) = saved_native(&reader).await;
        let key = views
            .resolve_subroot_component(&plan, plan.root.clone(), "Café (3)")
            .await
            .unwrap();
        assert_eq!(reads.get(), 3);
        assert_eq!(
            key.groups.last().unwrap().value,
            GroupValue::Scalar {
                value: crate::library::ItemScalar::String(decomposed.into()),
            }
        );
    }

    #[tokio::test]
    async fn native_subroot_reads_group_times_on_partial_and_final_continuation_pages() {
        let reads = Cell::new(0);
        // The fixed branch occupies the first of 128 slots, leaving one group for page two.
        let groups = (0..128).map(|i| format!("provider-{i:03}")).collect();
        let reader = listing_with_groups(0, groups, Some(&reads));
        let (views, plan) = saved_native(&reader).await;
        views
            .resolve_subroot_component(&plan, plan.root.clone(), "provider-127")
            .await
            .unwrap();
        assert_eq!(reads.get(), 128);
    }

    #[tokio::test]
    async fn complete_native_subroot_skips_semantic_time_reads_for_unique_names() {
        let reader = listing_stub(0);
        let (saved, plan) = saved_native(&reader).await;
        let key = saved
            .resolve_subroot_component(&plan, plan.root.clone(), "remote")
            .await
            .unwrap();
        let page = saved
            .page_inner(
                ViewPageRequest {
                    view: plan.definition.identity,
                    directory: plan.root,
                    generation: Some(plan.generation),
                    after: String::new(),
                    limit: 64,
                },
                PageNames::Display,
            )
            .await
            .unwrap();
        assert_eq!(page.entries[1].target, ViewTarget::Directory { key });
    }

    #[tokio::test]
    async fn complete_native_display_skips_semantic_time_reads_for_unique_names() {
        let reader = listing_stub(0);
        let definition = presets::native();
        let views = Views::new(
            &reader,
            presets::registry().unwrap(),
            vec![definition.clone()],
        )
        .unwrap();
        let plan = views.open(&definition.identity).await.unwrap();
        let page = Box::pin(views.page_inner(
            ViewPageRequest {
                view: definition.identity,
                directory: plan.root,
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 64,
            },
            PageNames::Display,
        ))
        .await
        .unwrap();
        assert_eq!(page.generation, plan.generation);
        assert!(!page.has_more && page.through.is_empty());
        assert_eq!(page.entries.len(), 2);
        assert_eq!(page.entries[0].name, "local");
        assert_eq!(page.entries[1].name, "remote");
        assert_eq!(page.entries[1].mtime_ns, None);
    }

    #[tokio::test]
    async fn streaming_date_resolver_handles_over_4096_entries_without_resource_exhausted() {
        use crate::library::views::names::{NameTemplate, NameToken};

        let stub = listing_stub(4_500);
        let query = QueryRef {
            id: "large-day-query".into(),
            version: 1,
        };
        let registry = QueryRegistry::new(vec![QuerySpec {
            identity: query.clone(),
            scope: crate::library::ItemQueryScope::All,
            predicate: ItemPredicate::default().into(),
            result_unit: ResultUnit::Work,
        }])
        .unwrap();
        let mut definition = presets::date_type();
        definition.query = query;
        definition.unit = DateUnitSelector::Identity;
        definition.order = Vec::new();
        definition.tree = Node {
            id: "large:works".into(),
            operation: Operation::Members {
                name: date_layout::work_template(),
                open: MemberOpen::Directory {
                    next: Box::new(Node {
                        id: "large:files".into(),
                        operation: Operation::ExpandWork {
                            policy: presets::representations(),
                            name: NameTemplate {
                                tokens: vec![NameToken::WorkLeaf],
                                separator: " ".into(),
                            },
                        },
                    }),
                },
            },
        };
        let views = Views::new(&stub, registry, vec![definition.clone()]).unwrap();
        let plan = views.open(&definition.identity).await.unwrap();

        // Cold lookup at entry 4401/4402 (past the old 4,096 ceiling) succeeds and respects
        // the literal "(2)" reservation at entry 4403!
        let base_hit = views
            .lookup(ViewLookupRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: plan.generation.clone(),
                name: "lc.alice Repeated Title".into(),
            })
            .await
            .unwrap()
            .entry
            .expect("entry 4400 must resolve");
        assert_eq!(base_hit.name, "lc.alice Repeated Title");

        let third_hit = views
            .lookup(ViewLookupRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: plan.generation.clone(),
                name: "lc.alice Repeated Title (3)".into(),
            })
            .await
            .unwrap()
            .entry
            .expect("entry 4401 must skip reserved (2) and resolve as (3)");
        assert_eq!(third_hit.name, "lc.alice Repeated Title (3)");

        let fourth_hit = views
            .lookup(ViewLookupRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: plan.generation.clone(),
                name: "lc.alice Repeated Title (4)".into(),
            })
            .await
            .unwrap()
            .entry
            .expect("entry 4402 must resolve as (4)");
        assert_eq!(fourth_hit.name, "lc.alice Repeated Title (4)");

        // Partial page with `after = ""` and `limit = 5` streams all 4,500 entries unboundedly without ResourceExhausted.
        let first_page = views
            .page(ViewPageRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 5,
            })
            .await
            .unwrap();
        assert!(first_page.has_more);
        assert_eq!(first_page.entries.len(), 5);
        assert_eq!(first_page.entries[0].name, "lc.alice Unique Entry 00000");

        // Follow continuation cursor to a second partial page (verifying cursor + streaming bucket resolution).
        let second_page = views
            .page(ViewPageRequest {
                view: definition.identity,
                directory: plan.root,
                generation: Some(plan.generation),
                after: first_page.through,
                limit: 5,
            })
            .await
            .unwrap();
        assert!(second_page.has_more);
        assert_eq!(second_page.entries.len(), 5);
        assert_eq!(second_page.entries[0].name, "lc.alice Unique Entry 00005");
    }

    #[test]
    fn date_name_budget_locks_245b_base_and_255b_disambiguated_limit() {
        use unicode_normalization::UnicodeNormalization;

        assert_eq!(date_layout::DATE_LEAF_BUDGET_BYTES, 245);
        assert_eq!(date_layout::DATE_FINAL_NAME_BUDGET_BYTES, 255);
        assert_eq!(date_layout::DATE_DISAMBIGUATION_RESERVE_BYTES, 10);

        // Exact 245B ASCII base + ` (2)` fits within 249B <= 255B without trimming.
        let base_245 = format!("{}.jpg", "a".repeat(241));
        assert_eq!(base_245.len(), 245);
        let n2 = numbered(&base_245, 2, false).unwrap();
        assert_eq!(n2.len(), 249);
        assert!(n2.ends_with(" (2).jpg"));

        // 7-digit ordinal ` (9999999)` is 10B -> exact 255B ceiling without trimming.
        let n_max_reserve = numbered(&base_245, 9_999_999, false).unwrap();
        assert_eq!(n_max_reserve.len(), 255);
        assert!(n_max_reserve.ends_with(" (9999999).jpg"));

        // 8-digit ordinal ` (10000000)` is 11B -> trims 1 byte from stem so final <= 255B.
        let n_over_reserve = numbered(&base_245, 10_000_000, false).unwrap();
        assert_eq!(n_over_reserve.len(), 255);
        assert!(n_over_reserve.ends_with(" (10000000).jpg"));

        // Multi-byte UTF-8 CJK (3B/char) + emoji (4B/char) base near 245B trims cleanly on
        // scalar boundaries and preserves valid NFC within 255B.
        let cjk_base = format!("{}🎨.webp", "画".repeat(78));
        assert!(cjk_base.len() <= 245);
        let cjk_num = numbered(&cjk_base, 12_345_678, false).unwrap();
        assert!(cjk_num.len() <= date_layout::DATE_FINAL_NAME_BUDGET_BYTES);
        assert_eq!(cjk_num, cjk_num.nfc().collect::<String>());
        assert!(cjk_num.ends_with(" (12345678).webp"));

        // NFD combining sequence normalizes to NFC before budgeting (never splits combining mark).
        let nfd_base = format!("{}.png", "e\u{0301}".repeat(120));
        let nfd_num = numbered(&nfd_base, 2, false).unwrap();
        assert!(nfd_num.len() <= date_layout::DATE_FINAL_NAME_BUDGET_BYTES);
        assert!(nfd_num.nfd().collect::<String>().len() <= 255);
        assert_eq!(nfd_num, nfd_num.nfc().collect::<String>());
        assert!(nfd_num.ends_with(" (2).png"));
    }

    #[test]
    fn numbering_and_cold_lookup_share_the_decomposed_stem_boundary() {
        let stem = format!("a{}", "が".repeat(40));
        let base = format!("{stem}.mov");
        assert_eq!(base.nfd().collect::<String>().len(), 245);
        for is_dir in [false, true] {
            let full = numbered(&base, 9_999_999, is_dir).unwrap();
            assert_eq!(full.nfd().collect::<String>().len(), 255);
            assert_eq!(
                full,
                if is_dir {
                    format!("{base} (9999999)")
                } else {
                    format!("{stem} (9999999).mov")
                }
            );
            #[cfg(target_os = "macos")]
            {
                let temp = tempfile::tempdir().unwrap();
                let nfc = temp.path().join(&full);
                let nfd = temp.path().join(full.nfd().collect::<String>());
                if is_dir {
                    std::fs::create_dir(nfc).unwrap();
                    assert!(nfd.is_dir());
                } else {
                    std::fs::write(nfc, b"video").unwrap();
                    assert_eq!(std::fs::read(nfd).unwrap(), b"video");
                }
            }
            for n in [10_000_000, u32::MAX] {
                let name = numbered(&base, n, is_dir).unwrap();
                assert!(is_nfc(&name));
                assert!(name.nfd().collect::<String>().len() <= 255);
                assert!(ResolveTargets::LookupName(&name).wants_bucket(&base, is_dir));
                if !is_dir {
                    assert_eq!(name, format!("a{} ({n}).mov", "が".repeat(39)));
                }
            }
        }
    }

    #[test]
    fn mixed_regular_mtime_ns_and_variant_first_import_ms_share_unified_nanosecond_sort() {
        let make_entry = |id: &str, mtime_ns: Option<i64>| ViewEntry {
            identity: EntryIdentity::Item {
                unit: ResultUnit::Work,
                id: id.into(),
            },
            target: ViewTarget::File {
                item: crate::library::ItemSummary {
                    id: id.into(),
                    kind: crate::library::ItemContentKind::File,
                    types: vec!["trove:file".into()],
                    title: "photo.jpg".into(),
                    file: Some(crate::library::ItemFile {
                        hash: format!("{id:0>64}"),
                        size: 128,
                        media_type: "image/jpeg".into(),
                    }),
                    alive: true,
                },
            },
            name: "photo.jpg".into(),
            field_used: None,
            date_family: None,
            mtime_ns,
        };

        let regular_none = make_entry("w-none", None);
        let regular_early = make_entry("w-early", Some(1_700_000_000_000_000_000));
        let variant_mid = make_entry("w-variant", Some(9_000_000_000_000_000_000));
        let regular_late_sub_ms = make_entry("w-late", Some(1_700_000_001_000_000_500));
        let variant_none_fallback = make_entry("w-fallback", Some(1_700_000_000_500_000_000));

        let mut items = vec![
            ExecutedEntry::plain(regular_late_sub_ms, false),
            ExecutedEntry {
                collision_key: Some(
                    DateCollisionKey::for_representation(
                        &variant_mid,
                        Some(1_700_000_001_000),
                        "art-mid".into(),
                        Some("orig".into()),
                    )
                    .unwrap(),
                ),
                entry: variant_mid,
                escaped: false,
            },
            ExecutedEntry::plain(regular_early, false),
            ExecutedEntry {
                collision_key: Some(
                    DateCollisionKey::for_representation(
                        &variant_none_fallback,
                        None,
                        "art-fb".into(),
                        None,
                    )
                    .unwrap(),
                ),
                entry: variant_none_fallback,
                escaped: false,
            },
            ExecutedEntry::plain(regular_none, false),
        ];

        assign_materialized(&mut items).unwrap();

        let by_id: BTreeMap<String, String> = items
            .into_iter()
            .map(|item| {
                let EntryIdentity::Item { id, .. } = item.entry.identity else {
                    panic!("expected item identity");
                };
                (id, item.entry.name)
            })
            .collect();

        // Exact unified nanosecond order (undated items sort last at `i128::MAX`):
        // 1_700_000_000.0s (w-early) < 1_700_000_000.5s (w-fallback via mtime_ns)
        // < 1_700_000_001.0s (w-variant via first_import_ms * 1_000_000)
        // < 1_700_000_001.0000005s (w-late via mtime_ns)
        // < i128::MAX (w-none missing timestamp)
        assert_eq!(by_id["w-early"], "photo.jpg");
        assert_eq!(by_id["w-fallback"], "photo (2).jpg");
        assert_eq!(by_id["w-variant"], "photo (3).jpg");
        assert_eq!(by_id["w-late"], "photo (4).jpg");
        assert_eq!(by_id["w-none"], "photo (5).jpg");
    }

    #[test]
    fn unescape_to_literal_sanitizes_slashes_and_special_escapes_cleanly() {
        assert_eq!(unescape_to_literal("Artist %2F Band", true), "Artist Band");
        assert_eq!(
            unescape_to_literal("alCreator %282%29 100%25", true),
            "alCreator (2) 100%"
        );
        assert_eq!(
            unescape_to_literal("Cafe%CC%81 %282007%29.png", false),
            "Café (2007).png"
        );
        assert_eq!(
            unescape_to_literal("%2Eweft-publish-draft", true),
            "_weft-publish-draft"
        );
        assert_eq!(unescape_to_literal("%2E%2E", true), "untitled");
    }

    #[test]
    fn resolve_targets_handles_mixed_file_and_directory_same_base_collisions() {
        let lookup_file = ResolveTargets::LookupName("Same (3).mp4");
        assert!(lookup_file.wants_bucket("Same.mp4", true));
        assert!(lookup_file.wants_bucket("Same.mp4", false));
        assert!(lookup_file.reserves_slot("Same (2).mp4", false));
        assert!(lookup_file.reserves_slot("Same.mp4 (2)", true));

        let lookup_dir = ResolveTargets::LookupName("Same.mp4 (2)");
        assert!(lookup_dir.wants_bucket("Same.mp4", true));
        assert!(lookup_dir.wants_bucket("Same.mp4", false));
        assert!(lookup_dir.reserves_slot("Same (2).mp4", false));
    }

    #[tokio::test]
    async fn collision_bucket_above_65536_stays_consistent_across_materialize_page_and_lookup() {
        use crate::library::ItemQueryOrder;
        use crate::library::views::names::{NameTemplate, NameToken};
        use weft_core::items::{DateCount, DateMember, DateMemberPage};

        assert_eq!(
            MAX_IDENTICAL_BASE_COLLISIONS,
            materialize::DEFAULT_MATERIALIZE_MAX_ENTRIES as usize
        );

        struct WideCollisionStub {
            total: usize,
        }

        impl ViewRead for WideCollisionStub {
            async fn state(&self) -> Result<ViewReadState, ConnectError> {
                Ok(ViewReadState {
                    space: crate::library::ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: "wide-collision".into(),
                    },
                    version: weft_core::items::ItemReadVersion {
                        epoch: "00000000-0000-0000-0000-000000000001".into(),
                        change_head: 1,
                    },
                })
            }
            async fn occurrences(
                &self,
                _: Selection,
                _: Vec<ItemQueryOrder>,
                _: Option<FileNamePredicate>,
                _: String,
                _: u32,
            ) -> Result<OccurrencePage, ConnectError> {
                unimplemented!()
            }
            async fn groups(
                &self,
                _: Selection,
                _: Grouping,
                _: Option<DateGroupKey>,
                _: crate::library::ItemSortDirection,
                _: String,
                _: u32,
            ) -> Result<GroupPage, ConnectError> {
                unimplemented!()
            }
            async fn members(
                &self,
                _: Selection,
                _: Vec<ItemQueryOrder>,
                after: String,
                limit: u32,
            ) -> Result<DateMemberPage, ConnectError> {
                let start: usize = if after.is_empty() {
                    0
                } else {
                    after.parse().unwrap()
                };
                let end = (start + limit as usize).min(self.total);
                let entries = (start..end)
                    .map(|idx| DateMember {
                        item: crate::library::ItemSummary {
                            id: format!("00000000-0000-4000-8000-{idx:012}"),
                            kind: crate::library::ItemContentKind::Metadata,
                            types: vec![crate::library::catalog::WORK_TYPE.into()],
                            title: "Same Title".to_owned(),
                            file: None,
                            alive: true,
                        },
                        field_used: None,
                        family: None,
                    })
                    .collect();
                let has_more = end < self.total;
                Ok(DateMemberPage {
                    entries,
                    through: if has_more {
                        end.to_string()
                    } else {
                        String::new()
                    },
                    has_more,
                })
            }
            async fn count(&self, _: Selection, _: u32) -> Result<DateCount, ConnectError> {
                unimplemented!()
            }
            async fn properties(
                &self,
                owners: Vec<PropertyOwner>,
                _: &ViewGeneration,
            ) -> Result<Vec<PropertyRow>, ConnectError> {
                Ok(owners
                    .into_iter()
                    .map(|owner| {
                        let PropertyOwner::Item { ref id } = owner else {
                            unreachable!()
                        };
                        let idx: i64 = id.rsplit('-').next().unwrap().parse().unwrap();
                        let mut props = crate::library::ItemProperties::new();
                        props.insert(
                            crate::library::catalog::facts::TimeField::FirstImport
                                .property()
                                .into(),
                            serde_json::json!(1_700_000_000_000_i64 + idx),
                        );
                        PropertyRow {
                            owner,
                            properties: props,
                        }
                    })
                    .collect())
            }
            async fn creator_names(
                &self,
                _: &Selection,
                owners: &[(String, String)],
            ) -> Result<BTreeMap<String, Option<String>>, ConnectError> {
                Ok(owners.iter().map(|(id, _)| (id.clone(), None)).collect())
            }
            async fn representations(
                &self,
                _: Selection,
                _: RepresentationPolicy,
                _: Option<FileNamePredicate>,
                _: String,
                _: u32,
            ) -> Result<RepresentationPage, ConnectError> {
                unimplemented!()
            }
            async fn bindings(
                &self,
                _: Selection,
                _: BindingPolicy,
                _: Option<FileNamePredicate>,
                _: String,
                _: u32,
            ) -> Result<RepresentationPage, ConnectError> {
                unimplemented!()
            }
            async fn source_tree(
                &self,
                _: Selection,
                _: SourceTree,
                _: Option<SourceTreePosition>,
                _: Option<SourceTreeIdentity>,
                _: String,
                _: u32,
            ) -> Result<SourceTreePage, ConnectError> {
                unimplemented!()
            }
            async fn group_name_candidates(
                &self,
                _: Selection,
                _: Grouping,
                _: String,
            ) -> Result<Vec<GroupRow>, ConnectError> {
                unimplemented!()
            }
            async fn namespace_name_candidates(
                &self,
                _: Selection,
                _: SourceTree,
                _: String,
            ) -> Result<Vec<SourceTreeRow>, ConnectError> {
                unimplemented!()
            }
        }

        // Strictly above the previous 65,536 bucket cliff while well within 1,000,000.
        let total = 65_537usize;
        let stub = WideCollisionStub { total };
        let query = QueryRef {
            id: "wide-collision-query".into(),
            version: 1,
        };
        let registry = QueryRegistry::new(vec![QuerySpec {
            identity: query.clone(),
            scope: crate::library::ItemQueryScope::All,
            predicate: ItemPredicate::default().into(),
            result_unit: ResultUnit::Work,
        }])
        .unwrap();
        let definition = ViewDefinition {
            identity: ViewRef {
                id: "test:wide_collision".into(),
                version: 1,
            },
            query,
            unit: DateUnitSelector::Identity,
            dates: presets::native_dates(),
            minimum_date: None,
            order: Vec::new(),
            providers: Vec::new(),
            tree: Node {
                id: "wide:works".into(),
                operation: Operation::Members {
                    name: NameTemplate {
                        tokens: vec![NameToken::Title],
                        separator: " ".into(),
                    },
                    open: MemberOpen::Directory {
                        next: Box::new(Node {
                            id: "wide:files".into(),
                            operation: Operation::ExpandWork {
                                policy: presets::representations(),
                                name: NameTemplate {
                                    tokens: vec![NameToken::WorkLeaf],
                                    separator: " ".into(),
                                },
                            },
                        }),
                    },
                },
            },
        };
        let views = Views::new(&stub, registry, vec![definition.clone()]).unwrap();
        let plan = views.open(&definition.identity).await.unwrap();

        // 1. Materialize with default 1,000,000 entry ceiling succeeds.
        let materialized = views
            .materialize_directory_bounded(
                &definition.identity,
                &plan.root,
                &plan.generation,
                MaterializeBudget::default(),
            )
            .await
            .unwrap();
        assert_eq!(materialized.len(), total);

        // 2. Partial page(limit=128) succeeds past 65,536 and matches materialized page 0.
        let first_page = views
            .page(ViewPageRequest {
                view: definition.identity.clone(),
                directory: plan.root.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 128,
            })
            .await
            .unwrap();
        assert!(first_page.has_more);
        assert_eq!(first_page.entries, materialized.read_page(0, 128).unwrap());

        // 3. Cold lookup for both first and 65,537th sibling matches materialized lookup_name.
        for name in ["Same Title", "Same Title (65537)"] {
            let cold = views
                .lookup(ViewLookupRequest {
                    view: definition.identity.clone(),
                    directory: plan.root.clone(),
                    generation: plan.generation.clone(),
                    name: name.into(),
                })
                .await
                .unwrap()
                .entry
                .unwrap_or_else(|| panic!("expected cold lookup match for {name}"));
            let indexed = materialized
                .lookup_name(name)
                .unwrap()
                .unwrap_or_else(|| panic!("expected materialized lookup match for {name}"));
            assert_eq!(cold, indexed);
            assert_eq!(cold.name, name);
        }
    }
}
