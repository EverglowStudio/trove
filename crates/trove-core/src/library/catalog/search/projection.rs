use super::{
    Rank, SearchEvidence, SearchField, SearchHit, SearchKind, item_error,
    text::{QueryText, SearchText},
};
use crate::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, EXTERNAL_ID_PROPERTY,
    HAS_BODY_RELATION, LOCATED_AT_RELATION, PERSON_IDENTITY_RELATION, PERSON_TYPE,
    PUBLIC_IDENTITY_TYPE, SOURCE_LOCATION_TYPE, TAG_ALIAS_RELATION, TAG_TYPE,
    WORK_ARTIFACT_RELATION, WORK_BODY_TYPE, WORK_TAG_RELATION, WORK_TYPE,
    facts::{PRESENTATION_FACTS, SOURCE_REL_PATH, SUMMARY_PROPERTY},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, items::*};
use weft_storage::Store;

pub use crate::library::catalog::facts::ALIASES_PROPERTY;

const MAX_FIELD_CHARS: usize = 1024;
const BODY_WINDOW_OVERLAP_CHARS: usize = 128;
const MAX_PATH_DEPTH: usize = 256;
pub(super) const INPUT_BATCH: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DirectoryField {
    Name,
    Path { library_root: bool },
}

fn field_value(value: &str) -> String {
    value.trim().chars().take(MAX_FIELD_CHARS).collect()
}

/// Split an arbitrarily long `trove:work_body` into overlapping, word-boundary-safe
/// windows of at most `MAX_FIELD_CHARS` chars so neither words nor multi-word/CJK
/// phrases up to `BODY_WINDOW_OVERLAP_CHARS` are split or truncated past 16 KiB.
pub(super) fn for_each_body_window(text: &str, mut visit: impl FnMut(&str, bool)) {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return;
    }
    if trimmed.chars().count() <= MAX_FIELD_CHARS {
        visit(trimmed, true);
        return;
    }
    let mut pieces: Vec<&str> = Vec::new();
    for word in trimmed.split_whitespace() {
        if word.chars().count() <= MAX_FIELD_CHARS {
            pieces.push(word);
        } else {
            // Split oversized unbroken runs (e.g. continuous CJK paragraphs) on
            // punctuation first, then overlapping char slices if still > MAX_FIELD_CHARS.
            let mut seg_start = 0;
            for (idx, ch) in word.char_indices() {
                if matches!(
                    ch,
                    '。' | '！' | '？' | '；' | '，' | '、' | '.' | ',' | ';' | '!' | '?'
                ) {
                    let seg_end = idx + ch.len_utf8();
                    let seg = &word[seg_start..seg_end];
                    push_bounded_slices(seg, &mut pieces);
                    seg_start = seg_end;
                }
            }
            if seg_start < word.len() {
                push_bounded_slices(&word[seg_start..], &mut pieces);
            }
        }
    }

    let mut window: Vec<(&str, usize)> = Vec::new();
    let mut window_chars = 0usize;
    let mut buf = String::new();
    let flush = |window: &[(&str, usize)], buf: &mut String, visit: &mut dyn FnMut(&str, bool)| {
        if window.is_empty() {
            return;
        }
        buf.clear();
        for (idx, (piece, _)) in window.iter().enumerate() {
            if idx > 0 {
                buf.push(' ');
            }
            buf.push_str(piece);
        }
        visit(buf.as_str(), false);
    };

    for piece in pieces {
        let len = piece.chars().count();
        let added = if window.is_empty() { len } else { len + 1 };
        if !window.is_empty() && window_chars + added > MAX_FIELD_CHARS {
            flush(&window, &mut buf, &mut visit);
            // Retain trailing pieces up to BODY_WINDOW_OVERLAP_CHARS so phrases
            // spanning the boundary remain intact in the next window.
            let mut keep_from = window.len();
            let mut kept_chars = 0usize;
            while keep_from > 0 {
                let prev_len = window[keep_from - 1].1;
                let extra = if kept_chars == 0 {
                    prev_len
                } else {
                    prev_len + 1
                };
                if kept_chars + extra > BODY_WINDOW_OVERLAP_CHARS
                    || kept_chars + extra + 1 + len > MAX_FIELD_CHARS
                {
                    break;
                }
                kept_chars += extra;
                keep_from -= 1;
            }
            window.drain(..keep_from);
            window_chars = kept_chars;
        }
        let added = if window.is_empty() { len } else { len + 1 };
        window.push((piece, len));
        window_chars += added;
    }
    flush(&window, &mut buf, &mut visit);
}

fn push_bounded_slices<'a>(segment: &'a str, out: &mut Vec<&'a str>) {
    let char_offsets: Vec<usize> = segment.char_indices().map(|(i, _)| i).collect();
    if char_offsets.len() <= MAX_FIELD_CHARS {
        if !segment.is_empty() {
            out.push(segment);
        }
        return;
    }
    let step = MAX_FIELD_CHARS
        .saturating_sub(BODY_WINDOW_OVERLAP_CHARS)
        .max(1);
    let mut pos = 0usize;
    while pos < char_offsets.len() {
        let end = (pos + MAX_FIELD_CHARS).min(char_offsets.len());
        let byte_start = char_offsets[pos];
        let byte_end = if end == char_offsets.len() {
            segment.len()
        } else {
            char_offsets[end]
        };
        out.push(&segment[byte_start..byte_end]);
        if end == char_offsets.len() {
            break;
        }
        pos += step;
    }
}

#[derive(Serialize, Deserialize)]
struct Field {
    kind: SearchField,
    value: String,
    text: SearchText,
    evidence: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    directory: Option<DirectoryField>,
}

impl Field {
    fn new(
        kind: SearchField,
        value: String,
        evidence: &[String],
        directory: Option<DirectoryField>,
    ) -> Self {
        Self {
            kind,
            text: SearchText::new(&value),
            value,
            evidence: evidence.to_vec(),
            directory,
        }
    }

    fn visible_in_library(&self) -> bool {
        self.directory
            != Some(DirectoryField::Path {
                library_root: false,
            })
    }

    fn visible(&self, item_id: &str, evidence: Option<&SearchEvidence<'_>>) -> bool {
        if evidence.is_some_and(|scope| !self.evidence.iter().all(|id| scope.items.contains(id))) {
            return false;
        }
        let Some((scope, directory)) =
            evidence.and_then(|scope| scope.directory.map(|dir| (scope, dir)))
        else {
            return self.visible_in_library();
        };
        match self.directory {
            Some(DirectoryField::Name) => {
                item_id != directory.root
                    && scope
                        .name_parents
                        .as_ref()
                        .is_none_or(|parents| self.evidence.iter().all(|id| parents.contains(id)))
            }
            Some(DirectoryField::Path { .. }) => {
                self.evidence.last().map(String::as_str) == Some(directory.root)
                    && match directory.depth {
                        ItemQueryDepth::All => true,
                        ItemQueryDepth::UpTo { hops } => self.evidence.len() <= hops as usize,
                    }
            }
            None => true,
        }
    }

    fn shares_title_evidence(&self, candidate: &Self) -> bool {
        if matches!(self.directory, Some(DirectoryField::Path { .. }))
            && candidate.directory == Some(DirectoryField::Name)
        {
            return self.evidence.first() == candidate.evidence.first()
                && self.value.rsplit('/').next() == Some(candidate.value.as_str());
        }
        self.evidence == candidate.evidence
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Document {
    pub item_id: String,
    kind: SearchKind,
    fields: Vec<Field>,
    /// Auxiliary owned dependency IDs (such as `trove:work_body`) tracked in
    /// `trove_search_dependency` for incremental invalidation without restricting
    /// directory-scope visibility.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    extra_dependencies: Vec<String>,
    /// Owned `trove:work_body` item IDs whose full text is indexed into postings
    /// by streaming and verified on demand without duplicating multi-MiB blobs
    /// inside `trove_search_document`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) body_items: Vec<String>,
    #[serde(skip)]
    body_keys: BTreeSet<String>,
    #[serde(skip)]
    body_literals: BTreeMap<String, i32>,
}

impl Document {
    fn push(&mut self, kind: SearchField, value: &str, evidence: &[String]) {
        let value = field_value(value);
        if value.is_empty()
            || self.fields.iter().any(|field| {
                field.kind == kind && field.value == value && field.evidence == evidence
            })
        {
            return;
        }
        self.fields.push(Field::new(kind, value, evidence, None));
    }

    fn push_dependency(&mut self, id: String) {
        if !self.extra_dependencies.contains(&id) {
            self.extra_dependencies.push(id);
        }
    }

    fn push_body_item(&mut self, id: String) {
        self.push_dependency(id.clone());
        if !self.body_items.contains(&id) {
            self.body_items.push(id);
        }
    }

    /// Stream an entire `trove:work_body` text through word-boundary-safe windows,
    /// extracting all posting keys and Han literal priorities without retaining
    /// the raw body text or truncating at a fixed chunk count.
    fn index_body_text(&mut self, text: &str) {
        for_each_body_window(text, |window, is_whole| {
            let parsed = SearchText::new(window);
            parsed.keys(&mut self.body_keys);
            parsed.literals(false, |term, matched| {
                let effective = if !is_whole && matched == super::SearchMatch::Exact {
                    super::SearchMatch::Original
                } else {
                    matched
                };
                let priority = Rank::priority(effective, SearchField::Summary);
                self.body_literals
                    .entry(term.to_owned())
                    .and_modify(|current| *current = (*current).min(priority))
                    .or_insert(priority);
            });
        });
    }

    pub fn keys(&self) -> BTreeSet<String> {
        let mut keys = self.body_keys.clone();
        for field in &self.fields {
            field.text.keys(&mut keys);
        }
        keys
    }

    pub fn literal_priorities(&self) -> BTreeMap<String, i32> {
        let mut priorities = self.body_literals.clone();
        for field in self
            .fields
            .iter()
            .filter(|field| field.visible_in_library())
        {
            field
                .text
                .literals(field.kind != SearchField::Summary, |term, matched| {
                    let priority = Rank::priority(matched, field.kind);
                    priorities
                        .entry(term.to_owned())
                        .and_modify(|current| *current = (*current).min(priority))
                        .or_insert(priority);
                });
        }
        // A Latin prefix proves a non-summary match. Another field can rank
        // higher through an internal substring or an exact match.
        for (term, priority) in priorities.iter_mut().filter(|(term, _)| term.is_ascii()) {
            for field in self
                .fields
                .iter()
                .filter(|field| field.visible_in_library() && field.kind != SearchField::Summary)
            {
                if let Some(matched) = field.text.literal_match(term) {
                    *priority = (*priority).min(Rank::priority(matched, field.kind));
                }
            }
        }
        priorities
    }

    pub fn hit_body_text(
        &self,
        text: &str,
        query: &QueryText,
        evidence: Option<&SearchEvidence<'_>>,
    ) -> Option<(Rank, SearchHit)> {
        let mut best: Option<(Rank, String)> = None;
        for_each_body_window(text, |window, is_whole| {
            let parsed = SearchText::new(window);
            let Some(mut matched_as) = parsed.matches(query) else {
                return;
            };
            if !is_whole && matched_as == super::SearchMatch::Exact {
                matched_as = super::SearchMatch::Original;
            }
            let rank = Rank {
                summary: true,
                matched_as,
                field: SearchField::Summary,
                id: self.item_id.clone(),
            };
            let snippet: String = window.chars().take(192).collect();
            let replace = match &best {
                None => true,
                Some((current_rank, current_snippet)) => {
                    rank < *current_rank || (rank == *current_rank && snippet < *current_snippet)
                }
            };
            if replace {
                best = Some((rank, snippet));
            }
        });
        let (rank, snippet) = best?;
        let allowed = |field: &Field| field.visible(&self.item_id, evidence);
        let title = self
            .fields
            .iter()
            .filter(|field| allowed(field))
            .filter(|candidate| {
                matches!(candidate.kind, SearchField::Title | SearchField::FileName)
            })
            .min_by_key(|candidate| (candidate.kind, &candidate.value))
            .map_or_else(|| snippet.clone(), |candidate| candidate.value.clone());
        let hit = SearchHit {
            item_id: self.item_id.clone(),
            kind: self.kind,
            title,
            field: SearchField::Summary,
            matched_as: rank.matched_as,
            snippet,
        };
        Some((rank, hit))
    }

    pub fn dependencies(&self) -> impl Iterator<Item = &String> {
        self.fields.iter().flat_map(|field| &field.evidence)
    }

    pub fn index_dependencies(&self) -> impl Iterator<Item = &String> {
        self.fields
            .iter()
            .flat_map(|field| &field.evidence)
            .chain(&self.extra_dependencies)
    }

    pub fn directory_name_parents(&self) -> impl Iterator<Item = &String> {
        self.fields
            .iter()
            .filter(|field| field.directory == Some(DirectoryField::Name))
            .flat_map(|field| &field.evidence)
    }

    pub fn hit(
        &self,
        query: &QueryText,
        evidence: Option<&SearchEvidence<'_>>,
    ) -> Option<(Rank, SearchHit)> {
        let allowed = |field: &Field| field.visible(&self.item_id, evidence);
        let (rank, field) = self
            .fields
            .iter()
            .filter(|field| allowed(field))
            .filter_map(|field| {
                let matched_as = field.text.matches(query)?;
                let rank = Rank {
                    summary: field.kind == SearchField::Summary,
                    matched_as,
                    field: field.kind,
                    id: self.item_id.clone(),
                };
                Some((rank, field))
            })
            .min_by(|(left, a), (right, b)| left.cmp(right).then_with(|| a.value.cmp(&b.value)))?;
        let title = self
            .fields
            .iter()
            .filter(|field| allowed(field))
            .filter(|candidate| {
                matches!(candidate.kind, SearchField::Title | SearchField::FileName)
            })
            .min_by_key(|candidate| {
                (
                    !field.shares_title_evidence(candidate),
                    candidate.kind,
                    &candidate.value,
                )
            })
            .map_or_else(|| field.value.clone(), |candidate| candidate.value.clone());
        let hit = SearchHit {
            item_id: self.item_id.clone(),
            kind: self.kind,
            title,
            field: field.kind,
            matched_as: rank.matched_as,
            snippet: field.value.chars().take(192).collect(),
        };
        Some((rank, hit))
    }
}

fn item_type(item: &ItemSummary, kind: &str) -> bool {
    item.types.iter().any(|value| value == kind)
}

fn kind(item: &ItemSummary) -> Option<SearchKind> {
    if item.kind == ItemContentKind::File {
        return Some(SearchKind::File);
    }
    [
        (WORK_TYPE, SearchKind::Work),
        (PERSON_TYPE, SearchKind::Person),
        (PUBLIC_IDENTITY_TYPE, SearchKind::PublicIdentity),
        (TAG_TYPE, SearchKind::Tag),
        (DIRECTORY_TYPE, SearchKind::Directory),
    ]
    .into_iter()
    .find_map(|(ty, kind)| item_type(item, ty).then_some(kind))
}

fn item_types(types: &[&str]) -> ItemPredicate {
    ItemPredicate::Or {
        predicates: types
            .iter()
            .map(|name| {
                ItemFilter {
                    types: vec![(*name).into()],
                    properties: Vec::new(),
                }
                .into()
            })
            .collect(),
    }
}

fn alias_values(properties: &ItemProperties) -> impl Iterator<Item = &str> {
    properties
        .get(ALIASES_PROPERTY)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn presentation<'a>(properties: &'a ItemProperties, field: &str) -> Option<&'a str> {
    properties.get(PRESENTATION_FACTS)?.get(field)?.as_str()
}

fn valid_path(path: &str) -> bool {
    !path.contains(['\\', '\0', ':'])
        && path.split('/').all(|part| !matches!(part, "" | "." | ".."))
}

fn push_presentation(
    doc: &mut Document,
    properties: &ItemProperties,
    evidence: &[String],
    file: bool,
) {
    let identifier = if file {
        "provider_file_id"
    } else {
        "provider_work_id"
    };
    if let Some(value) = presentation(properties, identifier) {
        doc.push(SearchField::PublicIdentifier, value, evidence);
    }
    if file && let Some(name) = presentation(properties, "original_name") {
        doc.push(SearchField::FileName, name, evidence);
    }
    if let Some(path) = presentation(properties, "source_relative_path")
        .or_else(|| properties.get(SOURCE_REL_PATH).and_then(Value::as_str))
        .filter(|path| valid_path(path))
    {
        doc.push(SearchField::RelativePath, path, evidence);
        if file && let Some(leaf) = path.rsplit('/').next() {
            doc.push(SearchField::FileName, leaf, evidence);
        }
    }
}

fn identifiers(doc: &mut Document, properties: &ItemProperties) {
    let identity = properties
        .get(EXTERNAL_ID_PROPERTY)
        .and_then(Value::as_str)
        .and_then(|value| serde_json::from_str::<(&str, &str)>(value).ok());
    if let Some((namespace, value)) = identity
        && !namespace.starts_with("trove:")
        && !value.starts_with(['[', '{'])
    {
        doc.push(SearchField::PublicIdentifier, value, &[]);
    }
}

type Relations = BTreeMap<String, Vec<ItemAssertion>>;
type Properties = BTreeMap<String, ItemProperties>;

fn targets(relations: &Relations) -> BTreeSet<String> {
    relations
        .values()
        .flatten()
        .map(|row| row.item.id.clone())
        .collect()
}

struct Reader<'a> {
    store: &'a Store,
    space: &'a ItemSpaceKey,
    version: &'a ItemReadVersion,
}

impl Reader<'_> {
    async fn properties(&self, ids: &BTreeSet<String>) -> Result<Properties, ConnectError> {
        let ids: Vec<_> = ids.iter().collect();
        let mut values = BTreeMap::new();
        for batch in ids.chunks(INPUT_BATCH) {
            let page = self
                .store
                .item_properties(
                    self.space,
                    &ItemPropertyReadRequest {
                        owners: batch
                            .iter()
                            .map(|id| ItemPropertyOwner::Item { id: (*id).clone() })
                            .collect(),
                        paths: [
                            EXTERNAL_ID_PROPERTY,
                            ALIASES_PROPERTY,
                            SUMMARY_PROPERTY,
                            PRESENTATION_FACTS,
                            SOURCE_REL_PATH,
                        ]
                        .into_iter()
                        .map(|property| vec![property.into()])
                        .collect(),
                        expected: self.version.clone(),
                    },
                )
                .await
                .map_err(item_error)?;
            for entry in page.entries {
                let ItemPropertyOwner::Item { id } = entry.owner else {
                    return Err(ConnectError::internal("unexpected search property owner"));
                };
                values.insert(
                    id,
                    entry
                        .values
                        .into_iter()
                        .filter_map(|value| {
                            let key = value.path.into_iter().next()?;
                            Some((key, value.value?))
                        })
                        .collect(),
                );
            }
        }
        Ok(values)
    }

    async fn related(
        &self,
        ids: &BTreeSet<String>,
        relation: &str,
        direction: ItemRelationDirection,
        types: &[&str],
    ) -> Result<Relations, ConnectError> {
        let ids: Vec<_> = ids.iter().collect();
        let mut rows = Relations::new();
        // The selection budget allows 128 target IDs. Only the source predicate uses IDs.
        for batch in ids.chunks(MAX_ITEM_PAGE as usize) {
            let mut request = ItemAssertionRequest {
                selection: ItemAssertionSelection {
                    scope: ItemSelectionScope {
                        selection: ItemSelection::Query {
                            query: ItemQuery {
                                scope: ItemQueryScope::All,
                                predicate: ItemPredicate::Ids {
                                    ids: batch.iter().map(|id| (*id).clone()).collect(),
                                },
                                order: Vec::new(),
                            },
                        },
                        groups: Vec::new(),
                        unit_predicate: ItemPredicate::default(),
                        generation: "trove:catalog-search".into(),
                    },
                    groups: Vec::new(),
                    dates: None,
                    expected: self.version.clone(),
                    steps: vec![DateRelationStep {
                        relation: relation.into(),
                        direction,
                        edge_predicate: ItemEdgePredicate::default(),
                        target_predicate: if types.is_empty() {
                            ItemPredicate::default()
                        } else {
                            item_types(types)
                        },
                    }],
                },
                identity: None,
                order: Vec::new(),
                limit: MAX_ITEM_PAGE,
                after: String::new(),
            };
            loop {
                let page = self
                    .store
                    .item_selection_assertions(self.space, &request)
                    .await
                    .map_err(item_error)?;
                for entry in page.entries {
                    rows.entry(entry.unit_id.clone()).or_default().push(entry);
                }
                if !page.has_more {
                    break;
                }
                request.after = page.through;
            }
        }
        Ok(rows)
    }

    async fn directory_ancestry(
        &self,
        mut frontier: BTreeSet<String>,
    ) -> Result<Relations, ConnectError> {
        let mut seen = frontier.clone();
        let mut parents = Relations::new();
        for _ in 0..MAX_PATH_DEPTH {
            if frontier.is_empty() {
                return Ok(parents);
            }
            let page = self
                .related(
                    &frontier,
                    DIRECTORY_RELATION,
                    ItemRelationDirection::Incoming,
                    &[DIRECTORY_TYPE],
                )
                .await?;
            frontier = targets(&page)
                .into_iter()
                .filter(|id| seen.insert(id.clone()))
                .collect();
            parents.extend(page);
        }
        Err(ConnectError::resource_exhausted(
            "catalog directory path depth exceeded",
        ))
    }
}

struct Labels {
    authors: Relations,
    tags: Relations,
    aliases: Relations,
    profiles: Relations,
    bodies: Relations,
    properties: Properties,
}

impl Labels {
    async fn load(
        reader: &Reader<'_>,
        summaries: &[ItemSummary],
        file_ids: &BTreeSet<String>,
    ) -> Result<Self, ConnectError> {
        use ItemRelationDirection::{Incoming, Outgoing};
        let ids = |ty| {
            summaries
                .iter()
                .filter(|item| item_type(item, ty))
                .map(|item| item.id.clone())
                .collect::<BTreeSet<_>>()
        };
        let work_ids = ids(WORK_TYPE);
        let authors = reader
            .related(&work_ids, AUTHORED_RELATION, Incoming, &[AUTHOR_TYPE])
            .await?;
        let tags = reader
            .related(&work_ids, WORK_TAG_RELATION, Outgoing, &[TAG_TYPE])
            .await?;
        let bodies = reader
            .related(&work_ids, HAS_BODY_RELATION, Outgoing, &[WORK_BODY_TYPE])
            .await?;
        let mut tag_ids = ids(TAG_TYPE);
        tag_ids.extend(targets(&tags));
        let mut aliases = reader
            .related(&tag_ids, TAG_ALIAS_RELATION, Incoming, &[TAG_TYPE])
            .await?;
        for (id, related) in reader
            .related(&tag_ids, TAG_ALIAS_RELATION, Outgoing, &[TAG_TYPE])
            .await?
        {
            aliases.entry(id).or_default().extend(related);
        }
        let mut author_ids = ids(PUBLIC_IDENTITY_TYPE);
        author_ids.extend(targets(&authors));
        let mut profiles = reader
            .related(
                &author_ids,
                PERSON_IDENTITY_RELATION,
                Incoming,
                &[PERSON_TYPE],
            )
            .await?;
        author_ids.extend(ids(PERSON_TYPE));
        for (id, related) in reader
            .related(
                &author_ids,
                PERSON_IDENTITY_RELATION,
                Outgoing,
                &[PUBLIC_IDENTITY_TYPE],
            )
            .await?
        {
            profiles.entry(id).or_default().extend(related);
        }
        let mut property_ids: BTreeSet<_> = summaries.iter().map(|item| item.id.clone()).collect();
        // A canonical File's original title and properties may belong to a
        // hidden binding. File inputs come from its current occurrences.
        property_ids.retain(|id| !file_ids.contains(id));
        for rel in [&authors, &tags, &aliases, &profiles] {
            property_ids.extend(targets(rel));
        }
        Ok(Self {
            authors,
            tags,
            aliases,
            profiles,
            bodies,
            properties: reader.properties(&property_ids).await?,
        })
    }

    fn labels(
        &self,
        doc: &mut Document,
        field: SearchField,
        item: &ItemSummary,
        evidence: &[String],
    ) {
        doc.push(field, &item.title, evidence);
        if let Some(properties) = self.properties.get(&item.id) {
            for alias in alias_values(properties) {
                doc.push(field, alias, evidence);
            }
        }
    }

    fn apply(&self, doc: &mut Document, item: &ItemSummary) {
        doc.push(SearchField::Title, &item.title, &[]);
        if let Some(properties) = self.properties.get(&item.id) {
            identifiers(doc, properties);
            for alias in alias_values(properties) {
                doc.push(SearchField::Alias, alias, &[]);
            }
            push_presentation(doc, properties, &[], false);
            if doc.kind == SearchKind::Work
                && let Some(summary) = properties.get(SUMMARY_PROPERTY).and_then(Value::as_str)
            {
                doc.push(SearchField::Summary, summary, &[]);
            }
        }
        if doc.kind == SearchKind::Work {
            for body in self.bodies.get(&item.id).into_iter().flatten() {
                doc.push_body_item(body.item.id.clone());
            }
        }
        for relations in [&self.aliases, &self.profiles] {
            for peer in relations.get(&item.id).into_iter().flatten() {
                self.labels(
                    doc,
                    SearchField::Alias,
                    &peer.item,
                    std::slice::from_ref(&peer.item.id),
                );
            }
        }
        for (field, links, aliases) in [
            (SearchField::Author, &self.authors, &self.profiles),
            (SearchField::Tag, &self.tags, &self.aliases),
        ] {
            for peer in links.get(&item.id).into_iter().flatten() {
                self.labels(doc, field, &peer.item, std::slice::from_ref(&peer.item.id));
                for alias in aliases.get(&peer.item.id).into_iter().flatten() {
                    self.labels(
                        doc,
                        field,
                        &alias.item,
                        &[peer.item.id.clone(), alias.item.id.clone()],
                    );
                }
            }
        }
    }
}

struct Occurrences {
    bindings: Relations,
    works: Relations,
    artifact_properties: Properties,
    locations: Relations,
    location_properties: Properties,
}

impl Occurrences {
    async fn load(reader: &Reader<'_>, files: &BTreeSet<String>) -> Result<Self, ConnectError> {
        use ItemRelationDirection::{Incoming, Outgoing};
        let bindings = reader
            .related(files, ARTIFACT_FILE_RELATION, Incoming, &[ARTIFACT_TYPE])
            .await?;
        let artifact_ids = targets(&bindings);
        let works = reader
            .related(
                &artifact_ids,
                WORK_ARTIFACT_RELATION,
                Incoming,
                &[WORK_TYPE],
            )
            .await?;
        let locations = reader
            .related(
                &artifact_ids,
                LOCATED_AT_RELATION,
                Outgoing,
                &[SOURCE_LOCATION_TYPE],
            )
            .await?;
        let artifact_properties = reader.properties(&artifact_ids).await?;
        let location_properties = reader.properties(&targets(&locations)).await?;
        Ok(Self {
            bindings,
            works,
            artifact_properties,
            locations,
            location_properties,
        })
    }

    fn apply(&self, doc: &mut Document, item: &ItemSummary) {
        for binding in self.bindings.get(&item.id).into_iter().flatten() {
            for work in self.works.get(&binding.item.id).into_iter().flatten() {
                let evidence = [binding.item.id.clone(), work.item.id.clone()];
                doc.push(SearchField::FileName, &binding.edge.name, &evidence);
                push_presentation(doc, &binding.edge.properties, &evidence, true);
                if let Some(art_props) = self.artifact_properties.get(&binding.item.id) {
                    push_presentation(doc, art_props, &evidence, true);
                }
                for location in self.locations.get(&binding.item.id).into_iter().flatten() {
                    if let Some(loc_props) = self.location_properties.get(&location.item.id) {
                        push_presentation(
                            doc,
                            loc_props,
                            &[
                                location.item.id.clone(),
                                binding.item.id.clone(),
                                work.item.id.clone(),
                            ],
                            true,
                        );
                    }
                }
            }
        }
    }
}

fn directory_fields(doc: &mut Document, parents: &Relations, id: &str) {
    let incoming = |child: &str| parents.get(child).map(Vec::as_slice).unwrap_or_default();
    let name_field = if doc.kind == SearchKind::File {
        SearchField::FileName
    } else {
        SearchField::Alias
    };
    for edge in incoming(id) {
        let name = field_value(&edge.edge.name);
        if !name.is_empty() {
            doc.fields.push(Field::new(
                name_field,
                name,
                std::slice::from_ref(&edge.item.id),
                Some(DirectoryField::Name),
            ));
        }
    }

    // Each directory can be a browse root. Keep the suffix from that root
    // and the exact chain of live parents that supplies its components.
    // The adjacency reader pages through wide branches. Depth-first iteration
    // retains only one path and one iterator per level.
    let mut pending = vec![incoming(id).iter()];
    let mut evidence = Vec::new();
    let mut components = Vec::new();
    while let Some(edges) = pending.last_mut() {
        let Some(edge) = edges.next() else {
            pending.pop();
            evidence.pop();
            components.pop();
            continue;
        };
        if edge.item.id == id || evidence.contains(&edge.item.id) {
            continue;
        }
        evidence.push(edge.item.id.clone());
        components.push(edge.edge.name.as_str());
        let ancestors = incoming(&edge.item.id);
        let library_root = ancestors.is_empty();
        // The direct name already indexes a single-component placement.
        if components.len() > 1 {
            let path = components
                .iter()
                .rev()
                .copied()
                .collect::<Vec<_>>()
                .join("/");
            if valid_path(&path) {
                doc.fields.push(Field::new(
                    SearchField::RelativePath,
                    field_value(&path),
                    &evidence,
                    Some(DirectoryField::Path { library_root }),
                ));
            }
        }
        pending.push(ancestors.iter());
    }
}

pub(super) async fn documents(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    summaries: Vec<ItemSummary>,
) -> Result<Vec<Document>, ConnectError> {
    let summaries: Vec<_> = summaries
        .into_iter()
        .filter(|item| kind(item).is_some())
        .collect();
    let reader = Reader {
        store,
        space,
        version,
    };
    let file_ids = summaries
        .iter()
        .filter(|item| item.kind == ItemContentKind::File)
        .map(|item| item.id.clone())
        .collect();
    let path_ids = summaries
        .iter()
        .filter(|item| item.kind == ItemContentKind::File || item_type(item, DIRECTORY_TYPE))
        .map(|item| item.id.clone())
        .collect();
    let labels = Labels::load(&reader, &summaries, &file_ids).await?;
    let occurrences = Occurrences::load(&reader, &file_ids).await?;
    let paths = reader.directory_ancestry(path_ids).await?;
    let mut documents = Vec::new();
    for item in &summaries {
        let kind = kind(item).expect("searchable kind was checked");
        let mut doc = Document {
            item_id: item.id.clone(),
            kind,
            fields: Vec::new(),
            extra_dependencies: Vec::new(),
            body_items: Vec::new(),
            body_keys: BTreeSet::new(),
            body_literals: BTreeMap::new(),
        };
        if kind == SearchKind::File {
            occurrences.apply(&mut doc, item);
        } else {
            labels.apply(&mut doc, item);
            // Stream each owned `trove:work_body` one at a time, releasing the
            // raw String immediately after extracting its posting keys.
            let body_ids = doc.body_items.clone();
            for body_id in body_ids {
                let key = ItemBodyKey {
                    space: reader.space.clone(),
                    item_id: body_id,
                };
                match reader.store.item_body_get(&key).await {
                    Ok(snapshot) => {
                        if snapshot.state.availability == ItemBodyAvailability::Ready
                            && let Some(text) = snapshot.text
                        {
                            doc.index_body_text(&text);
                        }
                    }
                    Err(ItemError::NotFound | ItemError::BodyNotReady) => {}
                    Err(error) => return Err(item_error(error)),
                }
            }
        }
        directory_fields(&mut doc, &paths, &item.id);
        if !doc.fields.is_empty() || !doc.body_keys.is_empty() || !doc.body_items.is_empty() {
            documents.push(doc);
        }
    }
    Ok(documents)
}

/// Discover new witnesses as well as those recorded by a previous projection.
/// For example, a restored Binding or an added alias can make a previously
/// absent field discoverable and has no reverse-index row yet.
pub(super) async fn affected_by_edges(
    store: &Store,
    space: &ItemSpaceKey,
    version: &ItemReadVersion,
    touched: &BTreeSet<String>,
) -> Result<BTreeSet<String>, ConnectError> {
    use ItemRelationDirection::{Incoming, Outgoing};
    let reader = Reader {
        store,
        space,
        version,
    };
    let mut affected = BTreeSet::new();
    let mut tags = touched.clone();
    let mut authors = touched.clone();
    let mut artifacts = touched.clone();
    for direction in [Incoming, Outgoing] {
        tags.extend(targets(
            &reader
                .related(touched, TAG_ALIAS_RELATION, direction, &[TAG_TYPE])
                .await?,
        ));
    }
    for (relation, direction, types, into) in [
        (
            PERSON_IDENTITY_RELATION,
            Outgoing,
            &[PUBLIC_IDENTITY_TYPE][..],
            &mut authors,
        ),
        (
            WORK_ARTIFACT_RELATION,
            Outgoing,
            &[ARTIFACT_TYPE][..],
            &mut artifacts,
        ),
    ] {
        into.extend(targets(
            &reader.related(touched, relation, direction, types).await?,
        ));
    }
    artifacts.extend(targets(
        &reader
            .related(touched, LOCATED_AT_RELATION, Incoming, &[ARTIFACT_TYPE])
            .await?,
    ));
    for (ids, relation, direction, types) in [
        (&tags, WORK_TAG_RELATION, Incoming, &[WORK_TYPE][..]),
        (&authors, AUTHORED_RELATION, Outgoing, &[WORK_TYPE][..]),
        (touched, HAS_BODY_RELATION, Incoming, &[WORK_TYPE][..]),
        (&artifacts, ARTIFACT_FILE_RELATION, Outgoing, &[][..]),
    ] {
        affected.extend(targets(
            &reader.related(ids, relation, direction, types).await?,
        ));
    }
    // A previously hidden directory can make an otherwise unchanged subtree
    // visible when restored. Walking current children also covers moved paths.
    let ids: Vec<_> = touched.iter().cloned().collect();
    for chunk in ids.chunks(INPUT_BATCH) {
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemPredicate::Ids {
                        ids: chunk.to_vec(),
                    },
                    item_types(&[DIRECTORY_TYPE]),
                ],
            },
            order: Vec::new(),
        };
        let dirs = store
            .item_query_checked(space, version, &query, "", INPUT_BATCH as u32)
            .await
            .map_err(item_error)?;
        for dir in dirs.entries {
            let query = ItemQuery {
                scope: ItemQueryScope::Reachable {
                    root: dir.item.id,
                    relation: DIRECTORY_RELATION.into(),
                    direction: Outgoing,
                    depth: ItemQueryDepth::All,
                    include_self: false,
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            };
            let mut after = String::new();
            loop {
                let page = store
                    .item_query_checked(space, version, &query, &after, MAX_ITEM_PAGE)
                    .await
                    .map_err(item_error)?;
                affected.extend(page.entries.into_iter().map(|entry| entry.item.id));
                if !page.has_more {
                    break;
                }
                after = page.through;
            }
        }
    }
    Ok(affected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_windows_cover_uncapped_body_and_preserve_boundary_spanning_terms() {
        // Place a phrase squarely across the 1024-char window boundary and deep keywords past 22 KiB.
        let prefix = "alpha ".repeat(169); // ~1014 chars
        let mut body = String::new();
        body.push_str(&prefix);
        body.push_str("crimson horizon ");
        body.push_str(&"fillerword ".repeat(2200)); // > 24 KiB
        body.push_str("deeparchivebeacon 星海档案馆");
        assert!(body.len() > 22_000);

        let mut windows = Vec::new();
        for_each_body_window(&body, |window, is_whole| {
            assert!(!is_whole);
            windows.push(window.to_owned());
        });
        assert!(
            windows.len() > 20,
            "must not truncate past 16 chunks, got {}",
            windows.len()
        );
        assert!(
            windows.iter().any(|w| w.contains("crimson horizon")),
            "overlapping windows must preserve phrases crossing 1024-char boundaries"
        );
        assert!(
            windows.iter().any(|w| w.contains("deeparchivebeacon")),
            "deep ASCII tail past 22 KiB must be indexed"
        );
        assert!(
            windows.iter().any(|w| w.contains("星海档案馆")),
            "deep Han tail past 22 KiB must be indexed"
        );
    }
}
