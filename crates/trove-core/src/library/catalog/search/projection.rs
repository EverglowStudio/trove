use super::{
    Rank, SearchEvidence, SearchField, SearchHit, SearchKind, item_error,
    text::{QueryText, SearchText},
};
use crate::library::catalog::{
    ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, EXTERNAL_ID_PROPERTY,
    PERSON_IDENTITY_RELATION, PERSON_TYPE, PUBLIC_IDENTITY_TYPE, TAG_ALIAS_RELATION, TAG_TYPE,
    WORK_ARTIFACT_RELATION, WORK_TAG_RELATION, WORK_TYPE,
    facts::{PRESENTATION_FACTS, SOURCE_REL_PATH},
    projection::SUMMARY_PROPERTY,
};
use crate::library::views::date_layout::{self, ASSIGNED_LEAF, FLAT_ALIAS_LEAF};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use weft_core::{ConnectError, items::*};
use weft_storage::Store;

pub const ALIASES_PROPERTY: &str = "trove:aliases";
const SOURCE_ARTIFACT: &str = "file-store:source_artifact";
const SOURCE_PATH: &str = "file-store:source_path";
const PATH_BLOB: &str = "file-store:path_blob";
const MAX_FIELD_CHARS: usize = 1024;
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

    pub fn keys(&self) -> BTreeSet<String> {
        let mut keys = BTreeSet::new();
        for field in &self.fields {
            field.text.keys(&mut keys);
        }
        keys
    }

    pub fn literal_priorities(&self) -> BTreeMap<String, i32> {
        let mut priorities = BTreeMap::<String, i32>::new();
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

    pub fn dependencies(&self) -> impl Iterator<Item = &String> {
        self.fields.iter().flat_map(|field| &field.evidence)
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
        for batch in ids.chunks(INPUT_BATCH) {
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
    path_bindings: Relations,
    path_sources: Relations,
    source_artifacts: Relations,
    source_properties: Properties,
}

impl Occurrences {
    async fn load(reader: &Reader<'_>, files: &BTreeSet<String>) -> Result<Self, ConnectError> {
        use ItemRelationDirection::{Incoming, Outgoing};
        let bindings = reader
            .related(files, ARTIFACT_FILE_RELATION, Incoming, &[ARTIFACT_TYPE])
            .await?;
        let works = reader
            .related(
                &targets(&bindings),
                WORK_ARTIFACT_RELATION,
                Incoming,
                &[WORK_TYPE],
            )
            .await?;
        let path_bindings = reader.related(files, PATH_BLOB, Incoming, &[]).await?;
        let path_sources = reader
            .related(&targets(&path_bindings), SOURCE_PATH, Incoming, &[])
            .await?;
        let source_ids = targets(&path_sources);
        let source_artifacts = reader
            .related(&source_ids, SOURCE_ARTIFACT, Outgoing, &[ARTIFACT_TYPE])
            .await?;
        let source_properties = reader.properties(&source_ids).await?;
        Ok(Self {
            bindings,
            works,
            path_bindings,
            path_sources,
            source_artifacts,
            source_properties,
        })
    }

    fn apply(&self, doc: &mut Document, item: &ItemSummary) {
        let mut owners = BTreeMap::<_, BTreeSet<_>>::new();
        for binding in self.bindings.get(&item.id).into_iter().flatten() {
            for work in self.works.get(&binding.item.id).into_iter().flatten() {
                let evidence = [binding.item.id.clone(), work.item.id.clone()];
                owners
                    .entry(&binding.item.id)
                    .or_default()
                    .insert(&work.item.id);
                doc.push(SearchField::FileName, &binding.edge.name, &evidence);
                for property in [ASSIGNED_LEAF, FLAT_ALIAS_LEAF] {
                    if let Some(key) = binding
                        .edge
                        .properties
                        .get(property)
                        .and_then(Value::as_str)
                    {
                        doc.push(
                            SearchField::FileName,
                            &date_layout::display_name(key),
                            &evidence,
                        );
                    }
                }
                if let Some(name) =
                    date_layout::historical_video_display_name(&binding.edge.properties)
                {
                    doc.push(SearchField::FileName, &name, &evidence);
                }
                push_presentation(doc, &binding.edge.properties, &evidence, true);
            }
        }
        for path in self.path_bindings.get(&item.id).into_iter().flatten() {
            for source in self.path_sources.get(&path.item.id).into_iter().flatten() {
                let Some(properties) = self.source_properties.get(&source.item.id) else {
                    continue;
                };
                for artifact in self
                    .source_artifacts
                    .get(&source.item.id)
                    .into_iter()
                    .flatten()
                {
                    for work in owners.get(&artifact.item.id).into_iter().flatten() {
                        push_presentation(
                            doc,
                            properties,
                            &[
                                path.item.id.clone(),
                                source.item.id.clone(),
                                artifact.item.id.clone(),
                                (*work).clone(),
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
        };
        if kind == SearchKind::File {
            occurrences.apply(&mut doc, item);
        } else {
            labels.apply(&mut doc, item);
        }
        directory_fields(&mut doc, &paths, &item.id);
        if !doc.fields.is_empty() {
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
    let mut paths = touched.clone();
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
        (SOURCE_PATH, Outgoing, &[][..], &mut paths),
    ] {
        into.extend(targets(
            &reader.related(touched, relation, direction, types).await?,
        ));
    }
    for (ids, relation, direction, types) in [
        (&tags, WORK_TAG_RELATION, Incoming, &[WORK_TYPE][..]),
        (&authors, AUTHORED_RELATION, Outgoing, &[WORK_TYPE][..]),
        (&artifacts, ARTIFACT_FILE_RELATION, Outgoing, &[][..]),
        (&paths, PATH_BLOB, Outgoing, &[][..]),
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
