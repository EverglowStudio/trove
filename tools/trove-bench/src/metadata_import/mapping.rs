//! Content records and source assertions, independent of local file availability.
use super::{
    Failure, Result, digest,
    source::{Row, Source, reference_key},
    source_records::{Anchor, properties},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    ItemMutation, ItemProperties, ItemRef,
    catalog::{self, Assertion, ExternalId, Record, facts::*, normalize::*},
};
use unicode_normalization::UnicodeNormalization;
use weft_core::items::{
    DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemFile, ItemOrderTarget,
    MAX_ITEM_TITLE_BYTES,
};

pub const ASSERTION_KEY: &str = "file-store:assertion";

/// Source evidence and normalized fact bundles are replaced as whole observations.
/// Other properties, including custom editable metadata, retain their normal CRDT trees.
pub fn initial_property_registers() -> ItemMutation {
    ItemMutation::InitialAtomicProperties {
        keys: [
            super::source_records::ROW_KEY,
            super::source_records::RECORD_KEY,
            DATE_FACTS,
            PRESENTATION_FACTS,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
    }
}

fn source_facts(source_id: &str, row: &Row) -> Result<SourceFacts> {
    Ok(SourceFacts {
        provider: row
            .text("provider_id")
            .or(metadata_text(row, "/external_media/provider")?)
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        key: serde_json::to_string(&(source_id, row.table.name, &row.key))
            .map_err(|_| Failure("encoding"))?,
    })
}

fn metadata_text<'a>(row: &'a Row, pointer: &str) -> Result<Option<&'a str>> {
    match row.metadata(pointer) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(Failure("source_value")),
    }
}

fn provider_role(provider: Option<&str>, file_id: Option<&str>) -> Option<MediaRole> {
    match (provider, file_id) {
        (Some(provider), Some(id))
            if id.starts_with(provider)
                && id.as_bytes().get(provider.len()) == Some(&b':')
                && id.ends_with(":ugoira:archive") =>
        {
            Some(MediaRole::Ugoira)
        }
        (Some(provider), Some(id))
            if id.starts_with(provider)
                && id.as_bytes().get(provider.len()) == Some(&b':')
                && id.contains(":file:") =>
        {
            Some(MediaRole::Attachment)
        }
        _ => None,
    }
}

/// Keep the raw ordinal in file-store:row. A positive display page number needs
/// explicit page evidence, never an assumed default or a generic raw ordinal.
fn artifact_presentation(row: &Row) -> Result<(PresentationFacts, Option<i64>, Option<MediaRole>)> {
    let provider = metadata_text(row, "/external_media/provider")?;
    let file_id = metadata_text(row, "/external_media/identity/provider_file_id")?;
    let role = provider_role(provider, file_id);
    let index = match row.metadata("/external_media/media/index") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_i64()
                .filter(|index| *index >= 0)
                .ok_or(Failure("source_value"))?,
        ),
    };
    let page = if role.is_none() && row.text("kind") == Some("image") {
        let explicit = file_id
            .and_then(|id| id.rsplit_once(":page:"))
            .and_then(|(_, number)| number.parse::<i64>().ok())
            .filter(|number| *number > 0);
        match explicit {
            Some(page) => Some(page),
            None => index
                .map(|index| index.checked_add(1).ok_or(Failure("source_value")))
                .transpose()?,
        }
    } else {
        None
    };
    let original = metadata_text(row, "/external_media/media/local_filename")?
        .or(row.text("original_filename"));
    Ok((
        PresentationFacts {
            original_name: original.map(str::to_owned),
            provider_work_id: metadata_text(row, "/external_media/identity/provider_item_id")?
                .map(str::to_owned),
            provider_file_id: file_id.map(str::to_owned),
            raw_kind: row.text("kind").map(str::to_owned),
            ..PresentationFacts::default()
        },
        page,
        role,
    ))
}

fn origin(source: &SourceFacts, field: &str) -> FactOrigin {
    FactOrigin {
        source_key: source.key.clone(),
        field: field.into(),
    }
}

pub(super) fn effective_artifact_import(source: &SourceFacts, row: &Row) -> TimeFact {
    let field = TimeField::LatestImport;
    let normalize = |pointer, input| {
        normalize_time(
            field,
            input,
            origin(source, &format!("metadata_json#{pointer}")),
            None,
        )
    };
    for pointer in [
        "/local_import/imported_at",
        "/local_import/last_imported_at",
        "/external_media/download/imported_at",
        "/download/imported_at",
    ] {
        let Some(raw) = row.metadata(pointer).and_then(Value::as_str) else {
            continue;
        };
        let input = TimeInput::Text(raw.into());
        let fact = normalize(pointer, Some(input.clone()));
        if matches!(
            fact.value,
            TimeValue::Instant { .. } | TimeValue::CivilDate { .. }
        ) {
            return fact;
        }
        // The source date view used a valid civil prefix when the value had no
        // usable UTC offset. Preserve that source date and its original text.
        if let Some(prefix) = raw.trim().get(..10) {
            let mut fact = normalize(pointer, Some(TimeInput::Text(prefix.into())));
            if matches!(fact.value, TimeValue::CivilDate { .. }) {
                fact.raw = Some(input);
                return fact;
            }
        }
    }
    normalize("/local_import/last_imported_at", None)
}

fn row_facts(source_id: &str, row: &Row) -> Result<Facts> {
    let source = source_facts(source_id, row)?;
    let mut facts = Facts {
        source: Some(source.clone()),
        ..Facts::default()
    };
    let time_fields: &[(TimeField, &str)] = match row.table.name {
        "resources" => &[
            (TimeField::Published, "published_at"),
            (TimeField::ContentCreated, "remote_created_at"),
            (TimeField::ContentModified, "remote_updated_at"),
            (TimeField::RecordModified, "updated_at"),
        ],
        "persons" | "actor_accounts" | "artifacts" | "artifact_sources" | "views" => {
            &[(TimeField::RecordModified, "updated_at")]
        }
        "artifact_blobs" => &[(TimeField::BindingImported, "imported_at")],
        "taggings" => &[(TimeField::SiteObserved, "observed_at")],
        _ => &[],
    };
    for (field, column) in time_fields {
        facts.times.push(normalize_time(
            *field,
            row.text(column).map(|value| TimeInput::Text(value.into())),
            origin(&source, column),
            None,
        ));
    }
    if matches!(row.table.name, "artifacts" | "view_nodes") {
        // These are saved local-import observations on this exact source row.
        // First is the source's retained first observation, not an assertion
        // about unrecorded history. Last changes only with a real source upsert.
        // Do not copy either timestamp onto a Work, Blob or binding assertion.
        for (field, pointer, nanoseconds) in [
            (
                TimeField::FirstImport,
                "/local_import/first_imported_at",
                false,
            ),
            (
                TimeField::LatestImport,
                "/local_import/last_imported_at",
                false,
            ),
            (
                TimeField::FilesystemBirth,
                "/local_import/filesystem/source_created_time_ns",
                true,
            ),
            (
                TimeField::FilesystemMtime,
                "/local_import/filesystem/source_modified_time_ns",
                true,
            ),
        ] {
            if field == TimeField::LatestImport && row.table.name == "artifacts" {
                facts.times.push(effective_artifact_import(&source, row));
                continue;
            }
            let raw = match row.metadata(pointer) {
                None | Some(Value::Null) => None,
                Some(value) if nanoseconds => Some(TimeInput::EpochNanoseconds(
                    value.as_i64().ok_or(Failure("source_value"))?,
                )),
                Some(value) => Some(TimeInput::Text(
                    value.as_str().ok_or(Failure("source_value"))?.into(),
                )),
            };
            facts.times.push(normalize_time(
                field,
                raw,
                origin(&source, &format!("metadata_json#{pointer}")),
                None,
            ));
        }
    }
    if row.table.name == "provider_tags" {
        // Incomplete identities stay raw, never collapse into a fabricated tuple.
        if let (Some(provider), Some(namespace), Some(name)) = (
            row.text("provider_id"),
            row.text("namespace"),
            row.text("normalized_name"),
        ) {
            facts.provider_tag = Some(ProviderTagIdentity {
                provider: provider.into(),
                namespace: namespace.into(),
                normalized_name: name.into(),
            });
        }
    }
    if matches!(
        row.table.name,
        "resources" | "artifacts" | "artifact_variants"
    ) {
        let mime = row.text("mime_type").and_then(normalize_mime);
        let artifact = (row.table.name == "artifacts")
            .then(|| artifact_presentation(row))
            .transpose()?;
        facts.media = Some(MediaFacts {
            kind: normalize_kind(row.text("kind"), mime.as_deref()),
            mime,
            role: MediaRole::Unknown,
            display_unit_ref: None,
            page_ordinal: artifact.as_ref().and_then(|(_, page, _)| *page),
        });
        let mut presentation = artifact
            .map(|(presentation, _, _)| presentation)
            .unwrap_or_else(|| PresentationFacts {
                original_name: row.text("original_filename").map(str::to_owned),
                provider_file_id: row.text("provider_file_id").map(str::to_owned),
                raw_kind: row.text("kind").map(str::to_owned),
                ..PresentationFacts::default()
            });
        if let Some(mime) = row.text("mime_type") {
            presentation.mime_observations.push(MimeObservation {
                raw: mime.into(),
                source_record: origin(&source, "mime_type"),
            });
        }
        facts.presentation = Some(presentation);
    }
    if row.table.name == "artifact_sources" {
        facts.presentation = Some(PresentationFacts {
            source_relative_path: row.text("rel_path").map(str::to_owned),
            ..PresentationFacts::default()
        });
    }
    Ok(facts)
}

fn entity_properties(source_id: &str, row: &Row) -> Result<ItemProperties> {
    let mut out = properties(source_id, row);
    out.extend(fact_properties(&row_facts(source_id, row)?).map_err(|_| Failure("source_facts"))?);
    if row.table.name == "artifact_sources"
        && let Some(path) = row.text("rel_path")
    {
        out.insert(SOURCE_REL_PATH.into(), Value::String(path.into()));
        out.insert(
            SOURCE_DIR_COMPONENTS.into(),
            serde_json::to_value(source_directory_components(path))
                .map_err(|_| Failure("encoding"))?,
        );
    }
    out.extend(row.date_properties.clone());
    Ok(out)
}

// Bound presentation text only; source fields and fingerprints remain complete.
fn display_text(value: &str) -> String {
    value[..value.floor_char_boundary(MAX_ITEM_TITLE_BYTES)].to_owned()
}

/// Pure relationship rows use this existing assertion as their full-row anchor.
/// Keep the slot explicit: changing the order of derived links must not change
/// source ownership. All other allowlisted rows already have their own Item.
pub fn source_slot(row: &Row) -> Option<&'static str> {
    match row.table.name {
        "artifact_blobs" => Some("blob"),
        "artifact_links" | "resource_edges" => Some("assertion"),
        "person_actor_links" => Some("identity"),
        "resource_actor_roles" => Some("authored"),
        "tag_edges" if row.text("relation") == Some("broader") => Some("parent"),
        "tag_edges" => Some("relation"),
        "taggings" => Some("tag"),
        "view_edges" => Some("entry"),
        "view_edge_sources" => Some("source"),
        _ => None,
    }
}

pub fn entity(source_id: &str, row: &Row) -> Result<Option<ItemMutation>> {
    let product_type = match row.table.name {
        "persons" => Some((catalog::PERSON_TYPE, "preferred_name")),
        "actor_accounts" => Some((catalog::PUBLIC_IDENTITY_TYPE, "display_name")),
        "resources" => Some((catalog::WORK_TYPE, "title")),
        "tag_concepts" => Some((catalog::TAG_TYPE, "label")),
        "provider_tags" => Some((catalog::TAG_TYPE, "display_name")),
        "tag_aliases" => Some((catalog::TAG_TYPE, "alias")),
        _ => None,
    };
    if let Some((type_id, title_field)) = product_type {
        let title = row
            .text(title_field)
            .or_else(|| match row.table.name {
                "actor_accounts" => row.text("username"),
                "provider_tags" => row.text("raw_name"),
                _ => None,
            })
            .unwrap_or("");
        return catalog::record_mutation(
            "record".into(),
            Record {
                type_id: type_id.into(),
                title: display_text(title),
                external_id: Some(ExternalId {
                    namespace: format!("{source_id}/{}", row.table.name),
                    value: row.key.clone(),
                }),
                properties: entity_properties(source_id, row)?,
            },
        )
        .map(Some)
        .map_err(|_| Failure("catalog_record"));
    }
    let (types, title, file) = match row.table.name {
        "blobs" => {
            let hash = row.required_text("hash")?.to_owned();
            if hash.len() != 64 || !hash.bytes().all(|value| value.is_ascii_hexdigit()) {
                return Err(Failure("source_hash"));
            }
            let size = u64::try_from(row.required_integer("size_bytes")?)
                .map_err(|_| Failure("source_value"))?;
            (
                vec!["trove:file", "file-store:blob"],
                "",
                Some(ItemFile {
                    hash,
                    size,
                    media_type: "application/octet-stream".into(),
                }),
            )
        }
        "artifacts" => (
            vec!["file-store:artifact"],
            row.text("original_filename").unwrap_or(""),
            None,
        ),
        "artifact_variants" => (vec!["file-store:artifact_variant"], "", None),
        "views" => (
            vec![DIRECTORY_TYPE, "trove:folder", "file-store:view"],
            row.required_text("name")?,
            None,
        ),
        "view_nodes" => {
            let mut types = vec!["file-store:view_node"];
            if row.has_view_children
                || matches!(
                    row.text("node_kind"),
                    Some("virtual_dir" | "collection" | "query")
                )
            {
                types.extend([DIRECTORY_TYPE, "trove:folder"]);
            }
            (types, row.text("default_name").unwrap_or(""), None)
        }
        "artifact_sources" => (vec!["file-store:artifact_source"], "", None),
        "provider_tag_mappings" => (vec!["file-store:tag_mapping"], "", None),
        "view_paths" => (vec!["file-store:view_path"], "", None),
        _ => return Ok(None),
    };
    Ok(Some(ItemMutation::Create {
        temp_id: "record".into(),
        kind: if file.is_some() {
            ItemContentKind::File
        } else {
            ItemContentKind::Metadata
        },
        types: types.into_iter().map(str::to_owned).collect(),
        title: display_text(title),
        properties: entity_properties(source_id, row)?,
        file,
    }))
}

#[derive(Clone)]
pub struct Reference {
    pub table: &'static str,
    pub key: String,
    // A source relationship can refer to an edge rather than an Item.
    pub phase: &'static str,
}

impl Reference {
    fn integer(table: &'static str, id: i64) -> Result<Self> {
        Ok(Self {
            table,
            key: reference_key(id)?,
            phase: "entity",
        })
    }

    fn text(table: &'static str, key: &str) -> Result<Self> {
        Ok(Self {
            table,
            key: reference_key(key)?,
            phase: "entity",
        })
    }

    fn current(row: &Row) -> Self {
        Self {
            table: row.table.name,
            key: row.key.clone(),
            phase: "entity",
        }
    }
}

pub struct Link {
    pub slot: &'static str,
    pub relation: String,
    pub source: Reference,
    pub target: Reference,
    pub name: String,
    pub role: Option<String>,
    pub entry: Option<Reference>,
    pub fact_refs: BTreeMap<&'static str, Reference>,
    // Bounded observations from this page's proven source chain, not full rows.
    pub presentation: Option<PresentationFacts>,
    pub source_provider: Option<String>,
    pub ordinal: Option<i64>,
    pub media_role: Option<MediaRole>,
}

fn link(
    slot: &'static str,
    relation: impl Into<String>,
    source: Reference,
    target: Reference,
) -> Link {
    Link {
        slot,
        relation: relation.into(),
        source,
        target,
        name: String::new(),
        role: None,
        entry: None,
        fact_refs: BTreeMap::new(),
        presentation: None,
        source_provider: None,
        ordinal: None,
        media_role: None,
    }
}

fn target_table(kind: &str) -> Result<&'static str> {
    match kind {
        "resource" => Ok("resources"),
        "artifact" => Ok("artifacts"),
        "actor_account" => Ok("actor_accounts"),
        "person" => Ok("persons"),
        "tag_concept" => Ok("tag_concepts"),
        "provider_tag" => Ok("provider_tags"),
        _ => Err(Failure("source_target_type")),
    }
}

pub async fn links_page(source: &Source, page: &[Row]) -> Result<Vec<Vec<Link>>> {
    let mut requested = BTreeMap::<&str, BTreeSet<i64>>::new();
    for row in page {
        let dependency = match row.table.name {
            "artifact_blobs" => Some(("artifacts", "artifact_id")),
            "view_edge_sources" => Some(("view_edges", "edge_id")),
            _ => None,
        };
        if let Some((table, field)) = dependency {
            requested
                .entry(table)
                .or_default()
                .insert(row.required_integer(field)?);
        }
        if row.table.name == "artifact_blobs"
            && let Some(id) = row.integer("variant_id")
        {
            requested.entry("artifact_variants").or_default().insert(id);
        }
        if matches!(row.table.name, "taggings" | "provider_tag_mappings")
            && let Some(id) = row.integer("provider_tag_id")
        {
            requested.entry("provider_tags").or_default().insert(id);
        }
    }
    let mut references = BTreeMap::new();
    for (table, ids) in requested {
        let ids = ids.into_iter().collect::<Vec<_>>();
        for (id, row) in source.by_ids(table, &ids).await? {
            references.insert((table, id), row);
        }
    }
    let resources = references
        .iter()
        .filter(|((table, _), _)| *table == "artifacts")
        .map(|(_, row)| row.required_integer("resource_id"))
        .collect::<Result<BTreeSet<_>>>()?;
    if !resources.is_empty() {
        for (id, row) in source
            .by_ids("resources", &resources.into_iter().collect::<Vec<_>>())
            .await?
        {
            references.insert(("resources", id), row);
        }
    }
    let paths = source.exact_source_paths(page).await?;
    page.iter()
        .map(|row| {
            let mut links = links_with_references(&source.source_id, row, &references)?;
            if row.table.name == "view_edge_sources" {
                let key = (
                    row.required_integer("edge_id")?,
                    row.required_integer("source_id")?,
                );
                if let Some(path) = paths.get(&key) {
                    links.push(link(
                        "source_path",
                        "file-store:source_path",
                        Reference::integer("artifact_sources", key.1)?,
                        Reference::integer("view_paths", *path)?,
                    ));
                }
            }
            Ok(links)
        })
        .collect()
}

#[cfg(test)]
pub async fn links(source: &Source, row: &Row) -> Result<Vec<Link>> {
    links_page(source, std::slice::from_ref(row))
        .await?
        .pop()
        .ok_or(Failure("source_reference"))
}

fn links_with_references(
    source_id: &str,
    row: &Row,
    references: &BTreeMap<(&str, i64), Row>,
) -> Result<Vec<Link>> {
    let mut out = Vec::new();
    let current = || Reference::current(row);
    let id = |table, field| Reference::integer(table, row.required_integer(field)?);
    match row.table.name {
        "actor_accounts" => {
            if let Some(target) = row.integer("merged_into_actor_account_id") {
                out.push(link(
                    "merged_into",
                    "file-store:merged_into",
                    current(),
                    Reference::integer("actor_accounts", target)?,
                ));
            }
        }
        "artifacts" => out.push(link(
            "resource",
            "file-store:artifact",
            id("resources", "resource_id")?,
            current(),
        )),
        "artifact_variants" => out.push(link(
            "variant",
            "file-store:variant",
            id("artifacts", "artifact_id")?,
            current(),
        )),
        "tag_aliases" => out.push(link(
            "alias",
            catalog::TAG_ALIAS_RELATION,
            current(),
            id("tag_concepts", "concept_id")?,
        )),
        "artifact_sources" => {
            out.push(link(
                "artifact",
                "file-store:source_artifact",
                current(),
                id("artifacts", "artifact_id")?,
            ));
            out.push(link(
                "view",
                "file-store:source_view",
                current(),
                id("views", "source_view_id")?,
            ));
        }
        "view_nodes" => {
            out.push(link(
                "view",
                "file-store:in_view",
                current(),
                id("views", "view_id")?,
            ));
            if let (Some(kind), Some(target)) = (row.text("target_type"), row.integer("target_id"))
            {
                out.push(link(
                    "target",
                    "file-store:target",
                    current(),
                    Reference::integer(target_table(kind)?, target)?,
                ));
            }
        }
        "artifact_blobs" => {
            let blob = Reference::text("blobs", row.required_text("blob_hash")?)?;
            out.push(link(
                "blob",
                "file-store:blob",
                id("artifacts", "artifact_id")?,
                blob.clone(),
            ));
            if let Some(variant) = row.integer("variant_id") {
                out.push(link(
                    "variant_blob",
                    "file-store:variant_blob",
                    Reference::integer("artifact_variants", variant)?,
                    blob.clone(),
                ));
            }
            // Source hashes are BLAKE3. This only creates File metadata, never a Ready fact.
            let artifact = references
                .get(&("artifacts", row.required_integer("artifact_id")?))
                .ok_or(Failure("source_reference"))?;
            let resource = references
                .get(&("resources", artifact.required_integer("resource_id")?))
                .ok_or(Failure("source_reference"))?;
            let variant = row
                .integer("variant_id")
                .map(|id| {
                    references
                        .get(&("artifact_variants", id))
                        .ok_or(Failure("source_reference"))
                })
                .transpose()?;
            if variant
                .is_some_and(|variant| variant.integer("artifact_id") != row.integer("artifact_id"))
            {
                return Err(Failure("variant_ownership"));
            }
            let primary = &mut out[0];
            primary.fact_refs.insert(
                "work",
                Reference::integer("resources", artifact.required_integer("resource_id")?)?,
            );
            if let Some(variant_id) = row.integer("variant_id") {
                primary.fact_refs.insert(
                    "variant",
                    Reference::integer("artifact_variants", variant_id)?,
                );
            }
            primary.source_provider = resource.text("provider_id").map(str::to_owned);
            let (mut presentation, ordinal, _) = artifact_presentation(artifact)?;
            if let Some(provider) = metadata_text(artifact, "/external_media/provider")?
                && Some(provider) != resource.text("provider_id")
            {
                // External identities stay on their Artifact/variant owners.
                // The actual Work keeps only generic binding observations.
                presentation = PresentationFacts {
                    original_name: artifact.text("original_filename").map(str::to_owned),
                    raw_kind: artifact.text("kind").map(str::to_owned),
                    raw_role: row.text("role").map(str::to_owned),
                    ..PresentationFacts::default()
                };
            } else {
                primary.ordinal = ordinal;
                presentation.provider_file_id = variant
                    .and_then(|row| row.text("provider_file_id"))
                    .map(str::to_owned)
                    .or(presentation.provider_file_id);
                presentation.raw_role = row.text("role").map(str::to_owned);
                // Semantic provider roles refine primary content only; explicit
                // preview/cover/sidecar roles cannot be promoted into the work.
                if normalize_role(row.text("role")) == MediaRole::Primary {
                    primary.media_role = provider_role(
                        primary.source_provider.as_deref(),
                        presentation.provider_file_id.as_deref(),
                    );
                    if primary.media_role.is_some() {
                        primary.ordinal = None;
                    }
                }
            }
            for owner in variant.into_iter().chain(std::iter::once(artifact)) {
                if let Some(mime) = owner.text("mime_type") {
                    presentation.mime_observations.push(MimeObservation {
                        raw: mime.into(),
                        source_record: origin(&source_facts(source_id, owner)?, "mime_type"),
                    });
                }
            }
            primary.presentation = Some(presentation);
            out.push(link(
                "work_file",
                catalog::WORK_FILE_RELATION,
                Reference::integer("resources", artifact.required_integer("resource_id")?)?,
                blob,
            ));
        }
        "artifact_links" => out.push(link(
            "assertion",
            "file-store:artifact_link",
            id("artifacts", "left_artifact_id")?,
            id("artifacts", "right_artifact_id")?,
        )),
        "resource_edges" => out.push(link(
            "assertion",
            "file-store:resource_edge",
            id("resources", "parent_resource_id")?,
            id("resources", "child_resource_id")?,
        )),
        "person_actor_links" => out.push(link(
            "identity",
            catalog::PERSON_IDENTITY_RELATION,
            id("persons", "person_id")?,
            id("actor_accounts", "actor_account_id")?,
        )),
        "resource_actor_roles" => {
            let mut authored = link(
                "authored",
                catalog::AUTHORED_RELATION,
                id("actor_accounts", "actor_account_id")?,
                id("resources", "resource_id")?,
            );
            authored.role = Some(row.required_text("role")?.to_owned());
            out.push(authored);
        }
        "provider_tag_mappings" => {
            out.push(link(
                "provider",
                "file-store:mapping_provider",
                current(),
                id("provider_tags", "provider_tag_id")?,
            ));
            if let Some(concept) = row.integer("concept_id") {
                out.push(link(
                    "concept",
                    "file-store:mapping_concept",
                    current(),
                    Reference::integer("tag_concepts", concept)?,
                ));
                out.push(link(
                    "alias",
                    catalog::TAG_ALIAS_RELATION,
                    id("provider_tags", "provider_tag_id")?,
                    Reference::integer("tag_concepts", concept)?,
                ));
            }
            if let Some(scope) = row.integer("scope_concept_id") {
                out.push(link(
                    "scope",
                    "file-store:mapping_scope",
                    current(),
                    Reference::integer("tag_concepts", scope)?,
                ));
            }
        }
        "tag_edges" => {
            let relation = row.required_text("relation")?;
            // file-store's resource-graph-provider-design/spec.md defines broader
            // as parent = broader, child = narrower. Implies/related are separate
            // assertions; unknown spellings must not manufacture a hierarchy.
            if relation == "broader" {
                out.push(link(
                    "parent",
                    catalog::TAG_PARENT_RELATION,
                    id("tag_concepts", "child_concept_id")?,
                    id("tag_concepts", "parent_concept_id")?,
                ));
            } else {
                let relation = format!("file-store:tag_relation:{relation}");
                if relation.len() > 128 {
                    return Err(Failure("source_relation"));
                }
                out.push(link(
                    "relation",
                    relation,
                    id("tag_concepts", "parent_concept_id")?,
                    id("tag_concepts", "child_concept_id")?,
                ));
            }
        }
        "taggings" => {
            let kind = row.required_text("target_type")?;
            let target = id(target_table(kind)?, "target_id")?;
            out.push(link(
                "tag",
                if kind == "resource" {
                    catalog::WORK_TAG_RELATION
                } else {
                    "file-store:tagged"
                },
                target,
                id("tag_concepts", "concept_id")?,
            ));
        }
        "view_edges" => {
            let parent = match row.integer("parent_node_id") {
                Some(parent) => Reference::integer("view_nodes", parent)?,
                None => id("views", "view_id")?,
            };
            let mut entry = link(
                "entry",
                DIRECTORY_RELATION,
                parent,
                id("view_nodes", "child_node_id")?,
            );
            // Match the Store's canonical name before applying its byte bound.
            let name: String = row.required_text("name")?.nfc().collect();
            entry.name = display_text(&name);
            out.push(entry);
        }
        "view_edge_sources" => {
            let entry = references
                .get(&("view_edges", row.required_integer("edge_id")?))
                .ok_or(Failure("source_reference"))?;
            let mut assertion = link(
                "source",
                "file-store:entry_source",
                Reference::integer("view_nodes", entry.required_integer("child_node_id")?)?,
                id("artifact_sources", "source_id")?,
            );
            assertion.entry = Some(Reference {
                table: "view_edges",
                key: reference_key(row.required_integer("edge_id")?)?,
                phase: "link:entry",
            });
            out.push(assertion);
        }
        "view_paths" => {
            out.push(link(
                "node",
                "file-store:path_node",
                current(),
                id("view_nodes", "node_id")?,
            ));
            out.push(link(
                "view",
                "file-store:path_view",
                current(),
                id("views", "view_id")?,
            ));
            if let Some(parent) = row.integer("parent_path_id") {
                out.push(link(
                    "parent",
                    "file-store:path_parent",
                    Reference::integer("view_paths", parent)?,
                    current(),
                ));
            }
            if let Some(artifact) = row.integer("artifact_id") {
                out.push(link(
                    "artifact",
                    "file-store:path_artifact",
                    current(),
                    Reference::integer("artifacts", artifact)?,
                ));
            }
            if let Some(blob) = row.text("blob_hash") {
                out.push(link(
                    "blob",
                    "file-store:path_blob",
                    current(),
                    Reference::text("blobs", blob)?,
                ));
            }
        }
        _ => {}
    }
    for output in &mut out {
        if (row.table.name == "taggings" && output.slot == "tag")
            || (row.table.name == "provider_tag_mappings" && output.slot == "alias")
        {
            if let Some(scope) = row.integer("scope_concept_id") {
                output
                    .fact_refs
                    .insert("scope", Reference::integer("tag_concepts", scope)?);
            }
            if let Some(provider) = row.integer("provider_tag_id") {
                output.fact_refs.insert(
                    "provider_tag",
                    Reference::integer("provider_tags", provider)?,
                );
                output.source_provider = references
                    .get(&("provider_tags", provider))
                    .ok_or(Failure("source_reference"))?
                    .text("provider_id")
                    .map(str::to_owned);
            }
        }
    }
    Ok(out)
}

impl Link {
    pub fn references(&self) -> impl Iterator<Item = &Reference> {
        [&self.source, &self.target]
            .into_iter()
            .chain(self.entry.iter())
            .chain(self.fact_refs.values())
    }
    pub fn provenance(&self, source_id: &str, row: &Row) -> Result<String> {
        Ok(format!(
            "{source_id}/{}/{}/{}",
            row.table.name,
            digest(&row.key)?,
            self.slot
        ))
    }

    pub fn mutation(
        &self,
        source_id: &str,
        row: &Row,
        (source, target): (String, String),
        entry: Option<String>,
        anchor: Option<&Anchor>,
        resolved_facts: &BTreeMap<&str, String>,
    ) -> Result<ItemMutation> {
        let provenance = self.provenance(source_id, row)?;
        if anchor.is_none() != (source_slot(row) == Some(self.slot)) {
            return Err(Failure("source_record_anchor"));
        }
        let mut properties = match anchor {
            Some(anchor) => anchor.properties()?,
            None => properties(source_id, row),
        };
        properties.insert(ASSERTION_KEY.into(), Value::String(provenance.clone()));
        let mut facts = row_facts(source_id, row)?;
        if let Some(provider) = &self.source_provider {
            facts
                .source
                .as_mut()
                .ok_or(Failure("source_facts"))?
                .provider = Some(provider.clone());
        }
        // Only the primary owner receives raw date/presentation packages. Alias
        // mappings carry their own bounded confirmation/scope/source projection.
        if anchor.is_some() {
            facts.times.clear();
            facts.presentation = None;
            facts.media = None;
            facts.provider_tag = None;
        }
        let resolved = |name: &str| -> Result<Option<String>> {
            if self.fact_refs.contains_key(name) {
                Ok(Some(
                    resolved_facts
                        .get(name)
                        .ok_or(Failure("missing_fact_reference"))?
                        .clone(),
                ))
            } else {
                Ok(None)
            }
        };
        if (row.table.name == "taggings" && self.slot == "tag")
            || (row.table.name == "provider_tag_mappings" && self.slot == "alias")
        {
            facts.tag = Some(
                normalize_tag_assertion(
                    target.clone(),
                    resolved("scope")?,
                    resolved("provider_tag")?,
                    facts.source.clone().ok_or(Failure("source_facts"))?,
                )
                .map_err(|_| Failure("source_facts"))?,
            );
        }
        if let Some(presentation) = &self.presentation {
            let representation = normalize_representation(
                resolved("work")?.ok_or(Failure("missing_fact_reference"))?,
                source.clone(),
                resolved("variant")?,
                facts
                    .source
                    .as_ref()
                    .ok_or(Failure("source_facts"))?
                    .key
                    .clone(),
                facts.source.clone().ok_or(Failure("source_facts"))?,
                presentation.clone(),
                self.ordinal,
            )
            .map_err(|_| Failure("source_facts"))?;
            facts.media = representation.media;
            facts.presentation = representation.presentation;
            if let (Some(media), Some(role)) = (&mut facts.media, self.media_role) {
                media.role = role;
            }
        }
        properties.extend(fact_properties(&facts).map_err(|_| Failure("source_facts"))?);
        if row.table.name == "artifact_blobs" && self.slot == "blob" {
            properties.extend(row.date_properties.clone());
        }
        if row.table.name == "tag_edges" {
            properties.insert(
                "file-store:relation".into(),
                row.required_text("relation")?.into(),
            );
        }
        if let Some(entry) = entry {
            properties.insert("file-store:entry_id".into(), entry.into());
        }
        let confirmed =
            row.table.name == "provider_tag_mappings" && mapping_confirmed(row.text("status"));
        if self.relation.starts_with("trove:") {
            catalog::assertion_mutation(
                "assertion".into(),
                self.relation.clone(),
                ItemRef::Id(source),
                ItemRef::Id(target),
                Assertion {
                    source: provenance,
                    confirmed,
                    role: self.role.clone(),
                    properties,
                },
            )
            .map_err(|_| Failure("catalog_assertion"))
        } else {
            properties.insert(catalog::SOURCE_PROPERTY.into(), provenance.into());
            properties.insert(catalog::CONFIRMED_PROPERTY.into(), confirmed.into());
            Ok(ItemMutation::Link {
                temp_id: "assertion".into(),
                parent: ItemRef::Id(source),
                child: ItemRef::Id(target),
                relation: self.relation.clone(),
                types: Vec::new(),
                name: self.name.clone(),
                properties,
                order: ItemOrderTarget::End,
            })
        }
    }
}

#[cfg(test)]
mod presentation_tests {
    use super::*;
    use serde_json::json;

    fn artifact(metadata: Value, kind: &str) -> Row {
        Row {
            table: *super::super::source::TABLES
                .iter()
                .find(|table| table.name == "artifacts")
                .unwrap(),
            key: "fixture".into(),
            fingerprint: "fixture".into(),
            has_view_children: false,
            date_properties: Default::default(),
            fields: [
                ("kind".into(), json!(kind)),
                ("ordinal".into(), json!(0)),
                ("original_filename".into(), json!("original.jpg")),
                (super::super::source::METADATA_POINTERS_KEY.into(), metadata),
            ]
            .into_iter()
            .collect(),
        }
    }

    fn row(table: &str, fields: Value) -> Row {
        Row {
            table: *super::super::source::TABLES
                .iter()
                .find(|value| value.name == table)
                .unwrap(),
            key: "fixture".into(),
            fingerprint: "fixture".into(),
            has_view_children: false,
            date_properties: Default::default(),
            fields: fields
                .as_object()
                .unwrap()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        }
    }

    #[test]
    fn provider_roles_require_same_work_provider_and_never_promote_non_primary_roles() {
        let mut page = artifact(
            json!({"/external_media/provider":"beta",
            "/external_media/identity/provider_item_id":"beta:post:42",
            "/external_media/identity/provider_file_id":"beta:post:42:file:a"}),
            "image",
        );
        page.fields.insert("resource_id".into(), json!(1));
        let mut refs = BTreeMap::from([
            (("artifacts", 2), page),
            (
                ("resources", 1),
                row("resources", json!({"provider_id":"beta"})),
            ),
        ]);
        for (role, expected) in [
            ("primary", Some(MediaRole::Attachment)),
            ("cover", None),
            ("preview", None),
            ("sidecar", None),
        ] {
            let binding = row(
                "artifact_blobs",
                json!({"id":3,"artifact_id":2,"variant_id":null,
                "role":role,"blob_hash":"fixture-hash"}),
            );
            let links = links_with_references("fixture-source", &binding, &refs).unwrap();
            assert_eq!(links[0].media_role, expected);
            assert_eq!(
                links[0].presentation.as_ref().unwrap().raw_role.as_deref(),
                Some(role)
            );
        }
        refs.get_mut(&("resources", 1))
            .unwrap()
            .fields
            .insert("provider_id".into(), json!("alpha"));
        // A synthetic anti-cross-derivation contract, not evidence that this
        // remote-provider combination was produced by a supported writer.
        refs.insert(
            ("artifact_variants", 4),
            row(
                "artifact_variants",
                json!({"artifact_id":2,"provider_file_id":"alpha:artwork:42:ugoira:archive"}),
            ),
        );
        for variant in [None, Some(4)] {
            for role in [
                "primary",
                "cover",
                "preview",
                "sidecar",
                "attachment",
                "ugoira",
            ] {
                let binding = row(
                    "artifact_blobs",
                    json!({"id":3,"artifact_id":2,"variant_id":variant,
                    "role":role,"blob_hash":"fixture-hash"}),
                );
                let links = links_with_references("fixture-source", &binding, &refs).unwrap();
                let primary = &links[0];
                assert_eq!(primary.source_provider.as_deref(), Some("alpha"));
                assert_eq!(primary.media_role, None);
                assert_eq!(primary.ordinal, None);
                assert_eq!(primary.fact_refs["work"].key, reference_key(1).unwrap());
                assert_eq!(primary.fact_refs.contains_key("variant"), variant.is_some());
                let presentation = primary.presentation.as_ref().unwrap();
                assert_eq!(presentation.raw_role.as_deref(), Some(role));
                assert_eq!(presentation.raw_kind.as_deref(), Some("image"));
                assert_eq!(presentation.original_name.as_deref(), Some("original.jpg"));
                assert!(presentation.provider_work_id.is_none());
                assert!(presentation.provider_file_id.is_none());
            }
        }
    }

    #[test]
    fn mismatched_provider_filename_and_page_stay_on_artifact() {
        let mut page = artifact(
            json!({"/external_media/provider":"source-a",
            "/external_media/identity/provider_item_id":"source-a-work",
            "/external_media/identity/provider_file_id":"source-a-file",
            "/external_media/media/index":6,
            "/external_media/media/local_filename":"source-a-leaf.jpg"}),
            "image",
        );
        page.fields.insert("resource_id".into(), json!(1));
        let (presentation, page_number, _) = artifact_presentation(&page).unwrap();
        assert_eq!(
            presentation.original_name.as_deref(),
            Some("source-a-leaf.jpg")
        );
        assert_eq!(page_number, Some(7));
        let refs = BTreeMap::from([
            (("artifacts", 2), page),
            (
                ("resources", 1),
                row("resources", json!({"provider_id":"local"})),
            ),
            (
                ("artifact_variants", 4),
                row(
                    "artifact_variants",
                    json!({
                        "artifact_id":2,"provider_file_id":"source-a-variant"
                    }),
                ),
            ),
        ]);
        for variant in [None, Some(4)] {
            let binding = row(
                "artifact_blobs",
                json!({
                    "id":3,"artifact_id":2,"variant_id":variant,
                    "role":"original","blob_hash":"fixture-hash"
                }),
            );
            let links = links_with_references("fixture-source", &binding, &refs).unwrap();
            let presentation = links[0].presentation.as_ref().unwrap();
            assert_eq!(links[0].ordinal, None);
            assert_eq!(presentation.original_name.as_deref(), Some("original.jpg"));
            assert!(presentation.provider_work_id.is_none());
            assert!(presentation.provider_file_id.is_none());
        }
    }

    #[test]
    fn positive_page_number_needs_evidence_and_checked_index_conversion() {
        let row = artifact(json!({"/external_media/media/index":0}), "image");
        assert_eq!(artifact_presentation(&row).unwrap().1, Some(1));
        assert_eq!(row.integer("ordinal"), Some(0));
        let row = artifact(
            json!({"/external_media/media/index":0,
            "/external_media/provider":"alpha", "/external_media/identity/provider_file_id":"alpha:artwork:42:page:12"}),
            "image",
        );
        assert_eq!(artifact_presentation(&row).unwrap().1, Some(12));
        for value in [json!(-1), json!(i64::MAX), json!(0.5), json!("0")] {
            assert!(
                artifact_presentation(&artifact(
                    json!({"/external_media/media/index":value}),
                    "image"
                ))
                .is_err()
            );
        }
        assert_eq!(
            artifact_presentation(&artifact(json!({}), "image"))
                .unwrap()
                .1,
            None
        );
        assert_eq!(
            artifact_presentation(&artifact(json!({"/external_media/media/index":0}), "video"))
                .unwrap()
                .1,
            None
        );
    }

    #[test]
    fn attachment_ugoira_and_local_leaf_keep_exact_owner_semantics() {
        for (provider, id, expected) in [
            ("beta", "beta:post:42:file:a", MediaRole::Attachment),
            (
                "alpha",
                "alpha:artwork:42:ugoira:archive",
                MediaRole::Ugoira,
            ),
        ] {
            let row = artifact(
                json!({"/external_media/provider":provider,
                "/external_media/identity/provider_file_id":id, "/external_media/media/index":0}),
                "image",
            );
            let (presentation, page, role) = artifact_presentation(&row).unwrap();
            assert_eq!(presentation.original_name.as_deref(), Some("original.jpg"));
            assert_eq!(page, None);
            assert_eq!(role, Some(expected));
        }
        let row = artifact(
            json!({"/external_media/provider":"source-a",
            "/external_media/media/local_filename":"local-leaf.mp4"}),
            "video",
        );
        assert_eq!(
            artifact_presentation(&row)
                .unwrap()
                .0
                .original_name
                .as_deref(),
            Some("local-leaf.mp4")
        );
        let row = artifact(
            json!({"/external_media/provider":"gamma",
            "/external_media/identity/provider_file_id":"beta:post:42:file:a"}),
            "image",
        );
        assert_eq!(artifact_presentation(&row).unwrap().2, None);
    }
}
