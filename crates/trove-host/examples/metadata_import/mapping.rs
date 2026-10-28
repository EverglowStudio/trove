//! Content records and source assertions, independent of local file availability.
use super::{
    Failure, Result, digest,
    source::{Row, Source, reference_key},
    source_records::{Anchor, properties},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    ItemMutation, ItemRef,
    catalog::{self, Assertion, ExternalId, Record},
};
use unicode_normalization::UnicodeNormalization;
use weft_core::items::{
    DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemFile, ItemOrderTarget,
    MAX_ITEM_TITLE_BYTES,
};

pub const ASSERTION_KEY: &str = "file-store:assertion";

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
                properties: properties(source_id, row),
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
            if matches!(
                row.text("node_kind"),
                Some("virtual_dir" | "collection" | "query")
            ) {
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
        properties: properties(source_id, row),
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
    }
    let mut references = BTreeMap::new();
    for (table, ids) in requested {
        let ids = ids.into_iter().collect::<Vec<_>>();
        for (id, row) in source.by_ids(table, &ids).await? {
            references.insert((table, id), row);
        }
    }
    page.iter()
        .map(|row| links_with_references(row, &references))
        .collect()
}

#[cfg(test)]
pub async fn links(source: &Source, row: &Row) -> Result<Vec<Link>> {
    links_page(source, std::slice::from_ref(row))
        .await?
        .pop()
        .ok_or(Failure("source_reference"))
}

fn links_with_references(row: &Row, references: &BTreeMap<(&str, i64), Row>) -> Result<Vec<Link>> {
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
                target.clone(),
                id("tag_concepts", "concept_id")?,
            ));
            if let Some(scope) = row.integer("scope_concept_id") {
                out.push(link(
                    "scope",
                    "file-store:tag_scope",
                    target.clone(),
                    Reference::integer("tag_concepts", scope)?,
                ));
            }
            if let Some(provider) = row.integer("provider_tag_id") {
                out.push(link(
                    "provider",
                    "file-store:tag_provider",
                    target,
                    Reference::integer("provider_tags", provider)?,
                ));
            }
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
    Ok(out)
}

impl Link {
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
        source: String,
        target: String,
        entry: Option<String>,
        anchor: Option<&Anchor>,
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
            row.table.name == "provider_tag_mappings" && row.text("status") == Some("verified");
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
