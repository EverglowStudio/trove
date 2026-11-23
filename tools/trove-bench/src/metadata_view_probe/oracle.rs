//! Independent raw-row oracle. No view query, mapping plan or path-proof helper
//! contributes expected membership. The caller owns the frozen source and the
//! normally closed current-format destination, including their validation and shutdown.
use crate::{Failure, Result, journal, source};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{ItemContentKind, Library};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Occurrence {
    pub provider: String,
    pub namespace: String,
    pub namespace_title: String,
    pub source: String,
    pub path: String,
    pub binding: String,
    pub file: String,
    pub work: String,
    pub artifact: String,
    /// Literal components, including the final file name; never normalized.
    pub components: Vec<String>,
}

pub struct Oracle {
    pub occurrences: Vec<Occurrence>,
    /// Fixed categories only. No names, paths, IDs or provider-supplied labels.
    pub counts: BTreeMap<String, u64>,
}

type Counts = BTreeMap<String, u64>;
type Receipts = BTreeMap<journal::Key, journal::Saved>;
type PathKey = (i64, i64, String); // View, Artifact, complete relative path.

struct SelectedSource {
    key: PathKey,
    namespace_name_matches: bool,
    provider: String,
    namespace: String,
    namespace_title: String,
    source: String,
    work: String,
    artifact: String,
}

struct RawPath {
    key: PathKey,
    node: i64,
    row_key: String,
    mapped: Option<String>,
    blob: Option<String>,
}

fn count(counts: &mut Counts, key: &'static str) {
    *counts.entry(key.into()).or_default() += 1;
}

fn table(name: &str) -> Result<source::Table> {
    source::TABLES
        .iter()
        .find(|table| table.name == name)
        .copied()
        .ok_or(Failure("oracle_table"))
}

async fn page(
    source: &source::Source,
    name: &str,
    after: &mut Option<String>,
) -> Result<Vec<source::Row>> {
    let rows = source
        .page_after(table(name)?, after.as_deref(), 128)
        .await?;
    if let Some(last) = rows.last() {
        if after.as_ref() == Some(&last.key) {
            return Err(Failure("oracle_cursor"));
        }
        *after = Some(last.key.clone());
    }
    Ok(rows)
}

fn entity_key(row: &source::Row) -> journal::Key {
    journal::Key::new("entity", row.table.name, &row.key)
}

fn entity<'a>(saved: &'a Receipts, row: &source::Row) -> Result<Option<&'a str>> {
    let Some(saved) = saved.get(&entity_key(row)) else {
        return Ok(None);
    };
    if saved.id.is_empty()
        || saved.fingerprint != row.fingerprint
        || saved.source.is_some()
        || saved.target.is_some()
        || saved.relation.is_some()
    {
        return Err(Failure("oracle_entity_receipt"));
    }
    Ok(Some(&saved.id))
}

fn required<'a>(rows: &'a BTreeMap<i64, source::Row>, id: i64) -> Result<&'a source::Row> {
    rows.get(&id).ok_or(Failure("oracle_raw_reference"))
}

fn edge(saved: Option<&journal::Saved>, from: &str, to: &str, relation: &str) -> Result<String> {
    let saved = saved.ok_or(Failure("oracle_required_edge_mapping"))?;
    if saved.id.is_empty()
        || saved.source.as_deref() != Some(from)
        || saved.target.as_deref() != Some(to)
        || saved.relation.as_deref() != Some(relation)
    {
        return Err(Failure("oracle_edge_receipt"));
    }
    Ok(saved.id.clone())
}

async fn required_edge(
    journal: &journal::Journal,
    phase: &str,
    table: &str,
    key: &str,
    from: &str,
    to: &str,
    relation: &str,
) -> Result<String> {
    let saved = journal.get(phase, table, key).await?;
    edge(saved.as_ref(), from, to, relation)
}

fn provider(value: &str) -> Option<&str> {
    if !value.is_empty()
        && value.len() <= 64
        && !matches!(value, "local" | "other")
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
        })
    {
        Some(value)
    } else {
        None
    }
}

fn namespace_title(raw: &str) -> String {
    // Imported View titles use a UTF-8 byte prefix, without NFC normalization.
    let mut end = raw.len().min(weft_core::items::MAX_ITEM_TITLE_BYTES);
    while !raw.is_char_boundary(end) {
        end -= 1;
    }
    raw[..end].to_owned()
}

fn components(path: &str) -> Result<Vec<String>> {
    let parts = path.split('/').map(str::to_owned).collect::<Vec<_>>();
    if parts
        .iter()
        .any(|part| part.is_empty() || matches!(part.as_str(), "." | "..") || part.contains('\0'))
    {
        // Do not silently turn an unsupported original path into a valid one.
        return Err(Failure("oracle_source_path"));
    }
    Ok(parts)
}

async fn sources(
    source: &source::Source,
    journal: &journal::Journal,
    counts: &mut Counts,
) -> Result<BTreeMap<i64, SelectedSource>> {
    let mut selected = BTreeMap::new();
    let mut after = None;
    loop {
        let rows = page(source, "artifact_sources", &mut after).await?;
        if rows.is_empty() {
            break;
        }
        let saved = journal
            .get_many(&rows.iter().map(entity_key).collect::<Vec<_>>())
            .await?;
        let mut candidates = Vec::new();
        for row in &rows {
            count(counts, "raw_sources_scanned");
            if let Some(id) = entity(&saved, row)? {
                count(counts, "mapped_sources");
                candidates.push((row, id.to_owned()));
            } else {
                count(counts, "excluded_unmapped_sources");
            }
        }
        let artifact_ids = candidates
            .iter()
            .map(|(row, _)| row.required_integer("artifact_id"))
            .collect::<Result<BTreeSet<_>>>()?
            .into_iter()
            .collect::<Vec<_>>();
        let view_ids = candidates
            .iter()
            .map(|(row, _)| row.required_integer("source_view_id"))
            .collect::<Result<BTreeSet<_>>>()?
            .into_iter()
            .collect::<Vec<_>>();
        let artifacts = source.by_ids("artifacts", &artifact_ids).await?;
        let views = source.by_ids("views", &view_ids).await?;
        let work_ids = artifacts
            .values()
            .map(|row| row.required_integer("resource_id"))
            .collect::<Result<BTreeSet<_>>>()?
            .into_iter()
            .collect::<Vec<_>>();
        let works = source.by_ids("resources", &work_ids).await?;
        let mut keys = artifacts
            .values()
            .chain(views.values())
            .chain(works.values())
            .map(entity_key)
            .collect::<Vec<_>>();
        keys.extend(
            artifacts
                .values()
                .map(|row| journal::Key::new("link:resource", "artifacts", &row.key)),
        );
        for (row, _) in &candidates {
            keys.push(journal::Key::new(
                "link:artifact",
                "artifact_sources",
                &row.key,
            ));
            keys.push(journal::Key::new("link:view", "artifact_sources", &row.key));
        }
        let saved = journal.get_many(&keys).await?;
        for (row, source_id) in candidates {
            let artifact = required(&artifacts, row.required_integer("artifact_id")?)?;
            let work = required(&works, artifact.required_integer("resource_id")?)?;
            let view = required(&views, row.required_integer("source_view_id")?)?;
            // Native branches select the Work's provider, never Artifact metadata.
            let Some(provider) = work.text("provider_id").and_then(provider) else {
                count(counts, "excluded_other_provider_sources");
                continue;
            };
            let Some(artifact_id) = entity(&saved, artifact)? else {
                count(counts, "excluded_unmapped_artifact_sources");
                continue;
            };
            let Some(work_id) = entity(&saved, work)? else {
                count(counts, "excluded_unmapped_work_sources");
                continue;
            };
            let Some(view_id) = entity(&saved, view)? else {
                count(counts, "excluded_unmapped_namespace_sources");
                continue;
            };
            edge(
                saved.get(&journal::Key::new(
                    "link:resource",
                    "artifacts",
                    &artifact.key,
                )),
                work_id,
                artifact_id,
                "file-store:artifact",
            )?;
            edge(
                saved.get(&journal::Key::new(
                    "link:artifact",
                    "artifact_sources",
                    &row.key,
                )),
                &source_id,
                artifact_id,
                "file-store:source_artifact",
            )?;
            edge(
                saved.get(&journal::Key::new(
                    "link:view",
                    "artifact_sources",
                    &row.key,
                )),
                &source_id,
                view_id,
                "file-store:source_view",
            )?;
            let view_name = view.required_text("name")?;
            let value = SelectedSource {
                key: (
                    row.required_integer("source_view_id")?,
                    row.required_integer("artifact_id")?,
                    row.required_text("rel_path")?.to_owned(),
                ),
                namespace_name_matches: row.required_text("source_view")? == view_name,
                provider: provider.into(),
                namespace: view_id.into(),
                namespace_title: namespace_title(view_name),
                source: source_id,
                work: work_id.into(),
                artifact: artifact_id.into(),
            };
            if selected
                .insert(row.required_integer("id")?, value)
                .is_some()
            {
                return Err(Failure("oracle_duplicate_source"));
            }
            count(counts, "selected_sources");
        }
    }
    Ok(selected)
}

async fn paths(
    source: &source::Source,
    journal: &journal::Journal,
    sources: &BTreeMap<i64, SelectedSource>,
    counts: &mut Counts,
) -> Result<BTreeMap<i64, Vec<RawPath>>> {
    let selected = sources
        .values()
        .map(|source| &source.key)
        .collect::<BTreeSet<_>>();
    let mut paths = BTreeMap::<i64, Vec<RawPath>>::new();
    let mut after = None;
    loop {
        let rows = page(source, "view_paths", &mut after).await?;
        if rows.is_empty() {
            break;
        }
        let mut candidates = Vec::new();
        for row in &rows {
            count(counts, "raw_paths_scanned");
            let (Some(artifact), Some(edge)) = (row.integer("artifact_id"), row.integer("edge_id"))
            else {
                count(counts, "excluded_non_artifact_paths");
                continue;
            };
            let key = (
                row.required_integer("view_id")?,
                artifact,
                row.required_text("rel_path")?.into(),
            );
            if !selected.contains(&key) {
                count(counts, "excluded_unselected_paths");
                continue;
            }
            candidates.push((row, edge, key));
        }
        let saved = journal
            .get_many(
                &candidates
                    .iter()
                    .map(|(row, _, _)| entity_key(row))
                    .collect::<Vec<_>>(),
            )
            .await?;
        for (row, edge, key) in candidates {
            let mapped = entity(&saved, row)?.map(str::to_owned);
            if mapped.is_none() {
                count(counts, "unmapped_candidate_paths");
            }
            // Retain even unmapped/blobless matches: two raw proofs are ambiguous.
            paths.entry(edge).or_default().push(RawPath {
                key,
                node: row.required_integer("node_id")?,
                row_key: row.key.clone(),
                mapped,
                blob: row.text("blob_hash").map(str::to_owned),
            });
            count(counts, "candidate_raw_paths");
        }
    }
    Ok(paths)
}

fn matching_path<'a>(source: &SelectedSource, paths: &'a [RawPath]) -> Result<Option<&'a RawPath>> {
    if !source.namespace_name_matches {
        return Ok(None);
    }
    let mut matching = paths.iter().filter(|path| path.key == source.key);
    let first = matching.next();
    if matching.next().is_some() {
        return Err(Failure("oracle_ambiguous_raw_path"));
    }
    Ok(first)
}

async fn live(
    library: &Library,
    checked: &mut BTreeSet<(String, String)>,
    id: &str,
    type_id: &str,
) -> Result<()> {
    let key = (id.to_owned(), type_id.to_owned());
    if checked.contains(&key) {
        return Ok(());
    }
    let item = library
        .get(id.to_owned())
        .await
        .map_err(|_| Failure("oracle_library_get"))?;
    if !item.summary.alive
        || item.summary.id != id
        || item.summary.kind != ItemContentKind::Metadata
        || !item.summary.types.iter().any(|value| value == type_id)
    {
        return Err(Failure("oracle_live_item"));
    }
    checked.insert(key);
    Ok(())
}

async fn file(
    source: &source::Source,
    journal: &journal::Journal,
    library: Option<&Library>,
    hash: &str,
) -> Result<Option<String>> {
    // Only referenced blobs are loaded; no full blob/resource/artifact materialization.
    let key = serde_json::to_string(&[hash]).map_err(|_| Failure("oracle_encoding"))?;
    let raw = source
        .by_key("blobs", &key)
        .await?
        .ok_or(Failure("oracle_raw_blob"))?;
    let saved = journal.get_many(&[entity_key(&raw)]).await?;
    let Some(id) = entity(&saved, &raw)? else {
        return Ok(None);
    };
    // The transfer caller derives identities from source/journal only. The
    // legacy caller additionally checks live witnesses in its original store.
    let Some(library) = library else {
        return Ok(Some(id.into()));
    };
    let item = library
        .get(id.to_owned())
        .await
        .map_err(|_| Failure("oracle_library_get"))?;
    let witness = item
        .summary
        .file
        .as_ref()
        .ok_or(Failure("oracle_file_witness"))?;
    let size = u64::try_from(raw.required_integer("size_bytes")?)
        .map_err(|_| Failure("oracle_blob_size"))?;
    if !item.summary.alive
        || item.summary.id != id
        || item.summary.kind != ItemContentKind::File
        || !item
            .summary
            .types
            .iter()
            .any(|value| value == "file-store:blob")
        || !item.summary.types.iter().any(|value| value == "trove:file")
        || raw.required_text("hash")? != hash
        || witness.hash != hash
        || witness.size != size
    {
        return Err(Failure("oracle_file_witness"));
    }
    Ok(Some(id.into()))
}

/// Derive membership before calling the queries under test. Journal receipts
/// translate identities; missing required edges or failed live reads are errors.
/// Unmapped entities/primary assertions are explicitly excluded for limited imports.
pub async fn load(
    source: &source::Source,
    journal: &journal::Journal,
    library: &Library,
) -> Result<Oracle> {
    load_inner(source, journal, Some(library)).await
}

/// Fixed raw membership and journal UUIDs without opening any Library. The
/// transfer reader checks returned business entries through its selected input.
pub async fn load_raw(source: &source::Source, journal: &journal::Journal) -> Result<Oracle> {
    load_inner(source, journal, None).await
}

async fn load_inner(
    source: &source::Source,
    journal: &journal::Journal,
    library: Option<&Library>,
) -> Result<Oracle> {
    let evidence = source.evidence()?;
    let mut counts = Counts::new();
    let sources = sources(source, journal, &mut counts).await?;
    let paths = paths(source, journal, &sources, &mut counts).await?;
    let mut occurrences = Vec::new();
    let mut checked = BTreeSet::new();
    let mut files = BTreeMap::<String, Option<String>>::new();
    let mut seen = BTreeSet::new();
    let mut after = None;
    loop {
        let rows = page(source, "view_edge_sources", &mut after).await?;
        if rows.is_empty() {
            break;
        }
        let mut selected = Vec::new();
        for row in &rows {
            count(&mut counts, "raw_entry_sources_scanned");
            if let Some(source) = sources.get(&row.required_integer("source_id")?) {
                selected.push((row, source));
            } else {
                count(&mut counts, "excluded_unselected_entry_sources");
            }
        }
        let edge_ids = selected
            .iter()
            .map(|(row, _)| row.required_integer("edge_id"))
            .collect::<Result<BTreeSet<_>>>()?
            .into_iter()
            .collect::<Vec<_>>();
        let edges = source.by_ids("view_edges", &edge_ids).await?;
        let keys = selected
            .iter()
            .flat_map(|(row, _)| {
                [
                    journal::Key::new("link:source", "view_edge_sources", &row.key),
                    journal::Key::new("link:source_path", "view_edge_sources", &row.key),
                ]
            })
            .collect::<Vec<_>>();
        let saved = journal.get_many(&keys).await?;
        for (row, selected) in selected {
            let raw_edge = required(&edges, row.required_integer("edge_id")?)?;
            let candidates = paths
                .get(&row.required_integer("edge_id")?)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let Some(path) = matching_path(selected, candidates)? else {
                count(&mut counts, "unproven_raw_entry_sources");
                continue;
            };
            if raw_edge.required_integer("view_id")? != path.key.0
                || raw_edge.required_integer("child_node_id")? != path.node
            {
                return Err(Failure("oracle_raw_entry_mismatch"));
            }
            let Some(path_id) = &path.mapped else {
                count(&mut counts, "excluded_unmapped_path_assertions");
                continue;
            };
            let Some(hash) = &path.blob else {
                count(&mut counts, "excluded_blobless_path_assertions");
                continue;
            };
            let primary = saved.get(&journal::Key::new(
                "link:source",
                "view_edge_sources",
                &row.key,
            ));
            let Some(primary) = primary else {
                count(&mut counts, "excluded_unmapped_entry_assertions");
                continue;
            };
            if primary.fingerprint != row.fingerprint {
                return Err(Failure("oracle_entry_source_receipt"));
            }
            let node_key =
                serde_json::to_string(&[path.node]).map_err(|_| Failure("oracle_encoding"))?;
            let node = journal
                .get("entity", "view_nodes", &node_key)
                .await?
                .ok_or(Failure("oracle_required_node_mapping"))?;
            if node.source.is_some()
                || node.target.is_some()
                || node.relation.is_some()
                || node.id.is_empty()
            {
                return Err(Failure("oracle_node_receipt"));
            }
            edge(
                Some(primary),
                &node.id,
                &selected.source,
                "file-store:entry_source",
            )?;
            let source_path = saved
                .get(&journal::Key::new(
                    "link:source_path",
                    "view_edge_sources",
                    &row.key,
                ))
                .ok_or(Failure("oracle_required_edge_mapping"))?;
            if source_path.fingerprint != row.fingerprint {
                return Err(Failure("oracle_source_path_receipt"));
            }
            edge(
                Some(source_path),
                &selected.source,
                path_id,
                "file-store:source_path",
            )?;
            if !files.contains_key(hash) {
                files.insert(hash.clone(), file(source, journal, library, hash).await?);
            }
            let Some(file_id) = files.get(hash).and_then(Option::as_ref) else {
                count(&mut counts, "excluded_unmapped_blob_assertions");
                continue;
            };
            // mapping::link("blob", ...) is persisted by engine as link:blob,
            // with the exact view_paths row key. This is the terminal binding ID.
            let binding = required_edge(
                journal,
                "link:blob",
                "view_paths",
                &path.row_key,
                path_id,
                file_id,
                "file-store:path_blob",
            )
            .await?;
            for (id, kind) in [
                (&selected.work, "trove:work"),
                (&selected.artifact, "file-store:artifact"),
                (&selected.source, "file-store:artifact_source"),
                (&selected.namespace, "file-store:view"),
                (path_id, "file-store:view_path"),
            ] {
                if let Some(library) = library {
                    live(library, &mut checked, id, kind).await?;
                }
            }
            // Parallel raw assertions may establish the same occurrence; distinct
            // Sources and Paths sharing a File must remain separate.
            let identity = (
                selected.namespace.clone(),
                selected.source.clone(),
                path_id.clone(),
                binding.clone(),
            );
            if !seen.insert(identity) {
                count(&mut counts, "duplicate_occurrence_proofs");
                continue;
            }
            let parts = components(&selected.key.2)?;
            let depth = u64::try_from(parts.len().saturating_sub(1))
                .map_err(|_| Failure("oracle_depth"))?;
            let maximum = counts.entry("maximum_directory_depth".into()).or_default();
            *maximum = (*maximum).max(depth);
            *counts
                .entry(format!("{}_occurrences", selected.provider))
                .or_default() += 1;
            occurrences.push(Occurrence {
                provider: selected.provider.clone(),
                namespace: selected.namespace.clone(),
                namespace_title: selected.namespace_title.clone(),
                source: selected.source.clone(),
                path: path_id.clone(),
                binding,
                file: file_id.clone(),
                work: selected.work.clone(),
                artifact: selected.artifact.clone(),
                components: parts,
            });
        }
    }
    if source.evidence()? != evidence {
        return Err(Failure("oracle_source_changed"));
    }
    counts.insert("occurrences".into(), occurrences.len() as u64);
    counts.insert("verified_metadata_items".into(), checked.len() as u64);
    counts.insert("referenced_blob_rows".into(), files.len() as u64);
    Ok(Oracle {
        occurrences,
        counts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selected() -> SelectedSource {
        SelectedSource {
            key: (7, 8, "a/a/leaf.bin".into()),
            namespace_name_matches: true,
            provider: "source-a".into(),
            namespace: "view".into(),
            namespace_title: "raw".into(),
            source: "source".into(),
            work: "work".into(),
            artifact: "artifact".into(),
        }
    }

    fn path(key: PathKey) -> RawPath {
        RawPath {
            key,
            node: 9,
            row_key: "[10]".into(),
            mapped: Some("path".into()),
            blob: Some("hash".into()),
        }
    }

    #[test]
    fn literal_components_preserve_repeats_unicode_backslashes_and_leaf() {
        assert_eq!(
            components("a/a/e\u{301}/\\/leaf.bin").unwrap(),
            vec!["a", "a", "e\u{301}", "\\", "leaf.bin"]
        );
        assert_eq!(components("leaf.bin").unwrap(), vec!["leaf.bin"]);
        for invalid in ["", "/a", "a/", "a//b", "./a", "a/../b", "a/\0"] {
            assert!(components(invalid).is_err());
        }
    }

    #[test]
    fn raw_match_requires_namespace_artifact_full_path_and_view_name() {
        let mut source = selected();
        for key in [
            (6, 8, "a/a/leaf.bin".into()),
            (7, 6, "a/a/leaf.bin".into()),
            (7, 8, "a/leaf.bin".into()),
        ] {
            assert!(matching_path(&source, &[path(key)]).unwrap().is_none());
        }
        assert!(
            matching_path(&source, &[path(source.key.clone())])
                .unwrap()
                .is_some()
        );
        source.namespace_name_matches = false;
        assert!(
            matching_path(&source, &[path(source.key.clone())])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn ambiguity_includes_unmapped_and_blobless_raw_matches() {
        let source = selected();
        let mut second = path(source.key.clone());
        second.mapped = None;
        second.blob = None;
        assert!(matching_path(&source, &[path(source.key.clone()), second]).is_err());
    }

    #[test]
    fn binding_translation_requires_the_recorded_endpoints_and_relation() {
        let saved = journal::Saved {
            id: "edge".into(),
            fingerprint: "fingerprint".into(),
            batch_id: "batch".into(),
            source: Some("path".into()),
            target: Some("file".into()),
            relation: Some("file-store:path_blob".into()),
        };
        assert_eq!(
            edge(Some(&saved), "path", "file", "file-store:path_blob").unwrap(),
            "edge"
        );
        assert!(edge(None, "path", "file", "file-store:path_blob").is_err());
        assert!(edge(Some(&saved), "other", "file", "file-store:path_blob").is_err());
        assert!(edge(Some(&saved), "path", "other", "file-store:path_blob").is_err());
        assert!(edge(Some(&saved), "path", "file", "file-store:source_path").is_err());
    }

    #[test]
    fn namespace_title_is_a_bounded_raw_utf8_prefix() {
        assert_eq!(namespace_title("e\u{301}"), "e\u{301}");
        let raw = "界".repeat(weft_core::items::MAX_ITEM_TITLE_BYTES);
        let title = namespace_title(&raw);
        assert!(raw.starts_with(&title));
        assert!(title.len() <= weft_core::items::MAX_ITEM_TITLE_BYTES);
        assert!(title.len() + 3 > weft_core::items::MAX_ITEM_TITLE_BYTES);
    }

    #[test]
    fn only_actual_source_tree_providers_are_selected() {
        assert_eq!(provider("source-a"), Some("source-a"));
        assert_eq!(provider("source-b"), Some("source-b"));
        for other in ["", "SourceA", "local", "other", "bad/provider"] {
            assert_eq!(provider(other), None);
        }
    }
}
