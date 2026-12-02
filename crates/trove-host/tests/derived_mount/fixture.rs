//! Bounded product graph fixtures over the host's real Management import.
use super::{Result, check, harness::WAIT, id, record};
use serde_json::json;
use std::{collections::BTreeMap, path::Path, sync::Arc};
use trove_core::library::{
    catalog::{WORK_TYPE, facts::*, normalize::normalize_time, schema},
    views::{presets, *},
    *,
};
use trove_host::TroveHost;
use trove_management::api::*;
use weft_core::items::{
    ItemRelationDefinition, ItemSchemaCardinality, RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
};
use weft_core::service::Owner;
use weft_plugin_host::{PluginHandle, Registration};
use weft_storage::sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait};

pub const OLD: &[u8] = b"Trove VQ3 real local-import original bytes\n";
pub const NEW: &[u8] = b"Trove VQ3 real local-import replacement bytes are different\n";
pub const DAY: &str = "2026-08-31";
pub const PROVIDER: &str = "vq3-fixture";

pub fn provider() -> Result<Registration> {
    let artifact = std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT")
        .map_err(|_| "WEFT_LOCAL_IMPORT_ARTIFACT is required")?;
    let executable = std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE")
        .ok_or("WEFT_LOCAL_IMPORT_EXECUTABLE is required")?;
    check(
        !artifact.is_empty()
            && Path::new(&executable).is_absolute()
            && Path::new(&executable).is_file(),
        "matching prebuilt local-import inputs are required",
    )?;
    Ok(Registration::executable(
        weft_file_host::LOCAL_IMPORT_PLUGIN,
        artifact,
        executable,
    ))
}

pub struct Fixture {
    owner: Arc<Owner>,
    pub library: Library,
    pub root: String,
    pub old_file: ItemSummary,
    pub new_file: ItemSummary,
    pub latest_import_schema: String,
}

impl Fixture {
    pub async fn new(host: &TroveHost, plugin: &PluginHandle, run: &Path) -> Result<Self> {
        let library = Library::local(host.files().owner(), id());
        let installed = library.catalog().initialize().await?;
        let schema_key = schema()
            .mutations()?
            .into_iter()
            .find_map(|mutation| match mutation {
                ItemMutation::Create { temp_id, title, .. }
                    if title == TimeField::LatestImport.property() =>
                {
                    Some(temp_id)
                }
                _ => None,
            })
            .ok_or("latest-import schema mutation missing")?;
        let latest_import_schema = installed
            .created_items
            .get(&schema_key)
            .ok_or("latest-import schema receipt missing")?
            .clone();
        relations(
            &library,
            &[presets::ARTIFACT_RELATION, presets::FILE_RELATION],
        )
        .await?;
        let root = library
            .apply(
                id(),
                None,
                vec![item(
                    "root",
                    "VQ3 isolated root",
                    vec![weft_core::items::DIRECTORY_TYPE.into()],
                    Default::default(),
                )],
            )
            .await?
            .created_items["root"]
            .clone();
        let source = run.join("source");
        std::fs::create_dir(&source)?;
        std::fs::write(source.join("old.bin"), OLD)?;
        std::fs::write(source.join("new.bin"), NEW)?;
        let management = host.management();
        let resolved = management
            .resolve_local_source(ResolveLocal {
                root: source.to_str().ok_or("UTF-8 source required")?.into(),
                source_id: id(),
                command_id: id(),
                workspace_id: library.space().workspace_id,
                entry_name: "Imported fixture".into(),
                ..Default::default()
            })
            .await?;
        let source_id = match resolved
            .record
            .as_option()
            .and_then(|record| record.value.as_ref())
        {
            Some(record::Value::Source(source)) => source.id.clone(),
            _ => return Err("local source receipt missing".into()),
        };
        let command_id = id();
        management
            .submit(Submit {
                start: Some(false),
                command_id: command_id.clone(),
                source_id,
                artifact: plugin.manifest().artifact.clone(),
                max_file_bytes: 4096,
                ..Default::default()
            })
            .await?;
        let execution = management
            .start(Start {
                command_id: command_id.clone(),
                anonymous: true,
                route: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Local(true)),
                    ..Default::default()
                })
                .into(),
                context_json: serde_json::to_vec(&json!({"root":source}))?,
                ..Default::default()
            })
            .await?;
        // Timeout only abandons this observer. Host close still drains the owned
        // execution and provider; it never kills a child to fabricate success.
        let completed = tokio::time::timeout(WAIT, execution.wait()).await??;
        let joined = management.wait(&command_id).await?;
        check(
            completed == joined
                && completed.state == "completed"
                && completed.published_files == 2
                && completed.published_bytes == (OLD.len() + NEW.len()) as u64,
            "local-import did not publish the exact real fixture",
        )?;
        let mappings = management
            .mappings(MappingPage {
                command_id,
                limit: 128,
                ..Default::default()
            })
            .await?;
        check(
            mappings.next.is_empty() && mappings.mappings.len() == 3,
            "unexpected import mappings",
        )?;
        let mut files = BTreeMap::new();
        for mapping in mappings
            .mappings
            .into_iter()
            .filter(|mapping| !mapping.directory)
        {
            let item = library.get(mapping.item_id.clone()).await?.summary;
            let expected = match item.title.as_str() {
                "old.bin" => OLD,
                "new.bin" => NEW,
                _ => return Err("unexpected imported file".into()),
            };
            let read = host
                .read_file(
                    library.space().workspace_id,
                    item.id.clone(),
                    0,
                    expected.len() as u32,
                )
                .await?;
            check(
                read.eof
                    && read.bytes == expected
                    && read.hash == blake3::hash(expected).to_hex().to_string(),
                "imported CAS bytes were not verified",
            )?;
            files.insert(item.title.clone(), item);
        }
        record(
            run,
            "local-import",
            json!({"completed":true,"execution_joined":true,"files":2,"cas_verified":true,"provider_artifact":plugin.manifest().artifact}),
        )?;
        Ok(Self {
            owner: host.files().owner(),
            library,
            root,
            old_file: files.remove("old.bin").ok_or("old imported item absent")?,
            new_file: files.remove("new.bin").ok_or("new imported item absent")?,
            latest_import_schema,
        })
    }
}

pub fn item(
    temp: &str,
    title: &str,
    types: Vec<String>,
    properties: ItemProperties,
) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Metadata,
        types,
        title: title.into(),
        properties,
        file: None,
    }
}

pub fn link(
    temp: &str,
    parent: ItemRef,
    child: ItemRef,
    relation: &str,
    properties: ItemProperties,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: temp.into(),
        parent,
        child,
        relation: relation.into(),
        types: Vec::new(),
        name: String::new(),
        properties,
        order: ItemOrderTarget::End,
    }
}

pub async fn relations(library: &Library, names: &[&str]) -> Result<()> {
    let mutations = names
        .iter()
        .enumerate()
        .map(|(index, name)| {
            Ok(item(
                &format!("relation-{index}"),
                name,
                vec![RELATION_SCHEMA_TYPE.into()],
                [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    serde_json::to_value(ItemRelationDefinition {
                        name: (*name).into(),
                        source_types: Vec::new(),
                        target_types: Vec::new(),
                        cardinality: ItemSchemaCardinality::Many,
                    })?,
                )]
                .into(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    library.apply(id(), None, mutations).await?;
    Ok(())
}

pub fn facts(provider: &str, key: &str, imported: bool) -> Result<ItemProperties> {
    Ok(fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(provider.into()),
            key: key.into(),
        }),
        times: vec![normalize_time(
            if imported {
                TimeField::LatestImport
            } else {
                TimeField::Published
            },
            Some(TimeInput::Text(
                if imported { DAY } else { "2026-08-30" }.into(),
            )),
            FactOrigin {
                source_key: key.into(),
                field: if imported {
                    "imported_at"
                } else {
                    "published_at"
                }
                .into(),
            },
            None,
        )],
        ..Default::default()
    })?)
}

#[derive(Clone)]
pub struct Unit {
    pub work: String,
    binding: String,
}

impl Unit {
    pub fn delete_mutations(&self) -> [ItemMutation; 2] {
        // The Artifact->File edge owns a live display-unit Ref to this Work.
        // Unlink that exact binding in the same command as the Work tombstone;
        // materialized generation must still expose both old facts after this deletion.
        [
            ItemMutation::Unlink {
                edge_id: self.binding.clone(),
            },
            ItemMutation::Delete {
                item: ItemRef::Id(self.work.clone()),
            },
        ]
    }
}

pub async fn units(fixture: &Fixture, start: usize, end: usize) -> Result<Vec<Unit>> {
    change_units(fixture, start, end, Vec::new()).await
}

pub async fn change_units(
    fixture: &Fixture,
    start: usize,
    end: usize,
    mut extra: Vec<ItemMutation>,
) -> Result<Vec<Unit>> {
    let mut out = Vec::new();
    for batch in (start..end).step_by(16) {
        let end = (batch + 16).min(end);
        let space = fixture.library.space();
        let file = fixture.old_file.id.clone();
        let extra = std::mem::take(&mut extra);
        let units = fixture
            .owner
            .storage_write(move |store| {
                Box::pin(async move {
                    let result: Result<Vec<Unit>> = async {
                        let tx = store
                            .connection()
                            .begin_with_options(TransactionOptions {
                                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                                ..Default::default()
                            })
                            .await?;
                        let result: Result<Vec<Unit>> = async {
                            weft_storage::lock_file_lifecycle(&tx).await?;
                            // Actual IDs are needed by representation facts. Both Item
                            // batches commit together, before Owner notifies observers.
                            let mut records = Vec::new();
                            for index in batch..end {
                                let work = format!("w-{index}");
                                let artifact = format!("a-{index}");
                                records.push(item(
                                    &work,
                                    &format!("unit-{index:04}"),
                                    vec![WORK_TYPE.into()],
                                    facts(PROVIDER, &work, false)?,
                                ));
                                records.push(item(
                                    &artifact,
                                    "fixture artifact",
                                    Vec::new(),
                                    facts(PROVIDER, &artifact, true)?,
                                ));
                            }
                            let ids = store
                                .item_mutate_in_transaction(&tx, &space, &id(), None, &records)
                                .await?
                                .created_items;
                            let mut mutations = extra;
                            for index in batch..end {
                                let work = ids[&format!("w-{index}")].clone();
                                let artifact = ids[&format!("a-{index}")].clone();
                                mutations.push(link(
                                    &format!("wa-{index}"),
                                    ItemRef::Id(work.clone()),
                                    ItemRef::Id(artifact.clone()),
                                    presets::ARTIFACT_RELATION,
                                    Default::default(),
                                ));
                                mutations.push(link(
                                    &format!("af-{index}"),
                                    ItemRef::Id(artifact.clone()),
                                    ItemRef::Id(file.clone()),
                                    presets::FILE_RELATION,
                                    fact_properties(&Facts {
                                        source: Some(SourceFacts {
                                            provider: Some(PROVIDER.into()),
                                            key: format!("binding-{index}"),
                                        }),
                                        media: Some(MediaFacts {
                                            kind: MediaKind::Image,
                                            mime: Some("application/octet-stream".into()),
                                            role: MediaRole::Primary,
                                            display_unit_ref: Some(work.clone()),
                                            page_ordinal: Some(1),
                                        }),
                                        presentation: Some(PresentationFacts {
                                            original_name: Some("fixture.bin".into()),
                                            work_ref: Some(work.clone()),
                                            artifact_ref: Some(artifact),
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    })?,
                                ));
                            }
                            let edges = store
                                .item_mutate_in_transaction(&tx, &space, &id(), None, &mutations)
                                .await?
                                .created_edges;
                            Ok((batch..end)
                                .map(|index| Unit {
                                    work: ids[&format!("w-{index}")].clone(),
                                    binding: edges[&format!("af-{index}")].clone(),
                                })
                                .collect())
                        }
                        .await;
                        match result {
                            Ok(units) => {
                                tx.commit().await?;
                                Ok(units)
                            }
                            Err(error) => match tx.rollback().await {
                                Ok(()) => Err(error),
                                Err(cleanup) => Err(std::io::Error::other(format!(
                                    "fixture mutation failed: {error}; rollback failed: {cleanup}"
                                ))
                                .into()),
                            },
                        }
                    }
                    .await;
                    Ok(result)
                })
            })
            .await??;
        out.extend(units);
    }
    Ok(out)
}

#[derive(Clone)]
pub struct Selection {
    pub plan: ViewPlan,
    pub directory: DirectoryKey,
}

pub async fn page(
    library: &Library,
    selection: &Selection,
    after: String,
    limit: u32,
) -> Result<ViewPage> {
    Ok(Views::new(
        library,
        presets::registry()?,
        vec![selection.plan.definition.clone()],
    )?
    .page(ViewPageRequest {
        view: selection.plan.definition.identity.clone(),
        directory: selection.directory.clone(),
        generation: Some(selection.plan.generation.clone()),
        after,
        limit,
    })
    .await?)
}

pub fn directory(entry: &ViewEntry) -> Result<DirectoryKey> {
    match &entry.target {
        ViewTarget::Directory { key } => Ok(key.clone()),
        _ => Err("expected product DirectoryKey".into()),
    }
}

pub async fn child(library: &Library, selection: &Selection, name: &str) -> Result<Selection> {
    let entry = Views::new(
        library,
        presets::registry()?,
        vec![selection.plan.definition.clone()],
    )?
    .lookup(ViewLookupRequest {
        view: selection.plan.definition.identity.clone(),
        directory: selection.directory.clone(),
        generation: selection.plan.generation.clone(),
        name: name.into(),
    })
    .await?
    .entry
    .ok_or("product child not found")?;
    Ok(Selection {
        plan: selection.plan.clone(),
        directory: directory(&entry)?,
    })
}

pub async fn select(library: &Library, view: ViewRef, names: &[&str]) -> Result<Selection> {
    select_with_providers(library, view, &[], names).await
}

pub async fn select_with_providers(
    library: &Library,
    view: ViewRef,
    providers: &[trove_core::library::views::ProviderViewSpec],
    names: &[&str],
) -> Result<Selection> {
    let plan = library.views_with_providers(providers)?.open(&view).await?;
    let mut selection = Selection {
        directory: plan.root.clone(),
        plan,
    };
    for name in names {
        selection = child(library, &selection, name).await?;
    }
    Ok(selection)
}

pub async fn entries(library: &Library, selection: &Selection) -> Result<Vec<ViewEntry>> {
    let mut out = Vec::new();
    let mut after = String::new();
    // A bounded fixture oracle, not a namespace implementation or fallback scan.
    for _ in 0..9 {
        let page = page(library, selection, after.clone(), 128).await?;
        out.extend(page.entries);
        if !page.has_more {
            return Ok(out);
        }
        check(
            !page.through.is_empty() && page.through != after,
            "product oracle cursor did not advance",
        )?;
        after = page.through;
    }
    Err("fixture oracle exceeded its 1152-member bound".into())
}

pub fn work_entry<'a>(entries: &'a [ViewEntry], unit: &Unit) -> Result<&'a ViewEntry> {
    entries
        .iter()
        .find(|entry| {
            matches!(&entry.identity, EntryIdentity::Directory { key }
                if key.groups.iter().any(|group|
                    matches!(&group.value, GroupValue::Item { id } if id == &unit.work)))
        })
        .ok_or_else(|| "work entry missing".into())
}

pub async fn file_entry(
    library: &Library,
    selection: &Selection,
    work: &ViewEntry,
) -> Result<ViewEntry> {
    let files = page(
        library,
        &Selection {
            plan: selection.plan.clone(),
            directory: directory(work)?,
        },
        String::new(),
        2,
    )
    .await?;
    check(
        !files.has_more
            && files.entries.len() == 1
            && matches!(files.entries[0].target, ViewTarget::File { .. }),
        "expected one real file binding",
    )?;
    Ok(files
        .entries
        .into_iter()
        .next()
        .ok_or("file entry missing")?)
}
