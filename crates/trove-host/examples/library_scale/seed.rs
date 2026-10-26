use super::{
    Args, Result, Stop, check,
    disk::{self, Bag, IdMap, Incoming},
    input::{self, InputEdge, InputItem, Rows},
    observe::{self, Counts, Directory, EdgeFact, Parents, SavedCommand, Seed},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs::File, io::Write, time::Instant};
use trove_core::library::Library;
use trove_host::TroveHost;
use weft_core::items::*;

struct Writer {
    library: Library,
    items: IdMap,
    edges: IdMap,
    incoming: Incoming,
    journal: File,
    sequence: u64,
    first_command: Option<SavedCommand>,
    item_bag: Bag,
    edge_bag: Bag,
    counts: Counts,
    directories: BTreeMap<u64, Directory>,
    parents: BTreeMap<u64, Parents>,
    item_ms: f64,
    edge_ms: f64,
    first_query: Option<Value>,
}

impl Writer {
    fn journal(
        &mut self,
        kind: &str,
        command_id: &str,
        batch: &[(u64, ItemMutation)],
        result: &ItemMutationResult,
    ) -> Result<()> {
        serde_json::to_writer(
            &mut self.journal,
            &json!({
                "number":self.sequence,"kind":kind,"command_id":command_id,"first_input":batch.first().map(|x|x.0),
                "last_input":batch.last().map(|x|x.0),"mutations":batch.len(),"receipt":result.receipt,
                "created_items":result.created_items.len(),"created_edges":result.created_edges.len()
            }),
        )?;
        self.journal.write_all(b"\n")?;
        Ok(())
    }

    async fn items(&mut self, batch: &mut Vec<(u64, ItemMutation)>, opened: Instant) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.sequence += 1;
        let command_id = format!("p21-seed-items-{}", self.sequence);
        let mutations: Vec<_> = batch.iter().map(|(_, m)| m.clone()).collect();
        let start = Instant::now();
        let result = self
            .library
            .apply(command_id.clone(), None, mutations.clone())
            .await?;
        self.item_ms += observe::ms(start);
        observe::receipt(&result, false)?;
        check(
            result.created_items.len() == batch.len() && result.created_edges.is_empty(),
            "create receipt cardinality",
        )?;
        for (ordinal, mutation) in batch.iter() {
            let ItemMutation::Create {
                temp_id,
                kind,
                types,
                title,
                properties,
                file,
            } = mutation
            else {
                return Err("seed create batch".into());
            };
            let id = result
                .created_items
                .get(temp_id)
                .ok_or("created Item missing from receipt")?;
            self.items.put(*ordinal, id, self.sequence)?;
            let expected = Item {
                summary: ItemSummary {
                    id: id.clone(),
                    kind: *kind,
                    types: types.clone(),
                    title: title.clone(),
                    file: file.clone(),
                    alive: true,
                },
                properties: properties.clone(),
                body_ref: kind.has_body().then(|| id.clone()),
            };
            self.item_bag.add(&expected)?;
            match kind {
                ItemContentKind::Metadata
                    if types.iter().any(|t| t == weft_core::items::DIRECTORY_TYPE) =>
                {
                    self.counts.folders += 1
                }
                ItemContentKind::Metadata => {
                    return Err("unexpected non-directory metadata in rooted-library".into());
                }
                ItemContentKind::Text => self.counts.documents += 1,
                ItemContentKind::File => {
                    self.counts.files += 1;
                    self.counts.descriptor_bytes += file.as_ref().ok_or("file descriptor")?.size;
                }
                ItemContentKind::Structured => {
                    return Err("unexpected message in rooted-library".into());
                }
            }
            if self.first_query.is_none() {
                let at = Instant::now();
                let actual = self.library.get(id.clone()).await?;
                check(
                    actual == expected,
                    "first query differs from first committed Item",
                )?;
                self.first_query = Some(
                    json!({"get_ms":observe::ms(at),"since_host_open_started_ms":observe::ms(opened),"input_ordinal":ordinal,"item_id":id,"after_committed_items":batch.len()}),
                );
            }
        }
        self.journal("items", &command_id, batch, &result)?;
        if self.first_command.is_none() {
            self.first_command = Some(SavedCommand {
                command_id,
                mutations,
                result,
            });
        }
        batch.clear();
        Ok(())
    }

    async fn edges(
        &mut self,
        batch: &mut Vec<(u64, ItemMutation)>,
        endpoints: &mut Vec<(u64, u64)>,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        check(batch.len() == endpoints.len(), "edge batch endpoints")?;
        self.sequence += 1;
        let command_id = format!("p21-seed-edges-{}", self.sequence);
        let start = Instant::now();
        let result = self
            .library
            .apply(
                command_id.clone(),
                None,
                batch.iter().map(|(_, m)| m.clone()).collect(),
            )
            .await?;
        self.edge_ms += observe::ms(start);
        observe::receipt(&result, false)?;
        check(
            result.created_edges.len() == batch.len() && result.created_items.is_empty(),
            "link receipt cardinality",
        )?;
        for ((ordinal, mutation), (parent_ordinal, child_ordinal)) in
            batch.iter().zip(endpoints.iter())
        {
            let ItemMutation::Link {
                temp_id,
                parent: ItemRef::Id(parent),
                child: ItemRef::Id(child),
                relation,
                types,
                name,
                properties,
                ..
            } = mutation
            else {
                return Err("seed link batch".into());
            };
            check(
                relation == weft_core::items::DIRECTORY_RELATION && types.is_empty(),
                "seed directory relation/types",
            )?;
            let id = result
                .created_edges
                .get(temp_id)
                .ok_or("created Entry missing from receipt")?;
            self.edges.put(*ordinal, id, self.sequence)?;
            self.incoming.add(*child_ordinal)?;
            let fact = EdgeFact {
                id: id.clone(),
                parent: parent.clone(),
                child: child.clone(),
                relation: relation.clone(),
                types: types.clone(),
                name: name.clone(),
                properties: properties.clone(),
                alive: true,
                visible: true,
            };
            self.edge_bag.add(&fact)?;
            if let Some(directory) = self.directories.get_mut(parent_ordinal) {
                directory.count += 1;
                if directory.first.len() < if *parent_ordinal == 0 { 256 } else { 128 } {
                    directory.first.push(fact.clone());
                }
            }
            if let Some(parents) = self.parents.get_mut(child_ordinal) {
                check(parents.edges.len() < 128, "bounded parent witness")?;
                parents.edges.push(fact);
            }
        }
        self.journal("edges", &command_id, batch, &result)?;
        batch.clear();
        endpoints.clear();
        Ok(())
    }
}

pub async fn run(
    host: &TroveHost,
    args: &Args,
    source: &Value,
    stop: &Stop,
    opened: Instant,
) -> Result<Value> {
    let super::Mode::Seed {
        fixtures,
        workspace_id,
        limit,
        smoke,
    } = &args.mode
    else {
        return Err("seed mode required".into());
    };
    let limit = if *smoke {
        input::SMOKE_ITEMS
    } else {
        limit.ok_or("seed limit")?
    };
    let started = Instant::now();
    let fixtures = fixtures.canonicalize()?;
    let owner = host.files().owner();
    let library = Library::local(owner.clone(), workspace_id);
    check(library.space().app_id == "trove", "fixed product namespace")?;
    let initial = library.state().await?;
    check(
        initial.item_count == 0 && initial.edge_count == 0 && initial.head == 0,
        "fresh product space must be empty",
    )?;
    let mut writer = Writer {
        library,
        items: IdMap::create(&args.evidence_root, "items", limit)?,
        edges: IdMap::create(&args.evidence_root, "edges", input::EDGES)?,
        incoming: Incoming::create(&args.evidence_root.join("incoming.counts"), limit)?,
        journal: disk::fresh(&args.evidence_root.join("commands.ndjson"))?,
        sequence: 0,
        first_command: None,
        item_bag: Bag::default(),
        edge_bag: Bag::default(),
        counts: Counts::default(),
        directories: BTreeMap::new(),
        parents: BTreeMap::new(),
        item_ms: 0.0,
        edge_ms: 0.0,
        first_query: None,
    };
    let mut rows = Rows::open(&fixtures.join("items.ndjson"))?;
    let mut batch = Vec::with_capacity(MAX_ITEM_MUTATIONS);
    let mut index = 0u64;
    let mut descriptor_ms = 0.0;
    while let Some(line) = rows.next()? {
        stop.check()?;
        if index < limit {
            let item: InputItem = serde_json::from_slice(&line)?;
            check(
                input::ordinal(&item.input_id)? == index,
                "fixture Item ordinal order",
            )?;
            let at = Instant::now();
            let mutation = item.mutation()?;
            if item.kind == "file" {
                descriptor_ms += observe::ms(at);
            }
            batch.push((index, mutation));
            if batch.len() == MAX_ITEM_MUTATIONS {
                writer.items(&mut batch, opened).await?;
            }
        }
        index += 1;
    }
    let items_proof = rows.finish(input::ITEM_SHA, input::ITEM_BYTES, input::ITEMS)?;
    writer.items(&mut batch, opened).await?;
    check(writer.item_bag.count == limit, "selected Item count")?;
    let items_phase_ms = observe::ms(started);

    // Bounded first-page witnesses, not a retained million-node graph. These are
    // original input ordinals; all contents come from actual streamed rows/receipts.
    for ordinal in [0, 1, 2, 3, input::FOLDERS - 1]
        .into_iter()
        .chain((0..32).map(|i| 1 + i * 9973 / 31))
    {
        let id = writer.items.get(ordinal)?.0;
        writer.directories.entry(ordinal).or_insert(Directory {
            ordinal,
            id,
            count: 0,
            first: Vec::new(),
        });
    }
    for ordinal in [0, 1, 2, 3, input::FOLDERS - 1, 10_013, 10_088, limit - 1]
        .into_iter()
        .filter(|i| *i < limit)
    {
        let id = writer.items.get(ordinal)?.0;
        writer.parents.entry(ordinal).or_insert(Parents {
            ordinal,
            id,
            edges: Vec::new(),
        });
    }
    let edges_at = Instant::now();
    let mut rows = Rows::open(&fixtures.join("edges.ndjson"))?;
    let mut index = 0u64;
    let mut endpoints = Vec::with_capacity(MAX_ITEM_MUTATIONS);
    while let Some(line) = rows.next()? {
        stop.check()?;
        let edge: InputEdge = serde_json::from_slice(&line)?;
        check(edge.order == "end", "original Entry order")?;
        let (parent, child) = (input::ordinal(&edge.parent)?, input::ordinal(&edge.child)?);
        if parent < limit && child < limit {
            batch.push((
                index,
                ItemMutation::Link {
                    relation: weft_core::items::DIRECTORY_RELATION.into(),
                    types: Vec::new(),
                    temp_id: format!("entry-{index}"),
                    parent: ItemRef::Id(writer.items.get(parent)?.0),
                    child: ItemRef::Id(writer.items.get(child)?.0),
                    name: edge.name,
                    properties: BTreeMap::new(),
                    order: ItemOrderTarget::End,
                },
            ));
            endpoints.push((parent, child));
            if batch.len() == MAX_ITEM_MUTATIONS {
                writer.edges(&mut batch, &mut endpoints).await?;
            }
        }
        index += 1;
    }
    let edges_proof = rows.finish(input::EDGE_SHA, input::EDGE_BYTES, input::EDGES)?;
    writer.edges(&mut batch, &mut endpoints).await?;
    let edges_phase_ms = observe::ms(edges_at);
    let roots_at = Instant::now();
    let mut roots = Vec::new();
    for index in 0..limit {
        stop.check()?;
        if writer.incoming.count(index)? == 0 {
            check(
                roots.len() < 256,
                "bounded root witness (original corpus only)",
            )?;
            roots.push(writer.items.get(index)?.0);
        }
    }
    roots.sort();
    for parents in writer.parents.values_mut() {
        parents.edges.sort_by(|a, b| a.id.cmp(&b.id));
    }
    writer.items.sync()?;
    writer.edges.sync()?;
    writer.incoming.sync()?;
    writer.journal.sync_all()?;
    let root_map_and_sync_ms = observe::ms(roots_at);
    let state = writer.library.state().await?;
    check(
        state.item_count == limit
            && state.edge_count == writer.edge_bag.count
            && state.head == writer.sequence
            && state.pending == 0,
        "product space count/history mismatch",
    )?;
    if limit == input::ITEMS {
        check(
            state.edge_count == input::EDGES
                && writer.counts.folders == 10_000
                && writer.counts.documents == 99_000
                && writer.counts.files == 891_000,
            "million canonical counts",
        )?;
    }
    let key = writer.library.space();
    let local = owner
        .storage(move |store| {
            Box::pin(async move { Ok(store.item_local_files(&key, "", 1).await) })
        })
        .await??;
    check(
        local.entries.is_empty() && !local.has_more,
        "metadata seed fabricated local availability",
    )?;
    let stats = observe::cache(&owner).await?;
    observe::budget(&stats)?;
    let hashes_at = Instant::now();
    let mut sidecar_sha256 = BTreeMap::new();
    for name in [
        "items.uuid-map",
        "items.command-map",
        "edges.uuid-map",
        "edges.command-map",
        "incoming.counts",
        "commands.ndjson",
    ] {
        sidecar_sha256.insert(name.into(), disk::sha256(&args.evidence_root.join(name))?);
    }
    let seed = Seed {
        schema: 1,
        library_root: args.library_root.clone(),
        fixture: fixtures,
        workspace_id: workspace_id.into(),
        limit,
        sample_class: if *smoke {
            "correctness_only"
        } else {
            "formal_scale"
        }
        .into(),
        source: source.clone(),
        state,
        counts: writer.counts,
        item_bag: writer.item_bag,
        edge_bag: writer.edge_bag,
        roots,
        directories: writer.directories.into_values().collect(),
        parents: writer.parents.into_values().collect(),
        first_command: writer.first_command.ok_or("first command missing")?,
        sidecar_sha256,
    };
    Ok(
        json!({"seed":seed,"input_proofs":{"manifest_sha256":input::MANIFEST_SHA,"items":items_proof,"edges":edges_proof},
            "timings":{"streamed_items_wall_ms":items_phase_ms,"streamed_edges_wall_ms":edges_phase_ms,"item_apply_ms":writer.item_ms,"edge_apply_ms":writer.edge_ms,
                "descriptor_hash_ms":descriptor_ms,"root_map_and_sidecar_sync_ms":root_map_and_sync_ms,"sidecar_hash_ms":observe::ms(hashes_at),"seed_wall_ms":observe::ms(started)},
            "first_query":writer.first_query,"cache":stats,
            "count_boundary":"counts describe successfully created metadata/empty bodies; raw-audit independently enumerates canonical Items, Entries and body headers. No rooted-library text generated or CAS imported."
        }),
    )
}
