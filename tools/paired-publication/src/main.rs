//! Bind an original provider publication to the exact File already received by native Pair.
#![forbid(unsafe_code)]
use clap::Parser;
use sea_orm::{
    AccessMode, ConnectionTrait, DatabaseTransaction, DbBackend, IsolationLevel, Statement,
    TransactionTrait,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::Read,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};
use weft_core::files::FileStore;
use weft_ingest::jobs::paired_publication::{
    PairedPublicationDestination, PairedPublicationReceipt, PairedPublicationSource,
    bind_paired_publication, read_paired_publication,
};
use weft_storage::{
    Store,
    items::{
        Item, ItemContentKind, ItemEdge, ItemFilter, ItemPeerVersion, ItemPredicate,
        ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemReadVersion,
        ItemScalar, ItemSpaceKey, publication::publication_item,
    },
};

type Result<T> = std::result::Result<T, &'static str>;

#[derive(Parser)]
#[command(
    about = "Bind one native paired File using the original read-only PostgreSQL snapshot and the destination NAS configuration."
)]
struct Args {
    #[arg(long)]
    evidence: PathBuf,
    #[arg(long)]
    source_database_url_file: PathBuf,
    #[arg(long)]
    target_nas_config: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    source: PairedPublicationSource,
    destination: PairedPublicationDestination,
    projection: Projection,
    source_database: DatabaseIdentity,
    destination_database: DatabaseIdentity,
    destination_volume_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Projection {
    subscription: String,
    subscription_external_id: String,
    work: String,
    work_external_id: String,
    authored_edge: String,
    file_edge: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DatabaseIdentity {
    database: String,
    role: String,
}

#[derive(Deserialize)]
struct Nas {
    data_root: PathBuf,
    database_url_file: PathBuf,
    volume: Volume,
}
#[derive(Deserialize)]
struct Volume {
    id: String,
}

fn require(ok: bool, label: &'static str) -> Result<()> {
    if ok { Ok(()) } else { Err(label) }
}

fn read(path: &Path, private: bool) -> Result<Vec<u8>> {
    let mut f = File::open(path).map_err(|_| "input_open")?;
    let m = f.metadata().map_err(|_| "input_stat")?;
    require(
        m.is_file() && (!private || m.permissions().mode() & 0o077 == 0),
        "input_type_or_mode",
    )?;
    let mut bytes = Vec::new();
    (&mut f)
        .take(1_048_577)
        .read_to_end(&mut bytes)
        .map_err(|_| "input_read")?;
    require(bytes.len() <= 1_048_576, "input_size")?;
    Ok(bytes)
}
fn json_file<T: serde::de::DeserializeOwned>(p: &Path) -> Result<T> {
    serde_json::from_slice(&read(p, false)?).map_err(|_| "invalid_input")
}
fn url(p: &Path) -> Result<String> {
    let raw = String::from_utf8(read(p, true)?).map_err(|_| "database_url_encoding")?;
    let url = raw.trim();
    require(
        url.starts_with("postgres://") || url.starts_with("postgresql://"),
        "postgres_required",
    )?;
    Ok(url.to_owned())
}

fn scope(subscription: &str, provider: &str, node: &str, workspace: &str) -> Result<String> {
    let tuple = (
        "trove.management-file.scope.v2",
        subscription,
        provider,
        node,
        "trove",
        workspace,
    );
    let encoded = serde_json::to_vec(&tuple).map_err(|_| "scope_encoding")?;
    Ok(blake3::hash(&encoded).to_hex().to_string())
}

async fn snapshot(store: &Store, identity: &DatabaseIdentity) -> Result<DatabaseTransaction> {
    let tx = store
        .connection()
        .begin_with_config(
            Some(IsolationLevel::RepeatableRead),
            Some(AccessMode::ReadOnly),
        )
        .await
        .map_err(|_| "read_snapshot")?;
    let query = Statement::from_string(
        DbBackend::Postgres,
        "SELECT current_database() AS db, current_user AS role",
    );
    let row = tx
        .query_one_raw(query)
        .await
        .map_err(|_| "database_identity")?
        .ok_or("database_identity")?;
    require(
        row.try_get::<String>("", "db")
            .map_err(|_| "database_name")?
            == identity.database
            && row
                .try_get::<String>("", "role")
                .map_err(|_| "database_role")?
                == identity.role,
        "unexpected_database_or_role",
    )?;
    Ok(tx)
}

fn equals(property: &str, value: &str) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![property.into()],
        operator: ItemPropertyOperator::Eq,
        value: ItemScalar::String(value.into()),
    }
}

async fn one_item(
    store: &Store,
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    snapshot: &ItemReadVersion,
    id: &str,
    provider: &str,
    external_id: &str,
    record_type: Option<&str>,
) -> Result<Item> {
    let key = serde_json::to_string(&(provider, external_id)).map_err(|_| "catalog_key")?;
    // Projection resolves records through Catalog::lookup, but gets the File by receipt UUID.
    let expected_kind = if let Some(type_id) = record_type {
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec!["trove:catalog".into(), type_id.into()],
                properties: vec![equals("trove:external_id", &key)],
            }
            .into(),
            order: vec![],
        };
        let found = store
            .item_query_checked(space, snapshot, &query, "", 2)
            .await
            .map_err(|_| "catalog_query_changed")?;
        require(
            matches!(found.entries.as_slice(), [entry] if entry.item.id == id),
            "ambiguous_catalog_identity",
        )?;
        ItemContentKind::Metadata
    } else {
        ItemContentKind::File
    };
    let item = publication_item(tx, space, id)
        .await
        .map_err(|_| "item_read")?
        .ok_or("missing_item")?;
    require(
        item.summary.alive
            && item.summary.kind == expected_kind
            && item
                .properties
                .get("trove:source_provider")
                .and_then(Value::as_str)
                == Some(provider)
            && item
                .properties
                .get("trove:external_id")
                .and_then(Value::as_str)
                == Some(&key),
        "catalog_identity",
    )?;
    Ok(item)
}

async fn edge(
    store: &Store,
    space: &ItemSpaceKey,
    snapshot: &ItemReadVersion,
    id: &str,
    parent: &str,
    child: &str,
    rel: &str,
    provider: &str,
) -> Result<ItemEdge> {
    let mut properties = vec![equals("trove:source", provider)];
    if rel == "trove:authored" {
        properties.push(equals("trove:role", "author"));
    }
    let query = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: parent.into(),
            relation: rel.into(),
        },
        predicate: ItemPredicate::And {
            predicates: vec![
                ItemPredicate::Ids {
                    ids: vec![child.into()],
                },
                ItemPredicate::ScopeEdge {
                    predicate: ItemFilter {
                        types: vec![],
                        properties,
                    }
                    .into(),
                },
            ],
        },
        order: vec![],
    };
    let found = store
        .item_query_checked(space, snapshot, &query, "", 2)
        .await
        .map_err(|_| "catalog_query_changed")?;
    let [entry] = found.entries.as_slice() else {
        return Err("ambiguous_catalog_edge");
    };
    entry
        .edge
        .as_ref()
        .filter(|e| e.id == id)
        .cloned()
        .ok_or("catalog_edge")
}

async fn graph(
    store: &Store,
    tx: &DatabaseTransaction,
    e: &Evidence,
    destination: bool,
) -> Result<(Vec<ItemPeerVersion>, [ItemEdge; 2])> {
    let (s, p) = (&e.source, &e.projection);
    let state = Store::item_state_in_transaction(tx, &s.space)
        .await
        .map_err(|_| "space_read")?;
    let epoch = if destination {
        &e.destination.epoch
    } else {
        &s.epoch
    };
    require(
        &state.epoch == epoch && state.pending == 0,
        "space_or_pending",
    )?;
    let snapshot = ItemReadVersion {
        epoch: state.epoch,
        change_head: state.change_head,
    };
    let sub = one_item(
        store,
        tx,
        &s.space,
        &snapshot,
        &p.subscription,
        &s.plugin_id,
        &p.subscription_external_id,
        Some("trove:public_identity"),
    )
    .await?;
    require(
        ["trove:author", "trove:subscription"]
            .iter()
            .all(|ty| sub.summary.types.iter().any(|v| v == ty)),
        "catalog_identity",
    )?;
    if destination {
        let cfg = sub
            .properties
            .get("trove:subscription_config")
            .ok_or("subscription_config")?;
        require(
            cfg.get("enabled").and_then(Value::as_bool) == Some(false)
                && cfg.get("execution_node_id").and_then(Value::as_str)
                    == Some(&e.destination.owner),
            "destination_subscription_must_be_disabled_and_assigned",
        )?;
    }
    one_item(
        store,
        tx,
        &s.space,
        &snapshot,
        &p.work,
        &s.plugin_id,
        &p.work_external_id,
        Some("trove:work"),
    )
    .await?;
    let f = one_item(
        store,
        tx,
        &s.space,
        &snapshot,
        &s.object.item_id,
        &s.plugin_id,
        &s.canonical_id,
        None,
    )
    .await?;
    require(f.summary.file == s.object.file, "file_version")?;
    let authored = edge(
        store,
        &s.space,
        &snapshot,
        &p.authored_edge,
        &p.subscription,
        &p.work,
        "trove:authored",
        &s.plugin_id,
    )
    .await?;
    let media = edge(
        store,
        &s.space,
        &snapshot,
        &p.file_edge,
        &p.work,
        &s.object.item_id,
        "trove:file",
        &s.plugin_id,
    )
    .await?;
    Ok((state.applied_version, [authored, media]))
}

async fn run(args: Args) -> Result<PairedPublicationReceipt> {
    let e: Evidence = json_file(&args.evidence)?;
    let nas: Nas = json_file(&args.target_nas_config)?;
    let s = &e.source;
    let p = &e.projection;
    let space = &s.space;
    require(
        space.app_id == "trove"
            && s.object.reference.namespace == "trove"
            && s.object.reference.publication_scope
                == scope(&p.subscription, &s.plugin_id, &s.owner, &space.workspace_id)?
            && e.destination.publication_scope
                == scope(
                    &p.subscription,
                    &s.plugin_id,
                    &e.destination.owner,
                    &space.workspace_id,
                )?,
        "subscription_scope",
    )?;
    let mount = nas.data_root.parent().ok_or("missing_volume_root")?;
    require(
        nas.data_root.is_absolute()
            && nas.database_url_file.is_absolute()
            && nas.volume.id == e.destination_volume_id
            && String::from_utf8(read(&mount.join(".trove-volume-id"), false)?)
                .map_err(|_| "volume_marker")?
                .trim()
                == nas.volume.id,
        "destination_volume_identity",
    )?;
    let cas = nas.data_root.join("cas");
    require(
        cas.join("objects").is_dir()
            && cas.join("manifests").is_dir()
            && cas.join("use.lock").is_file(),
        "missing_destination_cas",
    )?;
    let source = Store::open_existing(&url(&args.source_database_url_file)?)
        .await
        .map_err(|_| "source_open")?;
    let dest = Store::open_existing(&url(&nas.database_url_file)?)
        .await
        .map_err(|_| "destination_open")?;
    let src = snapshot(&source, &e.source_database).await?;
    let (_, source_edges) = graph(&source, &src, &e, false).await?;
    let proof = read_paired_publication(&src, s)
        .await
        .map_err(|_| "source_publication_conflict")?;
    src.commit().await.map_err(|_| "source_snapshot_close")?;
    let dst = snapshot(&dest, &e.destination_database).await?;
    let (frontier, dest_edges) = graph(&dest, &dst, &e, true).await?;
    require(source_edges == dest_edges, "paired_edges_differ")?;
    dst.commit()
        .await
        .map_err(|_| "destination_snapshot_close")?;
    let files = FileStore::open(cas).map_err(|_| "destination_cas_open")?;
    let result = bind_paired_publication(
        &dest,
        &files,
        proof,
        &e.destination,
        &frontier,
        &json!({"projection":p}),
    )
    .await
    .map_err(|error| match error {
        weft_ingest::jobs::JobError::SourceChanged => "source_or_cas_bytes_changed",
        weft_ingest::jobs::JobError::Invalid(message) => message,
        weft_ingest::jobs::JobError::Conflict => "publication_identity_conflict",
        _ => "publication_binding_failed",
    })?;
    Ok(result)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    match run(Args::parse()).await {
        Ok(value) => println!(
            "{}",
            serde_json::to_string(&value).expect("typed publication receipt")
        ),
        Err(code) => {
            eprintln!("{code}");
            std::process::exit(1)
        }
    }
}
