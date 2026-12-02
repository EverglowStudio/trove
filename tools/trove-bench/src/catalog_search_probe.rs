//! Measure the same catalog corpus from native SQLite, PostgreSQL, IPC or TLS.
use clap::{Args, Parser, Subcommand};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use trove_core::library::{Library, catalog::search::provision_search_index};
use web_time::Instant;
use weft_core::{ConnectError, client::Client, service::Owner};
use weft_storage::Store;

#[path = "catalog_search/corpus.rs"]
mod corpus;
#[path = "catalog_search/sample.rs"]
mod sample;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
struct Cli {
    #[arg(long)]
    workspace: String,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create synthetic Items and rebuild the search index in an isolated database.
    Prepare {
        #[arg(long)]
        database_url_file: PathBuf,
        #[arg(long, default_value_t = corpus::TARGET_ITEMS)]
        rows: u32,
    },
    /// Read the prepared corpus through the selected production interface.
    Measure {
        #[command(flatten)]
        target: Target,
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=256))]
        rounds: u32,
        #[arg(long)]
        cold: bool,
        #[arg(long, requires = "cold")]
        case: Option<String>,
    },
}

#[derive(Args)]
#[group(required = true, multiple = false)]
struct Address {
    #[arg(long)]
    database_url_file: Option<PathBuf>,
    #[arg(long)]
    socket: Option<String>,
    #[arg(long, requires_all = ["cert_file", "token_file"])]
    https: Option<String>,
}

#[derive(Args)]
struct Target {
    #[command(flatten)]
    address: Address,
    #[arg(long, requires = "https")]
    cert_file: Option<PathBuf>,
    #[arg(long, requires = "https")]
    token_file: Option<PathBuf>,
}

enum Session {
    Direct(Arc<Owner>),
    Remote(Client),
}

impl Session {
    async fn open(target: &Target) -> Result<Self> {
        if let Some(file) = &target.address.database_url_file {
            return Ok(Self::Direct(Owner::open_existing(&read(file)?).await?));
        }
        if let Some(socket) = &target.address.socket {
            return Ok(Self::Remote(Client::unix(socket)?));
        }
        let url = target
            .address
            .https
            .as_deref()
            .expect("clap admits one address");
        let cert = read(
            target
                .cert_file
                .as_ref()
                .expect("clap requires TLS certificate"),
        )?;
        let token = read(
            target
                .token_file
                .as_ref()
                .expect("clap requires Library token"),
        )?;
        Ok(Self::Remote(Client::peer(url, &cert, &token)?))
    }

    fn library(&self, workspace: &str) -> Library {
        match self {
            Self::Direct(owner) => Library::local(owner.clone(), workspace),
            Self::Remote(client) => Library::new(client.clone(), workspace),
        }
    }

    async fn close(self) -> Result<()> {
        match self {
            Self::Direct(owner) => owner.close().await?,
            Self::Remote(client) => {
                client.close().await;
            }
        }
        Ok(())
    }
}

fn read(path: &Path) -> Result<String> {
    Ok(std::fs::read_to_string(path)?
        .trim_end_matches(['\r', '\n'])
        .to_owned())
}

async fn prepare(workspace: &str, file: &Path, rows: u32) -> Result<()> {
    let url = read(file)?;
    Store::migrate(&url).await?;
    let store = Store::open_existing(&url).await?;
    let prepared = provision_search_index(&store).await;
    store.close().await?;
    prepared?;
    let owner = Owner::open_existing(&url).await?;
    let library = Library::local(owner.clone(), workspace);
    let result = async {
        let start = Instant::now();
        corpus::seed(&library, rows).await?;
        let seed_ms = sample::milliseconds(start);
        let start = Instant::now();
        let version = library.catalog().rebuild_search().await?;
        let rebuild_ms = sample::milliseconds(start);
        let state = library.state().await?;
        let index_size = sample::index_size(&owner, workspace).await?;
        if index_size.documents != i64::from(rows + corpus::FIXED_ITEMS) {
            return Err(ConnectError::failed_precondition(
                "benchmark index contains an unexpected number of searchable Items",
            ));
        }
        Ok::<_, ConnectError>(
            json!({"corpus_version": corpus::CORPUS_VERSION, "generated_items": rows,
            "graph_items": state.item_count, "index_size": index_size,
            "seed_ms": seed_ms, "rebuild_ms": rebuild_ms, "version": version,
            "queries": sample::QUERIES.len()}),
        )
    }
    .await;
    owner.close().await?;
    println!("{}", result?);
    Ok(())
}

async fn measure(
    workspace: &str,
    target: &Target,
    rounds: u32,
    cold: bool,
    case: Option<&str>,
) -> Result<()> {
    if cold {
        let cases: Vec<_> = if let Some(case) = case {
            vec![
                sample::QUERIES
                    .iter()
                    .position(|(name, _)| *name == case)
                    .ok_or("unknown benchmark query case")?,
            ]
        } else {
            (0..sample::QUERIES.len()).collect()
        };
        let mut samples = Vec::new();
        for _ in 0..rounds {
            for &case in &cases {
                let start = Instant::now();
                let session = Session::open(target).await?;
                let result = sample::read(&session.library(workspace), case).await;
                let opened_and_query_ms = sample::milliseconds(start);
                session.close().await?;
                samples
                    .push(json!({"sample": result?, "opened_and_query_ms": opened_and_query_ms}));
            }
        }
        println!(
            "{}",
            json!({"mode": "fresh_connection", "samples": samples})
        );
    } else {
        let session = Session::open(target).await?;
        let result = sample::hot(&session.library(workspace), rounds).await;
        session.close().await?;
        println!("{}", json!({"mode": "warm_connection", "samples": result?}));
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args = Cli::parse();
    match args.command {
        Command::Prepare {
            database_url_file,
            rows,
        } => prepare(&args.workspace, &database_url_file, rows).await,
        Command::Measure {
            target,
            rounds,
            cold,
            case,
        } => measure(&args.workspace, &target, rounds, cold, case.as_deref()).await,
    }
}
