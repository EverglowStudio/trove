//! Site-agnostic normalized SQLite bundle importer and view/performance benchmark for Trove Schema v3.
#![forbid(unsafe_code)]

#[cfg(target_os = "macos")]
#[path = "native_import/bench.rs"]
mod bench;
#[path = "native_import/bundle.rs"]
mod bundle;
#[path = "native_import/importer.rs"]
mod importer;
#[path = "native_import/state.rs"]
mod state;
#[path = "native_import/views.rs"]
mod views;

#[cfg(test)]
#[path = "native_import/tests.rs"]
mod tests;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "native_import",
    about = "Resumable Schema v3 normalized SQLite bundle importer and view/performance benchmark"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Import a normalized SQLite bundle into a Trove SQLite or PostgreSQL library.
    Import(importer::ImportArgs),
    /// Run view materialization, lookup/getattr, cold listing, live refresh, and search benchmarks.
    #[cfg(target_os = "macos")]
    Bench(bench::BenchArgs),
}

fn main() -> Result<(), bundle::BoxError> {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let handle = tokio::spawn(async move {
            match cli.command {
                Command::Import(args) => {
                    let report = importer::run(args).await?;
                    println!("{}", serde_json::to_string_pretty(&report)?);
                }
                #[cfg(target_os = "macos")]
                Command::Bench(args) => {
                    let report = bench::run(args).await?;
                    println!("{}", serde_json::to_string_pretty(&report)?);
                }
            }
            Ok::<(), bundle::BoxError>(())
        });
        handle
            .await
            .map_err(|err| -> bundle::BoxError { Box::new(err) })?
    })
}
