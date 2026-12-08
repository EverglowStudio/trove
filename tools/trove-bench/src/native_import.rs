//! Site-agnostic normalized SQLite bundle importer, read-only diagnostics,
//! and view/performance scale gates for Trove Schema v3.
#![forbid(unsafe_code)]

#[cfg(target_os = "macos")]
#[path = "native_import/bench.rs"]
mod bench;
#[path = "native_import/bundle.rs"]
mod bundle;
#[path = "native_import/db_stats.rs"]
mod db_stats;
#[path = "native_import/importer.rs"]
mod importer;
#[path = "native_import/preflight.rs"]
mod preflight;
#[path = "native_import/progress.rs"]
mod progress;
#[cfg(target_os = "macos")]
#[path = "native_import/scale_gate.rs"]
mod scale_gate;
#[path = "native_import/snapshot.rs"]
mod snapshot;
#[path = "native_import/state.rs"]
mod state;
#[path = "native_import/version_pins.rs"]
mod version_pins;
#[path = "native_import/views.rs"]
mod views;

#[cfg(test)]
#[path = "native_import/tests.rs"]
mod tests;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "native_import",
    about = "Resumable Schema v3 normalized SQLite bundle importer, read-only preflight/db-stats, and scale gates"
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
    /// Run local dual-layer scale gates (`fast` synthetic EXPLAIN/refresh or `full` 5-view §6.6 verdict).
    #[cfg(target_os = "macos")]
    ScaleGate(scale_gate::ScaleGateArgs),
    /// Strictly read-only preflight accounting of bundle objects, CAS manifests, Ready denominator, and search budget.
    Preflight(preflight::PreflightArgs),
    /// Strictly read-only SQLite database statistics (disk/WAL/SHM, dbstat/freelist, mount generations, work_body counts).
    DbStats(db_stats::DbStatsArgs),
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
                #[cfg(target_os = "macos")]
                Command::ScaleGate(args) => {
                    let report = scale_gate::run(args).await?;
                    println!("{}", serde_json::to_string_pretty(&report)?);
                }
                Command::Preflight(args) => {
                    let report = preflight::run(args).await?;
                    println!("{}", serde_json::to_string_pretty(&report)?);
                }
                Command::DbStats(args) => {
                    let print_json = args.json;
                    let report = db_stats::run(args).await?;
                    if print_json {
                        println!("{}", serde_json::to_string_pretty(&report)?);
                    } else {
                        print!("{}", db_stats::format_human_summary(&report));
                    }
                }
            }
            Ok::<(), bundle::BoxError>(())
        });
        handle
            .await
            .map_err(|err| -> bundle::BoxError { Box::new(err) })?
    })
}
