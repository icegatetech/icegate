//! `IceGate` console binary
//!
//! Read-only web UI over the catalog, the WAL queue, the shift status, and the services' jobs.

#![allow(clippy::print_stderr)]

use clap::Parser;
use icegate_console::cli::Cli;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    // Boxed: the run future holds the catalog and server state, which keeps it past clippy's
    // `large_futures` threshold. One allocation at process start.
    if let Err(error) = Box::pin(cli.execute()).await {
        eprintln!("Error: {error}");
        std::process::exit(1);
    }
}
