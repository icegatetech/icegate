//! CLI for the console binary.

use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::error::ConsoleError;

mod commands;

/// `IceGate` console: a read-only web UI over the catalog, the WAL, the shift status, and the
/// services' jobs.
#[derive(Parser)]
#[command(name = "console")]
#[command(version, about, long_about = None)]
pub struct Cli {
    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Commands,
}

/// Available CLI commands.
#[derive(Subcommand)]
pub enum Commands {
    /// Serve the console until SIGINT or SIGTERM.
    Run {
        /// Path to the configuration file.
        #[arg(short, long, value_name = "FILE")]
        config: PathBuf,
    },
}

impl Cli {
    /// Execute the parsed command.
    ///
    /// # Errors
    ///
    /// Returns the [`ConsoleError`] the command ended with.
    pub async fn execute(self) -> Result<(), ConsoleError> {
        match self.command {
            Commands::Run { config } => commands::run::execute(config).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::Parser;

    use super::{Cli, Commands};

    #[test]
    fn parses_run_subcommand_with_config_path() {
        let cli = Cli::try_parse_from(["console", "run", "--config", "cfg.yaml"]).expect("`console run` parses");
        let Commands::Run { config } = cli.command;
        assert_eq!(config, PathBuf::from("cfg.yaml"));
    }
}
