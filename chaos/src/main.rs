//! The chaos lab's tools (plans/chaos-net.md):
//!
//!   rtc-chaos agent --config FILE      drive one rtc-node like an app, recording everything
//!   rtc-chaos check --dir RUN [--out DIR] [--previous report.json] [--repro repro.json]
//!                                      check a run's records, write its report; exit 1 on findings

mod agent;
mod check;
mod report;
mod wire;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Drive one rtc-node like an app, recording everything (chaos/schema.md).
    Agent {
        #[arg(long)]
        config: PathBuf,
    },
    /// Check a run's records against the invariants and write its report.
    Check {
        /// The run's dir: agents/, timeline.json, nodes.json, journals/, …
        #[arg(long)]
        dir: PathBuf,
        /// Where the report goes [default: <dir>/report].
        #[arg(long)]
        out: Option<PathBuf>,
        /// The previous run's report.json, for health trends.
        #[arg(long)]
        previous: Option<PathBuf>,
        /// Reproduction and shrink results per signature, from the lab.
        #[arg(long)]
        repro: Option<PathBuf>,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Command::Agent { config } => {
            let cfg: agent::Config = match std::fs::read(&config).map_err(|e| e.to_string()).and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string())) {
                Ok(cfg) => cfg,
                Err(e) => {
                    eprintln!("{}: {e}", config.display());
                    return ExitCode::from(2);
                }
            };
            let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
            match runtime.block_on(agent::run(cfg)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("{e}");
                    ExitCode::from(2)
                }
            }
        }
        Command::Check { dir, out, previous, repro } => {
            let out = out.unwrap_or_else(|| check::default_out(&dir));
            match check::run(&dir, &out, previous.as_deref(), repro.as_deref()) {
                Ok(true) => ExitCode::SUCCESS,
                Ok(false) => {
                    eprintln!("findings: see {}", out.join("index.html").display());
                    ExitCode::from(1)
                }
                Err(e) => {
                    eprintln!("{e}");
                    ExitCode::from(2)
                }
            }
        }
    }
}
