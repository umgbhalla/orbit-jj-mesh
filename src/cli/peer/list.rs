//! `jj-mesh peer list`: list the paired machines.

use anyhow::Result;
use clap::Args;

use crate::{cli::ui, config::ConfigDir, daemon::control};

/// List the machines this one is paired with
///
/// Prints the name and id of each peer, as the daemon knows them. With
/// `--json`, prints the daemon's full state of each peer, as the `peers`
/// key of `jj-mesh status --json` does.
#[derive(Debug, Args)]
pub struct ListArgs {
    /// Print the peers as JSON
    #[arg(long)]
    json: bool,
}

/// Runs the `peer list` command.
pub fn run(args: &ListArgs, dir: &ConfigDir) -> Result<()> {
    let status = control::query_status_blocking(dir)?;
    if args.json {
        println!("{}", serde_json::to_string_pretty(&status.peers)?);
        return Ok(());
    }
    if status.peers.is_empty() {
        println!("no paired peers");
        return Ok(());
    }
    let rows: Vec<_> = status
        .peers
        .iter()
        .map(|peer| [peer.name.clone(), ui::dim(peer.endpoint).to_string()])
        .collect();
    for line in ui::table(&rows) {
        println!("{line}");
    }
    Ok(())
}
