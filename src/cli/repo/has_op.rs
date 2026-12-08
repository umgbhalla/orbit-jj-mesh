//! `jj-mesh repo has-op`: tell whether an operation reached this machine.

use anyhow::{Result, bail};
use clap::Args;
use clap_complete::ArgValueCandidates;

use crate::{
    cli::complete,
    config::ConfigDir,
    daemon::control::{self, Request, Response},
};

/// Check whether an operation is stored in a repo on this machine
///
/// Prints `true` when the operation is in the operation log storage of the
/// repo here, for instance once synced from the machine that made it, and
/// `false` otherwise. Meant for scripts: the exit status is 0 when the
/// operation is stored and 1 when it is not. Errors also exit with status 1,
/// but print nothing on the standard output.
#[derive(Debug, Args)]
pub struct HasOpArgs {
    /// Name or id of the repo, registered on this machine
    #[arg(add = ArgValueCandidates::new(complete::registered_repos))]
    repo: String,

    /// Full id of the operation, as printed by `jj op log -T id`
    op: String,
}

/// Runs the `repo has-op` command.
pub fn run(args: HasOpArgs, dir: &ConfigDir) -> Result<()> {
    let HasOpArgs { repo, op } = args;
    let request = Request::HasOp { repo, op };
    // The daemon opens the repo to answer, which a cold disk makes slow.
    let response = control::request_blocking(dir, &request, control::MUTATE_WAIT)?;
    let Response::HasOp(stored) = response else {
        bail!("unexpected response from the daemon: {response:?}");
    };

    println!("{stored}");
    if !stored {
        std::process::exit(1);
    }
    Ok(())
}
