//! `jj-mesh peer id`: print this machine's id.

use anyhow::Result;
use clap::Args;

use crate::{
    config::{ConfigDir, MachineKey},
    hint::hinted,
};

/// Print the id of this machine
///
/// The id is the public half of the machine key, and the key under which
/// the other machines of the mesh list this one. It is read from the
/// configuration directory, without the daemon. A machine that has no key
/// yet is an error: this command never generates one.
#[derive(Debug, Args)]
pub struct IdArgs {}

/// Runs the `peer id` command.
pub fn run(_args: &IdArgs, dir: &ConfigDir) -> Result<()> {
    let Some(key) = MachineKey::existing(dir)? else {
        return Err(hinted(
            "this machine has no machine key yet",
            "Run `jj-mesh setup` to set it up",
        ));
    };
    println!("{}", key.endpoint_id());
    Ok(())
}
