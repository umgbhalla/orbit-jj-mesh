//! `jj-mesh peer add`: register another machine as a peer.

use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use clap::Args;
use iroh::EndpointId;

use crate::{
    cli::ui,
    config::ConfigDir,
    daemon::control::{self, ControlClient, MUTATE_WAIT, PAIR_TICKET_TTL, Request, Response},
    net::pair::PairTicket,
};

/// How long to wait for the daemon to issue a ticket (it may first wait for
/// its relay connection to come up).
const TICKET_TIMEOUT: Duration = Duration::from_secs(45);

/// Pair with another machine, adding it to the mesh
///
/// Run this command on a machine of the mesh to print a pairing ticket, then
/// run `jj-mesh setup` with the ticket on the other machine. Each ticket can
/// only be used once.
///
/// When a machine gets added to the mesh, it gets access to all synced
/// repositories and can sync from any of the machines already in the mesh.
///
/// With `--id`, the machine is added from its endpoint id instead, without a
/// ticket: run it on both machines, each with the id of the other.
#[derive(Debug, Args)]
pub struct AddArgs {
    /// Pairing ticket printed on the other machine
    ///
    /// If omitted, a ticket will be generated. The ticket can be used once,
    /// and expires after a few minutes.
    #[arg(conflicts_with = "id")]
    ticket: Option<PairTicket>,

    /// Add the machine with this endpoint id, without a ticket
    ///
    /// The two machines connect once each has added the other. If a
    /// `roster.json` exists in the config directory, it must list the id.
    #[arg(long, value_name = "ENDPOINT_ID")]
    id: Option<EndpointId>,

    /// Name of the machine added with `--id`, until it announces its own
    #[arg(long, requires = "id")]
    name: Option<String>,
}

/// Runs the `peer add` command.
pub fn run(args: AddArgs, dir: &ConfigDir) -> Result<()> {
    let AddArgs { ticket, id, name } = args;
    match id {
        Some(endpoint) => add_by_id(dir, endpoint, name),
        None => pair(dir, ticket),
    }
}

/// Adds the machine `endpoint` as a peer through the daemon, without a
/// pairing exchange.
fn add_by_id(dir: &ConfigDir, endpoint: EndpointId, name: Option<String>) -> Result<()> {
    // The daemon answers a peer it already holds like one it adds, so
    // whether this adds anything is read from its status beforehand.
    let status = control::query_status_blocking(dir)?;
    let known = status.peers.iter().any(|peer| peer.endpoint == endpoint);

    let request = Request::AddPeer { endpoint, name };
    let response = control::request_blocking(dir, &request, MUTATE_WAIT)?;
    let Response::Paired { name: held, .. } = response else {
        bail!("unexpected response from the daemon: {response:?}");
    };

    if known {
        ui::success(format_args!("Already a peer, as {held}"));
    } else {
        ui::success(format_args!("Added peer {held}"));
        ui::note("It connects once that machine has added this one the same way");
    }
    Ok(())
}

/// Joins with `ticket`, or hosts a pairing and prints its ticket.
pub fn pair(dir: &ConfigDir, ticket: Option<PairTicket>) -> Result<()> {
    control::block_on(async {
        let mut client = ControlClient::connect_required(dir).await?;

        match ticket {
            Some(ticket) => join(&mut client, &ticket).await,
            None => host(&mut client).await,
        }
    })
}

/// Asks the daemon for a fresh pairing ticket and prints it. The daemon
/// finishes the pairing on its own, so this returns right away.
async fn host(client: &mut ControlClient) -> Result<()> {
    client.send(&Request::PairHost).await?;

    match client
        .recv(Some(TICKET_TIMEOUT))
        .await?
        .into_result()
        .context("cannot start pairing")?
    {
        Response::PairTicket(ticket) => {
            ui::info("Run this on the other machine to pair:");
            // `setup` joins from fresh and paired machines alike.
            println!("{}", ui::heading(format_args!("jj-mesh setup {ticket}")));
            ui::note(format_args!(
                "The paired machine will have access to all repos from the mesh. The ticket is \
                 valid for {} minutes",
                PAIR_TICKET_TTL.as_secs() / 60,
            ));
            Ok(())
        }
        other => bail!("unexpected response from the daemon: {other:?}"),
    }
}

/// Joins a pairing hosted by another machine, waiting for the outcome.
async fn join(client: &mut ControlClient, ticket: &PairTicket) -> Result<()> {
    ui::info("Connecting to the pairing host...");
    let ticket = ticket.to_string();
    client.send(&Request::PairJoin { ticket }).await?;

    match client
        .recv(None)
        .await?
        .into_result()
        .context("cannot pair")?
    {
        Response::Paired { name, .. } => {
            ui::success(format_args!("Paired with {name}"));
            Ok(())
        }
        other => bail!("unexpected response from the daemon: {other:?}"),
    }
}
