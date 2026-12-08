//! Owner of the daemon's authoritative mesh state.
//!
//! Every mutation, whether driven by the control socket or by membership
//! gossip, funnels through [`MeshStore::update`]. Owning the peer and repo
//! sets and the hub is what makes that guarantee structural rather than a
//! convention on callers.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use anyhow::Result;
use iroh::EndpointId;
use tracing::{info, warn};

use super::{bare::BareRepos, hub::SyncHub, peers::PeerSet, repos::RepoSet};
use crate::{
    config::{ConfigDir, Membership, MeshState, Roster},
    net::pair,
};

/// The persisted mesh state and everything a change to it must reach.
#[derive(Debug)]
pub struct MeshStore {
    dir: ConfigDir,
    /// This machine's endpoint, under which its own record is gossiped.
    local: EndpointId,
    state: Mutex<MeshState>,
    /// Locked before `state`, never the other way around.
    roster: Mutex<RosterGate>,
    peers: Arc<PeerSet>,
    repos: Arc<RepoSet>,
    bare: Arc<BareRepos>,
    hub: Arc<SyncHub>,
}

impl MeshStore {
    /// Adopts the loaded state: seeds the membership the hub gossips, then
    /// aligns the peer and repo sets with it. Publishing first means a peer
    /// task cannot connect and replay an empty membership.
    pub fn new(
        dir: ConfigDir,
        local: EndpointId,
        state: MeshState,
        peers: Arc<PeerSet>,
        repos: Arc<RepoSet>,
        bare: Arc<BareRepos>,
        hub: Arc<SyncHub>,
    ) -> Self {
        hub.publish_membership(state.membership(local));
        peers.sync(&state);
        repos.sync(&state);
        bare.sync();

        MeshStore {
            dir,
            local,
            state: Mutex::new(state),
            roster: Mutex::new(RosterGate::default()),
            peers,
            repos,
            bare,
            hub,
        }
    }

    /// Clones the current state.
    pub fn snapshot(&self) -> MeshState {
        self.state.lock().unwrap().clone()
    }

    /// Re-publishes the membership unchanged. Gossip has no
    /// acknowledgements and a membership is only sent when it changes, so a
    /// snapshot dropped under load (a shed stream, a full queue, a failed
    /// save) would otherwise be lost until the next unrelated change: this
    /// is the anti-entropy that heals it.
    pub fn republish_membership(&self) {
        let state = self.state.lock().unwrap();
        self.hub.publish_membership(state.membership(self.local));
    }

    /// Merges a peer's membership; a merge that changes anything is
    /// persisted and re-broadcast, which carries membership across machines
    /// that are not directly exchanging, while one that changes nothing is
    /// silent, which stops the echo.
    ///
    /// The roster is read here, on every merge, so the state stays free of
    /// file access and a rewritten roster applies to the next membership
    /// received (see `config::roster`).
    pub fn merge_membership(&self, remote: &Membership) -> Result<()> {
        let mut gate = self.roster.lock().unwrap();
        let roster = gate.read(&self.dir);
        let merged = self.update(|state| {
            let merged = state.merge_membership(remote, &self.local, &roster);
            gate.forget_admitted(state);
            Ok(merged)
        })?;
        for repo in merged.removed_repos {
            info!(%repo, "repo removed from the mesh by a peer; no longer syncing it");
        }
        gate.log_refused(merged.refused_peers);
        Ok(())
    }

    /// Registers a paired peer; a no-op when the endpoint is already alive
    /// (idempotent re-pair). The peer set starts connecting and the gossip
    /// introduces the peer to the rest of the mesh as part of the update.
    pub fn add_paired_peer(&self, peer: &pair::PairedPeer) -> Result<()> {
        self.update(|state| {
            if state.peer_name(&peer.endpoint).is_some() {
                return Ok(());
            }
            state.add_peer(peer.endpoint, peer.name.clone())
        })
    }

    /// Registers `endpoint` as a peer from its id alone (see
    /// [`MeshState::add_peer_by_id`]), returning the name it is held under
    /// and whether it was added just now. The peer set starts dialing it
    /// as part of the update; the connection only establishes once that
    /// machine holds this one too.
    pub fn add_peer_by_id(
        &self,
        endpoint: EndpointId,
        name: Option<String>,
    ) -> Result<(String, bool)> {
        let mut gate = self.roster.lock().unwrap();
        let roster = gate.read(&self.dir);
        self.update(|state| {
            let held = state.peer_name(&endpoint).is_some();
            let name = state.add_peer_by_id(endpoint, name, &self.local, &roster)?;
            gate.forget_admitted(state);
            Ok((name, !held))
        })
    }

    /// Mutates the state: persists the change to `mesh.json`, aligns the
    /// peer and repo sets and the bare repos with it, and broadcasts the
    /// membership if it changed. Nothing is committed (in memory or on
    /// disk) when the mutation or the save fails, and a mutation that
    /// changes nothing writes nothing, which is what stops gossip from
    /// echoing forever. The lock is deliberately held across the syncs, so
    /// concurrent mutations apply theirs in commit order.
    pub fn update<T>(&self, mutate: impl FnOnce(&mut MeshState) -> Result<T>) -> Result<T> {
        let mut state = self.state.lock().unwrap();

        let mut next = state.clone();
        let value = mutate(&mut next)?;
        if next == *state {
            return Ok(value);
        }

        next.save(&self.dir)?;
        let membership_changed = next.membership_differs(&state);
        *state = next;

        self.peers.sync(&state);
        self.repos.sync(&state);
        self.bare.sync();
        if membership_changed {
            self.hub.publish_membership(state.membership(self.local));
        }

        Ok(value)
    }
}

/// Refused endpoints remembered so each is logged once. Paired peers are
/// trusted, but one gossiping endless endpoints must not grow this
/// without bound: past the cap, refusals are no longer logged.
const MAX_LOGGED_REFUSALS: usize = 1024;

/// Reads the roster for the store, logging what it gates without
/// repeating itself: memberships arrive on every change anywhere in the
/// mesh and every few minutes, each carrying the same refused machines.
#[derive(Debug, Default)]
struct RosterGate {
    /// Why the roster could not be read last time, if it could not.
    unreadable: Option<String>,
    /// The refused endpoints already logged.
    logged: BTreeSet<EndpointId>,
}

impl RosterGate {
    /// Reads the roster. One that cannot be read admits nobody, which is
    /// warned about once per distinct failure.
    fn read(&mut self, dir: &ConfigDir) -> Roster {
        match Roster::load(dir) {
            Ok(roster) => {
                if self.unreadable.take().is_some() {
                    info!("roster readable again");
                }
                roster
            }
            Err(err) => {
                let error = format!("{err:#}");
                if self.unreadable.as_ref() != Some(&error) {
                    warn!(%error, "cannot read the roster; admitting no new peer until it is fixed");
                    self.unreadable = Some(error);
                }
                Roster::closed()
            }
        }
    }

    /// Logs the endpoints the roster refused, once each.
    fn log_refused(&mut self, refused: Vec<EndpointId>) {
        for endpoint in refused {
            if self.logged.len() < MAX_LOGGED_REFUSALS && self.logged.insert(endpoint) {
                info!(%endpoint, "ignoring a peer learned by gossip: the roster does not list it");
            }
        }
    }

    /// Forgets the logged endpoints that are peers in `state` by now, so
    /// a later refusal of theirs (after a removal) is logged again.
    fn forget_admitted(&mut self, state: &MeshState) {
        self.logged
            .retain(|endpoint| state.peer_name(endpoint).is_none());
    }
}
