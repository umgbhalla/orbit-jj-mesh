//! Owner of the daemon's authoritative mesh state.
//!
//! Every mutation, whether driven by the control socket or by membership
//! gossip, funnels through [`MeshStore::update`]. Owning the peer and repo
//! sets and the hub is what makes that guarantee structural rather than a
//! convention on callers.

use std::{
    collections::BTreeSet,
    mem,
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
/// without bound: past the cap, refusals are no longer logged, which is
/// itself logged.
const MAX_LOGGED_REFUSALS: usize = 1024;

/// What a read of the roster found.
#[derive(Debug, Default, PartialEq, Eq)]
enum RosterState {
    /// No roster: nothing is gated.
    #[default]
    Absent,
    /// A roster gates admissions.
    InEffect,
    /// The roster could not be read, for this reason: nobody is admitted.
    Unreadable(String),
}

/// Reads the roster for the store, logging what it gates without
/// repeating itself: memberships arrive on every change anywhere in the
/// mesh and every few minutes, each carrying the same refused machines.
#[derive(Debug, Default)]
struct RosterGate {
    /// What the last read found, to log the gate turning on and off. A
    /// daemon starts as without a roster, so one that is there from the
    /// start is logged on the first read.
    state: RosterState,
    /// The refused endpoints already logged.
    logged: BTreeSet<EndpointId>,
    /// Whether `logged` is full and that has been logged.
    saturated: bool,
}

impl RosterGate {
    /// Reads the roster. One that cannot be read admits nobody. Each
    /// change of what gates admissions is logged once: a roster taking
    /// effect, its removal, and every distinct failure to read it.
    fn read(&mut self, dir: &ConfigDir) -> Roster {
        let (roster, state) = match Roster::load(dir) {
            Ok(roster) if roster.is_open() => (roster, RosterState::Absent),
            Ok(roster) => (roster, RosterState::InEffect),
            Err(err) => (
                Roster::closed(),
                RosterState::Unreadable(format!("{err:#}")),
            ),
        };

        if state != self.state {
            match &state {
                RosterState::Absent => {
                    info!("roster removed; adopting every peer learned by gossip again");
                }
                RosterState::InEffect => {
                    info!("roster in effect; only adopting the peers learned by gossip it lists");
                }
                RosterState::Unreadable(error) => {
                    warn!(%error, "cannot read the roster; admitting no new peer until it is fixed");
                }
            }
            self.state = state;
        }
        roster
    }

    /// Logs the endpoints the roster refused, once each, and once that
    /// there are too many to keep logging them.
    fn log_refused(&mut self, refused: Vec<EndpointId>) {
        for endpoint in refused {
            if self.logged.contains(&endpoint) {
                continue;
            }
            if self.logged.len() >= MAX_LOGGED_REFUSALS {
                if !mem::replace(&mut self.saturated, true) {
                    warn!(
                        limit = MAX_LOGGED_REFUSALS,
                        "too many peers refused by the roster; further refusals are not logged"
                    );
                }
                continue;
            }
            self.logged.insert(endpoint);
            info!(%endpoint, "ignoring a peer learned by gossip: the roster does not list it");
        }
    }

    /// Forgets the logged endpoints that are peers in `state` by now, so
    /// a later refusal of theirs (after a removal) is logged again.
    fn forget_admitted(&mut self, state: &MeshState) {
        self.logged
            .retain(|endpoint| state.peer_name(endpoint).is_none());
        if self.logged.len() < MAX_LOGGED_REFUSALS {
            self.saturated = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use iroh::SecretKey;

    use super::*;

    /// The gate follows the roster through every state, so each change
    /// is logged: a removed roster is no gate, not a readable one.
    #[test]
    fn gate_tracks_the_roster() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = ConfigDir::new(Some(tmp.path().to_owned())).unwrap();
        let mut gate = RosterGate::default();

        assert!(gate.read(&dir).is_open());
        assert_eq!(gate.state, RosterState::Absent);

        fs::write(dir.roster_file(), r#"{ "version": 1, "peers": [] }"#).unwrap();
        assert_eq!(gate.read(&dir), Roster::closed());
        assert_eq!(gate.state, RosterState::InEffect);

        fs::write(dir.roster_file(), "{").unwrap();
        assert_eq!(gate.read(&dir), Roster::closed());
        assert!(matches!(gate.state, RosterState::Unreadable(_)));

        fs::remove_file(dir.roster_file()).unwrap();
        assert!(gate.read(&dir).is_open());
        assert_eq!(gate.state, RosterState::Absent);
    }

    /// Refusals are remembered up to the cap, past which the gate only
    /// records that it stopped logging them.
    #[test]
    fn logged_refusals_are_bounded() {
        let endpoint = || SecretKey::generate().public();
        let mut gate = RosterGate::default();

        let refused: Vec<_> = (0..MAX_LOGGED_REFUSALS).map(|_| endpoint()).collect();
        gate.log_refused(refused.clone());
        assert_eq!(gate.logged.len(), MAX_LOGGED_REFUSALS);
        assert!(!gate.saturated);

        // Known refusals do not count against the cap; a new one does.
        gate.log_refused(refused);
        assert!(!gate.saturated);
        gate.log_refused(vec![endpoint()]);
        assert_eq!(gate.logged.len(), MAX_LOGGED_REFUSALS);
        assert!(gate.saturated);

        // Room is made when a refused machine becomes a peer.
        let mut state = MeshState::default();
        let admitted = *gate.logged.first().unwrap();
        state.add_peer(admitted, "peer".to_owned()).unwrap();
        gate.forget_admitted(&state);
        assert!(!gate.saturated);
        assert!(!gate.logged.contains(&admitted));
    }
}
