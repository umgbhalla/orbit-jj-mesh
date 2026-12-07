//! Configuration directory files and state, and the jj-mesh settings in
//! jj config.
//!
//! The directory holds the machine key (`machine.key`), the mesh state
//! (`mesh.json`) and, optionally, a membership roster written by an
//! external tool (`roster.json`).

mod key;
mod name;
mod resolve;
mod roster;
mod settings;
mod state;

pub use key::MachineKey;
pub(crate) use name::{sanitize, sanitize_bounded, validate_name};
pub use resolve::ConfigDir;
pub(crate) use resolve::create_private;
pub use roster::Roster;
pub(crate) use settings::{MAX_SNAPSHOT_INTERVAL, SNAPSHOT_INTERVAL, Settings, parse_interval};
pub use state::{
    Machine, Membership, Merged, MeshRepo, MeshRepoStatus, MeshState, ObjectHash, Peer, PeerStatus,
    Repo, RepoClaims, RepoId, WorkspaceClaims,
};
