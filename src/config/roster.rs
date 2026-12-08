//! Membership roster file (`roster.json`).
//!
//! By default a machine adopts every peer its paired peers gossip, so
//! pairing with one machine admits every machine it knows. A roster
//! narrows that for meshes whose membership is decided elsewhere (a
//! provisioning tool, a control plane): while the file exists, a machine
//! this one does not hold yet is only adopted from the gossip when the
//! roster lists its endpoint id, and `jj-mesh peer add --id` refuses the
//! others. Pairing with a ticket is an explicit action on both machines
//! and is not gated. Peers already held are not evicted when a roster
//! stops listing them: remove them with `jj-mesh peer remove`.
//!
//! ```json
//! { "version": 1, "peers": ["<endpoint id>", "<endpoint id>"] }
//! ```
//!
//! jj-mesh never writes this file. Whatever does must replace it
//! atomically (write a temporary file, then rename it into place). It is
//! read again every time it is needed, so a new roster applies without
//! restarting the daemon. Without the file there is no gate; a roster
//! that cannot be read or parsed admits nobody, as a damaged roster must
//! not open the mesh. That includes a symlink whose target is missing.

use std::{collections::BTreeSet, fs, io};

use anyhow::{Context as _, Result, ensure};
use iroh::EndpointId;
use serde::Deserialize;

use super::ConfigDir;

/// Version of the `roster.json` layout.
const VERSION: u32 = 1;

/// The layout of `roster.json`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RosterFile {
    /// Layout version of the file, see [`VERSION`].
    version: u32,
    /// The endpoints that may be admitted.
    peers: Vec<EndpointId>,
}

/// The machines that may be admitted to the mesh on this machine, beyond
/// those paired with a ticket.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Roster {
    /// The listed endpoints; `None` without a roster, which admits all.
    listed: Option<BTreeSet<EndpointId>>,
}

impl Roster {
    /// No roster: every endpoint is admitted.
    pub const fn open() -> Self {
        Roster { listed: None }
    }

    /// A roster admitting only `endpoints`.
    pub fn listing(endpoints: impl IntoIterator<Item = EndpointId>) -> Self {
        Roster {
            listed: Some(endpoints.into_iter().collect()),
        }
    }

    /// A roster admitting nobody, standing in for one that cannot be read.
    pub const fn closed() -> Self {
        Roster {
            listed: Some(BTreeSet::new()),
        }
    }

    /// Loads `roster.json` from the configuration directory; [`open`]
    /// when the file does not exist. Callers treat an error as
    /// [`closed`].
    ///
    /// A symlink whose target is missing is an error, not a missing
    /// roster: something meant a roster to be there, so losing its target
    /// must not open the mesh.
    ///
    /// [`open`]: Self::open
    /// [`closed`]: Self::closed
    pub fn load(dir: &ConfigDir) -> Result<Self> {
        let path = dir.roster_file();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
                return Ok(Self::open());
            }
            Err(err) => {
                return Err(err).with_context(|| format!("cannot read {}", path.display()));
            }
        };
        Self::parse(&bytes).with_context(|| format!("invalid roster in {}", path.display()))
    }

    /// Parses `roster.json`.
    fn parse(bytes: &[u8]) -> Result<Self> {
        let file: RosterFile = serde_json::from_slice(bytes)?;
        ensure!(
            file.version == VERSION,
            "version {} is not supported by this jj-mesh (expected {VERSION})",
            file.version,
        );
        Ok(Self::listing(file.peers))
    }

    /// Whether there is no roster, so nothing is gated.
    pub const fn is_open(&self) -> bool {
        self.listed.is_none()
    }

    /// Whether `endpoint` may be admitted.
    pub fn admits(&self, endpoint: &EndpointId) -> bool {
        self.listed
            .as_ref()
            .is_none_or(|listed| listed.contains(endpoint))
    }
}

#[cfg(test)]
mod tests {
    use iroh::SecretKey;

    use super::*;

    #[test]
    fn a_missing_roster_admits_everyone() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = ConfigDir::new(Some(tmp.path().to_owned())).unwrap();

        let roster = Roster::load(&dir).unwrap();
        assert_eq!(roster, Roster::open());
        assert!(roster.is_open());
        assert!(roster.admits(&SecretKey::generate().public()));
    }

    #[test]
    fn a_roster_admits_only_the_listed_endpoints() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = ConfigDir::new(Some(tmp.path().to_owned())).unwrap();
        let (listed, other) = (
            SecretKey::generate().public(),
            SecretKey::generate().public(),
        );

        let json = format!(r#"{{ "version": 1, "peers": ["{listed}"] }}"#);
        fs::write(dir.roster_file(), json).unwrap();
        let roster = Roster::load(&dir).unwrap();
        assert!(roster.admits(&listed));
        assert!(!roster.admits(&other));

        // An empty roster is a valid one: nobody is admitted.
        fs::write(dir.roster_file(), r#"{ "version": 1, "peers": [] }"#).unwrap();
        assert_eq!(Roster::load(&dir).unwrap(), Roster::closed());
        assert!(!Roster::closed().admits(&listed));
    }

    /// A roster published through a symlink fails closed when its target
    /// is missing, and so does anything else that is not a readable file.
    #[test]
    fn unreadable_rosters_are_errors() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = ConfigDir::new(Some(tmp.path().to_owned())).unwrap();
        let endpoint = SecretKey::generate().public();
        let target = tmp.path().join("published.json");

        std::os::unix::fs::symlink(&target, dir.roster_file()).unwrap();
        assert!(Roster::load(&dir).is_err());

        // The symlink is followed once its target exists.
        let json = format!(r#"{{ "version": 1, "peers": ["{endpoint}"] }}"#);
        fs::write(&target, json).unwrap();
        assert_eq!(Roster::load(&dir).unwrap(), Roster::listing([endpoint]));

        fs::remove_file(dir.roster_file()).unwrap();
        fs::create_dir(dir.roster_file()).unwrap();
        assert!(Roster::load(&dir).is_err());
    }

    #[test]
    fn damaged_rosters_are_errors() {
        let endpoint = SecretKey::generate().public();
        for json in [
            String::new(),
            "{".to_owned(),
            r#"{ "version": 1 }"#.to_owned(),
            r#"{ "version": 1, "peers": ["not an endpoint"] }"#.to_owned(),
            format!(r#"{{ "version": 2, "peers": ["{endpoint}"] }}"#),
            format!(r#"{{ "version": 1, "peers": ["{endpoint}"], "more": 1 }}"#),
        ] {
            assert!(Roster::parse(json.as_bytes()).is_err(), "{json}");
        }
    }
}
