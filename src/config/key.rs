//! Machine identity key file (`machine.key`).
//!
//! This private key is the machine's iroh identity and must not be shared
//! across machines.

use std::{
    fs,
    io::{self, Write},
    path::Path,
};

use anyhow::{Context, Result, anyhow};
use data_encoding::BASE64;
use iroh::{EndpointId, SecretKey};

use super::ConfigDir;

/// The machine's secret identity key in the iroh mesh.
#[derive(Clone, Debug)]
pub struct MachineKey(SecretKey);

impl MachineKey {
    /// Loads the key from the configuration directory, generating and
    /// persisting a new one on first use.
    pub fn from_config(config: &ConfigDir) -> Result<Self> {
        match Self::existing(config)? {
            Some(key) => Ok(key),
            None => Self::generate(&config.machine_key()),
        }
    }

    /// Loads the key from the configuration directory, `None` when this
    /// machine has none yet. Never writes.
    pub fn existing(config: &ConfigDir) -> Result<Option<Self>> {
        let key_file = config.machine_key();

        match fs::read_to_string(&key_file) {
            Ok(content) => Self::from_base64(&content).map(Some),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err).with_context(|| format!("cannot read {}", key_file.display())),
        }
    }

    /// Parses a base64-encoded key (32 bytes, ed25519).
    fn from_base64(content: &str) -> Result<Self> {
        let key: [u8; 32] = BASE64
            .decode(content.trim_ascii().as_bytes())
            .context("failed to decode machine key")?
            .try_into()
            .map_err(|_| anyhow!("failed to decode machine key: should be 32 bytes"))?;

        Ok(Self(SecretKey::from_bytes(&key)))
    }

    /// Generates a new key and writes it to `path`, owner-only (0600) and
    /// refusing to overwrite an existing file.
    fn generate(path: &Path) -> Result<Self> {
        let key = SecretKey::generate();
        let encoded = BASE64.encode(&key.to_bytes());

        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }

        options
            .open(path)?
            .write_all(encoded.as_bytes())
            .context("failed to write machine key")?;

        Ok(Self(key))
    }

    /// This machine's public identity on the mesh.
    pub fn endpoint_id(&self) -> EndpointId {
        self.0.public()
    }

    /// The secret key, needed to bring up the iroh endpoint.
    pub fn secret(&self) -> &SecretKey {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Looking a key up never creates one: only `from_config` does, and
    /// both then agree on the identity.
    #[test]
    fn existing_never_generates() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = ConfigDir::new(Some(tmp.path().to_owned())).unwrap();

        assert!(MachineKey::existing(&dir).unwrap().is_none());
        assert!(!dir.machine_key().exists());

        let generated = MachineKey::from_config(&dir).unwrap();
        let existing = MachineKey::existing(&dir).unwrap().unwrap();
        assert_eq!(existing.endpoint_id(), generated.endpoint_id());
    }

    /// An unreadable key is an error, not a missing one: it must never be
    /// replaced by a fresh identity.
    #[test]
    fn corrupt_key_is_not_replaced() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = ConfigDir::new(Some(tmp.path().to_owned())).unwrap();
        fs::write(dir.machine_key(), "not a key").unwrap();

        assert!(MachineKey::existing(&dir).is_err());
        assert!(MachineKey::from_config(&dir).is_err());
        assert_eq!(fs::read_to_string(dir.machine_key()).unwrap(), "not a key");
    }
}
