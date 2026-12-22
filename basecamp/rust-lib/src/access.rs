//! Who may edit a space, and the signature that shows it.
//!
//! A space with an editor list takes ops and artifacts from the network only inside a *sealed*
//! frame: `0xC5 ‖ version ‖ key:32 ‖ signature ‖ frame`, signed with SLH-DSA-SHA2-128f
//! (FIPS 205) by a key on the list. The signature covers the space's name and the frame, so a
//! frame cannot be replayed into another space.
//!
//! It is the sender's signature, not the author's. An editor vouches for everything it passes on,
//! which leaves removal simple: what an editor took in before someone was removed keeps
//! travelling under that editor's own key, and nothing the removed key sends after it counts,
//! whatever date it claims. The price is that a replica that may not edit cannot answer others.
//!
//! Hellos and asks need no seal: anyone may read.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

use fips205::slh_dsa_sha2_128f as slh;
use fips205::traits::{SerDes, Signer, Verifier};
use serde_json::{Value as Json, json};

use crate::error::{HubError, HubResult};

pub(crate) type Key = [u8; slh::PK_LEN];

pub(crate) const SEALED_TAG: u8 = 0xC5;
const VERSION: u8 = 1;
const HEAD: usize = 2 + slh::PK_LEN;
/// What a seal adds to a frame.
pub(crate) const SEAL: usize = HEAD + slh::SIG_LEN;

/// The signature's context string: these keys sign nothing else under it.
const CONTEXT: &[u8] = b"nool/frame/1";

/// This hub's key pair.
pub(crate) struct Identity {
    secret: slh::PrivateKey,
    pub key: Key,
}

impl Identity {
    fn new(secret: slh::PrivateKey) -> Self {
        let key = secret.get_public_key().into_bytes();
        Identity { secret, key }
    }

    pub(crate) fn fresh() -> std::io::Result<Self> {
        slh::try_keygen().map(|(_, secret)| Self::new(secret)).map_err(std::io::Error::other)
    }

    /// The key kept in `dir`, or a new one put there. A file that is there and cannot be read is
    /// an error: a new key beside it would shut its owner out of their spaces.
    pub(crate) fn load_or_create(dir: &Path) -> std::io::Result<Self> {
        let path = dir.join("identity.key");
        match std::fs::read(&path) {
            Ok(bytes) => {
                let bad = |why: &str| std::io::Error::other(format!("{}: {why}", path.display()));
                let bytes: [u8; slh::SK_LEN] = bytes.try_into().map_err(|_| bad("not a key"))?;
                slh::PrivateKey::try_from_bytes(bytes).map(Self::new).map_err(bad)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let me = Self::fresh()?;
                write_whole(&path, &me.secret.clone().into_bytes(), true)?;
                Ok(me)
            }
            Err(e) => Err(e),
        }
    }

    pub(crate) fn seal(&self, space: &str, frame: &[u8]) -> HubResult<Vec<u8>> {
        let signature = self
            .secret
            .try_sign(&signed(space, frame), CONTEXT, true)
            .map_err(|e| HubError::failed(format!("signing a frame: {e}")))?;
        let mut sealed = Vec::with_capacity(SEAL + frame.len());
        sealed.extend([SEALED_TAG, VERSION]);
        sealed.extend(self.key);
        sealed.extend(signature);
        sealed.extend(frame);
        Ok(sealed)
    }
}

fn signed(space: &str, frame: &[u8]) -> Vec<u8> {
    let mut m = Vec::with_capacity(1 + space.len() + frame.len());
    m.push(space.len() as u8); // at most 64 (contract)
    m.extend(space.as_bytes());
    m.extend(frame);
    m
}

/// Who may edit a space.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Access {
    /// None: anyone.
    editors: Option<BTreeSet<Key>>,
    /// Whether this hub's key is among them.
    mine: bool,
}

impl Access {
    pub(crate) fn open() -> Self {
        Access { editors: None, mine: true }
    }

    pub(crate) fn new(editors: Option<BTreeSet<Key>>, me: &Key) -> Self {
        let mine = editors.as_ref().is_none_or(|e| e.contains(me));
        Access { editors, mine }
    }

    pub(crate) fn editors(&self) -> Option<&BTreeSet<Key>> {
        self.editors.as_ref()
    }

    pub(crate) fn guarded(&self) -> bool {
        self.editors.is_some()
    }

    pub(crate) fn may_edit(&self) -> bool {
        self.mine
    }

    /// Whether a frame from `sender` (None: it is not sealed) may change the space.
    pub(crate) fn takes_from(&self, sender: Option<&Key>) -> bool {
        match (&self.editors, sender) {
            (None, _) => true,
            (Some(editors), Some(key)) => editors.contains(key),
            (Some(_), None) => false,
        }
    }

    /// Takes a frame off the network apart: what it carries, and the key that sealed it. The
    /// signature is only checked (0.4 ms) when the key could matter; a stranger's comes back as
    /// None, like no seal at all. None for a frame that is damaged or forged.
    pub(crate) fn unseal<'a>(&self, space: &str, payload: &'a [u8]) -> Option<(&'a [u8], Option<Key>)> {
        if payload.first() != Some(&SEALED_TAG) {
            return Some((payload, None));
        }
        if payload.len() <= SEAL || payload[1] != VERSION {
            return None;
        }
        let key: Key = payload[2..HEAD].try_into().ok()?;
        let frame = &payload[SEAL..];
        if !self.guarded() || !self.takes_from(Some(&key)) {
            return Some((frame, None));
        }
        let signature = payload[HEAD..SEAL].try_into().ok()?;
        let public = slh::PublicKey::try_from_bytes(key).ok()?;
        public.verify(&signed(space, frame), signature, CONTEXT).then_some((frame, Some(key)))
    }

    /// A space's list from its file. One that is there and does not read is an error: taking it
    /// for none would open the space.
    pub(crate) fn load(dir: &Path, space: &str, me: &Key) -> HubResult<Self> {
        let path = list_path(dir, space);
        let bad = |why: &str| HubError::failed(format!("the editor list {}: {why}", path.display()));
        let text = match std::fs::read(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::open()),
            Err(e) => return Err(bad(&e.to_string())),
        };
        let list: Json = serde_json::from_slice(&text).map_err(|e| bad(&e.to_string()))?;
        let editors = list["editors"].as_array().ok_or_else(|| bad("no `editors`"))?;
        let key = |v: &Json| {
            let mut k: Key = [0; slh::PK_LEN];
            hex::decode_to_slice(v.as_str()?, &mut k).ok().map(|()| k)
        };
        let editors = editors.iter().map(key).collect::<Option<_>>().ok_or_else(|| bad("a key that is not one"))?;
        Ok(Self::new(Some(editors), me))
    }

    pub(crate) fn save(&self, dir: &Path, space: &str) -> std::io::Result<()> {
        let path = list_path(dir, space);
        match &self.editors {
            Some(editors) => {
                let keys: Vec<String> = editors.iter().map(hex::encode).collect();
                write_whole(&path, json!({ "editors": keys }).to_string().as_bytes(), false)
            }
            None => match std::fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
                _ => Ok(()),
            },
        }
    }
}

fn list_path(dir: &Path, space: &str) -> PathBuf {
    dir.join(format!("{space}.access"))
}

/// Writes a file whole or not at all.
fn write_whole(path: &Path, bytes: &[u8], private: bool) -> std::io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    // A leftover would keep its own permissions.
    let _ = std::fs::remove_file(&tmp);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    if private {
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    }
    #[cfg(not(unix))]
    let _ = private;
    let mut file = options.open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;
