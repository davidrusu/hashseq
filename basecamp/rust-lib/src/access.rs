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

use std::collections::BTreeMap;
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

/// Both edit; an admin also changes the list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Role {
    Admin,
    Editor,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Member {
    /// What an admin calls the key.
    pub name: String,
    pub role: Role,
}

pub(crate) type Members = BTreeMap<Key, Member>;

/// Who may edit a space.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Access {
    /// None: anyone.
    members: Option<Members>,
    /// Whether this hub's key is among them.
    mine: bool,
}

impl Access {
    pub(crate) fn open() -> Self {
        Access { members: None, mine: true }
    }

    pub(crate) fn new(members: Option<Members>, me: &Key) -> Self {
        let mine = members.as_ref().is_none_or(|m| m.contains_key(me));
        Access { members, mine }
    }

    pub(crate) fn members(&self) -> Option<&Members> {
        self.members.as_ref()
    }

    pub(crate) fn guarded(&self) -> bool {
        self.members.is_some()
    }

    pub(crate) fn role(&self, key: &Key) -> Option<Role> {
        Some(self.members.as_ref()?.get(key)?.role)
    }

    /// The list after `me` changes it: only an admin does, and never to one without any.
    pub(crate) fn changed(&self, me: &Key, change: impl FnOnce(&mut Members)) -> HubResult<Self> {
        if self.role(me) != Some(Role::Admin) {
            return Err(HubError::not_admin());
        }
        let mut members = self.members.clone().unwrap_or_default();
        change(&mut members);
        if !members.values().any(|m| m.role == Role::Admin) {
            return Err(HubError::invalid("a space needs an admin: make someone else one first"));
        }
        Ok(Self::new(Some(members), me))
    }

    /// An open space with a list of its own from here on, `me` its first admin; or one opened
    /// to anyone.
    pub(crate) fn guard(&self, me: &Key, guarded: bool, name: &str) -> HubResult<Self> {
        match (self.guarded(), guarded) {
            (false, true) => {
                let member = Member { name: name.into(), role: Role::Admin };
                Ok(Self::new(Some(Members::from([(*me, member)])), me))
            }
            (true, false) => self.changed(me, |_| ()).map(|_| Self::open()),
            _ => Ok(self.clone()),
        }
    }

    pub(crate) fn may_edit(&self) -> bool {
        self.mine
    }

    /// Whether a frame from `sender` (None: it is not sealed) may change the space.
    pub(crate) fn takes_from(&self, sender: Option<&Key>) -> bool {
        match (&self.members, sender) {
            (None, _) => true,
            (Some(members), Some(key)) => members.contains_key(key),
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
        let members = list["members"].as_array().ok_or_else(|| bad("no `members`"))?;
        let member = |v: &Json| {
            let mut k: Key = [0; slh::PK_LEN];
            hex::decode_to_slice(v["key"].as_str()?, &mut k).ok()?;
            let role = match v["role"].as_str()? {
                "admin" => Role::Admin,
                "editor" => Role::Editor,
                _ => return None,
            };
            Some((k, Member { name: v["name"].as_str()?.into(), role }))
        };
        let members = members.iter().map(member).collect::<Option<_>>().ok_or_else(|| bad("a member that is not one"))?;
        Ok(Self::new(Some(members), me))
    }

    pub(crate) fn save(&self, dir: &Path, space: &str) -> std::io::Result<()> {
        let path = list_path(dir, space);
        match &self.members {
            Some(members) => {
                let role = |r| if r == Role::Admin { "admin" } else { "editor" };
                let members: Vec<Json> = members
                    .iter()
                    .map(|(k, m)| json!({ "key": hex::encode(k), "name": m.name, "role": role(m.role) }))
                    .collect();
                write_whole(&path, json!({ "members": members }).to_string().as_bytes(), false)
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
