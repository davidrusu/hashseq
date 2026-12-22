//! Asking to edit a space one may only read.
//!
//! A request is a sealed frame (access.rs) of someone not on the list: `0xC6 ‖ asked ms:8 ‖
//! chain key:32 ‖ name`. The seal shows that the key is the asker's; the name is only what they
//! call themselves. Admins alone take note of one, and an answer holds until the same key asks
//! anew: the same request, come again, is known by when it was made.
//!
//! No admin need be there: delivery keeps messages, and gives an admin's node those it missed on
//! the topics it had. That leaves out an admin who had left the space (a topic taken anew gets no
//! history), one away for longer than the network keeps things, and a send that failed. So it is
//! said again when Nool starts and when someone arrives, until its sender may edit.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};

use crate::access::{Access, Key, Role, SEAL, SEALED_TAG, write_whole};

const REQUEST_TAG: u8 = 0xC6;
const HEAD: usize = 1 + 8 + 32;
pub(crate) const NAME_MAX: usize = 64;

/// How soon at the earliest one is said again.
const GAP: Duration = Duration::from_secs(120);
/// One nobody has answered by then is said no more, nor heard.
const FOR_MS: u64 = 30 * 24 * 3600 * 1000;
/// Keys are free: past these, new requests are dropped, and old answers forgotten.
const MAX_HELD: usize = 100;
const MAX_ANSWERED: usize = 1000;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Request {
    pub name: String,
    pub chain: Key,
    pub asked_ms: u64,
}

/// This hub's own.
struct Mine {
    request: Request,
    sent: Option<Instant>,
    /// Someone came who may be an admin.
    again: bool,
}

#[derive(Default)]
pub(crate) struct Requests {
    mine: Option<Mine>,
    /// Waiting for an answer from this hub's user.
    held: BTreeMap<Key, Request>,
    /// When the last request answered here was made, by key.
    answered: BTreeMap<Key, u64>,
}

/// Whether a frame off the network may be one, before its seal is looked at.
pub(crate) fn is_one(payload: &[u8]) -> bool {
    payload.first() == Some(&SEALED_TAG) && payload.get(SEAL) == Some(&REQUEST_TAG)
}

/// A request as a frame, still to be sealed.
fn encode(r: &Request) -> Vec<u8> {
    let mut f = Vec::with_capacity(HEAD + r.name.len());
    f.push(REQUEST_TAG);
    f.extend(r.asked_ms.to_le_bytes());
    f.extend(r.chain);
    f.extend(r.name.as_bytes());
    f
}

fn decode(frame: &[u8], now_ms: u64) -> Option<Request> {
    if frame.len() < HEAD || frame.len() > HEAD + NAME_MAX || frame[0] != REQUEST_TAG {
        return None;
    }
    let asked_ms = u64::from_le_bytes(frame[1..9].try_into().ok()?);
    if now_ms.saturating_sub(asked_ms) > FOR_MS {
        return None;
    }
    let name = std::str::from_utf8(&frame[HEAD..]).ok()?;
    Some(Request { name: tidy(name), chain: frame[9..HEAD].try_into().ok()?, asked_ms })
}

/// A name fit for a list: one line.
fn tidy(name: &str) -> String {
    name.split(|c: char| c.is_control() || c.is_whitespace()).filter(|w| !w.is_empty()).collect::<Vec<_>>().join(" ")
}

impl Requests {
    /// Asks, or asks anew. The caller has seen that there is something to ask for.
    pub(crate) fn ask(&mut self, name: &str, chain: Key, now_ms: u64) {
        let request = Request { name: tidy(name), chain, asked_ms: now_ms };
        self.mine = Some(Mine { request, sent: None, again: false });
    }

    /// When this hub's user asked.
    pub(crate) fn asked_ms(&self) -> Option<u64> {
        Some(self.mine.as_ref()?.request.asked_ms)
    }

    pub(crate) fn someone_came(&mut self) {
        if let Some(m) = &mut self.mine {
            m.again = true;
        }
    }

    /// The frame to seal and send by `now`.
    pub(crate) fn due(&mut self, now: Instant, now_ms: u64) -> Option<Vec<u8>> {
        let m = self.mine.as_mut()?;
        if now_ms.saturating_sub(m.request.asked_ms) > FOR_MS {
            return None;
        }
        if m.sent.is_some_and(|t| !m.again || now < t + GAP) {
            return None;
        }
        (m.sent, m.again) = (Some(now), false);
        Some(encode(&m.request))
    }

    /// Takes note of what `from` asks in `frame`. False: nothing new.
    pub(crate) fn hear(&mut self, access: &Access, me: &Key, from: Key, frame: &[u8], now_ms: u64) -> bool {
        let Some(r) = decode(frame, now_ms) else { return false };
        if access.role(me) != Some(Role::Admin) || access.role(&from).is_some() {
            return false;
        }
        if self.answered.get(&from).is_some_and(|t| r.asked_ms <= *t) {
            return false;
        }
        match self.held.get(&from) {
            Some(old) if r.asked_ms <= old.asked_ms => return false,
            None if self.held.len() >= MAX_HELD => return false,
            _ => {}
        }
        self.held.insert(from, r);
        true
    }

    /// Those waiting, first come first.
    pub(crate) fn waiting(&self) -> Vec<(&Key, &Request)> {
        let mut all: Vec<_> = self.held.iter().collect();
        all.sort_by_key(|(k, r)| (r.asked_ms, **k));
        all
    }

    pub(crate) fn count(&self) -> usize {
        self.held.len()
    }

    /// Answered, one way or the other. False: there was none.
    pub(crate) fn dismiss(&mut self, key: &Key) -> bool {
        let Some(r) = self.held.remove(key) else { return false };
        self.answered.insert(*key, r.asked_ms);
        while self.answered.len() > MAX_ANSWERED {
            let oldest = self.answered.iter().min_by_key(|(_, t)| **t).map(|(k, _)| *k);
            oldest.map(|k| self.answered.remove(&k));
        }
        true
    }

    /// The list is `access` now: what that answers. Whether anything changed.
    pub(crate) fn settle(&mut self, access: &Access, me: &Key) -> bool {
        let mut changed = access.may_edit() && self.mine.take().is_some();
        // Only an admin has anything to answer.
        if access.role(me) != Some(Role::Admin) {
            changed |= !self.held.is_empty();
            self.held.clear();
            return changed;
        }
        let listed: Vec<Key> = self.held.keys().filter(|k| access.role(k).is_some()).copied().collect();
        for k in listed {
            changed |= self.dismiss(&k);
        }
        changed
    }

    /// From the space's file. Nothing here is worth failing a join over: one that does not read
    /// is no requests, and who still wants to edit says so again.
    pub(crate) fn load(dir: &Path, space: &str) -> Self {
        let read = || {
            let file: Json = serde_json::from_slice(&std::fs::read(path(dir, space)).ok()?).ok()?;
            let key = |v: &Json| {
                let mut k: Key = [0; 32];
                hex::decode_to_slice(v.as_str()?, &mut k).ok()?;
                Some(k)
            };
            let request = |v: &Json| {
                Some(Request {
                    name: v["name"].as_str()?.into(),
                    chain: key(&v["chain"])?,
                    asked_ms: v["asked"].as_u64()?,
                })
            };
            Some(Requests {
                mine: request(&file["mine"]).map(|request| Mine { request, sent: None, again: false }),
                held: file["held"].as_array()?.iter().map(|v| Some((key(&v["key"])?, request(v)?))).collect::<Option<_>>()?,
                answered: file["answered"].as_array()?.iter().map(|v| Some((key(&v["key"])?, v["asked"].as_u64()?))).collect::<Option<_>>()?,
            })
        };
        read().unwrap_or_default()
    }

    pub(crate) fn save(&self, dir: &Path, space: &str) -> std::io::Result<()> {
        let request = |r: &Request| json!({ "name": r.name, "chain": hex::encode(r.chain), "asked": r.asked_ms });
        let file = json!({
            "mine": self.mine.as_ref().map(|m| request(&m.request)),
            "held": self.held.iter().map(|(k, r)| {
                let mut v = request(r);
                v["key"] = hex::encode(k).into();
                v
            }).collect::<Vec<_>>(),
            "answered": self.answered.iter().map(|(k, t)| json!({ "key": hex::encode(k), "asked": t })).collect::<Vec<_>>(),
        });
        write_whole(&path(dir, space), file.to_string().as_bytes(), false)
    }
}

fn path(dir: &Path, space: &str) -> PathBuf {
    dir.join(format!("{space}.requests"))
}

#[cfg(test)]
#[path = "requests_tests.rs"]
mod tests;
