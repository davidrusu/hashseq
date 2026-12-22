//! A space's editor list on the chain, through the library beside this one (`../chain`).
//!
//! The hub decides nothing by what the chain says at the moment: it keeps the list as the chain
//! last had it, and the changes made here the chain has not shown yet (`access::Anchor`), and
//! what is in force is the one with the other on top. A thread compares them every second and
//! asks the library for what is still missing. Each change says how the list should be, so one
//! asked for twice, or by two admins, does no harm.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::{Value as Json, json};

use crate::access::{Anchor, Change, Key, Member, Members, Role};
use crate::error::{HubError, HubResult};
use crate::hub::Shared;

type Call = Box<dyn Fn(&Json) -> HubResult<Json> + Send>;

/// A running chain library.
pub(crate) struct Link {
    call: Call,
    /// What this hub writes to channels with.
    pub me: Key,
}

pub(crate) enum Cmd {
    Use(Link),
    /// Something changed: no need to wait for the second to pass.
    Look,
    Stop,
}

/// How far the chain has come, for `Anchor::saw`.
#[derive(Debug, PartialEq)]
pub(crate) struct Seen {
    pub channel: Key,
    pub claimed: bool,
    pub listed: Option<Members>,
    pub settled: bool,
    /// How many of the pending changes are done with, from the oldest.
    pub done: usize,
    pub problem: Option<String>,
    pub refused: Option<String>,
}

/// How often one change is asked for before it is given up: the chain takes it and something
/// undoes it, each time.
const TRIES: u8 = 5;

impl Link {
    pub(crate) fn new(call: Call) -> HubResult<Self> {
        let me = call(&json!({ "op": "me" }))?;
        let me = key(&me["chain"]).ok_or_else(|| HubError::failed("the chain library has no key"))?;
        Ok(Link { call, me })
    }

    pub(crate) fn start(library: &str, node: &str, funds: Option<Key>, dir: &std::path::Path, seed: &Key) -> HubResult<Self> {
        let config = json!({ "node": node, "dir": dir, "seed": hex::encode(seed), "funds": funds.map(hex::encode) });
        let service = chain_link::Service::start(library, &config.to_string()).map_err(HubError::failed)?;
        Self::new(Box::new(move |q| {
            let answer = service.call(&q.to_string()).map_err(HubError::failed)?;
            let answer: Json = serde_json::from_str(&answer).map_err(|e| HubError::failed(format!("the chain library: {e}")))?;
            match answer["error"].as_str() {
                Some(e) => Err(HubError::failed(e)),
                None => Ok(answer),
            }
        }))
    }

    fn leave(&self, space: &str) {
        let _ = (self.call)(&json!({ "op": "leave", "space": space }));
    }

    /// Compares and asks for the next thing. `tries` counts for the oldest pending change.
    pub(crate) fn step(&self, space: &str, a: &Anchor, me: &Key, tries: &mut u8) -> HubResult<Seen> {
        let ask = |mut q: Json| {
            q["space"] = space.into();
            (self.call)(&q)
        };
        let s = ask(json!({ "op": "state" }))?;
        let mut seen = Seen {
            channel: a.channel,
            claimed: a.claimed,
            listed: None,
            settled: a.settled,
            done: 0,
            problem: None,
            refused: None,
        };
        let claim = || {
            let first = a.pending.iter().find_map(|c| match c {
                Change::Put(k, m) if k == me => Some(wire(k, m)),
                _ => None,
            });
            ask(json!({ "op": "claim", "channel": hex::encode(a.channel), "member": first }))
        };
        if key(&s["channel"]) != Some(a.channel) {
            if a.claimed {
                ask(json!({ "op": "follow", "channel": hex::encode(a.channel) }))?;
            } else {
                claim()?;
            }
            return Ok(seen);
        }
        seen.problem = s["problem"].as_str().map(String::from);
        let refused = s["refused"].as_str().map(String::from);
        let waiting = s["waiting"].as_u64() != Some(0);
        if !a.claimed {
            if waiting {
                return Ok(seen);
            }
            if s["taken"] == true {
                // No one has been told of this one (`settled`): another will do.
                getrandom::getrandom(&mut seen.channel).map_err(|e| HubError::failed(e.to_string()))?;
                return Ok(seen);
            }
            if refused.is_some() {
                seen.problem = refused;
                claim()?;
                return Ok(seen);
            }
            seen.claimed = true;
        }
        let Some((listed, admins)) = view(&s["view"]) else { return Ok(seen) };
        seen.settled = s["view"]["settled"] == true;
        while let Some(change) = a.pending.get(seen.done) {
            let there = match change {
                Change::Put(k, m) => listed.get(k) == Some(m),
                Change::Remove(k) => !listed.contains_key(k),
            };
            if !there {
                break;
            }
            seen.done += 1;
            *tries = 0;
        }
        if let Some(change) = a.pending.get(seen.done).filter(|_| !waiting) {
            if *tries > 0 && refused.is_some() || *tries >= TRIES {
                seen.done += 1;
                *tries = 0;
                seen.refused = refused.or_else(|| Some("another admin keeps changing it back".into()));
            } else {
                *tries += 1;
                ask(next(change, &listed, admins))?;
            }
        }
        seen.listed = Some(listed);
        Ok(seen)
    }
}

/// What to ask for so that `change` holds. A row and who is admin are separate on the chain:
/// someone's row comes before they are made admin, and goes after they are not.
fn next(change: &Change, listed: &Members, mut admins: Vec<Key>) -> Json {
    let set = |admins: Vec<Key>| json!({ "op": "admins", "admins": admins.iter().map(hex::encode).collect::<Vec<_>>() });
    match change {
        Change::Put(k, m) => {
            let there = listed.get(k).is_some_and(|l| (&l.name, l.chain) == (&m.name, m.chain));
            if !there {
                return json!({ "op": "put", "member": wire(k, m) });
            }
            let theirs = m.chain.unwrap_or_default();
            admins.retain(|a| *a != theirs);
            if m.role == Role::Admin {
                admins.push(theirs);
            }
            set(admins)
        }
        Change::Remove(k) => {
            let theirs = listed.get(k).and_then(|m| m.chain).unwrap_or_default();
            if admins.contains(&theirs) {
                admins.retain(|a| *a != theirs);
                return set(admins);
            }
            json!({ "op": "remove", "key": hex::encode(k) })
        }
    }
}

fn wire(k: &Key, m: &Member) -> Json {
    json!({ "key": hex::encode(k), "chain": m.chain.map(hex::encode), "name": m.name })
}

/// The list and the keys that may change it. None when nothing of the channel is read yet.
fn view(v: &Json) -> Option<(Members, Vec<Key>)> {
    let admins = v["admins"].as_array()?.iter().map(key).collect::<Option<Vec<_>>>()?;
    let member = |m: &Json| {
        let chain = key(&m["chain"])?;
        let role = if admins.contains(&chain) { Role::Admin } else { Role::Editor };
        Some((key(&m["key"])?, Member { name: m["name"].as_str()?.into(), role, chain: Some(chain) }))
    };
    let members = v["members"].as_array()?.iter().map(member).collect::<Option<_>>()?;
    Some((members, admins))
}

fn key(v: &Json) -> Option<Key> {
    let mut k = [0; 32];
    hex::decode_to_slice(v.as_str()?, &mut k).ok()?;
    Some(k)
}

pub(crate) fn queue() -> (Sender<Cmd>, Receiver<Cmd>) {
    channel()
}

pub(crate) fn spawn(shared: Arc<Shared>, todo: Receiver<Cmd>) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new().name("nool-chain".into()).spawn(move || run(&shared, &todo))
}

fn run(shared: &Shared, todo: &Receiver<Cmd>) {
    let mut link: Option<Link> = None;
    let mut tries: HashMap<String, u8> = HashMap::new();
    let mut followed: HashSet<String> = HashSet::new();
    loop {
        // Asleep until there is a chain to look at.
        let cmd = match &link {
            Some(_) => todo.recv_timeout(Duration::from_secs(1)),
            None => todo.recv().map_err(|_| RecvTimeoutError::Disconnected),
        };
        match cmd {
            Ok(Cmd::Use(l)) => {
                link = Some(l);
                followed.clear();
            }
            Ok(Cmd::Look) | Err(RecvTimeoutError::Timeout) => (),
            Ok(Cmd::Stop) | Err(RecvTimeoutError::Disconnected) => return,
        }
        let Some(link) = &link else { continue };
        let anchored = shared.anchored();
        followed.retain(|space| {
            let stays = anchored.iter().any(|(s, _)| s == space);
            if !stays {
                link.leave(space);
                tries.remove(space);
            }
            stays
        });
        for (space, anchor) in anchored {
            match link.step(&space, &anchor, shared.my_key(), tries.entry(space.clone()).or_default()) {
                Ok(seen) => shared.saw(&space, &anchor.channel, seen),
                Err(e) => eprintln!("nool_module: the chain, for {space:?}: {e:?}"),
            }
            followed.insert(space);
        }
    }
}

#[cfg(test)]
#[path = "chain_tests.rs"]
mod tests;
