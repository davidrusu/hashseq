//! Who is in a space, and when to say so.
//!
//! A UI announces its state every few seconds, to this hub alone. The hub puts it on the
//! network when it changed, and otherwise only as a heartbeat, which slows as the group grows
//! so that presence costs about the same in a large space as in a small one. Each state says
//! how long until the next (`every`, ms), so a receiver knows when to give up on it; a UI that
//! leaves says so (`gone`). A newcomer draws one early heartbeat from each member, spread out.
//!
//! No clocks or threads here: the worker calls `due`, and time comes in as an argument.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::Value as Json;

use crate::exchange::jitter;

/// A UI that has not announced to its hub for this long is gone. UIs announce every 3 s.
const LOCAL_TTL: Duration = Duration::from_secs(12);
/// How long a state without `every` counts.
const DEFAULT_TTL: Duration = Duration::from_secs(12);
const MAX_TTL: Duration = Duration::from_secs(300);
/// Presence is unauthenticated and keyed by a sender-chosen sid, so the table is bounded: at
/// most this many peers per space (unknown sids past it are dropped, known ones still refresh),
/// and packets no larger than this.
const MAX_PEERS: usize = 256;
pub(crate) const MAX_PACKET: usize = 4 * 1024;
/// How old (by the sender's clock) a presence state may arrive and still count. Delivery
/// stores may keep presence despite the ephemeral ask (Basecamp 0.4's delivery_module sends
/// everything stored) and replay it as history: a restart then showed ghosts of earlier
/// sessions, our own included. Generous for clock skew.
const STALE_MS: u64 = 30_000;

fn per_member(group: usize, ms: u64, min: u64, max: u64) -> Duration {
    Duration::from_millis((group as u64 * ms).clamp(min, max))
}

/// Between heartbeats: past ten members, one announcement every 2 s in the whole space.
fn beat(group: usize) -> Duration {
    per_member(group, 2_000, 20_000, 120_000)
}

/// Between two changes sent: carets move all the time.
fn change_gap(group: usize) -> Duration {
    per_member(group, 50, 1_000, 5_000)
}

/// The window a group spreads its answers to a newcomer over, and the least time between two
/// such answers of one member, however many arrive.
fn welcome(group: usize) -> Duration {
    per_member(group, 200, 2_000, 20_000)
}

struct Peer {
    state: String,
    seen: Instant,
    ttl: Duration,
}

/// A UI on this hub.
struct Mine {
    state: String,
    announced: Instant,
    /// What the network last heard, and when.
    sent: Option<(String, Instant)>,
    due: Instant,
}

/// One space's presence.
#[derive(Default)]
pub(crate) struct Room {
    peers: HashMap<String, Peer>,
    mine: HashMap<String, Mine>,
}

/// The `sid` of a presence state: a JSON object with a string `sid`.
fn sid_of(state: &Json) -> Option<&str> {
    state.as_object()?.get("sid")?.as_str()
}

/// `state` with the hub's own fields set: receivers judge staleness by `at` (the sender's
/// clock, unix ms) and lifetime by `every`.
fn stamp(state: &str, fields: &[(&str, Json)]) -> Option<Vec<u8>> {
    let mut v: Json = serde_json::from_str(state).ok()?;
    let o = v.as_object_mut()?;
    for (k, x) in fields {
        o.insert((*k).into(), x.clone());
    }
    serde_json::to_vec(&v).ok()
}

impl Room {
    /// The members known, this hub among them with or without a UI.
    pub(crate) fn group(&self) -> usize {
        self.peers.len() + self.mine.len().max(1)
    }

    /// The other members' states, each as announced.
    pub(crate) fn peers(&mut self, now: Instant) -> Vec<String> {
        self.peers.retain(|_, p| now < p.seen + p.ttl);
        self.peers.values().map(|p| p.state.clone()).collect()
    }

    /// A UI on this hub says where it is. Error: the state is not one.
    pub(crate) fn announce(&mut self, state: &str, now: Instant) -> Result<(), &'static str> {
        let v: Json = serde_json::from_str(state).unwrap_or(Json::Null);
        let sid = sid_of(&v).ok_or("a presence state is a JSON object with a string sid")?;
        if state.len() + 64 > MAX_PACKET {
            return Err("a presence state is at most 4 KiB");
        }
        let gap = change_gap(self.group());
        let m = self.mine.entry(sid.to_string()).or_insert_with(|| Mine {
            state: String::new(),
            announced: now,
            sent: None,
            due: now,
        });
        m.announced = now;
        if m.state != state {
            m.state = state.to_string();
            let soonest = m.sent.as_ref().map_or(now, |(_, at)| now.max(*at + gap));
            m.due = m.due.min(soonest);
        }
        Ok(())
    }

    /// The packets to send by `now`.
    pub(crate) fn due(&mut self, now: Instant, now_ms: u64) -> Vec<Vec<u8>> {
        let every = beat(self.group());
        let mut out = Vec::new();
        self.mine.retain(|_, m| {
            if now >= m.announced + LOCAL_TTL {
                out.extend(goodbye(m, now_ms));
                return false;
            }
            if m.due <= now {
                // Early by up to a fifth, so members that started together drift apart.
                let next = every - jitter(every / 5);
                out.extend(stamp(&m.state, &[("at", now_ms.into()), ("every", (every.as_millis() as u64).into())]));
                m.sent = Some((m.state.clone(), now));
                m.due = now + next;
            }
            true
        });
        out
    }

    /// Every UI here leaves: what to send.
    pub(crate) fn leave(&mut self, now_ms: u64) -> Vec<Vec<u8>> {
        self.mine.drain().filter_map(|(_, m)| goodbye(&m, now_ms)).collect()
    }

    /// The network came (back) up: say where the UIs here are.
    pub(crate) fn resync(&mut self, now: Instant) {
        self.mine.values_mut().for_each(|m| m.due = now);
    }

    /// A packet from the network. Whether it shows someone new.
    pub(crate) fn heard(&mut self, packet: &[u8], now: Instant, now_ms: u64) -> bool {
        if packet.len() > MAX_PACKET {
            return false;
        }
        let Ok(state) = std::str::from_utf8(packet) else { return false };
        let Ok(v) = serde_json::from_str::<Json>(state) else { return false };
        let Some(sid) = sid_of(&v) else { return false };
        let number = |k: &str| v.get(k).and_then(Json::as_u64);
        // Unstamped states count. Our own, echoed, do not.
        if number("at").is_some_and(|at| now_ms.saturating_sub(at) > STALE_MS) || self.mine.contains_key(sid) {
            return false;
        }
        if v.get("gone").is_some() {
            self.peers.remove(sid);
            return false;
        }
        self.peers.retain(|_, p| now < p.seen + p.ttl);
        if self.peers.len() >= MAX_PEERS && !self.peers.contains_key(sid) {
            return false;
        }
        // Two heartbeats and a half: one may be lost.
        let ttl = number("every").map_or(DEFAULT_TTL, |ms| Duration::from_millis(ms.min(120_000) * 5 / 2));
        let peer = Peer { state: state.to_string(), seen: now, ttl: ttl.clamp(DEFAULT_TTL, MAX_TTL) };
        let arrived = self.peers.insert(sid.to_string(), peer).is_none();
        if arrived {
            let window = welcome(self.group());
            for m in self.mine.values_mut() {
                let soonest = m.sent.as_ref().map_or(now, |(_, at)| now.max(*at + window));
                m.due = m.due.min(soonest + jitter(window));
            }
        }
        arrived
    }
}

/// A UI's last word, if the network ever heard from it.
fn goodbye(m: &Mine, now_ms: u64) -> Option<Vec<u8>> {
    let (state, _) = m.sent.as_ref()?;
    stamp(state, &[("at", now_ms.into()), ("gone", true.into())])
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_800_000_000_000;

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    /// `n` hubs with a UI each on one topic, for `total` seconds from a common start: the
    /// packets sent in each second. `state(i, s)`: what UI `i` announces at second `s`.
    fn run(n: usize, total: u64, state: impl Fn(usize, u64) -> String) -> (Vec<Room>, Vec<usize>) {
        let t0 = Instant::now();
        let mut rooms: Vec<Room> = (0..n).map(|_| Room::default()).collect();
        let mut sent = Vec::new();
        for s in 0..total {
            let now = t0 + secs(s);
            let mut air = Vec::new();
            for (i, r) in rooms.iter_mut().enumerate() {
                r.announce(&state(i, s), now).unwrap();
                air.extend(r.due(now, MS + s * 1000));
            }
            sent.push(air.len());
            for r in &mut rooms {
                for p in &air {
                    r.heard(p, now, MS + s * 1000);
                }
            }
        }
        for r in &mut rooms {
            r.peers(t0 + secs(total));
        }
        (rooms, sent)
    }

    fn at(i: usize, caret: u64) -> String {
        format!(r#"{{"sid":"s{i}","caret":{caret}}}"#)
    }

    #[test]
    fn a_quiet_group_costs_the_same_at_any_size_and_everyone_stays_visible() {
        for (n, per_minute) in [(2, 10), (7, 30), (21, 45), (100, 75)] {
            let (rooms, sent) = run(n, 600, |i, _| at(i, 0));
            assert!(rooms.iter().all(|r| r.peers.len() == n - 1), "{n}: someone faded");
            let settled: usize = sent[300..].iter().sum();
            assert!(settled / 5 <= per_minute, "{n}: {} a minute", settled / 5);
        }
    }

    #[test]
    fn a_moving_caret_is_sent_at_most_once_a_second_and_at_once_after_a_pause() {
        let (_, sent) = run(2, 60, |i, s| at(i, if i == 0 { s } else { 0 }));
        assert!(sent[10..].iter().all(|k| *k <= 2));
        assert!(sent.iter().sum::<usize>() >= 59);

        let t0 = Instant::now();
        let mut r = Room::default();
        r.announce(&at(0, 1), t0).unwrap();
        assert_eq!(r.due(t0, MS).len(), 1);
        r.announce(&at(0, 1), t0 + secs(3)).unwrap();
        assert!(r.due(t0 + secs(3), MS).is_empty(), "nothing changed");
        r.announce(&at(0, 2), t0 + secs(5)).unwrap();
        assert_eq!(r.due(t0 + secs(5), MS).len(), 1);
    }

    #[test]
    fn a_newcomer_sees_everyone_soon() {
        let n = 8;
        let (mut rooms, _) = run(n, 120, |i, _| at(i, 0));
        let t = Instant::now() + secs(120);
        let mut new = Room::default();
        new.announce(&at(99, 0), t).unwrap();
        let hi = new.due(t, MS).remove(0);
        for r in &mut rooms {
            assert!(r.heard(&hi, t, MS));
            r.mine.values_mut().for_each(|m| m.announced = t);
            for p in r.due(t + secs(5), MS) {
                new.heard(&p, t + secs(5), MS);
            }
        }
        assert_eq!(new.peers(t + secs(5)).len(), n);
    }

    #[test]
    fn leaving_and_falling_silent() {
        let t = Instant::now();
        let (mut a, mut b) = (Room::default(), Room::default());
        a.announce(&at(0, 0), t).unwrap();
        let hi = a.due(t, MS).remove(0);
        assert!(b.heard(&hi, t, MS));
        assert!(!b.heard(&hi, t, MS), "known");
        assert_eq!(b.group(), 2);
        for bye in a.leave(MS) {
            b.heard(&bye, t, MS);
        }
        assert!(b.peers(t).is_empty(), "said goodbye");
        b.heard(&hi, t, MS);
        assert_eq!(b.peers(t + secs(45)).len(), 1, "one heartbeat lost");
        assert!(b.peers(t + secs(51)).is_empty(), "gone without a word");
        // A UI that stops announcing to its hub is gone too.
        a.announce(&at(0, 0), t).unwrap();
        a.due(t, MS);
        let bye = a.due(t + secs(12), MS);
        assert!(bye.len() == 1 && std::str::from_utf8(&bye[0]).unwrap().contains("gone"));
    }

    #[test]
    fn what_is_refused() {
        let t = Instant::now();
        let mut r = Room::default();
        assert!(r.announce("not json", t).is_err());
        assert!(r.announce(r#"{"caret":3}"#, t).is_err());
        assert!(!r.heard(b"not json", t, MS));
        let packet = |at: u64| format!(r#"{{"sid":"p","at":{at}}}"#).into_bytes();
        assert!(!r.heard(&packet(MS), t, MS + STALE_MS + 1), "a replay from history");
        assert!(r.heard(&packet(MS + 5_000), t, MS), "a sender clock ahead of ours");
        assert!(r.heard(br#"{"sid":"old-hub"}"#, t, MS), "unstamped counts");
        r.announce(&at(0, 0), t).unwrap();
        let own = r.due(t, MS).remove(0);
        assert!(!r.heard(&own, t, MS));
        assert_eq!(r.peers(t).len(), 2, "our own echo is nobody new");
    }
}
