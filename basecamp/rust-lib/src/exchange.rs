//! Who answers whom. Every frame on a space's topic reaches every member, so an answer sent by
//! each peer that holds it costs the whole group one copy per peer. Here one peer answers:
//!
//! 1. A replica says *hello* with its digest (`sync::digest_frame`).
//! 2. Each peer that differs waits a random moment, longer in a larger group, and then
//!    *offers*, unless it hears a peer that holds the same offer first.
//! 3. The replica takes the first offer and *asks* that peer alone, with its own frontier for
//!    the ranges that differ. The ops come back as plain 0xDF and 0xAF frames, which
//!    everyone hears and anyone can use. A peer that may itself lack something asks back, once.
//! 4. When the last of its answer has gone out, the peer says it is *done*, with its digest. The
//!    replica compares, and says hello again if they still differ. It then *wants* the pictures
//!    and names its ops refer to that it lacks. A peer that goes silent is given up on the same
//!    way.
//!
//! A hello is also a check that the group agrees: a replica about to say one that hears its own
//! digest from another has had its answer, and stays quiet. So the regular check costs a group
//! about one frame however large it is.
//!
//! In a space with an editor list (access.rs) only editors' ops are taken, so only they offer and
//! answer, and only their offers and their word that all is said count; anyone may ask. `vouched`
//! says a frame came from one; in an open space all do.
//!
//! The frames: `0xC4 ‖ kind ‖ from:8 ‖ to:8 ‖ unix ms:8 ‖ body`. The stamp lets a hello that the
//! network replays from its history be told from a live one.
//!
//! No clocks or threads here: the worker calls `sync_tick`, and time comes in as an argument.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use hashseq::Id;

use crate::index::Index;
use crate::space::SpaceState;
use crate::sync::{self, Range};

pub(crate) const CONTROL_TAG: u8 = 0xC4;
const HEADER: usize = 1 + 1 + 8 + 8 + 8;

const HELLO: u8 = 0;
const OFFER: u8 = 1;
const ASK: u8 = 2;
/// An ask in answer to an ask. It draws ops and no further ask: both frontiers are known.
const ASK_BACK: u8 = 3;
const DONE: u8 = 4;
/// A list of artifacts the sender lacks: a digest only compares ops.
const WANT: u8 = 5;
/// A hello from a replica whose ops agree and that lacks artifacts they name: only an
/// exchange gets it a want, so peers offer as if its digest differed.
const HELLO_WANTING: u8 = 6;

/// A control frame older than this is a replay from history. Delivery itself refuses a message
/// more than 20 s off its clock, so a live one is never this old.
const STALE_MS: u64 = 60_000;
/// How long inbound frames must pause before the state here is worth comparing: until then,
/// what is missing may only be on its way.
const QUIET: Duration = Duration::from_millis(1500);
/// In a space being edited the pause may never come: compare after this long regardless.
const QUIET_MAX: Duration = Duration::from_secs(10);
/// A peer that was asked and sends nothing for this long is gone. Delivery drains its queue in
/// bursts some 5 s apart, so a shorter pause is normal.
const SILENT: Duration = Duration::from_secs(15);
/// How long after the last ask a peer waits to say done: they come several to an exchange.
const ASKS_GAP: Duration = Duration::from_secs(1);
/// The longest wait for an answer's end, when others' edits keep the topic from falling silent.
const ANSWER_MAX: Duration = Duration::from_secs(180);
/// Anti-entropy backstop, for a lost push that left no gap. Up to `ROUND_JITTER` more, so one
/// member's hello comes first and speaks for the rest.
const ROUND: Duration = Duration::from_secs(300);
const ROUND_JITTER: Duration = Duration::from_secs(60);
/// The least time between two hellos, doubled for each exchange in a row that ended unequal.
const HELLO_GAP: Duration = Duration::from_secs(3);
/// After this many of those, wait for the next round.
const MAX_TRIES: u32 = 4;
/// A newcomer says its own hello; a member says one on its arrival only if nobody has by then.
const ARRIVAL_GRACE: Duration = Duration::from_secs(5);
/// Offers heard for one hello before the rest are dropped: in a space being edited, digests
/// differ by what is in flight, so equal digests alone would not stop them.
const ENOUGH_OFFERS: usize = 3;

/// The time for a hello to reach a peer and its offer to come back.
const OFFER_TRIP: Duration = Duration::from_secs(3);

/// A hello said to catch up that draws no offer is said again after this, and once more after
/// three times as long: the one offer may have been lost. Past `SILENT`, so that a peer whose
/// offer was lost makes another.
const UNANSWERED: Duration = Duration::from_secs(16);
const UNANSWERED_TRIES: u32 = 2;
/// An offer later than this after a hello answers nothing said here.
const OFFER_LATE: Duration = Duration::from_secs(60);

/// How long an artifact a peer did not hold goes unwanted: the first time, how much longer each
/// time after, and at most.
const VAIN: Duration = Duration::from_secs(30);
const VAIN_GROWS: u32 = 6;
const VAIN_MAX: Duration = Duration::from_secs(3600);

/// The frame size a want list is cut to (1000 artifacts): the tick has no cap at hand, and
/// every network's is larger.
const WANT_FRAME: usize = 32 * 1024;

/// The window the members of a group spread their offers over: about ten a second.
fn spread(group: usize) -> Duration {
    Duration::from_millis(100 * group as u64).clamp(Duration::from_millis(200), Duration::from_secs(10))
}

fn random() -> u64 {
    let mut b = [0u8; 8];
    // Without randomness every peer offers at once: more frames, still correct.
    let _ = getrandom::getrandom(&mut b);
    u64::from_le_bytes(b)
}

/// Uniform in `0..=d`.
pub(crate) fn jitter(d: Duration) -> Duration {
    Duration::from_millis(random() % (d.as_millis() as u64 + 1))
}

/// Why a hello is wanted.
pub(crate) enum Why {
    /// Frames start to flow here: the space was joined, or the network came up.
    Join,
    /// An op arrived ahead of one it builds on.
    Gap,
    /// Someone appeared.
    Arrival,
}

/// A frame for the topic. `answer`: part of an answer for this range
/// (`SpaceState::answer_queued`).
pub(crate) struct Out {
    pub frame: Vec<u8>,
    pub answer: Option<Range>,
}

struct Hello {
    at: Instant,
    /// Asked for to catch up (a join or a gap), not the regular check-in.
    catching: bool,
    /// When it was first wanted: waiting for quiet ends `QUIET_MAX` after.
    since: Instant,
    /// Any other hello will do in its place.
    soft: bool,
}

/// An offer not yet made, to a peer that said hello.
struct Offer {
    at: Instant,
    digest: Vec<u8>,
    heard: usize,
    wanting: bool,
}

/// The peer asked (or asked back), until its answer has landed. One at a time, or two would
/// send the same.
struct Asked {
    peer: u64,
    at: Instant,
    done: Option<(Instant, Vec<u8>)>,
    /// What other peers that offered hold.
    others: Vec<Vec<u8>>,
    /// The artifacts wanted of the peer.
    wanted: Vec<(Id, Id)>,
}

/// What answers may cost. An ask is a few bytes and its answer can be the whole space, and names
/// are free: without a limit one client keeps everyone's Nool, and the topic, busy for good.
struct Budget {
    since: Instant,
    spent: usize,
    by: HashMap<u64, usize>,
}

/// A window's limit is `ANSWERS_BASE` and `ANSWERS_OF_SPACE` times the space: one join takes the
/// space once, and joins at once share an answer. A name may take half of it.
const ANSWERS_EVERY: Duration = Duration::from_secs(600);
const ANSWERS_BASE: usize = 16 << 20;
const ANSWERS_OF_SPACE: usize = 4;
/// What an ask costs besides its answer: the reading.
const ASK_COST: usize = 16 << 10;
/// Peers waiting to be made an offer.
const MAX_OFFERS: usize = 64;

impl Budget {
    fn new() -> Self {
        Budget { since: Instant::now(), spent: 0, by: HashMap::new() }
    }

    /// Whether to answer `peer`, in a space of `size` bytes.
    fn allows(&mut self, peer: u64, size: usize, now: Instant) -> bool {
        if now > self.since + ANSWERS_EVERY {
            *self = Budget { since: now, spent: 0, by: HashMap::new() };
        }
        let limit = ANSWERS_BASE + ANSWERS_OF_SPACE * size;
        if self.spent >= limit || self.by.get(&peer).is_some_and(|n| *n >= limit / 2) {
            return false;
        }
        self.spend(peer, ASK_COST);
        true
    }

    fn spend(&mut self, peer: u64, bytes: usize) {
        self.spent += bytes;
        *self.by.entry(peer).or_default() += bytes;
    }
}

pub(crate) struct Exchange {
    me: u64,
    budget: Budget,
    hello: Option<Hello>,
    last_hello: Option<Instant>,
    round: Option<Instant>,
    offers: HashMap<u64, Offer>,
    /// The digests last offered to. Peers that hold the same need one exchange between them:
    /// when several members greeted a newcomer at once, it offered to each, and each then sent
    /// it everything.
    offered: Vec<(Vec<u8>, Instant)>,
    asked: Option<Asked>,
    /// Asked, and not yet said done: from when to.
    owes_done: Option<Instant>,
    tries: u32,
    /// Artifacts a peer was asked for and did not send: until when not to want them again, and
    /// how long that wait is. An op names some that no member has (a map opened by its first op
    /// is not an artifact, but cannot be told from one), so asking on would never end; but the
    /// peer may only have lacked it itself, or its frame been lost.
    vain: HashMap<Id, (Instant, Duration)>,
    /// When the first of `vain` is worth wanting again.
    want_again: Option<Instant>,
    /// After a hello said to catch up: until when an offer may still come.
    awaiting: Option<Instant>,
    /// Hellos in a row that drew no offer, and when to say the next.
    unanswered: u32,
    ask_again: Option<Instant>,
}

impl Exchange {
    pub(crate) fn new() -> Self {
        Exchange {
            me: random(),
            budget: Budget::new(),
            hello: None,
            last_hello: None,
            round: None,
            offers: HashMap::new(),
            offered: Vec::new(),
            asked: None,
            owes_done: None,
            tries: 0,
            vain: HashMap::new(),
            want_again: None,
            awaiting: None,
            unanswered: 0,
            ask_again: None,
        }
    }

    pub(crate) fn want_hello(&mut self, why: Why, now: Instant, group: usize) {
        let (at, soft) = match why {
            Why::Join => (now + jitter(spread(group)), false),
            Why::Gap => (now + jitter(spread(group) / 2), false),
            Why::Arrival => (now + ARRIVAL_GRACE + jitter(spread(group)), true),
        };
        self.schedule(at, soft, now);
        if let (Some(h), false) = (self.hello.as_mut(), soft) {
            h.catching = true;
        }
    }

    fn schedule(&mut self, at: Instant, soft: bool, now: Instant) {
        let at = self.last_hello.map_or(at, |t| at.max(t + HELLO_GAP));
        match &mut self.hello {
            Some(h) => {
                h.at = h.at.min(at);
                h.soft &= soft;
            }
            None => self.hello = Some(Hello { at, since: now, soft, catching: false }),
        }
    }

    fn next_round(&mut self, now: Instant) {
        self.round = Some(now + ROUND + jitter(ROUND_JITTER));
    }

    /// Whether this replica is catching up: asking a peer, or about to. What `space_status`
    /// shows, and only an estimate: a peer that holds more and stays quiet looks the same as
    /// none.
    pub(crate) fn catching_up(&self, now: Instant) -> bool {
        self.asked.is_some()
            || self.hello.as_ref().is_some_and(|h| h.catching)
            || self.awaiting.is_some_and(|t| now < t)
    }

    /// The artifacts worth wanting now, at most `max`.
    fn wants(&self, web: &hashseq::HashWeb, index: &mut Index, max: usize, now: Instant) -> Vec<(Id, Id)> {
        index.lacking(web, |id| self.vain.get(id).is_some_and(|(until, _)| now < *until), max)
    }

    fn start(&mut self, peer: u64, now: Instant) {
        self.hello = None;
        (self.awaiting, self.ask_again, self.unanswered) = (None, None, 0);
        self.offers.clear();
        self.asked = Some(Asked { peer, at: now, done: None, others: Vec::new(), wanted: Vec::new() });
    }

    fn frame(&self, kind: u8, to: u64, now_ms: u64, body: &[u8]) -> Vec<u8> {
        let mut f = Vec::with_capacity(HEADER + body.len());
        f.extend([CONTROL_TAG, kind]);
        f.extend(self.me.to_le_bytes());
        f.extend(to.to_le_bytes());
        f.extend(now_ms.to_le_bytes());
        f.extend(body);
        f
    }
}

impl SpaceState {
    /// A control frame from the network. `cap` sizes the frames of an answer.
    pub(crate) fn sync_frame(
        &mut self,
        frame: &[u8],
        vouched: bool,
        now: Instant,
        now_ms: u64,
        group: usize,
        cap: usize,
    ) -> Result<Vec<Out>, String> {
        if frame.len() < HEADER || frame[0] != CONTROL_TAG {
            return Err(format!("not a control frame ({} bytes)", frame.len()));
        }
        let word = |at: usize| u64::from_le_bytes(frame[at..at + 8].try_into().expect("8 bytes"));
        let (kind, from, to, at_ms, body) = (frame[1], word(2), word(10), word(18), &frame[HEADER..]);
        self.index.note_authored(&mut self.web);
        let size = self.disk_size();
        let answers = self.access.may_edit();
        let x = &mut self.exchange;
        if from == x.me || now_ms.saturating_sub(at_ms) > STALE_MS {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        match kind {
            HELLO | HELLO_WANTING => {
                let wanting = kind == HELLO_WANTING;
                if !wanting && self.index.digest(&self.web) == body {
                    x.offers.remove(&from);
                    // From a reader it says nothing of what the editors hold.
                    if !vouched {
                        return Ok(out);
                    }
                    // Equal ops: an answer to a hello that only compares them, not to one
                    // that would also ask for pictures.
                    if x.hello.is_some() && x.wants(&self.web, &mut self.index, 1, now).is_empty() {
                        x.hello = None;
                    }
                    (x.awaiting, x.ask_again, x.unanswered) = (None, None, 0);
                    x.next_round(now);
                    return Ok(out);
                }
                if vouched && x.hello.as_ref().is_some_and(|h| h.soft) {
                    x.hello = None;
                }
                // Half filled, this replica would only pass on what its own peer is sending.
                x.offered.retain(|(_, at)| now < *at + SILENT);
                let offered = !wanting && x.offered.iter().any(|(d, _)| d == body);
                if answers && x.asked.is_none() && !offered && (x.offers.len() < MAX_OFFERS || x.offers.contains_key(&from)) {
                    let at = now + jitter(spread(group));
                    x.offers.insert(from, Offer { at, digest: body.to_vec(), heard: 0, wanting });
                }
            }
            OFFER if !vouched => {}
            OFFER if to == x.me => match &mut x.asked {
                Some(a) if a.peer != from && a.others.len() < ENOUGH_OFFERS => a.others.push(body.to_vec()),
                Some(_) => {}
                None if x.last_hello.is_none_or(|t| now > t + OFFER_LATE) => {}
                None => {
                    let ranges = sync::answer_digest(&self.web, body, cap - HEADER)?;
                    for r in &ranges {
                        out.push(Out { frame: x.frame(ASK, from, now_ms, r), answer: None });
                    }
                    let wanted = match ranges.is_empty() {
                        true => x.wants(&self.web, &mut self.index, sync::wants_in(WANT_FRAME - HEADER), now),
                        false => Vec::new(),
                    };
                    if ranges.is_empty() && wanted.is_empty() {
                        return Ok(out);
                    }
                    if !wanted.is_empty() {
                        out.push(Out { frame: x.frame(WANT, from, now_ms, &sync::want_body(&wanted)), answer: None });
                    }
                    x.start(from, now);
                    if let Some(a) = x.asked.as_mut() {
                        a.wanted = wanted;
                    }
                }
            },
            OFFER => {
                if let Some(o) = x.offers.get_mut(&to) {
                    o.heard += 1;
                    if o.heard >= ENOUGH_OFFERS || self.index.digest(&self.web) == body {
                        x.offers.remove(&to);
                    }
                }
            }
            ASK | ASK_BACK if to == x.me && answers => {
                let (lo, hi, theirs) = sync::decode_ranged(body)?;
                if !x.budget.allows(from, size, now) {
                    return Ok(out);
                }
                x.owes_done = Some(now + ASKS_GAP);
                // With another peer's answer on its way here, its end will show what is missing.
                let ask_back = vouched && kind == ASK && x.asked.as_ref().is_none_or(|a| a.peer == from);
                let busy = self.is_answering((lo, hi));
                for f in sync::answer(&self.web, &lo, &hi, &theirs, cap - HEADER) {
                    if f.first() == Some(&sync::RANGED_FRONTIER_TAG) {
                        if ask_back {
                            let x = &mut self.exchange;
                            out.push(Out { frame: x.frame(ASK_BACK, from, now_ms, &f), answer: None });
                            if x.asked.is_none() {
                                x.start(from, now);
                            }
                        }
                    } else if !busy {
                        self.exchange.budget.spend(from, f.len());
                        out.push(Out { frame: f, answer: Some((lo, hi)) });
                    }
                }
            }
            WANT if to == x.me && answers => {
                if !x.budget.allows(from, size, now) {
                    return Ok(out);
                }
                x.owes_done = Some(now + ASKS_GAP);
                let all = (sync::ID_MIN, sync::ID_MAX);
                if !self.is_answering(all) {
                    for f in sync::answer_want(&self.web, body, cap - HEADER) {
                        self.exchange.budget.spend(from, f.len());
                        out.push(Out { frame: f, answer: Some(all) });
                    }
                }
            }
            DONE if vouched => {
                if let Some(a) = x.asked.as_mut().filter(|a| a.peer == from) {
                    a.done = Some((now, body.to_vec()));
                }
            }
            _ => {}
        }
        Ok(out)
    }

    /// What is due by `now`: an offer, a hello, the end of an exchange.
    pub(crate) fn sync_tick(&mut self, now: Instant, now_ms: u64, group: usize) -> Vec<Out> {
        let mut out = Vec::new();
        self.index.note_authored(&mut self.web);
        let x = &mut self.exchange;
        if x.round.is_none() {
            x.next_round(now);
        }
        // Asked before `now` a frame could only have arrived earlier: compare, never subtract.
        let quiet_at = |since: Instant| self.last_inbound.map_or(since, |t| t.max(since));

        let due: Vec<u64> = x.offers.iter().filter(|(_, o)| o.at <= now).map(|(p, _)| *p).collect();
        if !due.is_empty() {
            let mine = self.index.digest(&self.web);
            for peer in due {
                let Some(o) = x.offers.remove(&peer) else { continue };
                if o.digest != mine || o.wanting {
                    if !o.wanting {
                        x.offers.retain(|_, other| other.digest != o.digest);
                        x.offered.push((o.digest, now));
                    }
                    out.push(Out { frame: x.frame(OFFER, peer, now_ms, &mine), answer: None });
                }
            }
        }

        if x.owes_done.is_some_and(|t| t <= now) && self.answering.is_empty() {
            x.owes_done = None;
            out.push(Out { frame: x.frame(DONE, 0, now_ms, &self.index.digest(&self.web)), answer: None });
        }

        let ended = x.asked.as_ref().is_some_and(|a| match &a.done {
            Some((at, _)) => now >= quiet_at(*at) + QUIET || now >= *at + QUIET_MAX,
            None => now >= quiet_at(a.at) + SILENT || now >= a.at + ANSWER_MAX,
        });
        if let Some(a) = ended.then(|| x.asked.take()).flatten() {
            let mine = self.index.digest(&self.web);
            let agreed = a.done.as_ref().is_some_and(|(_, d)| *d == mine) && a.others.iter().all(|d| *d == mine);
            for (obj, id) in &a.wanted {
                if self.web.artifact_bytes_in(obj, id).is_some() {
                    x.vain.remove(id);
                } else if a.done.is_some() {
                    let wait = x.vain.get(id).map_or(VAIN, |(_, w)| (*w * VAIN_GROWS).min(VAIN_MAX));
                    x.vain.insert(*id, (now + wait, wait));
                    x.want_again = Some(x.want_again.map_or(now + wait, |t| t.min(now + wait)));
                }
            }
            let wanted = match a.done.is_some() && x.tries < MAX_TRIES {
                true => x.wants(&self.web, &mut self.index, sync::wants_in(WANT_FRAME - HEADER), now),
                false => Vec::new(),
            };
            if !wanted.is_empty() {
                x.tries += 1;
                out.push(Out { frame: x.frame(WANT, a.peer, now_ms, &sync::want_body(&wanted)), answer: None });
                x.start(a.peer, now);
                if let Some(a) = x.asked.as_mut() {
                    a.wanted = wanted;
                }
            } else if agreed {
                x.tries = 0;
            } else if x.tries < MAX_TRIES {
                let at = now + HELLO_GAP * 2u32.pow(x.tries) + jitter(spread(group));
                x.tries += 1;
                x.schedule(at, false, now);
                if let Some(h) = x.hello.as_mut() {
                    h.catching = true;
                }
            }
        }

        if x.round.is_some_and(|t| t <= now) {
            x.tries = 0;
            x.next_round(now);
            x.schedule(now, false, now);
        }

        if x.want_again.is_some_and(|t| t <= now) {
            x.want_again = x.vain.values().map(|(until, _)| *until).filter(|t| *t > now).min();
            if !x.wants(&self.web, &mut self.index, 1, now).is_empty() {
                x.schedule(now + jitter(spread(group)), false, now);
            }
        }

        if x.ask_again.is_some_and(|t| t <= now) {
            x.ask_again = None;
            x.schedule(now, false, now);
        }

        if let Some(h) = x.hello.as_ref().filter(|h| h.at <= now) {
            if x.asked.is_some() {
                x.hello = None; // the end of the exchange compares
            } else if self.last_inbound.is_none_or(|t| now >= t + QUIET) || now >= h.since + QUIET_MAX {
                // Offers come within the group's spread, plus the trip there and back.
                x.awaiting = h.catching.then(|| now + spread(group) + OFFER_TRIP);
                if (h.catching || x.unanswered > 0) && x.unanswered < UNANSWERED_TRIES {
                    x.ask_again = Some(now + UNANSWERED * 3u32.pow(x.unanswered));
                    x.unanswered += 1;
                } else {
                    x.unanswered = 0;
                }
                x.hello = None;
                x.last_hello = Some(now);
                x.next_round(now);
                let digest = self.index.digest(&self.web);
                let wanting = !x.wants(&self.web, &mut self.index, 1, now).is_empty();
                let kind = if wanting { HELLO_WANTING } else { HELLO };
                out.push(Out { frame: x.frame(kind, 0, now_ms, &digest), answer: None });
            }
        }
        out
    }
}

#[cfg(test)]
#[path = "exchange_tests.rs"]
mod tests;
