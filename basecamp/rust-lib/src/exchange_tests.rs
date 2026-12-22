//! Replicas on one simulated topic: every frame reaches every other one, `LATENCY` later, and
//! each sends at most one frame per `TICK` (about what delivery takes).

use std::collections::VecDeque;

use hashseq::value::Value;
use hashseq::{HashWeb, Id};

use super::*;
use crate::access::{Access, Key};
use crate::space::{self, Heard, Merged};

const CAP: usize = 4096;
const TICK: Duration = Duration::from_millis(90);
const LATENCY: Duration = Duration::from_millis(500);
const MS: u64 = 1_800_000_000_000;

fn oid(n: u8) -> Id {
    let mut b = [n; 32];
    b[0] = n.wrapping_mul(37);
    Id(b)
}

/// `docs` documents of about 1 KB, and a title each.
fn web(docs: std::ops::Range<u8>) -> HashWeb {
    let mut web = HashWeb::new();
    for d in docs {
        let obj = web.create_seq(oid(d));
        let text: Vec<char> = (0..1000u32).map(|i| char::from(b'a' + ((i * 7 + d as u32 * 31) % 26) as u8)).collect();
        web.seq_mut(&obj).unwrap().insert_batch(0, text);
        let kv = web.create_kv(Id([d; 32]));
        web.kv_mut(&kv).unwrap().put(Value::String("title".into()), Value::String(format!("{d}")));
    }
    web
}

fn size(web: &HashWeb) -> usize {
    let all = web.deltas_for(&HashWeb::new().clock());
    sync::delta_frames(web, &all, CAP).iter().map(Vec::len).sum()
}

fn key(who: usize) -> Key {
    [who as u8 + 1; 32]
}

struct Node {
    sp: SpaceState,
    queue: VecDeque<Out>,
    dead: bool,
}

struct Topic {
    t0: Instant,
    t: Duration,
    nodes: Vec<Node>,
    air: VecDeque<(Duration, usize, Vec<u8>)>,
    frames: usize,
    bytes: usize,
    hellos: usize,
    /// Loses the nth ops frame (0xDF or 0xAF), for everyone.
    lose: Vec<usize>,
    /// Loses the first offer.
    lose_offer: bool,
    ops: usize,
    op_bytes: usize,
    log: Vec<(f64, usize, u8)>,
}

impl Topic {
    fn new(webs: Vec<HashWeb>) -> Self {
        let nodes = webs
            .into_iter()
            .map(|w| Node { sp: space::in_memory_with(w), queue: VecDeque::new(), dead: false })
            .collect();
        let (t, air) = (Duration::from_secs(1000), VecDeque::new());
        Topic { t0: Instant::now(), t, nodes, air, frames: 0, bytes: 0, hellos: 0, lose: vec![], lose_offer: false, ops: 0, op_bytes: 0, log: vec![] }
    }

    fn now(&self) -> Instant {
        self.t0 + self.t
    }

    /// Gives every replica this editor list, by index.
    fn guard(&mut self, editors: &[usize]) {
        for i in 0..self.nodes.len() {
            self.guard_one(i, editors);
        }
    }

    fn guard_one(&mut self, who: usize, editors: &[usize]) {
        let someone = crate::access::Member { name: String::new(), role: crate::access::Role::Editor, chain: None };
        let keys = editors.iter().map(|e| (key(*e), someone.clone())).collect();
        self.nodes[who].sp.access = std::sync::Arc::new(Access::new(Some(keys), &key(who)));
    }

    fn want(&mut self, who: usize, why: Why) {
        let (now, n) = (self.now(), self.nodes.len());
        self.nodes[who].sp.exchange.want_hello(why, now, n);
    }

    fn run(&mut self, how_long: u64) {
        let until = self.t + Duration::from_secs(how_long);
        let n = self.nodes.len();
        while self.t < until {
            let (now, ms) = (self.now(), MS + self.t.as_millis() as u64);
            for i in 0..n {
                let node = &mut self.nodes[i];
                if node.dead {
                    continue;
                }
                node.queue.extend(node.sp.sync_tick(now, ms, n));
                let Some(Out { frame, answer }) = node.queue.pop_front() else { continue };
                if let Some(r) = answer {
                    node.sp.answer_sent(r);
                }
                assert!(frame.len() <= CAP, "{}", frame.len());
                self.frames += 1;
                self.bytes += frame.len();
                self.hellos += (frame[0] == CONTROL_TAG && frame[1] == HELLO) as usize;
                if frame[0] == CONTROL_TAG {
                    self.log.push((self.t.as_secs_f64() - 1000.0, i, frame[1]));
                    if frame[1] == OFFER && std::mem::take(&mut self.lose_offer) {
                        continue;
                    }
                } else {
                    self.op_bytes += frame.len();
                    self.ops += 1;
                    if self.lose.contains(&self.ops) {
                        continue;
                    }
                }
                self.air.push_back((self.t + LATENCY, i, frame));
            }
            while self.air.front().is_some_and(|(at, ..)| *at <= self.t) {
                let (_, from, frame) = self.air.pop_front().unwrap();
                for (_, node) in self.nodes.iter_mut().enumerate().filter(|(i, x)| *i != from && !x.dead) {
                    match node.sp.hear(&frame, Some(&key(from)), now, ms, n, CAP).unwrap() {
                        Heard::Sync(out) => {
                            for o in &out {
                                if let Some(r) = o.answer {
                                    node.sp.answer_queued(r);
                                }
                            }
                            node.queue.extend(out);
                        }
                        Heard::Merged(Merged::Relay { gap: true }) => {
                            node.sp.exchange.want_hello(Why::Gap, now, n);
                        }
                        _ => {}
                    }
                }
            }
            self.t += TICK;
        }
    }

    fn agree(&self) -> bool {
        let alive: Vec<_> = self.nodes.iter().filter(|x| !x.dead).map(|x| x.sp.web.clock()).collect();
        alive.windows(2).all(|w| w[0] == w[1])
    }
}

#[test]
fn a_newcomer_costs_one_copy_however_many_hold_it() {
    let full = web(0..40);
    let copy = size(&full);
    for n in [2, 3, 7, 21, 100] {
        let mut webs = vec![full.clone(); n];
        webs[0] = HashWeb::new();
        let mut t = Topic::new(webs);
        t.want(0, Why::Join);
        (1..n).for_each(|i| t.want(i, Why::Arrival));
        t.run(60);
        assert!(t.agree(), "{n}");
        println!("{n}: {} frames, {} bytes, {:.2} copies of ops, kinds {:?}", t.frames, t.bytes, t.op_bytes as f64 / copy as f64, (0..5u8).map(|k| t.log.iter().filter(|l| l.2 == k).count()).collect::<Vec<_>>());
        if t.bytes > 4 * copy { t.log.iter().for_each(|(at, i, k)| println!("  {at:.1} #{i} {}", ["hello", "offer", "ask", "askback", "done"][*k as usize])); }
        // Two offers that cross can overlap a little, never by a copy a member.
        assert!(t.op_bytes < copy * 3 / 2, "{n}: {} bytes of ops for {copy}", t.op_bytes);
        assert!(t.log.len() < 60, "{n}: {} control frames", t.log.len());
    }
}

#[test]
fn a_group_that_agrees_checks_in_once_a_round() {
    let mut t = Topic::new(vec![web(0..4); 30]);
    t.run(1200);
    assert!((3..=15).contains(&t.hellos), "{} hellos in 20 minutes", t.hellos);
    assert_eq!(t.frames, t.hellos, "and nothing else");
}

#[test]
fn both_sides_of_a_partition_learn_from_one_exchange() {
    let webs = (0..12).map(|i| if i % 2 == 0 { web(0..20) } else { web(10..30) }).collect();
    let mut t = Topic::new(webs);
    (0..12).for_each(|i| t.want(i, Why::Join));
    t.run(90);
    assert!(t.agree());
    assert_eq!(t.nodes[0].sp.web.clock(), web(0..30).clock());
}

#[test]
fn a_lost_answer_frame_is_asked_for_again() {
    let mut t = Topic::new(vec![HashWeb::new(), web(0..40), web(0..40)]);
    t.lose = vec![2, 5];
    t.want(0, Why::Join);
    t.run(60);
    assert!(t.agree());
}

#[test]
fn a_peer_that_dies_mid_answer_is_replaced() {
    let mut t = Topic::new(vec![HashWeb::new(), web(0..40), web(0..40), web(0..40)]);
    t.want(0, Why::Join);
    let busy = loop {
        t.run(1);
        if let Some(i) = t.nodes.iter().position(|x| x.queue.iter().any(|o| o.answer.is_some())) {
            break i;
        }
        assert!(t.t < Duration::from_secs(1030), "nobody answers");
    };
    t.nodes[busy].dead = true;
    t.run(60);
    assert!(t.agree());
}

#[test]
fn an_ask_repeated_while_it_is_answered_draws_nothing_more() {
    let mut a = space::in_memory_with(web(0..40));
    let b = space::in_memory_with(web(0..20));
    let now = Instant::now();
    let asks: Vec<_> = sync::answer_digest(&b.web, &sync::digest_frame(&a.web), CAP - HEADER)
        .unwrap()
        .iter()
        .map(|r| b.exchange.frame(ASK, a.exchange.me, MS, r))
        .collect();
    let ops = |a: &mut SpaceState| {
        let mut n = 0;
        for f in &asks {
            for o in a.sync_frame(f, true, now, MS, 2, CAP).unwrap() {
                if let Some(r) = o.answer {
                    a.answer_queued(r);
                    n += 1;
                }
            }
        }
        n
    };
    // Caught live: the first range was answered and the rest dropped, so each hello healed a
    // slice.
    assert!(ops(&mut a) > 1, "every range is answered");
    assert_eq!(ops(&mut a), 0);
    let said_done = |a: &mut SpaceState| a.sync_tick(now + Duration::from_secs(2), MS, 2).iter().any(|o| o.frame[1] == DONE);
    assert!(!said_done(&mut a), "not done while it waits in the queue");
    a.answering.clear();
    assert!(said_done(&mut a));
}

#[test]
fn replays_and_frames_for_others_are_ignored() {
    let mut a = space::in_memory_with(web(0..4));
    let b = space::in_memory();
    let now = Instant::now();
    let hello = b.exchange.frame(HELLO, 0, MS, &sync::digest_frame(&b.web));
    a.sync_frame(&hello, true, now, MS + STALE_MS + 1, 2, CAP).unwrap();
    assert!(a.exchange.offers.is_empty());
    a.sync_frame(&hello, true, now, MS, 2, CAP).unwrap();
    assert_eq!(a.exchange.offers.len(), 1);
    let ask = b.exchange.frame(ASK, 7, MS, &[]);
    assert!(a.sync_frame(&ask, true, now, MS, 2, CAP).unwrap().is_empty());
    assert!(a.sync_frame(&[CONTROL_TAG, 0], true, now, MS, 2, CAP).is_err());
}

#[test]
fn a_lost_picture_is_wanted_once_the_edits_are_in() {
    let mut full = web(0..10);
    let pics: Vec<Id> = (0..3u8).map(|i| full.provide_value(&Value::Bytes(vec![i; 3000]))).collect();
    let obj = full.create_seq(oid(200));
    for (i, p) in pics.iter().enumerate() {
        full.seq_mut(&obj).unwrap().insert_value(i, *p);
    }
    let mut t = Topic::new(vec![HashWeb::new(), full.clone(), full]);
    // Pictures go out first, a frame each (past inline_max of this cap): lose two.
    t.lose = vec![1, 2];
    t.want(0, Why::Join);
    t.run(60);
    assert!(t.agree());
    let got = &t.nodes[0].sp.web;
    assert!(pics.iter().all(|p| got.artifact_bytes(p).is_some()), "every picture arrived");
    assert!(sync::missing_artifacts(got, |_| false, 10).is_empty());
}

#[test]
fn a_replica_that_only_lacks_pictures_still_gets_them() {
    let mut full = web(0..4);
    let pic = full.provide_value(&Value::Bytes(vec![9; 3000]));
    let obj = full.create_seq(oid(201));
    full.seq_mut(&obj).unwrap().insert_value(0, pic);
    let mut holed = HashWeb::new();
    let all = full.deltas_for(&HashWeb::new().clock());
    for f in sync::delta_frames(&full, &all, CAP) {
        hashseq::encoding::apply_delta(&mut holed, &f).unwrap();
    }
    assert_eq!(holed.clock(), full.clock(), "the ops agree");
    assert!(holed.artifact_bytes(&pic).is_none(), "the picture never came");
    let mut t = Topic::new(vec![holed, full.clone(), full]);
    t.want(0, Why::Gap);
    t.run(30);
    assert!(t.nodes[0].sp.web.artifact_bytes(&pic).is_some());
}

#[test]
fn an_artifact_nobody_holds_is_wanted_ever_less_often() {
    let mut a = web(0..4);
    let obj = a.create_seq(oid(202));
    a.seq_mut(&obj).unwrap().insert_value(0, oid(99)); // names what nobody holds
    let mut t = Topic::new(vec![HashWeb::new(), a.clone(), a]);
    t.want(0, Why::Join);
    t.run(40);
    assert!(t.agree());
    let wants = t.log.iter().filter(|(_, _, k)| *k == WANT).count();
    assert!(wants <= 3, "{wants} wants");
    // Each member asks again now and then, ever less often: a peer may come that holds it.
    t.run(3600);
    let wants = t.log.iter().filter(|(_, _, k)| *k == WANT).count();
    assert!(wants <= 3 * 5, "{wants} wants in an hour");
}

#[test]
fn a_newcomer_is_catching_up_until_it_agrees() {
    let full = web(0..10);
    let mut t = Topic::new(vec![HashWeb::new(), full.clone(), full]);
    assert!(!t.nodes[0].sp.exchange.catching_up(t.now()));
    t.want(0, Why::Join);
    assert!(t.nodes[0].sp.exchange.catching_up(t.now()));
    t.run(60);
    assert!(t.agree());
    let now = t.now();
    assert!(t.nodes.iter().all(|n| !n.sp.exchange.catching_up(now)), "all caught up");
    // The regular check-in never shows.
    let mut quiet = Topic::new(vec![web(0..3), web(0..3)]);
    for _ in 0..800 {
        quiet.run(1);
        let now = quiet.now();
        assert!(quiet.nodes.iter().all(|n| !n.sp.exchange.catching_up(now)));
    }
}

/// With one peer there is one offer: losing it left the newcomer empty until the next round,
/// five minutes on.
#[test]
fn a_lost_offer_is_drawn_again() {
    let full = web(0..10);
    let mut t = Topic::new(vec![HashWeb::new(), full]);
    t.lose_offer = true;
    t.want(0, Why::Join);
    t.run(45);
    assert!(t.agree());
    // Said again only while nothing answers.
    let mut alone = Topic::new(vec![web(0..3), web(0..3)]);
    alone.nodes[1].dead = true;
    alone.want(0, Why::Join);
    alone.run(200);
    assert_eq!(alone.hellos, 1 + UNANSWERED_TRIES as usize);
}

/// The ops agree and the one picture is lost twice: as it was sent, and as it was wanted.
fn holed(pictures: u8) -> (HashWeb, HashWeb, Vec<Id>) {
    let mut full = web(0..4);
    let pics: Vec<Id> = (0..pictures).map(|i| full.provide_value(&Value::Bytes(vec![i + 9; 3000]))).collect();
    let obj = full.create_seq(oid(201));
    for p in &pics {
        full.seq_mut(&obj).unwrap().insert_value(0, *p);
    }
    let mut holed = HashWeb::new();
    let all = full.deltas_for(&HashWeb::new().clock());
    for f in sync::delta_frames(&full, &all, CAP) {
        hashseq::encoding::apply_delta(&mut holed, &f).unwrap();
    }
    (holed, full, pics)
}

#[test]
fn a_wanted_picture_lost_on_the_way_is_wanted_again() {
    let (holed, full, pics) = holed(2);
    let mut t = Topic::new(vec![holed, full]);
    t.lose = vec![1];
    t.want(0, Why::Gap);
    t.run(80);
    let got = &t.nodes[0].sp.web;
    assert!(pics.iter().all(|p| got.artifact_bytes(p).is_some()));
}

#[test]
fn a_hello_that_agrees_does_not_silence_one_that_wants_pictures() {
    let (holed, full, _) = holed(1);
    let (mut a, b) = (space::in_memory_with(holed), space::in_memory_with(full));
    let now = Instant::now();
    a.exchange.want_hello(Why::Gap, now, 2);
    let hello = b.exchange.frame(HELLO, 0, MS, &sync::digest_frame(&b.web));
    a.sync_frame(&hello, true, now, MS, 2, CAP).unwrap();
    let out = a.sync_tick(now + Duration::from_secs(5), MS, 2);
    assert!(out.iter().any(|o| o.frame[1] == HELLO_WANTING));
}

/// Found in review: one large deletion was a single op past the frame cap, and never left the
/// machine it was made on.
#[test]
fn a_large_deletion_reaches_a_peer() {
    let mut a = web(0..1);
    let obj = hashseq::object_id(hashseq::value::KIND_SEQ, &oid(0));
    a.seq_mut(&obj).unwrap().insert_batch(500, "the quick brown fox ".repeat(145).chars());
    let (mut before, after_insert) = (a.clone(), a.clock());
    a.seq_mut(&obj).unwrap().remove_batch(3, 2900);
    let frames = sync::delta_frames(&a, &a.deltas_for(&after_insert), CAP);
    assert!(frames.iter().map(Vec::len).sum::<usize>() < 500, "{frames:?}");
    for f in &frames {
        space::merge_frame(&mut space::in_memory_with(before.clone()), f, CAP).unwrap();
        hashseq::encoding::apply_delta(&mut before, f).unwrap();
    }
    assert_eq!(before.clock(), a.clock());
    assert_eq!(before.seq(&obj).unwrap().len(), 1000);

    // And to one that is far behind, whatever order the ranges come in.
    let mut t = Topic::new(vec![HashWeb::new(), a]);
    t.want(0, Why::Join);
    t.run(60);
    assert!(t.agree());
}

#[test]
fn answers_have_a_limit_and_a_share_each() {
    let t0 = Instant::now();
    let mut b = Budget::new();
    let limit = ANSWERS_BASE + ANSWERS_OF_SPACE * 1000;
    // One name asks without end.
    let mut n = 0;
    while b.allows(1, 1000, t0) {
        b.spend(1, 1 << 20);
        n += 1;
    }
    assert!(n >= limit / 2 / (2 << 20) && b.spent < limit / 2 + (2 << 20));
    assert!(b.allows(2, 1000, t0), "another still has its share");
    // Names are free, so all of them together have one, too.
    let mut peer = 3;
    while b.allows(peer, 1000, t0) {
        b.spend(peer, 1 << 20);
        peer += 1;
    }
    assert!(b.spent < limit + (2 << 20));
    let later = t0 + ANSWERS_EVERY + Duration::from_secs(1);
    assert!(b.allows(1, 1000, later));
}

// -- spaces with an editor list --

#[test]
fn a_newcomer_reads_what_an_editor_sends_and_readers_do_not_answer() {
    let mut t = Topic::new(vec![web(0..20), web(0..20), web(0..20), HashWeb::new()]);
    t.guard(&[0]);
    t.want(3, Why::Join);
    t.run(60);
    assert!(t.agree());
    assert!(t.log.iter().all(|(_, who, kind)| *who == 0 || ![OFFER, DONE, ASK_BACK].contains(kind)), "{:?}", t.log);
    assert!(t.op_bytes < size(&web(0..20)) * 5 / 4, "{} bytes", t.op_bytes);
}

#[test]
fn what_a_reader_holds_alone_stays_there_and_the_topic_quiet() {
    let mut t = Topic::new(vec![web(0..5), web(0..8)]);
    t.guard(&[0]);
    t.want(0, Why::Join);
    t.want(1, Why::Join);
    t.run(1800);
    assert_eq!(size(&t.nodes[0].sp.web), size(&web(0..5)));
    // They never agree, so each round tries again, a few times and no more.
    assert!(t.frames < 200, "{} frames in half an hour", t.frames);
}

#[test]
fn readers_alone_give_a_newcomer_nothing_until_an_editor_comes() {
    let mut t = Topic::new(vec![web(0..5), web(0..5), HashWeb::new()]);
    t.guard(&[0]);
    t.nodes[0].dead = true;
    t.want(2, Why::Join);
    t.run(60);
    assert_eq!(t.ops, 0);
    t.nodes[0].dead = false;
    t.want(0, Why::Join);
    t.want(2, Why::Arrival);
    t.run(60);
    assert!(t.agree());
}

/// 0 stays an editor; 1 is removed after 0 took in its documents 5..8, and then writes more.
#[test]
fn a_removed_editors_work_stays_and_nothing_more_of_it_is_taken() {
    let mut t = Topic::new(vec![web(0..5), web(0..8), HashWeb::new()]);
    t.guard(&[0, 1]);
    t.nodes[2].dead = true;
    t.want(0, Why::Join);
    t.run(60);
    assert_eq!(size(&t.nodes[0].sp.web), size(&web(0..8)));
    // It does not know, or does not care: its own list still names it.
    t.guard_one(0, &[0]);
    t.guard_one(2, &[0]);
    t.nodes[1].sp.web.merge(web(8..12));
    t.nodes[2].dead = false;
    t.want(1, Why::Join);
    t.want(2, Why::Join);
    t.run(300);
    for i in [0, 2] {
        assert_eq!(size(&t.nodes[i].sp.web), size(&web(0..8)), "replica {i}");
    }
}

#[test]
fn hearing_of_a_new_editor_late_only_delays() {
    let mut t = Topic::new(vec![web(0..5), web(0..8), web(0..5)]);
    t.guard(&[0, 1]);
    t.guard_one(2, &[0]);
    t.nodes[0].dead = true;
    t.want(2, Why::Join);
    t.run(60);
    assert_eq!(size(&t.nodes[2].sp.web), size(&web(0..5)));
    t.guard_one(2, &[0, 1]);
    t.want(2, Why::Gap); // as space_access_set does
    t.run(60);
    assert_eq!(size(&t.nodes[2].sp.web), size(&web(0..8)));
}
