//! Junk in place of what peers and files should hold: refused or ignored, never a panic, a hang or
//! a flood of memory. Every buffer is a real one, damaged, so that it gets past the first checks.

use std::alloc::{GlobalAlloc, Layout, System};
use std::time::{Duration, Instant};

use crate::exchange::Why;
use crate::{kb_edit, presence, space, sync};
use hashseq::encoding::{decode_delta, decode_hashweb, encode_hashweb, encode_hashweb_ops};
use hashseq::value::Value;

/// No test here needs an allocation this large. A decoder that believes a length it was sent asks
/// for one, and is stopped here, before the machine is out of memory.
const TOO_LARGE: usize = 256 << 20;

struct Bounded;

#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Bounded {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if l.size() > TOO_LARGE { std::ptr::null_mut() } else { unsafe { System.alloc(l) } }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        if l.size() > TOO_LARGE { std::ptr::null_mut() } else { unsafe { System.alloc_zeroed(l) } }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if n > TOO_LARGE { std::ptr::null_mut() } else { unsafe { System.realloc(p, l, n) } }
    }
}

#[global_allocator]
static BOUNDED: Bounded = Bounded;

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n.max(1)
    }

    /// One to four hurts: a byte changed, bytes that read as a huge number, a cut, a stretch
    /// repeated, dropped, or taken from elsewhere. The first `keep` bytes stay.
    fn damage(&mut self, of: &[u8], keep: usize) -> Vec<u8> {
        let mut b = of.to_vec();
        for _ in 0..=self.below(4) {
            if b.len() <= keep {
                break;
            }
            let at = keep + self.below(b.len() - keep);
            let to = (at + 1 + self.below(40)).min(b.len());
            match self.below(6) {
                0 | 1 => b[at] = self.below(256) as u8,
                2 => {
                    let n = 1 + self.below(9);
                    let end = (at + n).min(b.len());
                    b[at..end].fill(0xFF);
                    if let Some(last) = b.get_mut(end) {
                        *last = 0x7F;
                    }
                }
                3 => b.truncate(at),
                4 => drop(b.drain(at..to)),
                _ => {
                    let part = b[at..to].to_vec();
                    let into = keep + self.below(b.len() - keep);
                    b.splice(into..into, part);
                }
            }
        }
        b
    }
}

fn worked_in() -> space::SpaceState {
    let mut sp = space::in_memory();
    let page = kb_edit::create_page(&mut sp, None).unwrap();
    let mut last = kb_edit::append_block(&mut sp, &page).unwrap().block;
    for i in 0..12u8 {
        kb_edit::edit(&mut sp, &last, 0, 0, "words that will be cut, then some more").unwrap();
        kb_edit::edit(&mut sp, &last, 3, 9, "").unwrap();
        kb_edit::mark_range(&mut sp, &last, 1, 6, "bold", "on").unwrap();
        let mut png = vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, i];
        png.resize(400, i);
        kb_edit::insert_image(&mut sp, &page, &last, &Value::Bytes(png)).unwrap();
        last = kb_edit::append_block(&mut sp, &page).unwrap().block;
    }
    sp
}

/// `SEED` and `ROUNDS` run it longer.
fn seeds() -> (Rng, usize) {
    let var = |k: &str, d| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
    (Rng(var("SEED", 0x9E37_79B9_7F4A_7C15) | 1), var("ROUNDS", 1500) as usize)
}

/// Runs `f` on a damaged copy, naming the bytes if it panics or takes a second.
fn feed(what: &str, bytes: &[u8], f: impl FnOnce(&[u8])) {
    let began = Instant::now();
    let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(bytes))).is_ok();
    let took = began.elapsed();
    if !ok || took > Duration::from_secs(1) {
        let hex: String = bytes.iter().take(4000).map(|b| format!("{b:02x}")).collect();
        panic!("{what}: ok {ok}, {took:?}, {} bytes: {hex}", bytes.len());
    }
}

#[test]
fn damaged_state() {
    let (mut rng, rounds) = seeds();
    let sp = worked_in();
    let real = [encode_hashweb(&sp.web), encode_hashweb_ops(&sp.web)];
    for i in 0..rounds {
        let bad = rng.damage(&real[i % 2], 5);
        feed("state", &bad, |b| {
            if let Ok(web) = decode_hashweb(b) {
                let _ = crate::kb::canvas(&web);
            }
        });
    }
}

#[test]
fn damaged_frames() {
    let (mut rng, rounds) = seeds();
    let web = worked_in().web;
    let groups = web.deltas_for(&hashseq::HashWebClock::new());
    let mut real = sync::delta_frames(&web, &groups, 4096);
    real.extend(sync::whole_frames(&web, &groups));
    real.push(encode_hashweb_ops(&web));
    let mut sp = space::in_memory();
    for i in 0..rounds {
        if i % 50 == 0 {
            sp = space::in_memory();
        }
        let bad = rng.damage(&real[i % real.len()], 1);
        feed("frame", &bad, |b| {
            let _ = decode_delta(b).map(|d| d.removes());
            let _ = space::merge_frame(&mut sp, b, 4096);
            sp.drain_deltas(4096);
        });
        if i % 50 == 49 {
            // Still a space: it can be shown and saved.
            let _ = crate::kb::canvas(&sp.web);
            decode_hashweb(&encode_hashweb(&sp.web)).unwrap();
        }
    }
}

#[test]
fn damaged_exchange() {
    let (mut rng, rounds) = seeds();
    let cap = 4096;
    // Every message two spaces have for each other while they catch up.
    let (mut a, mut b) = (worked_in(), space::in_memory());
    let mut said = Vec::new();
    let mut now = Instant::now();
    a.exchange.want_hello(Why::Join, now, 2);
    b.exchange.want_hello(Why::Join, now, 2);
    for _ in 0..80 {
        now += Duration::from_secs(3);
        let (from_a, from_b) = (tick(&mut a, now), tick(&mut b, now));
        let mut to_b = from_a;
        let mut to_a = from_b;
        while !to_a.is_empty() || !to_b.is_empty() {
            let (x, y) = (std::mem::take(&mut to_a), std::mem::take(&mut to_b));
            for f in x {
                to_b.extend(deliver(&mut a, &f, cap, now));
                said.push(f);
            }
            for f in y {
                to_a.extend(deliver(&mut b, &f, cap, now));
                said.push(f);
            }
        }
    }
    let kinds: std::collections::BTreeSet<_> = said.iter().filter(|f| f[0] == 0xC4).map(|f| f[1]).collect();
    assert!(kinds.len() >= 4, "{kinds:?}");
    for i in 0..rounds {
        now += Duration::from_millis(500);
        let bad = rng.damage(&said[i % said.len()], 2);
        feed("exchange", &bad, |f| {
            deliver(&mut a, f, cap, now);
            tick(&mut a, now);
        });
    }
}

fn tick(sp: &mut space::SpaceState, now: Instant) -> Vec<Vec<u8>> {
    sp.sync_tick(now, 1_000, 2).into_iter().map(|o| o.frame).collect()
}

fn deliver(sp: &mut space::SpaceState, f: &[u8], cap: usize, now: Instant) -> Vec<Vec<u8>> {
    if f.first() == Some(&0xC4) {
        let out = sp.sync_frame(f, now, 1_000, 2, cap).unwrap_or_default();
        return out.into_iter().map(|o| o.frame).collect();
    }
    let _ = space::merge_frame(sp, f, cap);
    Vec::new()
}

#[test]
fn damaged_presence() {
    let (mut rng, rounds) = seeds();
    let real = br#"{"sid":"abc","at":1000,"every":15000,"name":"someone","page":"p","block":"b","caret":3}"#;
    let mut p = presence::Room::default();
    let now = Instant::now();
    for _ in 0..rounds {
        let bad = rng.damage(real, 0);
        feed("presence", &bad, |b| {
            p.heard(b, now, 1000);
        });
    }
    let deep = [b"{\"sid\":\"a\",\"x\":".as_slice(), &vec![b'['; 100_000]].concat();
    feed("presence", &deep, |b| {
            p.heard(b, now, 1000);
        });
}
