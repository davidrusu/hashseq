//! Damaged encodings are refused or read as something: never a panic, nor memory for a length
//! that was only claimed. `ROUNDS` and `SEED` run it longer.

use std::alloc::{GlobalAlloc, Layout, System};

use hashseq::encoding::{decode_delta, decode_hashweb, encode_delta, encode_hashweb, encode_hashweb_ops};
use hashseq::value::Value;
use hashseq::{HashWeb, HashWebClock, Id};

/// No test here needs an allocation this large. A decoder that believes a length it was sent asks
/// for one, and is stopped here, before the machine is out of memory.
const TOO_LARGE: usize = 64 << 20;

struct Bounded;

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

fn worked_in() -> HashWeb {
    let mut web = HashWeb::new();
    for d in 0..6u8 {
        let obj = web.create_seq(Id([d + 1; 32]));
        let seq = web.seq_mut(&obj).unwrap();
        for i in 0..8 {
            seq.insert_batch(i * 3, "words, some of them cut \u{e9}".chars());
            seq.remove_batch(i * 2, 7);
        }
        let art = web.provide_value(&Value::Bytes(vec![d; 300]));
        let seq = web.seq_mut(&obj).unwrap();
        seq.insert_value(3, art);
        let kv = web.create_kv(Id([d + 1; 32]));
        web.kv_mut(&kv).unwrap().put(Value::String("title".into()), Value::String(format!("name {d}")));
    }
    web
}

#[test]
fn damaged_encodings() {
    let var = |k: &str, d| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
    let (mut rng, rounds) = (Rng(var("SEED", 0x9E37_79B9_7F4A_7C15) | 1), var("ROUNDS", 2000));
    let web = worked_in();
    let groups = web.deltas_for(&HashWebClock::new());
    let delta = encode_delta(|_| None, &[], &groups);
    assert!(decode_delta(&delta).is_ok());
    let real = [encode_hashweb(&web), encode_hashweb_ops(&web), delta];
    for i in 0..rounds as usize {
        let k = i % real.len();
        let bad = rng.damage(&real[k], if k == 2 { 1 } else { 5 });
        if k < 2 {
            let _ = decode_hashweb(&bad);
        } else if let Ok(d) = decode_delta(&bad)
            && d.removes() < 1 << 18
        {
            d.apply(&mut HashWeb::new());
        }
    }
}
