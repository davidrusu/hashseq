use super::*;
use crate::access::{Change, Identity, Member, opened};

const NOW: u64 = 1_800_000_000_000;
const EVE: Key = [3; 32];

fn list(me: &Key) -> Access {
    Access::open().guard(me, true, "ann").unwrap()
}

fn reader() -> Access {
    Access::new(list(&[9; 32]).members().cloned(), &[1; 32])
}

fn frame(name: &str, asked_ms: u64) -> Vec<u8> {
    encode(&Request { name: name.into(), chain: [7; 32], asked_ms })
}

#[test]
fn a_request_reaches_an_admin_with_the_askers_key() {
    let (ann, bob) = (Identity::fresh().unwrap(), Identity::fresh().unwrap());
    let mut asks = Requests::default();
    asks.ask("  bob\n the  builder ", [7; 32], NOW);
    let sealed = bob.seal("lab", &asks.due(Instant::now(), NOW).unwrap()).unwrap();
    assert!(is_one(&sealed) && !is_one(&sealed[SEAL..]) && !is_one(&bob.seal("lab", b"x").unwrap()));

    let access = list(&ann.key);
    // To everything else it is a stranger's frame, and of no kind that edits.
    assert_eq!(access.unseal("lab", &sealed), Some((&sealed[SEAL..], None)));
    assert!(opened("lap", &sealed).is_none(), "another space's");
    let (frame, from) = opened("lab", &sealed).unwrap();
    assert_eq!(from, bob.key);
    let mut held = Requests::default();
    assert!(held.hear(&access, &ann.key, from, frame, NOW));
    let want = Request { name: "bob the builder".into(), chain: [7; 32], asked_ms: NOW };
    assert_eq!(held.waiting(), [(&bob.key, &want)]);
    assert!(!held.hear(&access, &ann.key, from, frame, NOW), "said again");

    // On the list, it is answered; and removed later, it does not come back by itself.
    let bob_in = Change::Put(bob.key, Member { name: "bob".into(), role: Role::Editor, chain: None });
    let with_bob = access.changed(&ann.key, bob_in).unwrap();
    assert!(held.settle(&with_bob, &ann.key) && held.count() == 0);
    assert!(!held.hear(&access, &ann.key, from, frame, NOW));
}

#[test]
fn what_is_turned_down_stays_down_until_asked_anew() {
    let me = [1; 32];
    let (access, mut r) = (list(&me), Requests::default());
    assert!(r.hear(&access, &me, EVE, &frame("eve", NOW - 5), NOW));
    assert!(r.dismiss(&EVE) && !r.dismiss(&EVE));
    assert!(!r.hear(&access, &me, EVE, &frame("eve", NOW - 5), NOW));
    assert!(r.hear(&access, &me, EVE, &frame("eve again", NOW), NOW));
    assert_eq!(r.waiting()[0].1.name, "eve again");
}

#[test]
fn only_admins_take_note_and_of_sound_requests_alone() {
    let me = [1; 32];
    let mut r = Requests::default();
    assert!(!r.hear(&reader(), &me, EVE, &frame("eve", NOW), NOW), "not an admin");
    let access = list(&me);
    assert!(!r.hear(&access, &me, me, &frame("me", NOW), NOW), "on the list");
    let good = frame("eve", NOW);
    assert!(!r.hear(&access, &me, EVE, &good, NOW + FOR_MS + 1), "too old");
    // From delivery's history, days after it was sent.
    assert!(Requests::default().hear(&access, &me, EVE, &good, NOW + FOR_MS - 1));
    for bad in [&good[..HEAD - 1], &[&good[..HEAD], &[0xff]].concat(), &frame(&"n".repeat(NAME_MAX + 1), NOW)] {
        assert!(!r.hear(&access, &me, EVE, bad, NOW));
    }
    for n in 0..MAX_HELD + 5 {
        let mut key = [0; 32];
        key[..8].copy_from_slice(&(n as u64 + 500).to_le_bytes());
        r.hear(&access, &me, key, &good, NOW);
    }
    assert_eq!(r.count(), MAX_HELD);
    assert!(r.settle(&reader(), &me) && r.count() == 0, "no longer an admin");
}

#[test]
fn it_is_said_once_and_again_when_someone_comes() {
    let (mut r, me, t) = (Requests::default(), [1; 32], Instant::now());
    let s = Duration::from_secs;
    assert!(r.due(t, NOW).is_none());
    r.ask("ann", [7; 32], NOW);
    assert!(r.due(t, NOW).is_some() && r.due(t + s(9000), NOW).is_none());
    r.someone_came();
    assert!(r.due(t + s(119), NOW).is_none() && r.due(t + s(120), NOW).is_some());
    assert!(r.due(t + s(9000), NOW).is_none());
    r.someone_came();
    assert!(r.due(t + s(9000), NOW + FOR_MS + 1).is_none(), "given up");
    assert!(!r.settle(&reader(), &me) && r.asked_ms() == Some(NOW));
    assert!(r.settle(&list(&me), &me) && r.asked_ms().is_none());
}

#[test]
fn requests_are_kept() {
    let dir = std::env::temp_dir().join(format!("nool-requests-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (me, t) = ([1; 32], Instant::now());
    let mut r = Requests::default();
    r.ask("ann", [7; 32], NOW);
    r.hear(&list(&me), &me, EVE, &frame("é\"", NOW - 1), NOW);
    r.hear(&list(&me), &me, [4; 32], &frame("gone", NOW - 1), NOW);
    r.dismiss(&[4; 32]);
    r.save(&dir, "lab").unwrap();
    let mut back = Requests::load(&dir, "lab");
    assert_eq!((back.waiting(), back.asked_ms()), (r.waiting(), Some(NOW)));
    assert!(!back.hear(&list(&me), &me, [4; 32], &frame("gone", NOW - 1), NOW));
    assert!(back.due(t, NOW).is_some());
    std::fs::write(path(&dir, "lab"), "{").unwrap();
    assert_eq!(Requests::load(&dir, "lab").count(), 0);
    std::fs::remove_dir_all(&dir).unwrap();
}
