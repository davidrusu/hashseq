use std::sync::{Arc, Mutex};

use super::*;
use crate::access::Access;

/// The library and the chain behind it, in as much as the hub sees of them.
#[derive(Default)]
struct Fake {
    following: Option<Key>,
    /// Everyone's: what the chain has.
    admins: Vec<Key>,
    rows: Members,
    waiting: usize,
    problem: Option<String>,
    refused: Option<String>,
    taken: bool,
    /// Every job, as it was asked for.
    asked: Vec<String>,
    /// The next job is kept waiting, refused with this, or done and undone.
    slow: bool,
    refuse: Option<String>,
    undo: bool,
    /// The next claim goes to someone else.
    lose: bool,
}

const ME: Key = [1; 32];
const MY_CHAIN: Key = [101; 32];

impl Fake {
    fn call(&mut self, q: &Json) -> Json {
        let op = q["op"].as_str().unwrap();
        match op {
            "me" => return json!({ "chain": hex::encode(MY_CHAIN) }),
            "state" => {
                let Some(channel) = self.following else { return Json::Null };
                let members: Vec<_> = self
                    .rows
                    .iter()
                    .map(|(k, m)| {
                        let mut w = wire(k, m);
                        w["admin"] = self.admins.contains(&m.chain.unwrap()).into();
                        w
                    })
                    .collect();
                let admins: Vec<_> = self.admins.iter().map(hex::encode).collect();
                let view = json!({ "admins": admins, "members": members, "settled": !self.rows.is_empty() });
                return json!({ "channel": hex::encode(channel), "waiting": self.waiting, "problem": self.problem,
                    "refused": self.refused, "taken": self.taken, "view": view });
            }
            "leave" => {
                self.following = None;
                return json!({});
            }
            "follow" => {
                self.following = key(&q["channel"]);
                return json!({});
            }
            _ => (),
        }
        self.asked.push(op.into());
        (self.refused, self.taken) = (None, false);
        if op == "claim" {
            self.following = key(&q["channel"]);
        }
        if self.slow {
            self.waiting = 1;
            return json!({});
        }
        if let Some(why) = self.refuse.take() {
            self.refused = Some(why);
            return json!({});
        }
        if self.undo {
            return json!({});
        }
        let row = || {
            let m = &q["member"];
            let member = Member { name: m["name"].as_str().unwrap().into(), role: Role::Editor, chain: key(&m["chain"]) };
            (key(&m["key"]).unwrap(), member)
        };
        match op {
            "claim" if std::mem::take(&mut self.lose) => (self.taken, self.refused) = (true, Some("taken".into())),
            "claim" => {
                self.admins = vec![MY_CHAIN];
                self.rows.extend([row()]);
            }
            "put" => self.rows.extend([row()]),
            "remove" => drop(self.rows.remove(&key(&q["key"]).unwrap())),
            "admins" => self.admins = q["admins"].as_array().unwrap().iter().map(|a| key(a).unwrap()).collect(),
            op => panic!("{op}"),
        }
        json!({})
    }
}

/// A hub's side of one space.
struct Side {
    chain: Arc<Mutex<Fake>>,
    link: Link,
    access: Access,
    tries: u8,
}

impl Side {
    fn new(access: Access) -> Self {
        let chain = Arc::new(Mutex::new(Fake::default()));
        let of = Arc::clone(&chain);
        let link = Link::new(Box::new(move |q| Ok(of.lock().unwrap().call(q)))).unwrap();
        Side { chain, link, access, tries: 0 }
    }

    /// One that has claimed a channel, with someone besides itself on the list.
    fn settled() -> Self {
        let mut s = Self::new(mine().publish([9; 32], &ME, MY_CHAIN).unwrap());
        s.change(Change::Put([2; 32], member("bob", Role::Editor, 2)));
        s.steps(5);
        assert_eq!(s.anchor().pending, []);
        s.chain.lock().unwrap().asked.clear();
        s
    }

    fn anchor(&self) -> &Anchor {
        self.access.anchor().unwrap()
    }

    fn change(&mut self, c: Change) {
        self.access = self.access.changed(&ME, c).unwrap();
    }

    fn steps(&mut self, n: usize) {
        for _ in 0..n {
            let a = self.anchor().clone();
            let seen = self.link.step("lab", &a, &ME, &mut self.tries).unwrap();
            self.access = self.access.saw(&a.channel, seen, &ME);
        }
    }

    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.chain.lock().unwrap().asked)
    }
}

fn member(name: &str, role: Role, who: u8) -> Member {
    Member { name: name.into(), role, chain: Some([100 + who; 32]) }
}

fn mine() -> Access {
    Access::open().guard(&ME, true, "ann").unwrap()
}

#[test]
fn a_list_goes_to_a_channel_and_is_in_force_meanwhile() {
    let mut s = Side::new(mine().publish([9; 32], &ME, MY_CHAIN).unwrap());
    s.change(Change::Put([2; 32], member("bob", Role::Admin, 2)));
    let all = s.access.members().cloned();
    assert_eq!(all.as_ref().unwrap().len(), 2);
    s.chain.lock().unwrap().slow = true;
    s.steps(3);
    assert_eq!((s.access.members(), s.anchor().claimed, s.anchor().settled), (all.as_ref(), false, false));
    assert_eq!(s.asked(), ["claim"], "asked for once");

    // It went through at last.
    {
        let mut c = s.chain.lock().unwrap();
        (c.slow, c.waiting) = (false, 0);
        c.admins = vec![MY_CHAIN];
        c.rows.insert(ME, Member { name: "ann".into(), role: Role::Admin, chain: Some(MY_CHAIN) });
    }
    s.steps(4);
    assert_eq!((s.access.members(), s.anchor().claimed, s.anchor().settled), (all.as_ref(), true, true));
    assert_eq!((s.anchor().pending.len(), s.asked()), (0, vec!["put".into(), "admins".into()]));
    assert_eq!(s.anchor().listed, all.unwrap());
    s.steps(3);
    assert!(s.asked().is_empty(), "nothing more to ask");
}

#[test]
fn a_channel_someone_else_got_first_is_given_up_for_another() {
    let mut s = Side::new(mine().publish([9; 32], &ME, MY_CHAIN).unwrap());
    s.chain.lock().unwrap().lose = true;
    s.steps(5);
    assert_ne!(s.anchor().channel, [9; 32]);
    assert_eq!(s.chain.lock().unwrap().following, Some(s.anchor().channel));
    assert!(s.anchor().claimed && s.anchor().settled && s.anchor().pending.is_empty());
}

#[test]
fn an_admin_is_no_longer_one_before_their_row_goes() {
    let mut s = Side::settled();
    s.change(Change::Put([2; 32], member("bob", Role::Admin, 2)));
    s.steps(2);
    assert_eq!((s.anchor().pending.len(), s.asked()), (0, vec!["admins".into()]));
    s.change(Change::Remove([2; 32]));
    assert_eq!(s.access.role(&[2; 32]), None, "at once here");
    s.steps(3);
    assert_eq!(s.asked(), ["admins", "remove"]);
    assert_eq!(s.chain.lock().unwrap().admins, [MY_CHAIN]);
    assert_eq!((s.anchor().pending.len(), s.anchor().listed.len()), (0, 1));
}

#[test]
fn a_refused_change_is_undone_here_and_said() {
    let mut s = Side::settled();
    s.chain.lock().unwrap().refuse = Some("no".into());
    s.change(Change::Put([3; 32], member("dan", Role::Editor, 3)));
    s.change(Change::Put([4; 32], member("fay", Role::Editor, 4)));
    s.steps(2);
    assert_eq!((s.access.role(&[3; 32]), s.anchor().refused.as_deref()), (None, Some("no")));
    s.steps(3);
    assert_eq!((s.access.role(&[4; 32]), s.anchor().pending.len()), (Some(Role::Editor), 0));
    assert_eq!(s.anchor().refused.as_deref(), Some("no"), "until the next change");
    s.change(Change::Remove([4; 32]));
    assert_eq!(s.anchor().refused, None);
}

#[test]
fn a_change_that_never_holds_is_given_up() {
    let mut s = Side::settled();
    s.chain.lock().unwrap().undo = true;
    s.change(Change::Remove([2; 32]));
    s.steps(20);
    assert_eq!(s.asked().len(), usize::from(TRIES));
    assert_eq!((s.access.role(&[2; 32]), s.anchor().pending.len()), (Some(Role::Editor), 0));
    assert!(s.anchor().refused.is_some());
}

#[test]
fn an_invited_reader_goes_by_the_chain_alone() {
    let s = Side::settled();
    let eve: Key = [5; 32];
    let a = Access::open().follow([9; 32], &eve).unwrap();
    assert!(a.guarded() && !a.may_edit() && !a.takes_from(Some(&ME)), "nobody edits until the list is read");
    assert!(a.follow([8; 32], &eve).is_err(), "not another's list");
    let mut tries = 0;
    s.link.leave("lab");
    let mut a = a;
    for _ in 0..2 {
        let seen = s.link.step("lab", a.anchor().unwrap(), &eve, &mut tries).unwrap();
        a = a.saw(&[9; 32], seen, &eve);
    }
    assert!(!a.may_edit() && a.takes_from(Some(&ME)) && a.takes_from(Some(&[2; 32])));
    assert!(a.changed(&eve, Change::Remove(ME)).is_err());
    assert!(s.asked().is_empty());
}

#[test]
fn it_is_all_kept() {
    let dir = std::env::temp_dir().join(format!("nool-chain-kept-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut s = Side::settled();
    s.change(Change::Put([3; 32], member("dan", Role::Admin, 3)));
    s.change(Change::Remove([2; 32]));
    for a in [s.access, mine().publish([9; 32], &ME, MY_CHAIN).unwrap()] {
        a.save(&dir, "lab").unwrap();
        assert_eq!(Access::load(&dir, "lab", &ME).unwrap(), a);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn half_a_key_will_not_do_on_the_chain() {
    let bob = Member { chain: None, ..member("bob", Role::Editor, 2) };
    let alone = mine().changed(&ME, Change::Put([2; 32], bob.clone())).unwrap();
    assert!(alone.publish([9; 32], &ME, MY_CHAIN).is_err());
    let s = Side::settled();
    assert!(s.access.changed(&ME, Change::Put([3; 32], bob.clone())).is_err());
    // One that is on the list already keeps the other half.
    let renamed = s.access.changed(&ME, Change::Put([2; 32], Member { name: "rob".into(), ..bob })).unwrap();
    assert_eq!(renamed.members().unwrap()[&[2; 32]], member("rob", Role::Editor, 2));
    assert!(s.access.guard(&ME, false, "").is_err(), "it stays on the chain");
}
