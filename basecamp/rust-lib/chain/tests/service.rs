//! The service as the hub calls it. The ones that need a chain: see `chain.rs`.

use std::time::{Duration, Instant};

use nool_chain::{Config, Link, Service, chain_key};
use serde_json::{Value as Json, json};

struct Chain(Service);

impl Chain {
    fn start(who: u8, node: &str, funds: Option<&str>, dir: &std::path::Path) -> Self {
        let key = |k: &str| {
            let mut out = [0; 32];
            hex::decode_to_slice(k, &mut out).unwrap();
            out
        };
        let config = Config {
            node: Link::Http(node.parse().unwrap()),
            dir: dir.join(who.to_string()),
            seed: [who; 32],
            funds: funds.map(key),
            turn: 10,
        };
        Chain(Service::new(config).unwrap())
    }

    fn call(&self, q: Json) -> Json {
        let t = Instant::now();
        let a = self.0.call(&q);
        assert!(t.elapsed() < Duration::from_millis(100), "a call waited: {q}");
        a.unwrap_or_else(|e| json!({ "error": e }))
    }

    fn until(&self, what: &str, want: impl Fn(&Json) -> bool) -> Json {
        let t = Instant::now();
        loop {
            let s = self.call(json!({ "op": "state", "space": "lab" }));
            if want(&s) {
                println!("{:>6.1} s  {what}", t.elapsed().as_secs_f64());
                return s;
            }
            assert!(t.elapsed() < Duration::from_secs(90), "{what}: still {s}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}

fn member(who: u8, name: &str) -> Json {
    json!({ "key": hex::encode([who; 32]), "chain": hex::encode(chain_key(&[who; 32])), "name": name })
}

fn names(s: &Json) -> Vec<&str> {
    s["view"]["members"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|m| m["name"].as_str().unwrap())
        .collect()
}

#[test]
fn without_a_node_it_says_so_and_keeps_what_was_asked() {
    let dir = tempfile::tempdir().unwrap();
    // Nothing listens on port 1.
    let c = Chain::start(1, "http://127.0.0.1:1", None, dir.path());
    let me = c.call(json!({ "op": "me" }));
    assert_eq!(
        me,
        json!({ "chain": hex::encode(chain_key(&[1; 32])), "funded": false })
    );
    assert_eq!(c.call(json!({ "op": "state", "space": "lab" })), Json::Null);
    let claimed = c.call(json!({ "op": "claim", "space": "lab", "member": member(1, "ann") }));
    let s = c.until("no node is told", |s| !s["problem"].is_null());
    assert_eq!(
        (&s["channel"], &s["waiting"], &s["view"]),
        (&claimed["channel"], &json!(1), &Json::Null)
    );
    assert!(
        s["problem"]
            .as_str()
            .unwrap()
            .starts_with("no answer from the blockchain node"),
        "{s}"
    );
    for bad in [
        json!({}),
        json!({ "op": "put", "space": "lab" }),
        json!({ "op": "follow", "space": "x", "channel": "é" }),
    ] {
        assert!(c.call(bad)["error"].is_string());
    }
    c.call(json!({ "op": "leave", "space": "lab" }));
    assert_eq!(c.call(json!({ "op": "state", "space": "lab" })), Json::Null);
}

#[test]
#[ignore = "needs a local chain"]
fn a_space_is_claimed_followed_and_handed_on() {
    let dir = tempfile::tempdir().unwrap();
    let (node, funds) = (std::env::var("NODE").unwrap(), std::env::var("FUNDS").unwrap());
    let start = |who| Chain::start(who, &node, Some(&funds), dir.path());
    let (ann, bob) = (start(11), start(12));
    let claim = json!({ "op": "claim", "space": "lab", "member": member(11, "ann") });
    let channel = ann.call(claim)["channel"].clone();
    ann.call(json!({ "op": "put", "space": "lab", "member": member(12, "bob") }));
    let s = ann.until("claimed, with two on the list", |s| {
        s["waiting"] == 0 && names(s).len() == 2
    });
    assert_eq!((&s["channel"], &s["problem"]), (&channel, &Json::Null));

    // Bob has the invite: he reads the list, and may not change it.
    bob.call(json!({ "op": "follow", "space": "lab", "channel": channel }));
    let s = bob.until("bob sees it", |s| names(s).len() == 2);
    let admin = |s: &Json, name| {
        s["view"]["members"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["name"] == name)
            .unwrap()["admin"]
            == true
    };
    assert!(admin(&s, "ann") && !admin(&s, "bob"));
    bob.call(json!({ "op": "put", "space": "lab", "member": member(13, "eve") }));
    let s = bob.until("bob is refused", |s| s["waiting"] == 0);
    assert_eq!(names(&s).len(), 2);
    assert_eq!(
        (&s["refused"], &s["problem"]),
        (&json!("this key is not an admin of the space"), &Json::Null)
    );

    // Made an admin, he may, without starting again.
    let both = [11, 12].map(|w| hex::encode(chain_key(&[w; 32])));
    ann.call(json!({ "op": "admins", "space": "lab", "admins": both }));
    bob.until("bob is an admin", |s| admin(s, "bob"));
    bob.call(json!({ "op": "put", "space": "lab", "member": member(14, "dan") }));
    ann.until("ann sees whom bob added", |s| names(s).contains(&"dan"));

    // Closed and started again, it is all there.
    drop(ann);
    let ann = start(11);
    ann.call(json!({ "op": "follow", "space": "lab", "channel": channel }));
    ann.until("and after a restart", |s| names(s).len() == 3);
}
