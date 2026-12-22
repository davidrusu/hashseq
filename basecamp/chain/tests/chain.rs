//! Against a local chain: NODE=http://127.0.0.1:18080 FUNDS=<wallet key> cargo test -- --ignored

use std::time::{Duration, Instant};

use nool_chain::{Config, Link, Error, Member, Space, View, chain_key};

fn config(who: u8, dir: &std::path::Path) -> Config {
    let mut funds = [0; 32];
    hex::decode_to_slice(std::env::var("FUNDS").expect("FUNDS"), &mut funds).unwrap();
    let seed = [who; 32];
    let node = std::env::var("NODE").expect("NODE");
    Config {
        node: Link::Http(node.parse().unwrap()),
        dir: dir.join(who.to_string()),
        seed,
        funds: Some(funds),
        turn: 10,
    }
}

fn member(who: u8, name: &str) -> Member {
    Member {
        key: [who; 32],
        chain: chain_key(&[who; 32]),
        name: name.into(),
    }
}

/// Again while what is wrong is passing, as the service does: runs beside this one share its wallet.
async fn again<T>(f: impl AsyncFn() -> Result<T, Error>) -> T {
    let t = Instant::now();
    loop {
        match f().await {
            Ok(v) => return v,
            Err(e) if e.passing() && t.elapsed() < Duration::from_secs(60) => {
                println!("again: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

async fn until(what: &str, space: &Space, want: impl Fn(&View) -> bool) -> View {
    let t = Instant::now();
    loop {
        let v = space.view().await.unwrap();
        if want(&v) {
            println!("{:>6.1} s  {what}", t.elapsed().as_secs_f64());
            return v;
        }
        assert!(t.elapsed() < Duration::from_secs(90), "{what}: still {v:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a local chain"]
async fn admins_keep_the_list_and_others_follow_it() {
    let dir = tempfile::tempdir().unwrap();
    let [ann, bob, eve] = [1, 2, 3].map(|w| config(w, dir.path()));
    let t = Instant::now();
    let channel = again(async || ann.claim().await).await;
    println!("{:>6.1} s  claimed", t.elapsed().as_secs_f64());
    assert_eq!(ann.admins(channel).await.unwrap(), Some(vec![chain_key(&ann.seed)]));

    // Someone else cannot take it over.
    assert!(eve.configure(channel, &[chain_key(&eve.seed)]).await.is_err());

    let a = Space::open(ann.clone(), channel).await.unwrap();
    a.put(&member(1, "ann")).await.unwrap();
    a.put(&member(2, "bob")).await.unwrap();
    let e = Space::open(eve.clone(), channel).await.unwrap();
    let v = until("a reader sees both", &e, |v| v.members.len() == 2).await;
    assert_eq!(v.members, [member(1, "ann"), member(2, "bob")]);
    until("and that it is final", &e, |v| v.settled).await;
    assert!(matches!(e.put(&member(3, "eve")).await, Err(Error::NotAdmin)));

    // Another admin; both write at once and neither's is lost.
    again(async || a.set_admins(&[chain_key(&ann.seed), chain_key(&bob.seed)]).await).await;
    let b = Space::open(bob.clone(), channel).await.unwrap();
    let (four, five) = (member(4, "dan"), member(5, "fay"));
    let (x, y) = tokio::join!(a.put(&four), b.put(&five));
    x.unwrap();
    y.unwrap();
    until("two admins' writes at once both arrive", &e, |v| v.members.len() == 4).await;
    b.remove(&[4; 32]).await.unwrap();
    until("one is removed by the other admin", &e, |v| v.members.len() == 3).await;

    // Taken off the admins, what one still writes reaches nobody.
    again(async || a.set_admins(&[chain_key(&ann.seed)]).await).await;
    let _ = b.put(&member(6, "bad")).await;
    a.put(&member(7, "gus")).await.unwrap();
    let v = until("a removed admin's write stays out", &e, |v| {
        v.members.iter().any(|m| m.name == "gus")
    })
    .await;
    assert!(v.members.iter().all(|m| m.name != "bad"));
    assert_eq!(v.admins, [chain_key(&ann.seed)]);
}
