//! Writes the frame fixtures for basecamp/tests/e2e (see the README there).
//!
//! Two stores author into the SAME derived object (same kind + origin seed)
//! independently; the third fixture is their merge. Everything is
//! deterministic — fixed origin, fixed text, canonical encoding — so the
//! merged bytes double as the convergence oracle: two hubs that gossip the
//! first two snapshots MUST both report exactly `merged.bin` ("equal op sets
//! ⟺ identical snapshots").
//!
//! Usage: cargo run --example basecamp_e2e_fixtures [out-dir]
//! (default out-dir: basecamp/tests/e2e/fixtures)

use hashseq::encoding::encode_hashweb_ops;
use hashseq::{HashWeb, Id};

fn main() {
    let dir = std::path::PathBuf::from(
        std::env::args()
            .nth(1)
            .unwrap_or_else(|| "basecamp/tests/e2e/fixtures".into()),
    );
    std::fs::create_dir_all(&dir).expect("create fixtures dir");

    let origin = Id([1; 32]);

    let mut a = HashWeb::new();
    let doc = a.create_seq(origin);
    a.seq_mut(&doc)
        .unwrap()
        .insert_batch(0, "saro: hello from the test network\n".chars());

    let mut b = HashWeb::new();
    let doc_b = b.create_seq(origin);
    assert_eq!(doc, doc_b, "same seed, same derived object id");
    b.seq_mut(&doc_b)
        .unwrap()
        .insert_batch(0, "raya: greetings over waku\n".chars());

    let snap_a = encode_hashweb_ops(&a);
    let snap_b = encode_hashweb_ops(&b);
    a.merge(b);
    let merged = encode_hashweb_ops(&a);
    let merged_text: String = a.seq(&doc).unwrap().iter().collect();

    for (name, bytes) in [
        ("snapshot-a.bin", &snap_a),
        ("snapshot-b.bin", &snap_b),
        ("merged.bin", &merged),
    ] {
        std::fs::write(dir.join(name), bytes).expect(name);
        println!("wrote {} ({} bytes)", dir.join(name).display(), bytes.len());
    }
    println!("merged text ({} chars):\n{merged_text}", merged_text.len());
}
