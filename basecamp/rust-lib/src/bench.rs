//! Where a large space spends its time: `SPACE=<file> cargo test --release bench -- --ignored --nocapture`.

use std::time::Instant;

use hashseq::Id;

use crate::error::core_id;
use crate::{kb, kb_edit, space, sync};

fn time<R>(what: &str, n: u32, mut f: impl FnMut() -> R) -> R {
    let mut best = f64::MAX;
    let mut out = None;
    for _ in 0..n {
        let t = Instant::now();
        let r = f();
        best = best.min(t.elapsed().as_secs_f64());
        out = Some(r);
    }
    println!("{:>9.3} ms  {what}", best * 1e3);
    out.expect("n > 0")
}

#[test]
#[ignore = "needs a space file in SPACE"]
fn bench() {
    let bytes = std::fs::read(std::env::var("SPACE").expect("SPACE")).unwrap();
    let web = time("decode the file", 2, || hashseq::encoding::decode_hashweb(&bytes).unwrap());
    let cap = crate::net::DEFAULT_MAX_FRAME;
    let mut a = space::in_memory_with(web.clone());
    let mut b = space::in_memory_with(web);
    println!("{} objects, {} bytes", a.web.object_count(), bytes.len());
    let pages = kb::canvas(&a.web);
    let page: Id = pages.iter().map(|p| core_id(&p.obj)).max_by_key(|p| kb::page_blocks(&a.web, p).map_or(0, |r| r.leaves.len())).unwrap();
    let render = kb::page_blocks(&a.web, &page).unwrap();
    println!("largest page: {} blocks", render.leaves.len());
    let block = core_id(&render.leaves[render.leaves.len() / 2].block.obj);
    time("keystroke: edit", 20, || kb_edit::edit(&mut a, &block, 0, 0, "x").unwrap());
    let mut frames = Vec::new();
    time("keystroke: gather what to send", 20, || {
        kb_edit::edit(&mut a, &block, 0, 0, "x").unwrap();
        frames.push(a.drain_deltas(cap));
    });
    let mut frames = frames.into_iter().flatten();
    time("a peer's keystroke arrives", 20, || space::merge_frame(&mut b, &frames.next().unwrap(), cap).map(drop).unwrap());
    time("render the largest page", 5, || kb::page_blocks(&a.web, &page).unwrap());
    time("where the largest page stands", 5, || crate::version::review(&mut a, &page).unwrap());
    let ann = kb_edit::Actor { author: "ann", at_ms: 0 };
    let v = crate::version::commit(&mut a, &page, None, usize::MAX, &ann, "").unwrap();
    kb_edit::edit(&mut a, &block, 0, 0, "x").unwrap();
    time("where it stands, after a commit and an edit", 5, || crate::version::review(&mut a, &page).unwrap());
    a.versions = Default::default();
    time("read its committed version, the first time", 1, || crate::version::shown(&mut a, &page, &v).unwrap());
    time("the canvas", 3, || kb::canvas(&a.web).len());
    time("the space's DAG", 3, || crate::dag::space_dag(&a.web).len());
    time("missing pictures", 3, || sync::missing_artifacts(&a.web, |_| false, 1).len());
    time("digest", 3, || sync::digest_frame(&a.web));
    time("encode the file", 2, || hashseq::encoding::encode_hashweb(&a.web).len());
    let dir = std::env::temp_dir().join(format!("nool-bench-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("big.bin"), &bytes).unwrap();
    let mut on_disk = space::load_or_create(&dir, "big").unwrap();
    let mut save = |what: &str| {
        let save = time(what, 1, || {
            kb_edit::edit(&mut on_disk, &block, 0, 0, "x").unwrap();
            on_disk.drain_deltas(cap);
            space::take_for_persist(&mut on_disk).unwrap()
        });
        time("  and write it, off the lock", 1, || space::write_state(&dir, "big", &save).unwrap());
        on_disk.saved(&save);
    };
    save("save after a keystroke");
    save("save after another");
    std::fs::remove_dir_all(&dir).unwrap();
    let mut index = std::mem::replace(&mut a.index, crate::index::Index::new(&mut a.web));
    time("missing pictures, kept", 3, || index.lacking(&a.web, |_| false, 1).len());
}
