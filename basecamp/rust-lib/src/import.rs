//! Building a space offline: what an importer needs of the hub, and nothing else. The result is
//! the bytes of a space's state file, which the hub opens like one it wrote itself.

use hashseq::Id;
use hashseq::encoding::encode_hashweb;
use hashseq::value::Value;

use crate::error::HubError;
use crate::kb_edit as edit;
use crate::{kb, space};

/// A board or document of the space being built.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Page(Id);

/// What stands at a U+FFFC in a block's text, in order.
#[derive(Clone, Debug)]
pub enum Embed {
    /// A link to another document of the space.
    Page(Page),
    /// PNG, JPEG, GIF or WebP bytes, at most [`IMAGE_MAX`].
    Image(Vec<u8>),
    /// Rows of plain-text cells.
    Table(Vec<Vec<String>>),
}

#[derive(Clone, Debug, Default)]
pub struct Block {
    pub text: String,
    /// The block's kind register: a list item's (`kb::list_kind`), `lang:<info>`, `quote`.
    pub kind: String,
    /// `codeblock` or `eqblock` over the whole text, or empty.
    pub region: &'static str,
    /// (start, end, kind) in chars.
    pub marks: Vec<(usize, usize, &'static str)>,
    pub embeds: Vec<Embed>,
}

/// The largest picture a peer can be sent: one network frame, with room for its framing.
pub const IMAGE_MAX: usize = crate::net::DEFAULT_MAX_FRAME - 256;

pub struct Space(space::SpaceState);

type Res<T> = Result<T, String>;

fn said<T>(r: Result<T, HubError>) -> Res<T> {
    r.map_err(|e| format!("{e:?}"))
}

impl Default for Space {
    fn default() -> Self {
        Space(space::in_memory())
    }
}

impl Space {
    /// A board on `parent` (the root when none), laid out by the view.
    pub fn board(&mut self, parent: Option<Page>, title: &str) -> Res<Page> {
        let page = said(edit::new_page_kv(&mut self.0, parent.map(|p| p.0)))?;
        said(edit::put_string(&mut self.0, &page, "kind", "board"))?;
        self.title(Page(page), title)
    }

    /// An empty document: [`Space::fill`] writes it, once every page it links to exists.
    pub fn doc(&mut self, parent: Option<Page>, title: &str) -> Res<Page> {
        let page = said(edit::new_page_kv(&mut self.0, parent.map(|p| p.0)))?;
        self.title(Page(page), title)
    }

    fn title(&mut self, page: Page, title: &str) -> Res<Page> {
        said(edit::put_string(&mut self.0, &page.0, "title", title))?;
        Ok(page)
    }

    /// Writes a document's body.
    pub fn fill(&mut self, page: Page, blocks: Vec<Block>) -> Res<()> {
        let sp = &mut self.0;
        let body = said(edit::random_origin())?;
        said(edit::put_ref(sp, &page.0, "body", body))?;
        said(edit::put_string(sp, &page.0, "bodySchema", "tree"))?;
        let body = edit::open_seq(sp, body);
        let mut after = None;
        // A document has at least one block, or there is nothing to click into.
        let blocks = if blocks.is_empty() { vec![Block::default()] } else { blocks };
        for b in blocks {
            let origin = said(edit::random_origin())?;
            let (leaf, atom) = said(edit::link_leaf_after(sp, &body, after, origin))?;
            after = Some(atom);
            write_block(sp, &page.0, &origin, &leaf, b)?;
        }
        Ok(())
    }

    pub fn objects(&self) -> usize {
        self.0.web.object_count()
    }

    /// A hello for this space: how many frames, and their bytes.
    pub fn hello(&self) -> (usize, usize) {
        let frames = crate::sync::hello_frames(&self.0.web, crate::net::DEFAULT_MAX_FRAME);
        (frames.len(), frames.iter().map(Vec::len).sum())
    }

    /// The space's state file.
    pub fn encode(&self) -> Vec<u8> {
        encode_hashweb(&self.0.web)
    }
}

fn write_block(sp: &mut space::SpaceState, page: &Id, origin: &Id, leaf: &Id, b: Block) -> Res<()> {
    let slots = b.text.chars().filter(|c| *c == edit::OBJ_CHAR).count();
    if slots != b.embeds.len() {
        return Err(format!("{slots} embed slots for {} embeds in {:?}", b.embeds.len(), b.text));
    }
    let n = b.text.chars().count();
    let mut at = 0;
    let mut embeds = b.embeds.into_iter();
    for (i, run) in b.text.split(edit::OBJ_CHAR).enumerate() {
        if i > 0 {
            let payload = embed(sp, embeds.next().expect("counted"))?;
            said(edit::insert_ref(sp, leaf, at, payload))?;
            at += 1;
        }
        said(edit::insert_text(sp, leaf, at, run))?;
        at += run.chars().count();
    }
    if !b.kind.is_empty() {
        said(edit::put_string(sp, page, &edit::kind_key(origin), &b.kind))?;
    }
    if !b.region.is_empty() && n > 0 {
        said(edit::mark(sp, leaf, 0, n, b.region, "", true))?;
    }
    for (start, end, kind) in b.marks {
        if start < end && end <= n {
            said(edit::mark(sp, leaf, start, end, kind, "", true))?;
        }
    }
    Ok(())
}

fn embed(sp: &mut space::SpaceState, e: Embed) -> Res<Id> {
    match e {
        Embed::Page(p) => Ok(p.0),
        Embed::Image(bytes) => {
            if bytes.len() > IMAGE_MAX || kb::sniff_image(&bytes).is_none() {
                return Err(format!("not a picture a peer can be sent ({} bytes)", bytes.len()));
            }
            Ok(sp.provide_value(&Value::Bytes(bytes)))
        }
        Embed::Table(rows) => said(edit::filled_table(sp, &rows)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generated::nool_module_types::nool as t;

    #[test]
    fn an_imported_space_reads_like_a_written_one() {
        let mut s = Space::default();
        let board = s.board(None, "Specs").unwrap();
        let (a, b) = (s.doc(Some(board), "A").unwrap(), s.doc(Some(board), "B").unwrap());
        let png = [&[0x89, 0x50, 0x4E, 0x47][..], &[0; 20]].concat();
        s.fill(a, vec![
            Block { text: "## See \u{FFFC} now".into(), marks: vec![(3, 6, "bold")], embeds: vec![Embed::Page(b)], ..Block::default() },
            Block { text: "item".into(), kind: "number:1@4".into(), ..Block::default() },
            Block { text: "\u{FFFC}".into(), embeds: vec![Embed::Table(vec![vec!["x".into(), "".into()], vec!["1".into(), "2".into()]])], ..Block::default() },
            Block { text: "\u{FFFC}".into(), embeds: vec![Embed::Image(png)], ..Block::default() },
            Block { text: "fn x() {}".into(), kind: "lang:rust".into(), region: "codeblock", ..Block::default() },
        ]).unwrap();
        s.fill(b, Vec::new()).unwrap();

        let web = hashseq::encoding::decode_hashweb(&s.encode()).unwrap();
        let page = kb::page_blocks(&web, &a.0).unwrap();
        assert_eq!(page.title, "A");
        let texts: Vec<&str> = page.leaves.iter().map(|l| l.text.as_str()).collect();
        assert_eq!(texts, ["## See \u{FFFC} now", "item", "\u{FFFC}", "\u{FFFC}", "fn x() {}"]);
        assert!(matches!(&page.leaves[0].embeds[0], t::KbEmbed::Page(p) if p.title == "B"));
        assert!(matches!(&page.leaves[2].embeds[0], t::KbEmbed::Table(t) if t.rows[1][1].text == "2"));
        assert!(matches!(&page.tree[1], t::KbNode::MapLeaf(l) if l.leaf.number == 4));
        let cards = kb::canvas(&web);
        assert_eq!(cards.iter().map(|c| c.title.as_str()).collect::<Vec<_>>(), ["Specs", "A", "B"]);
        assert_eq!(cards[1].parent, Some(cards[0].obj.clone()));
    }

    #[test]
    fn embeds_must_match_their_slots() {
        let mut s = Space::default();
        let d = s.doc(None, "D").unwrap();
        assert!(s.fill(d, vec![Block { text: "\u{FFFC}".into(), ..Block::default() }]).is_err());
    }

    /// What a real space costs: `SPACE=/path/to.bin cargo test --release space_costs -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn space_costs() {
        let bytes = std::fs::read(std::env::var("SPACE").expect("set SPACE")).unwrap();
        let time = |what: &str, f: &mut dyn FnMut()| {
            let t = std::time::Instant::now();
            f();
            println!("{what:<22}{:>9.1} ms", t.elapsed().as_secs_f64() * 1e3);
        };
        let mut sp = None;
        time("open", &mut || sp = Some(space::in_memory_with(hashseq::encoding::decode_hashweb(&bytes).unwrap())));
        let mut sp = sp.unwrap();
        let mut cards = Vec::new();
        time("canvas", &mut || cards = kb::canvas(&sp.web));
        time("page tree", &mut || drop(kb::page_tree(&sp.web)));
        let big = cards.iter().max_by_key(|c| c.blocks).unwrap();
        println!("largest page: {} ({} blocks)", big.title, big.blocks);
        let page = Id(big.obj.0);
        let mut leaf = None;
        time("read largest page", &mut || leaf = kb::page_blocks(&sp.web, &page).unwrap().leaves.pop());
        let obj = Id(leaf.unwrap().block.obj.0);
        for _ in 0..3 {
            time("type one character", &mut || {
                edit::edit(&mut sp, &obj, 0, 0, "x").unwrap();
                sp.drain_deltas(usize::MAX);
            });
        }
        time("hello", &mut || drop(crate::sync::hello_frames(&sp.web, crate::net::DEFAULT_MAX_FRAME)));
        let mut n = 0;
        time("save", &mut || n = space::take_for_persist(&mut sp).map_or(0, |s| match s {
            space::Save::All(b) | space::Save::More(_, _, b) => b.len(),
        }));
        println!("{} KiB, {} objects", n / 1024, sp.web.object_count());
    }
}
