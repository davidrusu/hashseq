//! nool-import: an mdBook (a folder of markdown with a SUMMARY.md) as a Nool space.
//!
//!     nool-import <book/src> <out.bin> [--link <url prefix>] [--diagrams <dir>]
//!
//! Chapters become documents and the headings above them boards, as SUMMARY.md nests them;
//! markdown the summary leaves out but a folder holds goes on an "Appendices" board beside it.
//! Links between chapters become page links. `--link` is where the book is browsable (each
//! document ends with its source there). `--diagrams` holds pictures drawn ahead of time for
//! what Nool cannot draw: `<path with _>.png` for an SVG, `<hash>.png` for a mermaid fence,
//! whose source is left there as `<hash>.mmd` when the picture is missing: run once, draw
//! them (mmdc), run again.

mod markdown;
mod picture;

use std::collections::{BTreeMap, HashMap};
use std::path::{Component, Path, PathBuf};

use nool_module::import::{Page, Space};

type Res<T> = Result<T, String>;

/// The book as the importer sees it: what a document's links and pictures resolve against.
pub struct Book {
    root: PathBuf,
    link: Option<String>,
    diagrams: Option<PathBuf>,
    /// Documents by their path in the book.
    pages: HashMap<PathBuf, Page>,
}

impl Book {
    /// `href` as written in the document at `from`, as a path in the book.
    pub fn resolve(&self, from: &Path, href: &str) -> PathBuf {
        let path = href.split(['#', '?']).next().unwrap_or_default().replace("%20", " ");
        let joined = match path.strip_prefix('/') {
            Some(rooted) => PathBuf::from(rooted),
            None => from.parent().unwrap_or(Path::new("")).join(path),
        };
        let mut out = PathBuf::new();
        for c in joined.components() {
            match c {
                Component::ParentDir => {
                    out.pop();
                }
                Component::Normal(p) => out.push(p),
                _ => {}
            }
        }
        out
    }

    pub fn page(&self, path: &Path) -> Option<Page> {
        self.pages.get(path).copied()
    }

    /// Where `path` can be read on the web.
    pub fn url(&self, path: &Path) -> Option<String> {
        self.link.as_ref().map(|l| format!("{}/{}", l.trim_end_matches('/'), path.display()))
    }

    /// A picture of the book, sized for a document. An SVG is its drawing in `diagrams`.
    pub fn picture(&self, path: &Path) -> Res<Vec<u8>> {
        if path.extension().is_some_and(|e| e == "svg") {
            let name = format!("{}.png", path.display().to_string().replace('/', "_"));
            return self.diagram(&name);
        }
        // Never outside the book, whatever a link says.
        let full = self.root.join(path).canonicalize().map_err(|e| format!("{}: {e}", path.display()))?;
        if !full.starts_with(&self.root) {
            return Err(format!("{} leaves the book", path.display()));
        }
        picture::fit(&std::fs::read(full).map_err(|e| e.to_string())?)
    }

    /// A mermaid fence's picture.
    pub fn mermaid(&self, source: &str) -> Res<Vec<u8>> {
        // FNV-1a: a name that only changes with the source.
        let hash = source.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100000001b3));
        self.diagram(&format!("{hash:016x}.png")).inspect_err(|_| {
            if let Some(dir) = &self.diagrams {
                let _ = std::fs::write(dir.join(format!("{hash:016x}.mmd")), source);
            }
        })
    }

    fn diagram(&self, name: &str) -> Res<Vec<u8>> {
        let dir = self.diagrams.as_ref().ok_or("no --diagrams")?;
        picture::fit(&std::fs::read(dir.join(name)).map_err(|e| format!("{name}: {e}"))?)
    }
}

/// A line of SUMMARY.md: a chapter, or a board when it names no file (or a README, an index).
struct Entry {
    depth: usize,
    title: String,
    path: Option<PathBuf>,
}

fn summary(text: &str) -> Vec<Entry> {
    let mut out = Vec::new();
    for line in text.lines() {
        let body = line.trim_start();
        let indent = line.len() - body.len();
        let Some(item) = body.strip_prefix("- ").or(body.strip_prefix("* ")).or(body.starts_with('[').then_some(body)) else {
            continue;
        };
        let Some(split) = item.rfind("](") else { continue };
        let title = item[1..split].replace("\\[", "[").replace("\\]", "]");
        let href = item[split + 2..].trim_end_matches(')').trim_start_matches("./");
        out.push(Entry {
            depth: indent / 2,
            title,
            path: (!href.is_empty()).then(|| PathBuf::from(href)),
        });
    }
    out
}

fn is_index(path: &Path) -> bool {
    path.file_name().is_some_and(|n| n == "README.md" || n == "SUMMARY.md")
}

/// Every markdown file under `dir`, in the book's terms.
fn markdown_files(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Res<()> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| !t.is_symlink()))
        .map(|e| e.path())
        .collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            markdown_files(root, &p, out)?;
        } else if p.extension().is_some_and(|e| e == "md") {
            out.push(p.strip_prefix(root).expect("under the root").to_path_buf());
        }
    }
    Ok(())
}

/// Lays out boards and documents; the documents are filled once all exist.
fn arrange(space: &mut Space, book: &mut Book, entries: &[Entry]) -> Res<Vec<(PathBuf, Page)>> {
    let mut docs = Vec::new();
    // The board each depth is under; None is the root.
    let mut stack: Vec<Option<Page>> = vec![None];
    let mut board_of_dir: HashMap<PathBuf, Option<Page>> = HashMap::new();
    for (i, e) in entries.iter().enumerate() {
        stack.truncate(e.depth + 1);
        while stack.len() <= e.depth {
            stack.push(*stack.last().expect("the root"));
        }
        let parent = *stack.last().expect("the root");
        let holds = entries.get(i + 1).is_some_and(|n| n.depth > e.depth);
        let doc = e.path.as_ref().filter(|p| !is_index(p) && book.root.join(p).is_file());
        match doc {
            Some(path) => {
                let page = space.doc(parent, &e.title)?;
                book.pages.insert(path.clone(), page);
                docs.push((path.clone(), page));
                let dir = path.parent().unwrap_or(Path::new("")).to_path_buf();
                board_of_dir.entry(dir).or_insert(parent);
                // Chapters under a chapter sit beside it: a document holds no cards.
                stack.push(parent);
            }
            // What is current needs no board of its own between its topic and its documents.
            None if holds && e.title == "Merged" => stack.push(parent),
            None if holds => {
                let board = space.board(parent, &e.title)?;
                if let Some(p) = &e.path {
                    board_of_dir.insert(p.parent().unwrap_or(Path::new("")).to_path_buf(), Some(board));
                }
                stack.push(Some(board));
            }
            None => stack.push(parent),
        }
    }

    // What the summary leaves out, by folder, on one board beside that folder's documents.
    let mut files = Vec::new();
    markdown_files(&book.root, &book.root, &mut files)?;
    let mut rest: BTreeMap<PathBuf, Vec<PathBuf>> = BTreeMap::new();
    for f in files {
        if !is_index(&f) && !book.pages.contains_key(&f) {
            rest.entry(f.parent().unwrap_or(Path::new("")).to_path_buf()).or_default().push(f);
        }
    }
    let mut appendices: HashMap<Option<Page>, Page> = HashMap::new();
    for (dir, files) in rest {
        let home = dir.ancestors().find_map(|a| board_of_dir.get(a)).copied().flatten();
        for f in files {
            let parent = match (home, appendices.get(&home)) {
                (None, _) => None,
                (_, Some(a)) => Some(*a),
                _ => {
                    let a = space.board(home, "Appendices")?;
                    appendices.insert(home, a);
                    Some(a)
                }
            };
            let text = std::fs::read_to_string(book.root.join(&f)).map_err(|e| e.to_string())?;
            let page = space.doc(parent, &markdown::title(&text).unwrap_or_else(|| f.display().to_string()))?;
            book.pages.insert(f.clone(), page);
            docs.push((f, page));
        }
    }
    Ok(docs)
}

fn run() -> Res<()> {
    let mut args = std::env::args().skip(1);
    let (mut link, mut diagrams, mut at) = (None, None, Vec::new());
    while let Some(a) = args.next() {
        match a.as_str() {
            "--link" => link = args.next(),
            "--diagrams" => diagrams = args.next().map(PathBuf::from),
            _ => at.push(PathBuf::from(a)),
        }
    }
    let [root, out] = at.as_slice() else {
        return Err("usage: nool-import <book/src> <out.bin> [--link <url prefix>] [--diagrams <dir>]".into());
    };
    if out.exists() {
        return Err(format!("{} exists: a space is never overwritten", out.display()));
    }
    let root = root.canonicalize().map_err(|e| format!("{}: {e}", root.display()))?;
    let toc = std::fs::read_to_string(root.join("SUMMARY.md")).map_err(|e| format!("SUMMARY.md: {e}"))?;
    let mut book = Book { root, link, diagrams, pages: HashMap::new() };
    let mut space = Space::default();
    let docs = arrange(&mut space, &mut book, &summary(&toc))?;

    let mut stats = markdown::Stats::default();
    for (path, page) in &docs {
        let text = std::fs::read_to_string(book.root.join(path)).map_err(|e| format!("{}: {e}", path.display()))?;
        let blocks = markdown::blocks(&book, path, &text, &mut stats);
        stats.blocks += blocks.len();
        stats.largest = stats.largest.max(blocks.len());
        space.fill(*page, blocks).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    let bytes = space.encode();
    std::fs::write(out, &bytes).map_err(|e| e.to_string())?;
    let (frames, size) = space.hello();
    for p in &stats.problems {
        eprintln!("{p}");
    }
    println!(
        "{} documents, {} blocks (largest {}), {} page links, {} pictures, {} tables, {} problems",
        docs.len(), stats.blocks, stats.largest, stats.links, stats.pictures, stats.tables, stats.problems.len()
    );
    println!("{} objects, {} KiB; a hello is {frames} frames, {} KiB", space.objects(), bytes.len() / 1024, size / 1024);
    Ok(())
}

fn main() {
    if let Err(e) = run() {
        eprintln!("nool-import: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summaries_nest() {
        let e = summary("# Summary\n\n[Intro](README.md)\n\n- [A]()\n  - [\\[X\\] B](a/b.md)\n");
        let got: Vec<_> = e.iter().map(|e| (e.depth, e.title.as_str(), e.path.is_some())).collect();
        assert_eq!(got, [(0, "Intro", true), (0, "A", false), (1, "[X] B", true)]);
    }

    #[test]
    fn links_resolve_inside_the_book() {
        let b = Book { root: "/b".into(), link: None, diagrams: None, pages: HashMap::new() };
        assert_eq!(b.resolve(Path::new("a/b/c.md"), "../d.md#x"), Path::new("a/d.md"));
        assert_eq!(b.resolve(Path::new("a/c.md"), "/d.md"), Path::new("d.md"));
        assert_eq!(b.resolve(Path::new("a/c.md"), "../../../etc/x.png"), Path::new("etc/x.png"));
    }
}
