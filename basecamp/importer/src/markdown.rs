//! A chapter's markdown as Nool blocks.

use std::path::Path;

use nool_module::import::{Block, Embed};
use pulldown_cmark::{CodeBlockKind, Event, HeadingLevel, Options, Parser, Tag, TagEnd};

use crate::Book;

const OBJ: char = '\u{FFFC}';

#[derive(Default)]
pub struct Stats {
    pub blocks: usize,
    pub largest: usize,
    pub links: usize,
    pub pictures: usize,
    pub tables: usize,
    pub problems: Vec<String>,
}

/// The document's first heading.
pub fn title(text: &str) -> Option<String> {
    text.lines().find_map(|l| l.strip_prefix("# ")).map(|t| t.trim().replace(['`', '*'], ""))
}

/// What is not the document: the site's generated history, comments, and the first heading,
/// which is the page's title. GitLab's math fencing ($`x`$) becomes plain $x$.
fn prepare(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let (mut fence, mut skipping, mut titled) = (None::<String>, false, false);
    for line in text.lines() {
        let t = line.trim_start();
        if let Some(f) = &fence {
            if t.starts_with(f.as_str()) && t.trim_end().chars().all(|c| f.starts_with(c)) {
                fence = None;
            }
        } else if t.starts_with("<!-- timeline:start") {
            skipping = true;
        } else if t.starts_with("<!-- timeline:end") {
            skipping = false;
            continue;
        } else if !skipping {
            let run: String = t.chars().take_while(|c| *c == '`').collect();
            let tilde: String = t.chars().take_while(|c| *c == '~').collect();
            if run.len() >= 3 && !t[run.len()..].contains('`') {
                fence = Some(run);
            } else if tilde.len() >= 3 {
                fence = Some(tilde);
            } else if !titled && line.starts_with("# ") {
                titled = true;
                continue;
            } else {
                out.push_str(&line.replace("$`", "$").replace("`$", "$"));
                out.push('\n');
                continue;
            }
        }
        if !skipping {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// Where inline text is going: a block, or a table's cell.
#[derive(Default)]
struct Inline {
    text: String,
    chars: usize,
    marks: Vec<(usize, usize, &'static str)>,
    embeds: Vec<Embed>,
}

impl Inline {
    fn push(&mut self, s: &str) {
        self.text.extend(s.chars().filter(|c| *c != OBJ));
        self.chars = self.text.chars().count();
    }
    fn embed(&mut self, e: Embed) {
        self.text.push(OBJ);
        self.chars += 1;
        self.embeds.push(e);
    }
    fn marked(&mut self, s: &str, kind: &'static str) {
        let at = self.chars;
        self.push(s);
        self.marks.push((at, self.chars, kind));
    }
    /// Trims trailing space, keeping the marks inside the text.
    fn trimmed(mut self) -> Self {
        self.text.truncate(self.text.trim_end().len());
        self.chars = self.text.chars().count();
        let n = self.chars;
        self.marks.retain_mut(|m| {
            m.1 = m.1.min(n);
            m.0 < m.1
        });
        self
    }
}

struct List {
    /// The next item's number, when ordered.
    next: Option<u64>,
    /// Whether Nool's own count would give the next item its number.
    counted: bool,
}

struct Link {
    href: String,
    at: usize,
}

struct Walk<'a> {
    book: &'a Book,
    path: &'a Path,
    stats: &'a mut Stats,
    out: Vec<Block>,
    cur: Inline,
    open: Vec<(&'static str, usize)>,
    lists: Vec<List>,
    /// The kind the next text block takes: a list item's first.
    item: Option<String>,
    quotes: usize,
    heading: usize,
    code: Option<String>,
    links: Vec<Link>,
    image: Option<String>,
    table: Vec<Vec<String>>,
    in_table: bool,
    /// Pictures of the current paragraph: each is a block of its own, after the text.
    pictures: Vec<Block>,
}

pub fn blocks(book: &Book, path: &Path, text: &str, stats: &mut Stats) -> Vec<Block> {
    let text = prepare(text);
    let options = Options::ENABLE_TABLES
        | Options::ENABLE_FOOTNOTES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_MATH;
    let mut w = Walk {
        book, path, stats,
        out: Vec::new(), cur: Inline::default(), open: Vec::new(), lists: Vec::new(), item: None,
        quotes: 0, heading: 0, code: None, links: Vec::new(), image: None, table: Vec::new(),
        in_table: false, pictures: Vec::new(),
    };
    for event in Parser::new_ext(&text, options) {
        w.event(event);
    }
    w.flush();
    if let Some(url) = book.url(path) {
        w.out.push(Block { text: format!("Source: {url}"), ..Block::default() });
    }
    w.out
}

impl Walk<'_> {
    fn event(&mut self, event: Event) {
        match event {
            Event::Start(tag) => self.start(tag),
            Event::End(tag) => self.end(tag),
            Event::Text(t) => {
                if let Some(code) = &mut self.code {
                    code.push_str(&t);
                } else if self.image.is_none() {
                    self.cur.push(&t);
                }
            }
            Event::Code(t) => self.cur.marked(&t, "code"),
            Event::InlineMath(t) => self.math(&t),
            Event::DisplayMath(t) if self.in_table => self.math(&t),
            Event::DisplayMath(t) => {
                let tex = t.split_whitespace().collect::<Vec<_>>().join(" ");
                self.flush();
                if !tex.is_empty() {
                    self.push(Block { text: tex, region: "eqblock", ..Block::default() });
                }
            }
            Event::SoftBreak => self.cur.push(" "),
            Event::HardBreak => self.cur.push(if self.in_table { " " } else { "\n" }),
            Event::Rule => self.flush(),
            Event::TaskListMarker(done) => self.cur.push(if done { "☑ " } else { "☐ " }),
            Event::FootnoteReference(n) => self.cur.push(&format!("[{n}]")),
            Event::Html(h) | Event::InlineHtml(h) => self.html(&h),
        }
    }

    fn math(&mut self, tex: &str) {
        let tex = tex.trim();
        // A table's cells are plain text: the TeX is all they can show.
        if self.in_table { self.cur.push(tex) } else { self.cur.marked(tex, "math") }
    }

    /// The few tags the specs use; any other is dropped, and comments with it.
    fn html(&mut self, h: &str) {
        let tag = h.trim().to_ascii_lowercase();
        match tag.trim_end_matches('>').trim_end_matches('/').trim_end() {
            "<br" => self.cur.push(if self.in_table { " " } else { "\n" }),
            // Set small after a space it is a caption, not a script.
            t @ ("<sub" | "<sup") if self.cur.text.ends_with(|c: char| !c.is_whitespace()) => {
                self.cur.push(if t == "<sub" { "_" } else { "^" });
            }
            t if t.starts_with("<details") || t.starts_with("</details") || t.starts_with("</summary") => self.flush(),
            t if t.starts_with("<summary") => {
                // As one HTML block, the summary's text is inside it.
                let inner = h.split_once('>').map_or("", |(_, r)| r).split("</").next().unwrap_or_default().trim();
                self.cur.marked(inner, "bold");
            }
            _ => {}
        }
    }

    fn start(&mut self, tag: Tag) {
        match tag {
            Tag::Paragraph | Tag::HtmlBlock => {}
            Tag::Heading { level, .. } => {
                self.flush();
                self.heading = match level {
                    HeadingLevel::H1 => 1,
                    HeadingLevel::H2 => 2,
                    _ => 3,
                };
                self.cur.push(&format!("{} ", "#".repeat(self.heading)));
            }
            Tag::BlockQuote(_) => {
                self.flush();
                self.quotes += 1;
            }
            Tag::CodeBlock(kind) => {
                self.flush();
                self.code = Some(String::new());
                let info = match kind {
                    CodeBlockKind::Fenced(i) => i.split([' ', ',', '=']).next().unwrap_or_default().to_string(),
                    CodeBlockKind::Indented => String::new(),
                };
                self.links.push(Link { href: info, at: 0 });
            }
            Tag::List(first) => {
                self.flush();
                self.lists.push(List { next: first, counted: first.unwrap_or(1) == 1 });
            }
            Tag::Item => {
                self.flush();
                let level = self.lists.len().saturating_sub(1).min(7);
                if let Some(list) = self.lists.last_mut() {
                    let mut kind = if list.next.is_some() { "number" } else { "bullet" }.to_string();
                    if level > 0 {
                        kind.push_str(&format!(":{level}"));
                    }
                    if let Some(n) = &mut list.next {
                        if !list.counted {
                            kind.push_str(&format!("@{n}"));
                        }
                        *n += 1;
                        list.counted = true;
                    }
                    self.item = Some(kind);
                }
            }
            Tag::FootnoteDefinition(n) => {
                self.flush();
                self.cur.push(&format!("[{n}] "));
            }
            Tag::Table(_) => {
                self.flush();
                self.in_table = true;
                self.table.clear();
            }
            Tag::TableHead | Tag::TableRow => self.table.push(Vec::new()),
            Tag::TableCell => self.cur = Inline::default(),
            Tag::Emphasis => self.open.push(("italic", self.cur.chars)),
            Tag::Strong => self.open.push(("bold", self.cur.chars)),
            Tag::Strikethrough => self.open.push(("strike", self.cur.chars)),
            Tag::Link { dest_url, .. } => self.links.push(Link { href: dest_url.to_string(), at: self.cur.chars }),
            Tag::Image { dest_url, .. } => self.image = Some(dest_url.to_string()),
            _ => {}
        }
    }

    fn end(&mut self, tag: TagEnd) {
        match tag {
            TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::HtmlBlock => self.flush(),
            TagEnd::BlockQuote(_) => {
                self.flush();
                self.quotes = self.quotes.saturating_sub(1);
            }
            TagEnd::CodeBlock => self.end_code(),
            TagEnd::List(_) => {
                self.flush();
                self.lists.pop();
            }
            TagEnd::Item => {
                self.flush();
                // An item that was only a picture or a table has no text to number.
                self.item = None;
            }
            TagEnd::FootnoteDefinition => self.flush(),
            TagEnd::TableCell => {
                let cell = std::mem::take(&mut self.cur);
                if let Some(row) = self.table.last_mut() {
                    row.push(cell.text.trim().to_string());
                }
            }
            TagEnd::Table => {
                self.in_table = false;
                let rows = std::mem::take(&mut self.table);
                self.stats.tables += 1;
                self.push(Block { text: OBJ.to_string(), embeds: vec![Embed::Table(rows)], ..Block::default() });
            }
            TagEnd::Emphasis | TagEnd::Strong | TagEnd::Strikethrough => {
                if let Some((kind, at)) = self.open.pop() {
                    if at < self.cur.chars {
                        self.cur.marks.push((at, self.cur.chars, kind));
                    }
                }
            }
            TagEnd::Link => self.end_link(),
            TagEnd::Image => {
                if let Some(href) = self.image.take() {
                    self.picture(&href);
                }
            }
            _ => {}
        }
    }

    fn end_code(&mut self) {
        let mut text = self.code.take().unwrap_or_default();
        text.truncate(text.trim_end().len());
        let lang = self.links.pop().map(|l| l.href).unwrap_or_default();
        self.item = None;
        if lang == "mermaid" {
            match self.book.mermaid(&text) {
                Ok(bytes) => {
                    self.stats.pictures += 1;
                    return self.push(Block { text: OBJ.to_string(), embeds: vec![Embed::Image(bytes)], ..Block::default() });
                }
                Err(e) => self.problem(&format!("diagram kept as its source: {e}")),
            }
        }
        if !text.is_empty() {
            let kind = if lang.is_empty() || lang == "text" { String::new() } else { format!("lang:{lang}") };
            let text = text.replace(OBJ, "");
            self.push(Block { text, kind, region: "codeblock", ..Block::default() });
        }
    }

    /// A link to a chapter becomes a page link; one within this document, its text; any
    /// other, its text and address.
    fn end_link(&mut self) {
        let Some(Link { href, at }) = self.links.pop() else { return };
        if href.starts_with('#') {
            return;
        }
        let shown: String = self.cur.text.chars().skip(at).collect();
        let (mut url, mut page) = (href.clone(), None);
        if !href.contains("://") && !href.starts_with("mailto:") {
            let path = self.book.resolve(self.path, &href);
            if path == self.path {
                return;
            }
            page = self.book.page(&path);
            url = self.book.url(&path).unwrap_or(href);
        }
        if let Some(page) = page {
            self.stats.links += 1;
            if !self.in_table && self.heading == 0 {
                // The link shows the page's title: its own words would say it twice.
                let cut = self.cur.text.char_indices().nth(at).map_or(self.cur.text.len(), |(i, _)| i);
                if !shown.contains(OBJ) {
                    self.cur.text.truncate(cut);
                    self.cur.chars = at;
                    self.cur.marks.retain(|m| m.1 <= at);
                }
                self.cur.embed(Embed::Page(page));
            }
            return;
        }
        let bare = url.trim_start_matches("mailto:");
        if !self.in_table && shown != bare && !shown.contains(bare) {
            self.cur.push(&format!(" ({bare})"));
        }
    }

    fn picture(&mut self, href: &str) {
        if self.in_table || href.contains("://") || href.starts_with("data:") {
            if href.contains("://") {
                self.cur.push(href);
            }
            return;
        }
        match self.book.picture(&self.book.resolve(self.path, href)) {
            Ok(bytes) => {
                self.stats.pictures += 1;
                self.pictures.push(Block { text: OBJ.to_string(), embeds: vec![Embed::Image(bytes)], ..Block::default() });
            }
            Err(e) => self.problem(&format!("picture {href}: {e}")),
        }
    }

    fn problem(&mut self, what: &str) {
        self.stats.problems.push(format!("{}: {what}", self.path.display()));
    }

    /// Ends the text block being written, then its pictures.
    fn flush(&mut self) {
        let cur = std::mem::take(&mut self.cur).trimmed();
        self.open.clear();
        let heading = std::mem::take(&mut self.heading);
        if cur.chars > 0 && !(heading > 0 && cur.chars <= heading) {
            let kind = match self.item.take() {
                Some(k) if !k.is_empty() => k,
                _ if self.quotes > 0 && heading == 0 => "quote".into(),
                _ => String::new(),
            };
            let listed = kind.starts_with("bullet") || kind.starts_with("number");
            if !listed {
                self.interrupt();
            }
            self.out.push(Block { text: cur.text, kind, marks: cur.marks, embeds: cur.embeds, ..Block::default() });
        }
        for p in std::mem::take(&mut self.pictures) {
            self.push(p);
        }
    }

    /// A block that is no list item: the lists it stands in count on from where they were.
    fn push(&mut self, b: Block) {
        self.interrupt();
        self.out.push(b);
    }

    fn interrupt(&mut self) {
        for l in &mut self.lists {
            l.counted = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nool_module::import::Space;
    use std::collections::HashMap;

    fn read(md: &str) -> (Vec<Block>, Stats) {
        let page = Space::default().doc(None, "B").unwrap();
        let pages = HashMap::from([("a/b.md".into(), page)]);
        let book = Book { root: "/none".into(), link: None, diagrams: None, pages };
        let mut stats = Stats::default();
        (blocks(&book, Path::new("a/a.md"), md, &mut stats), stats)
    }

    fn texts(b: &[Block]) -> Vec<(&str, &str)> {
        b.iter().map(|b| (b.kind.as_str(), b.text.as_str())).collect()
    }

    #[test]
    fn the_title_and_the_generated_history_are_left_out() {
        let (b, _) = read("# T\n\n<!-- timeline:start -->\n\n## Timeline\n\n- x\n\n<!-- timeline:end -->\n\n# One\n\n#### Deep\n\n```sh\n# not a heading\n```\n");
        assert_eq!(texts(&b), [("", "# One"), ("", "### Deep"), ("lang:sh", "# not a heading")]);
    }

    #[test]
    fn lists_nest_and_count_on_past_other_blocks() {
        let (b, _) = read("1. a\n   - x\n   - y\n\n   ```\n   code\n   ```\n2. b\n3. c\n");
        assert_eq!(texts(&b), [("number", "a"), ("bullet:1", "x"), ("bullet:1", "y"), ("", "code"), ("number@2", "b"), ("number", "c")]);
        assert_eq!(b[3].region, "codeblock");
    }

    #[test]
    fn scripts_are_marked_and_captions_are_not() {
        let (b, _) = read("x<sub>2</sub>\n\n> <sub>Figure 1</sub>\n");
        assert_eq!(texts(&b), [("", "x_2"), ("quote", "Figure 1")]);
    }

    #[test]
    fn math_in_both_fencings_and_styles() {
        let (b, _) = read("é $`a_{b}`$ and $x*y$ **bold _both_**\n\n$$\nE =\nmc^2\n$$\n\n> q\n");
        assert_eq!(b[0].text, "é a_{b} and x*y bold both");
        assert_eq!(b[0].marks, [(2, 7, "math"), (12, 15, "math"), (21, 25, "italic"), (16, 25, "bold")]);
        assert_eq!((b[1].region, b[1].text.as_str()), ("eqblock", "E = mc^2"));
        assert_eq!(texts(&b[2..]), [("quote", "q")]);
    }

    #[test]
    fn links_to_chapters_become_page_links() {
        let (b, s) = read("See [the **b**](b.md#x), [here](#y) and [w](https://w.org).\n\n| a | b |\n| - | - |\n| [t](b.md) | $x$ |\n");
        assert_eq!(b[0].text, "See \u{FFFC}, here and w (https://w.org).");
        assert!(matches!(b[0].embeds[..], [Embed::Page(_)]));
        assert!(matches!(&b[1].embeds[..], [Embed::Table(r)] if r[1] == ["t", "x"]));
        assert_eq!((s.links, s.tables), (2, 1));
    }

    #[test]
    fn a_missing_picture_is_reported_not_fatal() {
        let (b, s) = read("before ![alt](x.png) after\n");
        assert_eq!(b[0].text, "before  after");
        assert_eq!(s.problems.len(), 1);
    }
}
