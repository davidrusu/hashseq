//! Markdown paste → kb blocks: what `kb_paste_markdown` authors. Mark offsets are in chars
//! (the hub's unit) over the block's final text.

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mark {
    pub start: usize,
    pub end: usize,
    pub kind: &'static str,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Block {
    pub text: String,
    /// "bullet" / "number" / "".
    pub list_kind: &'static str,
    /// "codeblock" / "eqblock" / "".
    pub region: &'static str,
    /// The fence's info string, for code blocks.
    pub lang: String,
    pub marks: Vec<Mark>,
    /// A pipe table's cells, row by row (header first, the `---` row dropped); the block's
    /// text is then empty and the table is its only content.
    pub table: Vec<Vec<String>>,
}

/// A pipe table row's cells: `| a | b |` → ["a", "b"]; inline markdown is dropped (cells are
/// plain text). None when the line is not a row.
fn table_row(line: &str) -> Option<Vec<String>> {
    let t = line.trim();
    if !t.starts_with('|') || t.len() < 2 {
        return None;
    }
    let inner = t.strip_prefix('|')?;
    let inner = inner.strip_suffix('|').unwrap_or(inner);
    Some(inner.split('|').map(|c| parse_inline(c.trim()).0).collect())
}

fn is_table_rule(cells: &[String]) -> bool {
    !cells.is_empty()
        && cells.iter().all(|c| {
            let c = c.trim();
            !c.is_empty() && c.trim_matches(':').chars().all(|ch| ch == '-') && c.contains('-')
        })
}

/// How far a closing delimiter or link tail is looked for: inline spans are short, and an
/// unbounded search made a delimiter-heavy paste quadratic (it runs under the space lock).
const SEARCH_WINDOW: usize = 2048;

/// Inline markdown: `**bold**`, `*italic*` / `_italic_`, `` `code` ``, `$math$` become text +
/// marks; `[text](url)` becomes "text (url)"; bare URLs stay verbatim. Delimiters don't nest;
/// unterminated, empty or non-flanking ones stay literal, so ordinary prose survives
/// (`my_var`, `2 * 3`, `$5 and $10`).
pub(crate) fn parse_inline(input: &str) -> (String, Vec<Mark>) {
    let mut out = String::with_capacity(input.len());
    let mut n_out = 0usize; // out's length in chars
    let mut marks = Vec::new();
    let mut prev: Option<char> = None; // the input char before `i`
    let mut i = 0;
    while i < input.len() {
        let rest = &input[i..];
        if let Some((inner, used, kind)) = delimited(rest, prev) {
            let n = inner.chars().count();
            out.push_str(inner);
            marks.push(Mark { start: n_out, end: n_out + n, kind });
            n_out += n;
            prev = rest[..used].chars().next_back();
            i += used;
            continue;
        }
        if rest.starts_with("http://") || rest.starts_with("https://") {
            let n = rest.find(char::is_whitespace).unwrap_or(rest.len());
            out.push_str(&rest[..n]);
            n_out += rest[..n].chars().count();
            prev = rest[..n].chars().next_back();
            i += n;
            continue;
        }
        if let Some((text, url, used)) = link(rest) {
            let shown = if url.is_empty() || url == text { text.to_string() } else { format!("{text} ({url})") };
            n_out += shown.chars().count();
            out.push_str(&shown);
            prev = Some(')');
            i += used;
            continue;
        }
        let c = rest.chars().next().expect("i < len");
        out.push(c);
        n_out += 1;
        prev = Some(c);
        i += c.len_utf8();
    }
    (out, marks)
}

/// A delimited span at the start of `rest`: (inner, bytes used, mark kind).
fn delimited(rest: &str, prev: Option<char>) -> Option<(&str, usize, &'static str)> {
    const DELIMS: [(&str, &str); 5] = [("**", "bold"), ("`", "code"), ("$", "math"), ("*", "italic"), ("_", "italic")];
    let (delim, kind) = DELIMS.iter().copied().find(|(d, _)| rest.starts_with(d))?;
    let body = &rest[delim.len()..];
    let first = body.chars().next()?;
    let word = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric());
    if kind != "code" {
        // Opens only against content: "2 * 3" and "a $ b" are prose.
        if first.is_whitespace() {
            return None;
        }
        // Intraword `_` / `*` is part of the word (snake_case, a*b).
        if delim != "**" && delim != "$" && word(prev) {
            return None;
        }
    }
    let window = &body[..floor_char_boundary(body, SEARCH_WINDOW)];
    let mut from = 0;
    while let Some(off) = window[from..].find(delim) {
        let close = from + off;
        from = close + delim.len();
        if close == 0 {
            return None;
        }
        let inner = &body[..close];
        let after = body[close + delim.len()..].chars().next();
        let ok = match kind {
            "code" => true,
            // pandoc: no space inside the closing $, and not "$10"-style money after it.
            "math" => !inner.ends_with(char::is_whitespace) && !after.is_some_and(|c| c.is_ascii_digit()),
            "bold" => !inner.ends_with(char::is_whitespace),
            _ => !inner.ends_with(char::is_whitespace) && !word(after),
        };
        if ok {
            return Some((inner, 2 * delim.len() + close, kind));
        }
    }
    None
}

/// `[text](url)` at the start of `rest`: (text, url, bytes used).
fn link(rest: &str) -> Option<(&str, &str, usize)> {
    let body = rest.strip_prefix('[')?;
    let window = &body[..floor_char_boundary(body, SEARCH_WINDOW)];
    let rb = window.find(']')?;
    let tail = body[rb + 1..].strip_prefix('(')?;
    let rp = tail[..floor_char_boundary(tail, SEARCH_WINDOW)].find(')')?;
    Some((&body[..rb], &tail[..rp], 1 + rb + 2 + rp + 1))
}

fn floor_char_boundary(s: &str, max: usize) -> usize {
    if s.len() <= max {
        return s.len();
    }
    let mut n = max;
    while !s.is_char_boundary(n) {
        n -= 1;
    }
    n
}

/// A heading line's level (deeper than 3 reads as 3) and text.
fn heading(line: &str) -> Option<(usize, &str)> {
    let n = line.bytes().take_while(|b| *b == b'#').count();
    let rest = &line[n..];
    ((1..=6).contains(&n) && rest.starts_with(char::is_whitespace)).then(|| (n.min(3), rest.trim()))
}

fn bullet(line: &str) -> Option<&str> {
    let mut cs = line.chars();
    let (Some(m), Some(sp)) = (cs.next(), cs.next()) else { return None };
    (matches!(m, '-' | '*' | '+') && sp.is_whitespace()).then(|| line[1..].trim())
}

fn numbered(line: &str) -> Option<&str> {
    let n = line.bytes().take_while(u8::is_ascii_digit).count();
    let rest = &line[n..];
    let mut cs = rest.chars();
    let (Some(d), Some(sp)) = (cs.next(), cs.next()) else { return None };
    ((1..=3).contains(&n) && matches!(d, '.' | ')') && sp.is_whitespace()).then(|| rest[1..].trim())
}

/// A markdown document as kb blocks: fenced code, `$$` display math, headings (their "# "
/// to "### " prefix on a plain block), list items (one block each: kb lists are per-item kind
/// registers) and blank-line-separated paragraphs.
pub(crate) fn parse(md: &str) -> Vec<Block> {
    let lines: Vec<&str> = md.lines().collect();
    let mut blocks = Vec::new();
    let mut para: Vec<&str> = Vec::new();
    let flush = |para: &mut Vec<&str>, blocks: &mut Vec<Block>| {
        if para.is_empty() {
            return;
        }
        let (text, marks) = parse_inline(&para.join(" "));
        blocks.push(Block { text, marks, ..Block::default() });
        para.clear();
    };

    let mut li = 0;
    while li < lines.len() {
        let t = lines[li].trim();
        li += 1;

        let ticks = t.bytes().take_while(|b| *b == b'`').count();
        let info = &t[ticks..];
        // ```one line``` is code, too; other text with backticks in it opens no fence.
        let one_line = info.strip_suffix(&t[..ticks]).filter(|code| ticks >= 3 && !code.contains('`') && !code.trim().is_empty());
        if let Some(code) = one_line {
            flush(&mut para, &mut blocks);
            blocks.push(Block { text: code.trim().into(), region: "codeblock", ..Block::default() });
            continue;
        }
        if ticks >= 3 && !info.contains('`') {
            flush(&mut para, &mut blocks);
            let closes = |l: &str| l.trim().len() >= ticks && l.trim().bytes().all(|b| b == b'`');
            let mut code = Vec::new();
            while li < lines.len() && !closes(lines[li]) {
                code.push(lines[li]);
                li += 1;
            }
            li += 1; // the closing fence
            let text = code.join("\n");
            if !text.is_empty() {
                blocks.push(Block { text, region: "codeblock", lang: info.trim().into(), ..Block::default() });
            }
            continue;
        }
        // Display math, up to the next `$$`; one that never closes is prose.
        let opened = t.strip_prefix("$$").filter(|first| first.contains("$$") || lines[li..].iter().any(|l| l.contains("$$")));
        if let Some(first) = opened {
            flush(&mut para, &mut blocks);
            let mut tex = String::new();
            let mut line = first;
            let after = loop {
                if let Some((end, after)) = line.split_once("$$") {
                    tex.push_str(end);
                    break after.trim();
                }
                tex.push_str(line);
                tex.push(' ');
                line = lines[li];
                li += 1;
            };
            // What follows on the line is a paragraph of its own.
            if !after.is_empty() {
                para.push(after);
            }
            let text = tex.trim().to_string();
            if !text.is_empty() {
                blocks.push(Block { text, region: "eqblock", ..Block::default() });
            }
            continue;
        }
        if t.is_empty() {
            flush(&mut para, &mut blocks);
            continue;
        }
        // A pipe table: a header row, then a `---` rule row, then body rows.
        if let (Some(head), Some(rule)) = (table_row(t), lines.get(li).and_then(|l| table_row(l))) {
            if is_table_rule(&rule) {
                flush(&mut para, &mut blocks);
                li += 1;
                let mut rows = vec![head];
                while li < lines.len() {
                    let Some(row) = table_row(lines[li]) else { break };
                    rows.push(row);
                    li += 1;
                }
                let cols = rows.iter().map(|r| r.len()).max().unwrap_or(1);
                for r in &mut rows {
                    r.resize(cols, String::new());
                }
                blocks.push(Block { table: rows, ..Block::default() });
                continue;
            }
        }
        if let Some((level, rest)) = heading(t) {
            flush(&mut para, &mut blocks);
            let (text, mut marks) = parse_inline(rest);
            for m in &mut marks {
                m.start += level + 1;
                m.end += level + 1;
            }
            blocks.push(Block { text: format!("{} {text}", "#".repeat(level)), marks, ..Block::default() });
            continue;
        }
        let item = bullet(t).map(|r| ("bullet", r)).or_else(|| numbered(t).map(|r| ("number", r)));
        if let Some((list_kind, rest)) = item {
            flush(&mut para, &mut blocks);
            let (text, marks) = parse_inline(rest);
            blocks.push(Block { text, marks, list_kind, ..Block::default() });
            continue;
        }
        para.push(t);
    }
    flush(&mut para, &mut blocks);
    blocks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_marks_land_on_char_offsets() {
        let (text, marks) = parse_inline("é **bold** `c` [link](http://x) $x^2$ a_b");
        assert_eq!(text, "é bold c link (http://x) x^2 a_b");
        assert_eq!(
            marks,
            vec![
                Mark { start: 2, end: 6, kind: "bold" },
                Mark { start: 7, end: 8, kind: "code" },
                Mark { start: 25, end: 28, kind: "math" },
            ]
        );
    }

    #[test]
    fn pipe_tables_become_tables() {
        let b = parse("Intro\n\n| A | **B** |\n| --- | :-: |\n| 1 | 2 |\n| 3 |\n\nafter | not a table\n");
        assert_eq!(b.len(), 3);
        assert_eq!(b[0].text, "Intro");
        assert_eq!(b[1].table, vec![vec!["A", "B"], vec!["1", "2"], vec!["3", ""]]);
        assert_eq!(b[1].text, "");
        assert_eq!(b[2].text, "after | not a table");
        // A lone pipe row without a rule is prose.
        assert_eq!(parse("| just | text |")[0].text, "| just | text |");
    }

    #[test]
    fn fences_and_math_end_where_they_end() {
        let read = |md: &str| parse(md).into_iter().map(|b| (b.region, b.text)).collect::<Vec<_>>();
        let s = String::from;
        assert_eq!(read("```let x = 1;```\n\nafter"), vec![("codeblock", s("let x = 1;")), ("", s("after"))]);
        assert_eq!(read("````md\n```rust\nx\n```\n````\nafter"), vec![("codeblock", s("```rust\nx\n```")), ("", s("after"))]);
        assert_eq!(read("```\na\n```b\n```"), vec![("codeblock", s("a\n```b"))]);
        assert_eq!(read("$$x$$ is the point"), vec![("eqblock", s("x")), ("", s("is the point"))]);
        assert_eq!(read("$$\nx\n+ y $$ so\nit goes"), vec![("eqblock", s("x + y")), ("", s("so it goes"))]);
        assert_eq!(read("$$ is money\n\nand more"), vec![("", s("$$ is money")), ("", s("and more"))]);
    }

    #[test]
    fn prose_survives() {
        for prose in [
            "my_var and other_var",
            "2 * 3 * 4",
            "costs $5 and $10",
            "https://x.org/a_b/c_d and *",
            "a*b*c",
        ] {
            let (text, marks) = parse_inline(prose);
            assert_eq!((text.as_str(), marks.len()), (prose, 0), "{prose}");
        }
        assert_eq!(parse_inline("_it_ and *it*").1.len(), 2);
    }

    #[test]
    fn delimiter_heavy_input_stays_linear() {
        // Quadratic before: every `[` and every mark rescanned the rest of the input.
        // The bound is loose so a loaded machine does not fail it.
        let big = "[x] *a ".repeat(40_000);
        let t = std::time::Instant::now();
        let (text, _) = parse_inline(&big);
        assert!(text.len() > 100_000);
        assert!(t.elapsed() < std::time::Duration::from_secs(15), "{:?}", t.elapsed());
    }

    #[test]
    fn unterminated_and_empty_delimiters_stay_literal() {
        assert_eq!(parse_inline("**unterminated").0, "**unterminated");
        assert_eq!(parse_inline("a ** b").0, "a ** b");
        assert_eq!(parse_inline("$$").0, "$$");
    }

    #[test]
    fn documents_split_into_kb_blocks() {
        let md = "# Title *it*\n\npara one\nstill one\n\n- a\n2. b\n\n```rs\nfn x() {}\n```\n$$\nE = mc^2\n$$\n";
        let b = parse(md);
        assert_eq!(b.len(), 6);
        assert_eq!(b[0].text, "# Title it");
        assert_eq!(b[0].marks, vec![Mark { start: 8, end: 10, kind: "italic" }]);
        assert_eq!(b[1].text, "para one still one");
        assert_eq!((b[2].list_kind, b[2].text.as_str()), ("bullet", "a"));
        assert_eq!((b[3].list_kind, b[3].text.as_str()), ("number", "b"));
        assert_eq!((b[4].region, b[4].lang.as_str(), b[4].text.as_str()), ("codeblock", "rs", "fn x() {}"));
        assert_eq!(parse("### *c*\n##### d")[0].marks, vec![Mark { start: 4, end: 5, kind: "italic" }]);
        assert_eq!(parse("### *c*\n##### d")[1].text, "### d");
        assert_eq!((b[5].region, b[5].text.as_str()), ("eqblock", "E = mc^2"));
    }
}
