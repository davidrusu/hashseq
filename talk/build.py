#!/usr/bin/env python3
"""Build talk/hashseq-deck.html from talk/slides/*.md + talk/figures/*.svg + talk/theme.html.

    python3 talk/build.py                 # writes talk/hashseq-deck.html   (theme.html — cream paper, serif)
    python3 talk/build.py --theme report  # writes talk/hashseq-deck-report.html (theme-report.html — grey, system sans, eyebrows + progress bar)
    python3 talk/build.py -o out.html

Slide file format (talk/slides/NN-name.md, sorted by filename):

    ---
    layout: center        # center (default) | left | top | row | section | title
    title: Short name     # shown in the notes panel / overview (and the eyebrow, report theme)
    section: optional     # eyebrow left side; defaults to the text of the last section slide
    ---
    # a heading                          -> h2 (h1 on the title layout)
    a paragraph                          -> big centered/left text
    + a paragraph                        -> same, but revealed on the next keypress (a "build")
    a paragraph {.xl}                    -> size/colour classes: .xl .big .md .sm .xs .brick .pine .muted .mt
    - bullet / 1. numbered               -> lists ("+ - item" builds an item; "{.tight}" on the first item)
    {{fig:fork}} {.w800 .b}              -> inline talk/figures/fork.svg  (.w620/.w800/.w900 = max width)
    {{img:paper-fig1.png}} {.w900}       -> embed a raster image from talk/figures/ (png/jpg, as a data URI)
    ```rust {.b}                         -> code block (rust-ish highlighting; {.lg} = bigger, {.mt} = top margin)
    | a | b |  /  |---|---|              -> table (columns after the first are right-aligned)
    ---                                  -> everything below is speaker notes (markdown paragraphs)

Inline: **bold**, *em*, `code`, ==brick red==, [text](url), and raw HTML passes through.
Section layout: first paragraph is the big italic line, second (if any) the small sub-line.
Row layout: the first figure goes on the left, everything else stacks on the right.
"""
import os, re, sys, html

HERE = os.path.dirname(os.path.abspath(__file__))
SLIDES = os.path.join(HERE, 'slides')
FIGS = os.path.join(HERE, 'figures')
THEME = os.path.join(HERE, 'theme.html')
OUT = os.path.join(HERE, 'hashseq-deck.html')

# ---------- inline ----------
def inline(s):
    s = re.sub(r'\*\*(.+?)\*\*', r'<b>\1</b>', s)
    s = re.sub(r'(?<![\w*])\*(?!\s)(.+?)(?<!\s)\*(?![\w*])', r'<em>\1</em>', s)
    s = re.sub(r'`([^`]+)`', lambda m: '<code>' + re.sub(r'&amp;(#?\w+;)', r'&\1', html.escape(m.group(1))) + '</code>', s)
    s = re.sub(r'==(.+?)==', r'<span class="brick">\1</span>', s)
    s = re.sub(r'\[([^\]]+)\]\(([^)]+)\)', r'<a href="\2">\1</a>', s)
    return s

ATTR = re.compile(r'\s*\{((?:\.[\w-]+\s*)+)\}\s*$')
def split_attrs(line):
    """'text {.xl .b}' -> ('text', ['xl','b'])"""
    m = ATTR.search(line)
    if not m:
        return line, []
    return line[:m.start()], [c[1:] for c in m.group(1).split()]

def cls(classes):
    return (' class="%s"' % ' '.join(classes)) if classes else ''

# ---------- code ----------
KW = r'\b(enum|struct|let|mut|fn|pub|impl|match|if|else|return|use|const|for|in|where|type|self|Self)\b'
def highlight(code):
    out = []
    for line in code.split('\n'):
        # split off a // comment (naive: not inside strings for our snippets)
        m = re.search(r'//.*$', line)
        body, comment = (line[:m.start()], m.group(0)) if m else (line, '')
        body = html.escape(body)
        body = re.sub(r'"([^"]*)"', r'<span class="c-s">"\1"</span>', body)
        body = re.sub(KW, r'<span class="c-k">\1</span>', body)
        if comment:
            body += '<span class="c-cm">' + html.escape(comment) + '</span>'
        out.append(body)
    return '\n'.join(out)

# ---------- figures ----------
_figcache = {}
def figure(name):
    if name not in _figcache:
        p = os.path.join(FIGS, name + '.svg')
        if not os.path.exists(p):
            sys.exit('missing figure: ' + p)
        _figcache[name] = open(p).read().strip()
    return _figcache[name]

# ---------- one slide ----------
def parse_front(text):
    meta = {}
    if text.startswith('---'):
        end = text.index('\n---', 3)
        for ln in text[3:end].strip().split('\n'):
            if ':' in ln:
                k, v = ln.split(':', 1)
                meta[k.strip()] = v.strip()
        text = text[end + 4:]
    return meta, text.lstrip('\n')

def render_body(lines, layout):
    """-> list of html blocks"""
    blocks = []
    i = 0
    n = len(lines)
    while i < n:
        raw = lines[i]
        if not raw.strip():
            i += 1; continue
        build = False
        line = raw
        if line.startswith('+ '):
            build, line = True, line[2:]
        # code fence
        if line.startswith('```'):
            info, attrs = split_attrs(line[3:])
            j = i + 1
            code = []
            while j < n and not lines[j].startswith('```'):
                code.append(lines[j]); j += 1
            c = attrs + (['b'] if build else [])
            style = ' style="margin-top:24px"' if 'mt' in c else ''
            c = [x for x in c if x != 'mt']
            blocks.append('<pre%s%s><code>%s</code></pre>' % (cls(c), style, highlight('\n'.join(code))))
            i = j + 1; continue
        # raster image
        m = re.match(r'\{\{img:([\w.-]+)\}\}(.*)$', line.strip())
        if m:
            _, attrs = split_attrs(' ' + m.group(2))
            c = ['img'] + attrs + (['b'] if build else [])
            style = ' style="margin-top:24px"' if 'mt' in c else ''
            c = [x for x in c if x != 'mt']
            fp = os.path.join(FIGS, m.group(1))
            if not os.path.exists(fp):
                sys.exit('missing image: ' + fp)
            import base64
            ext = fp.rsplit('.', 1)[-1].lower()
            mime = {'png': 'image/png', 'jpg': 'image/jpeg', 'jpeg': 'image/jpeg', 'gif': 'image/gif', 'webp': 'image/webp'}[ext]
            data = base64.b64encode(open(fp, 'rb').read()).decode()
            blocks.append('<figure%s%s><img src="data:%s;base64,%s" alt=""></figure>' % (cls(c), style, mime, data))
            i += 1; continue
        # figure
        m = re.match(r'\{\{fig:([\w-]+)\}\}(.*)$', line.strip())
        if m:
            _, attrs = split_attrs(' ' + m.group(2))
            c = attrs + (['b'] if build else [])
            style = ' style="margin-top:24px"' if 'mt' in c else ''
            c = [x for x in c if x != 'mt']
            blocks.append('<figure%s%s>%s</figure>' % (cls(c), style, figure(m.group(1))))
            i += 1; continue
        # table
        if line.startswith('|'):
            rows = []
            j = i
            while j < n and lines[j].startswith('|'):
                rows.append(lines[j]); j += 1
            cells = [[c.strip() for c in r.strip().strip('|').split('|')] for r in rows]
            cells = [r for r in cells if not all(re.fullmatch(r':?-+:?', c or '-') for c in r)]
            head, body = cells[0], cells[1:]
            NUM = re.compile(r'^[~≈<>+\-]?\d[\d.,]*\s*[A-Za-z%/]{0,5}$')
            ncols = len(head)
            numeric = [k > 0 and all(NUM.match(r[k]) for r in body if k < len(r)) for k in range(ncols)]
            th = ''.join('<th%s>%s</th>' % (' class="n"' if numeric[k] else '', inline(c)) for k, c in enumerate(head))
            trs = ''.join('<tr>' + ''.join('<td%s>%s</td>' % (' class="n"' if numeric[k] else '', inline(c)) for k, c in enumerate(r)) + '</tr>' for r in body)
            blocks.append('<table%s><thead><tr>%s</tr></thead><tbody>%s</tbody></table>' % (' class="b"' if build else '', th, trs))
            i = j; continue
        # list
        if re.match(r'(-|\d+\.)\s', line):
            tag = 'ul' if line.startswith('-') else 'ol'
            items = []
            j = i
            list_attrs = []
            while j < n and re.match(r'(\+ )?(-|\d+\.)\s', lines[j]):
                it = lines[j]
                b = it.startswith('+ ')
                if b: it = it[2:]
                it = re.sub(r'^(-|\d+\.)\s+', '', it)
                it, a = split_attrs(it)
                if not items:
                    list_attrs = a
                    a = []
                items.append('<li%s>%s</li>' % (cls(a + (['b'] if b else [])), inline(it)))
                j += 1
            blocks.append('<%s%s>%s</%s>' % (tag, cls(list_attrs), ''.join(items), tag))
            i = j; continue
        # heading
        if line.startswith('# '):
            text, attrs = split_attrs(line[2:])
            tag = 'h1' if layout == 'title' else 'h2'
            blocks.append('<%s%s>%s</%s>' % (tag, cls(attrs + (['b'] if build else [])), inline(text), tag))
            i += 1; continue
        # paragraph (single line)
        text, attrs = split_attrs(line)
        c = list(attrs)
        if layout == 'section':
            c = ['sec'] if not any(b.startswith('<p class="sec') for b in blocks) else ['sm']
        elif not any(x in c for x in ('xl', 'big', 'md', 'sm', 'xs')):
            c.insert(0, 'big')
        if build: c.append('b')
        style = ' style="margin-top:40px"' if 'mt' in c else ''
        c = [x for x in c if x != 'mt']
        blocks.append('<p%s%s>%s</p>' % (cls(c), style, inline(text)))
        i += 1
    return blocks

_section = ['']
def render_slide(path):
    meta, body = parse_front(open(path).read())
    layout = meta.get('layout', 'center')
    title = meta.get('title', os.path.basename(path))
    if layout == 'section':
        first = [l for l in body.split('\n') if l.strip() and not l.startswith('---')]
        _section[0] = re.sub(r'\s*\{[^}]*\}\s*$', '', first[0]).strip() if first else title
    section = meta.get('section', _section[0])
    # notes split: a line that is exactly '---'
    parts = re.split(r'\n---\s*\n', '\n' + body, maxsplit=1)
    main = parts[0]
    notes = parts[1] if len(parts) > 1 else ''
    blocks = render_body(main.split('\n'), layout)
    if layout == 'row':
        figs = [b for b in blocks if b.startswith('<figure')]
        rest = [b for b in blocks if not b.startswith('<figure')]
        heads = [b for b in rest if b.startswith('<h')]
        rest = [b for b in rest if not b.startswith('<h')]
        inner = ''.join(heads) + '<div class="row">' + (figs[0] if figs else '') + \
                '<div class="col" style="text-align:left;align-items:flex-start">' + ''.join(rest) + '</div></div>'
    else:
        inner = '\n  '.join(blocks)
    sec_class = {'center': '', 'title': '', 'section': '', 'left': ' left', 'top': ' top', 'row': ' top'}[layout]
    notes_html = ''
    if notes.strip():
        paras = [p.strip() for p in re.split(r'\n\s*\n', notes.strip()) if p.strip()]
        notes_html = '<aside class="notes">' + ''.join('<p>%s</p>' % inline(p.replace('\n', ' ')) for p in paras) + '</aside>'
    eyebrow = ''
    if layout not in ('title', 'section'):
        eyebrow = '<div class="eyebrow"><span>%s</span><b>%s</b></div>' % (inline(section), inline(title))
    return ('<!-- %s -->\n<div class="frame"><section class="slide%s" data-title="%s">\n  %s%s\n%s<div class="prog"></div>\n</section></div>'
            % (os.path.basename(path), sec_class, html.escape(title, quote=True), eyebrow, inner, notes_html))

def main():
    out = OUT
    theme_path = THEME
    if '--theme' in sys.argv:
        name = sys.argv[sys.argv.index('--theme') + 1]
        theme_path = os.path.join(HERE, 'theme-%s.html' % name)
        out = os.path.join(HERE, 'hashseq-deck-%s.html' % name)
    if '-o' in sys.argv:
        out = sys.argv[sys.argv.index('-o') + 1]
    files = sorted(f for f in os.listdir(SLIDES) if f.endswith('.md'))
    slides = '\n\n'.join(render_slide(os.path.join(SLIDES, f)) for f in files)
    theme = open(theme_path).read()
    assert '{{slides}}' in theme
    html_out = theme.replace('{{slides}}', slides)
    open(out, 'w').write(html_out)
    print('wrote %s (%d slides, %d bytes)' % (out, len(files), len(html_out)))

if __name__ == '__main__':
    main()
