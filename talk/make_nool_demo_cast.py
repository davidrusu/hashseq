#!/usr/bin/env python3
"""Synthesize an asciinema v2 cast of a nool demo.

Runs the real nool binary in a scratch tree, captures genuine output, and
emits a cast with simulated human typing. Deterministic (seeded jitter).
"""
import json
import os
import random
import shutil
import subprocess
import sys

NOOL = "/Users/davidrusu/src/hashseq/target/release/nool"
BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "casttree")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "nool-demo.cast")

rng = random.Random(0x6E6F6F6C)
SCALE = 0.8  # global pacing: <1 = snappier

RESET = "\x1b[0m"
DIM = "\x1b[90m"
GREEN = "\x1b[32m"
ALICE = "\x1b[36m"   # cyan
BOB = "\x1b[35m"     # magenta
PLAIN = "\x1b[34m"   # blue (parent dir)

events = []
t = 0.0


def emit(data):
    events.append([round(t, 4), "o", data])


SLOW_CHARS = set("'\"|>&/~!$(){}[]-")


def type_text(text, color=None):
    """Simulate bursty human typing: fast runs within a word, micro-pauses at
    word boundaries, occasional longer hesitations before a word or an
    awkward character."""
    global t
    if color:
        emit(color)
    word_speed = 1.0
    for i, ch in enumerate(text):
        if i == 0 or text[i - 1] == " ":
            # Entering a new word: pick this word's burst speed. Most words
            # come out fast; some are deliberate.
            word_speed = 0.55 + rng.random() * 0.5
            if rng.random() < 0.12:
                word_speed = 1.6 + rng.random() * 0.8
        if ch == " ":
            # Word gap, occasionally a genuine think-pause.
            delay = 0.07 + rng.random() * 0.09
            if rng.random() < 0.10:
                delay += 0.25 + rng.random() * 0.45
        else:
            delay = (0.022 + rng.random() * 0.035) * word_speed
            # Punctuation and shifted symbols slow the hand down.
            if ch in SLOW_CHARS and rng.random() < 0.6:
                delay += 0.09 + rng.random() * 0.16
        t += delay * SCALE
        emit(ch)
    if color:
        emit(RESET)


def prompt(where):
    color, label = {
        "alice": (ALICE, "alice"),
        "bob": (BOB, "bob"),
        "trip": (PLAIN, "trip"),
    }[where]
    emit(f"{color}{label}{RESET} {GREEN}❯{RESET} ")


def pause(secs):
    global t
    t += secs * SCALE


def run(where, shown, real=None, hold=1.1):
    """Type `shown` at `where`'s prompt, run `real` (or shown) there, print output."""
    global t
    cwd = {"alice": f"{BASE}/alice", "bob": f"{BASE}/bob", "trip": BASE}[where]
    prompt(where)
    pause(0.35)
    type_text(shown)
    pause(0.18)
    emit("\r\n")
    cmd = real if real is not None else shown
    proc = subprocess.run(
        cmd, shell=True, cwd=cwd, capture_output=True, text=True,
        env={**os.environ, "PATH": os.path.dirname(NOOL) + ":" + os.environ["PATH"]},
    )
    out = proc.stdout + proc.stderr
    # Cosmetic only: the scratch base renders as a friendly home path.
    out = out.replace(BASE, "~/trip")
    if proc.returncode != 0 and "cmp" not in shown:
        sys.exit(f"step failed [{shown}] in {where}:\n{out}")
    if out:
        pause(0.12)
        emit(out.replace("\n", "\r\n"))
    pause(hold)
    return out


def heredoc(where, filename, lines, hold=1.2):
    """Type a `cat > f << EOF` block; actually write the file."""
    global t
    cwd = {"alice": f"{BASE}/alice", "bob": f"{BASE}/bob"}[where]
    prompt(where)
    pause(0.3)
    type_text(f"cat > {filename} << 'EOF'")
    emit("\r\n")
    for line in lines:
        emit(f"{DIM}>{RESET} ")
        pause(0.15)
        type_text(line)
        emit("\r\n")
    emit(f"{DIM}>{RESET} ")
    pause(0.15)
    type_text("EOF")
    emit("\r\n")
    with open(os.path.join(cwd, filename), "w") as f:
        f.write("\n".join(lines) + "\n")
    pause(hold)


REV = "\x1b[7m"
UNREV = "\x1b[27m"


def nano_chrome(filename, lines, modified):
    """One event: full nano screen redraw (80x24 — title, text, shortcuts)."""
    mark = "Modified" if modified else ""
    left = "  GNU nano 8.5"
    mid_at = (80 - len(filename)) // 2
    row = left + " " * (mid_at - len(left)) + filename
    row = row + " " * (78 - len(mark) - len(row)) + mark + "  "
    s = "\x1b[H" + REV + row[:80] + UNREV + "\x1b[K"
    for i, line in enumerate(lines):
        s += f"\x1b[{i + 2};1H" + line + "\x1b[K"
    for r in range(len(lines) + 2, 22):
        s += f"\x1b[{r};1H\x1b[K"
    def bar(items):
        return "".join(f"{REV}{k}{UNREV} {lbl:<10}" for k, lbl in items)
    s += "\x1b[23;1H" + bar([("^G", "Help"), ("^O", "Write Out"), ("^F", "Where Is"),
                             ("^K", "Cut"), ("^T", "Execute"), ("^C", "Location")])
    s += "\x1b[24;1H" + bar([("^X", "Exit"), ("^R", "Read File"), ("^\\", "Replace"),
                             ("^U", "Paste"), ("^J", "Justify"), ("^/", "Go To Line")])
    return s


def nano_alice_edit(hold=1.0):
    """Fake a nano session in alice's replica: retitle the plan and add a
    line. Applies the same edit to the real file afterwards."""
    global t
    cwd = f"{BASE}/alice"
    prompt("alice")
    pause(0.35)
    type_text("nano plan.md")
    pause(0.2)
    emit("\r\n")
    lines = ["# Trip plan", "", "- book flights", "- reserve hotel", "- pack bags"]
    # Alternate screen on, draw the editor, cursor home.
    emit("\x1b[?1049h" + nano_chrome("plan.md", lines, False) + "\x1b[2;1H")
    pause(1.0)
    # Arrow across the title line to its end.
    for col in (3, 5, 7, 9, 11, 12):
        pause(0.06)
        emit(f"\x1b[2;{col}H")
    pause(0.35)
    # Type the retitle; first keystroke flips the Modified flag.
    emit("\x1b7" + nano_chrome("plan.md", lines, True) + "\x1b8")
    type_text(" (Lisbon!)")
    pause(0.5)
    # Arrow down to the last line, then End.
    for row_col in ((3, 1), (4, 1), (5, 1), (6, 1)):
        pause(0.08)
        emit(f"\x1b[{row_col[0]};{row_col[1]}H")
    pause(0.15)
    emit("\x1b[6;12H")
    pause(0.3)
    # Enter, then the new item.
    emit("\x1b[7;1H")
    pause(0.2)
    type_text("- travel insurance")
    pause(0.55)
    # ^O — write out prompt on the status row, Enter, confirmation.
    emit("\x1b7\x1b[22;1H" + REV + "File Name to Write: plan.md" + UNREV + "\x1b[K")
    pause(0.9)
    emit("\x1b[22;1H\x1b[K" + REV + "[ Wrote 6 lines ]" + UNREV + "\x1b8")
    new_lines = ["# Trip plan (Lisbon!)", "", "- book flights", "- reserve hotel",
                 "- pack bags", "- travel insurance"]
    emit("\x1b7" + nano_chrome("plan.md", new_lines, False) +
         "\x1b[22;1H" + REV + "[ Wrote 6 lines ]" + UNREV + "\x1b8")
    pause(1.0)
    # ^X — leave the alternate screen; the shell scrollback comes back.
    emit("\x1b[?1049l")
    with open(os.path.join(cwd, "plan.md"), "w") as f:
        f.write("\n".join(new_lines) + "\n")
    pause(hold)


def comment(text, hold=1.5):
    prompt("trip") if False else None
    emit(DIM)
    type_text(text)
    emit(RESET + "\r\n")
    pause(hold)


# ---- build the tree ----
shutil.rmtree(BASE, ignore_errors=True)
os.makedirs(f"{BASE}/alice")

# ---- the demo ----
comment("# nool — files with history, merges without conflicts", 1.8)

run("alice", "nool init")
heredoc("alice", "plan.md", [
    "# Trip plan",
    "",
    "- book flights",
    "- reserve hotel",
    "- pack bags",
])
run("alice", "nool track plan.md")
pause(0.5)

comment("# bob clones the repo — a clone is just a copy")
run("trip", "cp -r alice bob")
pause(0.4)

comment("# both edit the SAME file, at the same time, offline")
nano_alice_edit()
run("alice", "nool commit")
pause(0.4)
run("bob", "sed -i '' 's/- book flights/- book flights DONE/' plan.md", hold=0.7)
run("bob", "echo '- learn some portuguese' >> plan.md", hold=0.7)
run("bob", "nool commit")
pause(0.5)

comment("# merge: every edit survives — no conflict markers, ever")
run("alice", "nool merge ../bob")
run("alice", "cat plan.md", hold=2.6)
run("bob", "nool merge ../alice")
run("trip", "cmp alice/.nool/store bob/.nool/store && echo replicas byte-identical",
    hold=2.0)

comment("# moves are first-class: history follows the file")
run("alice", "nool mv plan.md docs/plan.md")
pause(0.3)

comment("# even a plain mv is detected — by content")
run("alice", "mv docs/plan.md lisbon.md", hold=0.6)
run("alice", "echo '- rent a car' >> lisbon.md", hold=0.6)
run("alice", "nool status", hold=2.2)
run("alice", "nool commit", hold=1.8)
pause(0.3)

comment("# one tiny store per repo. no conflicts. ever.", 1.2)
run("alice", "nool info", hold=3.5)

# ---- write the cast ----
header = {
    "version": 2,
    "width": 80,
    "height": 24,
    "title": "nool — files with history, merges without conflicts",
    "env": {"SHELL": "/bin/zsh", "TERM": "xterm-256color"},
}
with open(OUT, "w") as f:
    f.write(json.dumps(header) + "\n")
    for ev in events:
        f.write(json.dumps(ev, ensure_ascii=False) + "\n")

print(f"cast written: {OUT} ({t:.1f}s, {len(events)} events)")
