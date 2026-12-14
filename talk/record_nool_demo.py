#!/usr/bin/env python3
"""Record a REAL nool demo: drive a bash session inside tmux by injecting
keystrokes (bursty, human-paced), record the attached client with asciinema.
Nothing is synthesized — every byte on screen came from the real programs.

Run under: nix shell nixpkgs#tmux nixpkgs#nano nixpkgs#asciinema
"""
import os
import random
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
# Record in ~/trip so on-screen paths render short (`~/trip/alice`). Guarded
# by a marker file so we never touch a real directory of the user's.
BASE = os.path.expanduser("~/trip")
MARKER = os.path.join(BASE, ".nool-demo-tree")
CAST = os.path.join(HERE, "nool-demo.cast")
NOOL_DIR = "/Users/davidrusu/src/hashseq/target/debug"
S = "nool"  # tmux session

rng = random.Random(0x6E6F6F6C)
SCALE = 0.8

def tmux(*args):
    subprocess.run(["tmux", *args], check=True)

def send_literal(text):
    subprocess.run(["tmux", "send-keys", "-t", S, "-l", text], check=True)

def send_key(key):
    subprocess.run(["tmux", "send-keys", "-t", S, key], check=True)

SLOW_CHARS = set("'\"|>&/~!$(){}[]-")

def type_text(text):
    word_speed = 1.0
    for i, ch in enumerate(text):
        if i == 0 or text[i - 1] == " ":
            word_speed = 0.55 + rng.random() * 0.5
            if rng.random() < 0.12:
                word_speed = 1.6 + rng.random() * 0.8
        if ch == " ":
            delay = 0.07 + rng.random() * 0.09
            if rng.random() < 0.10:
                delay += 0.25 + rng.random() * 0.45
        else:
            delay = (0.022 + rng.random() * 0.035) * word_speed
            if ch in SLOW_CHARS and rng.random() < 0.6:
                delay += 0.09 + rng.random() * 0.16
        time.sleep(delay * SCALE)
        send_literal(ch)

def pane_text():
    out = subprocess.run(["tmux", "capture-pane", "-t", S, "-p"],
                         capture_output=True, text=True, check=True)
    return out.stdout

def bail(why):
    lines = [repr(l.rstrip()) for l in pane_text().splitlines() if l.strip()]
    cleanup()
    sys.exit(f"{why}; pane tail:\n" + "\n".join(lines[-8:]))


def wait_prompt(timeout=6.0):
    """Wait until the last non-empty pane line is a bare prompt again."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        lines = [l.rstrip() for l in pane_text().splitlines() if l.strip()]
        if lines and lines[-1].endswith("❯"):
            return
        time.sleep(0.08)
    bail("prompt did not return")


def wait_pane(needle, timeout=8.0):
    """Wait until `needle` shows up anywhere on the pane."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if needle in pane_text():
            return
        time.sleep(0.08)
    bail(f"never saw {needle!r} on screen")

def run(cmd, hold=1.1):
    time.sleep(0.35 * SCALE)
    type_text(cmd)
    time.sleep(0.18 * SCALE)
    send_key("Enter")
    time.sleep(0.15)
    wait_prompt()
    time.sleep(hold * SCALE)

def comment(text, hold=1.5):
    run(text, hold=hold)

def heredoc(lines, target, hold=1.2):
    time.sleep(0.3 * SCALE)
    type_text(f"cat > {target} << 'EOF'")
    send_key("Enter")
    for line in lines:
        time.sleep(0.15 * SCALE)
        type_text(line)
        send_key("Enter")
    time.sleep(0.15 * SCALE)
    type_text("EOF")
    send_key("Enter")
    wait_prompt()
    time.sleep(hold * SCALE)

def nano_edit():
    """A real nano session: retitle line 1, append an item, save, exit.
    Driven by observed screen state — fixed sleeps race nano's startup."""
    time.sleep(0.35 * SCALE)
    type_text("nano plan.md")
    send_key("Enter")
    wait_pane("GNU nano")               # editor actually owns the screen
    time.sleep(0.9)
    send_key("End")
    time.sleep(0.4)
    type_text(" (Lisbon!)")
    time.sleep(0.5)
    for _ in range(4):
        send_key("Down")
        time.sleep(0.09)
    send_key("End")
    time.sleep(0.3)
    send_key("Enter")
    time.sleep(0.2)
    type_text("- travel insurance")
    time.sleep(0.6)
    send_key("C-o")                     # write out
    wait_pane("Write to File")          # nano 9.x prompt wording
    time.sleep(0.8)
    send_key("Enter")                   # confirm filename
    wait_pane("Wrote ")
    time.sleep(0.9)
    send_key("C-x")                     # exit
    wait_prompt()
    time.sleep(0.8 * SCALE)

rec = None


def cleanup():
    subprocess.run(["tmux", "kill-session", "-t", S], capture_output=True)
    if rec is not None and rec.poll() is None:
        try:
            rec.wait(timeout=5)
        except subprocess.TimeoutExpired:
            rec.terminate()


# ---- set up ----
if os.path.exists(BASE) and not os.path.exists(MARKER):
    sys.exit(f"{BASE} exists and isn't a nool demo tree — refusing to touch it")
shutil.rmtree(BASE, ignore_errors=True)
os.makedirs(f"{BASE}/alice")
open(MARKER, "w").close()
subprocess.run(["tmux", "kill-session", "-t", S], capture_output=True)
# Warm nano's cold start (binary page-in, terminfo) so the editor grabs the
# terminal promptly during the take.
subprocess.run(["nano", "--version"], capture_output=True)

ps1 = r"\[\e[36m\]\W\[\e[0m\] \[\e[32m\]❯\[\e[0m\] ".replace(r"❯", "❯")
path = f"{NOOL_DIR}:{os.environ['PATH']}"
tmux("new-session", "-d", "-s", S, "-x", "80", "-y", "24",
     f"env PS1='{ps1}' PATH='{path}' bash --norc")
tmux("set", "-t", S, "status", "off")
time.sleep(0.5)
send_literal(f"cd {BASE}/alice && clear")
send_key("Enter")
time.sleep(0.5)

# ---- start the recorder ----
if os.path.exists(CAST):
    os.remove(CAST)
rec = subprocess.Popen(
    ["asciinema", "rec", "--quiet", "-c", f"tmux attach -t {S}", CAST],
    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
)
time.sleep(1.5)
if rec.poll() is not None:
    sys.exit(f"asciinema died: {rec.stderr.read().decode()}")

# ---- the demo ----
comment("# nool — files with history, merges without conflicts", 1.8)
run("nool init")
heredoc(["# Trip plan", "", "- book flights", "- reserve hotel", "- pack bags"],
        "plan.md")
run("nool track plan.md")

comment("# bob clones the repo — a clone is just a copy")
run("cd .. && cp -r alice bob")

comment("# both edit the SAME file, at the same time, offline")
run("cd alice", hold=0.4)
nano_edit()
run("nool commit")
run("cd ../bob", hold=0.4)
run("sed -i '' 's/- book flights/- book flights DONE/' plan.md", hold=0.6)
run("echo '- learn some portuguese' >> plan.md", hold=0.6)
run("nool commit")

comment("# merge: every edit survives — no conflict markers, ever")
run("nool merge ../alice")
run("cat plan.md", hold=2.6)
run("cd ../alice && nool merge ../bob", hold=1.4)
run("cd .. && cmp alice/.nool/store bob/.nool/store && echo replicas byte-identical",
    hold=2.0)

comment("# offline sync: ship a delta file, not the whole repo")
run("cd alice", hold=0.4)
run("echo '- rent a car' >> plan.md && nool commit", hold=1.0)
run("nool delta ../bob ../for-bob.delta", hold=1.8)
run("cd ../bob && nool apply ../for-bob.delta", hold=1.6)
comment("# replaying a delta is harmless")
run("nool apply ../for-bob.delta", hold=1.8)

comment("# moves are first-class: history follows the file")
run("nool mv plan.md docs/plan.md", hold=1.2)
comment("# even a plain mv is detected — by content")
run("mv docs/plan.md lisbon.md && echo '- passports!' >> lisbon.md", hold=0.7)
run("nool status", hold=2.2)
run("nool commit", hold=1.8)

comment("# one tiny store per repo. no conflicts. ever.", 1.0)
run("nool info", hold=3.0)

# ---- finish ----
tmux("kill-session", "-t", S)
rec.wait(timeout=15)

# sanity: the real files ended where the story says
lisbon = open(f"{BASE}/bob/lisbon.md").read()
assert "Lisbon!" in lisbon and "travel insurance" in lisbon and "rent a car" in lisbon, lisbon
assert "passports" in lisbon, lisbon
shutil.rmtree(BASE, ignore_errors=True)

# agg speaks asciicast v2; asciinema 3.x records v3 — convert if needed.
with open(CAST) as f:
    is_v3 = '"version": 3' in f.readline().replace('"version":3', '"version": 3')
if is_v3:
    v2 = CAST.replace(".cast", "-v2.cast")
    subprocess.run(["asciinema", "convert", "-f", "asciicast-v2", CAST, v2], check=True)
    os.replace(v2, CAST)

# Trim the tmux teardown ([exited] + terminal reset) off the tail so the
# rendered GIF ends on the demo's last real frame.
import json
lines = open(CAST).read().splitlines()
header, events = lines[0], [json.loads(l) for l in lines[1:] if l.strip()]
cut = next((i for i, e in enumerate(events) if "[exited]" in e[2]), None)
if cut is not None:
    while cut > 0 and "\x1b[2J" in events[cut - 1][2]:
        cut -= 1
    events = events[:cut]
    with open(CAST, "w") as f:
        f.write(header + "\n")
        for e in events:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
print(f"recorded: {CAST} ({os.path.getsize(CAST)} bytes, {len(events)} events)")
