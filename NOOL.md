# Nool: todo

What is left to do on Nool, most pressing first. The hub is `basecamp/` here; the view and the
Basecamp host are in the hashweb-ui repo.

## 0.7

Released once this list is done (there is no 0.6.2 release).

- [x] One-element removes, sent as runs; topic `/nool/2/`
- [x] Edits name the version of the text they were made against
- [x] Photos lose their metadata
- [x] Lost offers are asked for again; delivery's start is retried
- [x] Blocks, rows, tables and replies survive two people working at once
- [x] Answers: a cap on how much is sent over a time, with a fair share for each asker
- [x] Edits waiting for one that never comes: a cap, dropped where most pile up, fetched again by the next sync
- [x] Random and damaged input to every message reader (small sizes; never allocation bombs)
- [x] Dragging a block sometimes makes the page jump to its top
- [x] Speed in large spaces: work per keystroke and per save, the search for missing
      pictures, counts of waiting edits
- [x] Remove old code: `basecamp/ui`, stale docs, stray `__pycache__`
- [x] Release (2026-12-22); everyone updates at once
- [ ] Swap the real Basecamp's `many-hands` for its converted copy, before opening it with 0.7

## After 0.7

- [x] The history view is called DAG; one for the whole space from the canvas; zooming
      out merges what belongs together, where graphviz put it, so that a large space stays quick
- [x] Keys pressed while blocks are being joined or split are never lost: a hidden item that is
      never rebuilt holds the focus until the caret lands, and nothing polls for the new block
- [x] Zooming out of a page shows the card coming before it lets go
- [x] An emptied title stays empty, with its hint, rather than turning into the word "Untitled"
- [x] Zooming down through boards into a page keeps its frames: a long page is made a few blocks at
      a time, cards out of view do no work, a canvas read again unchanged is not laid out again
- [x] Cards: text ends at a word rather than cut through, and a page link reads as the page's title
- [x] The history lists a rename once, not every pause while typing it
- [x] Code follows the theme when it changes (lines kept the ink they were first drawn in), and
      Protobuf, diffs, TypeScript, Nim, Solidity, JSON and YAML are coloured
- [x] Emacs keys on a Mac, search in the page (Cmd+F), indenting in code, and undo in code
- [x] A picture keeps its size and place on its card at every zoom level
- [x] The canvas by keyboard: Emacs keys or arrows move a ring, Return goes in, C-g out
- [ ] Emacs keys: a region over several blocks, table cells, Linux (Ctrl is taken there)
- [ ] Typing in a very long paragraph lays all of it out at each key (about 3 ms at 1,500 letters)
- [ ] The page owns the caret, blocks only show it, and a split or join shows at once: the cause
      of the lost keys and jumps, best done while splitting up `NoolView.qml`
- [ ] A faked sync message can delay a sync, never stop it
- [ ] Pictures only when something in the space names them, and a limit on how much a space takes
- [ ] `web/kb.js` still repairs layouts by op: move it to the new rules, or retire it
- [ ] Split up `NoolView.qml`
- [ ] Shutdown: calls that can outlive the host; say goodbye to peers on quit
- [ ] Space names that differ only in case share a file on a Mac

Who may edit (the λSQL member list):

- [x] The hub: a hash-based key each (SLH-DSA), an editor list per space, every frame of such a
      space signed by its sender, and edits taken only from editors
- [x] A space one may only read says so, and takes no edits on screen
- [x] The editor list on the chain (`basecamp/rust-lib/chain`, λSQL): a space has a channel, the keys the
      chain lets write there are its admins, and the table `members` says who edits. The hub keeps
      the list as the chain last had it with its own unfinished changes on top, so it holds
      offline and a change counts here at once
      - It is part of the hub, a crate of its own there, and brings much of the node's code: the hub
        is 22 MB with it, 5 without. Without a node all else works and the last list known stays in
        force
      - A channel id is free for anyone to claim and says nothing of whose it is. So it is drawn
        at random and checked to have gone to us, and only once the list is final does the People
        page offer the invite: the space's name and the channel, `nool:<space>#<channel>`
      - The node is the one in Basecamp's `blockchain_module`, and its wallet's fullest address
        pays: there is nothing to set up. The library has no way of its own to other modules, so
        the plugin lends it its `lp_*` functions (`chain/src/protocol.rs`)
      - Nothing is written to the chain before the user says yes to sharing a list, and its fee.
        Reading needs a node only
      - A key to give an admin has two halves, for edits (SLH-DSA) and for the chain (Ed25519,
        which is not safe from a quantum computer; the chain's own, to change when it does). Both
        come from one secret
      - Every statement says how things should be, so a displaced one is just sent again
- [ ] λSQL's limits per block are a stand-in when it runs on `blockchain_module`, which has no call
      for them. That call belongs in the node's C bindings and in the module
- [ ] logos-blockchain-module #153 would let only modules it names use the wallet, and so stop Nool
      from changing a list on the chain unless Nool is one of them
- [ ] Try it on the public test network. Tried on a local chain only (one node, a block a second)
- [ ] When the first list is not from an invite: a name alone still joins a space as if open, and
      its edits then reach no one who has the list. Say so
- [x] Drafts and commits, per document. What editors write is the draft; one marks it ready, and a
      commit makes that the version readers are shown. The panel behind the document's state line
      tells what changed and lists the commits
      - A version is the frontier of the document's objects (its page, every block and table cell;
        not its comments), kept in the space as a frame named by its hash. Op ids cover what they
        build on, so 32 bytes stand for all of it. It is read by applying the ops under the
        frontier to a fresh copy; hashseq itself stays as it is
      - "Ready" names the document as it was then: typing on does not change what is up for commit
      - Two people's commits do not conflict: the latest is the one shown, the rest are history
      - One line of work, not branches: a version holds everything beneath it, so one edit cannot
        be left out of a commit, only undone by another edit
- [ ] Commits in the space's λSQL, by its admins. For now they are lines in the space itself
      (`nool.review-log.v1`) and any editor may commit; "ready" can stay there
- [ ] Commits are also what a newcomer checks: the committed documents can come from anyone, readers
      too, and one is not caught up until it holds them all. A commit of the space's own layout
      (boards, titles, which documents there are) covers what no document does. When an editor is
      removed, a commit settles which of their last edits everyone keeps
- [x] A People page (⋯ menu): one's own key, the list with names and roles, and for its admins
      adding, removing, making admins, and opening the space to anyone again
- [x] Asking to edit: a reader asks on the People page, and an admin says yes or no there. Said once;
      delivery keeps it for an admin who is away, and it is said again when Nool starts or someone
      arrives, for 30 days (`rust-lib/src/requests.rs`)
      - Only where the list is shared: without it a visitor's Nool does not know there is one
      - Not known: how long the network keeps messages
- [ ] Readers pass on editors' signed frames too, so drafts need not wait for an editor
- [ ] A signed hello and one-time keys (LMS) instead of a 17 KB signature on every frame: 2.5 KB
- [ ] Presence is unsigned: anyone can show any name
- [ ] Later: show a change to the member list as pending until it is finalized

## To decide

- Private spaces: anyone who knows a space's name can read it. Needs encryption, with a new key
  when someone is removed.
- Loading spaces ahead of opening them; bulk catch-up through storage; a faster decoder.
