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

## To decide

- Signed edits and private spaces. Today anyone who knows a space's name can read, change or
  delete anything in it, under any name.
- Loading spaces ahead of opening them; bulk catch-up through storage; a faster decoder.
