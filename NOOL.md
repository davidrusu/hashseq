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
- [ ] Release: everyone updates at once; swap the real Basecamp's `many-hands` for its converted copy

## After 0.7

- [ ] The history view is called DAG; one for the whole space from the canvas; both draw less
      detail when zoomed out, so that a large space stays quick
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
