# HashWeb as a Logos Basecamp module

## Current state (2026-12-13): supersedes the sketch below where they differ

The platform moved to logos-core-nim (lcn contracts in CDDL, sandboxed
module hosts, no QtRO). HashWeb is now two packages:

- **`hashweb_module`** (`basecamp/`, logos-sdk-rust): the hub. It owns the
  spaces and documents and syncs over delivery. It also owns **every kb
  editing gesture** (`kb_*` in `contracts/hashweb_module.cddl`:
  `rust-lib/src/kb_edit.rs`, the markdown paste parser in `md.rs`). Each
  gesture is atomic under the space lock and publishes one delta. kb
  positions are UTF-16 code units, the editors' unit; the other families
  use chars.
- **`hashweb_ui`** (`~/src/hashweb-ui`, branch `logos-core-nim`): the QML
  view plus `hashweb_ui_backend`, a Qt-free C++20 logos-sdk-cpp module in
  sandbox placement. The backend is a thin session layer:
  - the open space and page, and view state with change patches;
  - the page list (lcn_ui_model snapshot plus deltas);
  - re-reads on hub frames;
  - presence heartbeats;
  - image uploads (`logos.streamUpload` chunks into `kb_insert_image`);
  - artifact images as data URLs, shown via `SandboxImages`.

The view edits rich text in place (`src/qml/KbText.js`). Spans render as
HTML whose plain text is the block text, so editor positions are document
positions. Inline math is concealed and drawn over when the caret is
outside it. The old native `SpanHighlighter`, `KbMath` and `KbClipboard`
helpers are gone, along with everything else that needed C++ in the view
process.

Design sketch (2026-07-07) for packaging HashWeb as a module in
[Logos Basecamp](https://github.com/logos-co/logos-basecamp), using the
`delivery_module` (Waku pubsub) for live sync and the storage module
(CID-addressed files) for artifacts and checkpoints.

Reference checkouts studied for this sketch (cloned as siblings):

- `~/src/logos-chat-module` — **the template.** A pure-Rust Basecamp module
  (`interface: "cdylib"`): a `rust-lib/` crate implementing a generated trait
  from a `.lidl` contract, calling `delivery_module` through the
  `logos-rust-sdk`. No C++ in the repo at all.
- `~/src/logos-delivery-demo` — annotated QML+C++ UI module exercising every
  `delivery_module` API call; the reference for the UI-module shape.
- `~/src/logos-chatsdk-ui` — QML UI module consuming `chat_module` over IPC;
  the reference for the module/UI split.

## The authoring model (what the platform gives us)

A Basecamp module is one OS process hosted by `logos_host`, talking QtRO/IPC,
capability-gated, packaged as `.lgx` via `nix bundle`. The Rust authoring path,
as practiced by chat_module:

- `metadata.json` declares `"interface": "cdylib"`, dependencies
  (`["delivery_module"]`), and `codegen.lidl` pointing at the contract.
- The **`.lidl` contract** is the module's public API: `method`s (sync calls
  returning `result`/values) and `event`s (push over IPC, no polling).
  `logos-lidl-gen` generates both sides: a Rust scaffold (`provider_gen.rs`
  with a `HashwebModule`-style trait, `install::<Impl>()`, `emit_*` event
  fns, and the `logos_module_*` C ABI exports) and typed clients for
  consumers.
- Dependencies are called through generated typed clients:
  `modules().delivery_module.create_node_async(cfg, cb)`, `.start_async(cb)`,
  `.subscribe_async(topic, cb)`, `.send_async(topic, bytes, cb)`; inbound
  events arrive as `EventSubscription` channels with generated decoders
  (`decode_message_received` → `{message_hash, content_topic, payload,
  timestamp}`).
- Dependency contracts not yet published as flake outputs are vendored as
  `rust-lib/deps/<dep>.lidl` via `dependency_overrides` (chat_module vendors
  delivery_module v0.1.2's subset this way; we can copy it verbatim).
- Build: `flake.nix` calling `logos-module-builder`'s `mkLogosQmlModule` /
  module builder; `nix build .#hashweb_module`; `nix build .#lgx` for the
  installable bundle. The builder stages `logos-rust-sdk-src` next to the
  crate (path dep), pinning SDK and generator to the same rev.

Consequence for us: **hashseq needs no C FFI and no C++ shim.** The module is
a small Rust crate depending on `hashseq` as a normal path/git dependency,
plus the generated scaffold.

## Architecture: the module is a hub replica

HashWeb's merge model makes the natural shape different from a classic
"backend owns the state, UI calls setters" module. The recommendation:

**`hashweb_module` is sync-server reborn as a local service** — a full
`HashWeb` replica whose jobs are (1) persistence, (2) delivery-network sync,
(3) artifact/checkpoint offload to storage. UIs and tools are *peer replicas*
that sync with it over the existing wire protocol (`0xDE` delta frames,
`0xAF` artifact frames, snapshot merge on hello), exactly as `web/kb.js`
syncs with `sync-server/` today. Editing latency never crosses IPC: the
editor edits its own in-process replica (wasm in a WebEngine view, or a
linked `hashseq` in a native QML backend) and exchanges frames with the hub
asynchronously.

This keeps the load-bearing property of the current design: every transport
(BroadcastChannel, WebSocket, IPC event channel, Waku topic) carries the same
frames, and correctness comes from CRDT merge, not from transport ordering.
The module contract is therefore mostly *the sync protocol*, not a document
API.

Spaces: a HashWeb store has no identity — "which store do we share" is a
transport-namespace choice (today: one BroadcastChannel name, one sync-server
state file). We surface that as a `space_id`: one space = one `HashWeb`
replica in the hub = one content topic = one persistence file under
`instancePersistencePath()/spaces/<space_id>`.

Content topic scheme (delivery): `/hashweb/1/<space_id>/proto`, mirroring
chat's `/logos-chat/1/<address>/proto`. Payloads are our existing tagged
frames, unchanged.

## Contract sketch: `hashweb_module.lidl`

```lidl
; hashweb_module — HashWeb hub replica: persistence + p2p sync for local
; peer replicas (editor UIs, tools). Peers exchange the tagged wire frames
; defined in ENCODING_SPEC.md: 0xDE = delta (authored ops), 0xAF = artifact
; (content-addressed bytes). Applying a frame twice is a no-op (CRDT union),
; so consumers may replay freely.
module hashweb_module {
  version "0.1.0"
  description "HashWeb document store: local hub replica syncing over delivery_module."
  category "documents"
  depends [delivery_module]

  type SpaceStatus {
    space_id: tstr
    object_count: int      ; opened seqs + kvs
    parked_count: int      ; envelopes awaiting their object
    artifact_count: int
  }
  type Status {
    delivery_state: tstr   ; initialising | online | error
    detail: tstr
    spaces: [tstr]
  }

  ; --- lifecycle ---
  ; instance_path: writable dir (host's instancePersistencePath()).
  ; delivery_preset: "logos.test" | "logos.dev" ("" -> default).
  method init(instance_path: tstr, delivery_preset: tstr, tcp_port: int) -> result
  method shutdown() -> result

  ; --- spaces ---
  ; Idempotent: loads (or creates) the space's persisted replica, subscribes
  ; its content topic, and starts relaying frames both ways.
  method join_space(space_id: tstr) -> result
  method leave_space(space_id: tstr) -> result
  method space_status(space_id: tstr) -> SpaceStatus

  ; --- sync surface (what peer replicas drive) ---
  ; Merge one tagged frame into the hub replica; the hub persists (debounced),
  ; rebroadcasts to the space's topic, and re-emits to other local peers.
  method apply_frame(space_id: tstr, frame: bstr) -> result
  ; Ops-only snapshot of the space (hello/bootstrap; artifacts fetch lazily).
  method snapshot(space_id: tstr) -> bstr
  ; Content-addressed artifact bytes, by 64-hex id: local store first,
  ; storage-module fetch later (phase 3). Empty on miss today.
  method resolve_artifact(space_id: tstr, artifact_id: tstr) -> bstr

  ; --- status ---
  method status() -> Status

  ; --- events ---
  ; A frame merged from the network (or another local peer): apply to your
  ; replica. Same tagged encoding as apply_frame.
  event frame(space_id: tstr, frame: bstr)
  event space_joined(space_id: tstr)
  event delivery_state_changed(delivery_state: tstr, detail: tstr)
}
```

Deliberately absent in v0.1: a fine-grained document API (`textInsert`,
`putString`, `placeAt`, …). Peer replicas own editing. If a thin QML client
without its own replica ever wants direct methods, the `WasmHashSeq`/
`WasmHashWeb` surface in `src/wasm.rs` is the checklist to mirror — but that
is an addition, not a rework.

## Crate layout (implemented 2026-07-07)

Top-level dir `basecamp/` (sibling of `sync-server/`), mirroring chat_module's
conventions:

```
basecamp/
  metadata.json            ; name hashweb_module, interface cdylib,
                           ;   dependencies ["delivery_module"],
                           ;   codegen.lidl -> rust-lib/hashweb_module.lidl
  flake.nix                ; logos-module-builder; delivery_module pinned v0.1.3;
                           ;   `nix run .#generate` stages the two gitignored
                           ;   inputs for bare cargo (scaffold + SDK source)
  rust-lib/
    Cargo.toml             ; staticlib; hashseq as a GIT dep (see note below),
                           ;   logos-rust-sdk (path, staged), serde_json, hex;
                           ;   panic = "abort" (FFI boundary)
    hashweb_module.lidl    ; the contract: spaces + frame sync surface + events
    deps/delivery_module.lidl   ; chat_module's vendored subset + unsubscribe
    src/
      lib.rs               ; include! generated scaffold; HashwebModuleImpl
      module.rs            ; singleton state, topic scheme, delivery bootstrap
                           ;   (createNode -> start, "already" tolerated),
                           ;   best-effort send_to_topic (online + size cap)
      space.rs             ; SpaceState: HashWeb + debounced persist + the
                           ;   merge_frame quiesce logic (sync-server port)
      bridge.rs            ; delivery event worker: messageReceived -> merge +
                           ;   emit_frame; queued subscribes forwarded once
                           ;   online, each followed by a snapshot hello
```

sync-server's loop is ported, not wrapped: relay `0xDE` raw after merge,
`0xAF` artifacts to the side store, snapshot merge/quiesce by ops-byte
equality, debounced full-encoding state file per space. New over sync-server:
the snapshot HELLO is broadcast on (re)subscribe — an empty hello is the pull
that makes peers answer with a catch-up broadcast, replacing the server's
per-client hello on join. `hashseq` itself stays logos-free; everything logos
lives under `basecamp/`.

Build & dev workflow (from `basecamp/`):

- `nix build .#hashweb_module` — the real module build (scaffold gen + crate
  + Qt plugin glue). Use `path:$PWD` while files are untracked.
  `nix build .#lgx` for the installable bundle.
- `nix run .#generate` — materialises `rust-lib/generated/provider_gen.rs`
  and `logos-rust-sdk-src/` (both gitignored) so bare
  `cargo check/clippy/test` works in `rust-lib/`.
- **Dependency note:** the builder stages ONLY the crate dir, so hashseq
  cannot be a `path` dep. It is a git dep — currently pinned to the local
  repo (`git = "file:///Users/davidrusu/src/hashseq"`) because origin/master
  is far behind. After pushing master: switch the URL to
  `https://github.com/davidrusu/hashseq`, bump `rev`, and regenerate
  Cargo.lock. Every hashseq change consumed by the module needs a commit +
  rev bump (the price of the builder's staging model).

## UI module (scaffolded 2026-07-07)

`basecamp/ui/` — `hashweb_ui`, a `ui_qml` module (chat-ui conventions:
universal interface, `codegen.rep`, `mkLogosQmlModule`). Thin client, no
replica: `src/HashwebBackend.{h,cpp}` calls the hub's typed client
(`modules().hashweb_module.*`) — init on `onContextReady`, re-render on the
hub's `frame` event (deferred to the event loop; a synchronous read inside a
module event callback stalls QtRO ~20s — chat-ui's documented trap).

The kb.js knowledge base, ported (2026-07-08): the workspace kv
(`hashweb-kb.workspace.v1`) roots a page graph on containment registers —
pages are kvs (title / body / bodySchema keys), every object implicitly
owns a children list (`seqId(parentObj)`), and each page body is a layout
tree of leaf blocks (each an independent CRDT text seq). Lists ride
`blockKind:<origin>` registers on the page kv; headings are `# ` text
prefixes; formatting is marks (code/math/codeblock/eqblock + bold/italic);
images are content-addressed artifacts embedded as ref atoms.

Render reads are COMPOSED HUB-SIDE — `kb_page_tree` / `kb_page_blocks`
return the whole membership-filtered graph / leaf list as one JSON each
(kb.js's childNodes2 / allLeaves / openPagesUnder walks in rust-lib/src/
kb.rs), collapsing the per-block QtRO round-trip storm. Mutations stay
primitive (seq_insert_ref / place_at / put_* / mark_range…) composed in the
backend exactly as kb.js composes them, so authoring conventions have one
home. `PageListModel` drives the sidebar; `BlockListModel` (text, kind,
depth, spans, embeds roles) drives the editor; images fetch on demand via
requestImage → imageData (data: URLs, content-addressed cache).

Feature parity vs web/kb.js: pages/subpages/delete/rename ✓, blocks with
split/join/lists/headings ✓ (input rules `- ` `* ` `N. `, Enter inherits
list kind, empty item exits, Backspace unwraps), marks ✓ (Ctrl+B/I/E;
styled overlay on unfocused blocks — focused blocks show plain source),
image embeds ✓ (file picker; rendered below the text line, not inline),
comments ✓ (Ctrl+M on a selection; right rail with quote/messages/reply/
resolve; card click jumps to the fragment; `kb_comments` hub read),
cross-block caret glide ✓ (up/down/left/right at edges), slash menu ✓
(heading / code block / equation / lists / table / image / page link),
tables ✓ (seq of row refs → rows of cell refs → cell text seqs; editable
cells commit one diff on blur; + row / + col; content rides the
`kb_page_blocks` embeds read), page links ✓ (picker popup; chips show the
live title and navigate), block move ✓ (Alt+Up/Down — a fresh link+claim,
kb.js move semantics), title MVR conflict bar ✓ (concurrent titles shown;
click one to agree), split layouts ✓ (the layout tree renders recursively;
container orientation alternates by depth parity, kb.js renderNodeInto),
drag-drop ✓ (per-block ⠿ handle; edge-sensitive drop — parallel to the
target's parent axis = sibling insert, perpendicular = wrap both in a new
container one level deeper; drop on empty space appends to the body;
normalizeTree prunes empty/single-child containers after every drop).

Render-flow invariant: the layout tree replicates as `layoutJson`, updated
ONLY when the STRUCTURE changes (signature = tree minus text/spans/embeds/
atoms) — per-keystroke content rides the `blockUpdated(object, text,
spans, embeds)` signal into a QML-side authority map, so typing never
destroys delegates. Leaf editors self-register in a registry keyed by
object id (focus targeting without a ListView); the authority map clears
whenever the layout replicates (a structural update carries fresh content
in the tree itself, and a stale authority entry would override it).

Not yet ported: math RENDERING (TeX source shows styled; no KaTeX
equivalent), gallery view, comment-span hover↔card highlight linkage,
image resize-on-paste, sidebar page drag-reorder.
Invariants learned from kb.js (and re-learned porting it):

- **Raw vs live positions.** `seq_insert_ref` indexes the RAW body seq;
  the visible block list is placement-filtered, so live indices diverge
  once ghost atoms exist. Structural edits anchor on the block's winning
  atom via `seq_position_of` (kb.js `insertChildAt`'s rule — indexing raw
  positions by child index scattered Enter-created blocks mid-document).
- **The hub is the text authority.** `applyBlockEdit` skips the local
  rebuild (the frame echo refreshes it), so the backend's cached block list
  lags in-flight keystrokes; `splitBlock`/`joinBlock` re-read `text` from
  the hub. QtRO slot ordering guarantees prior edits already landed.
- **Join = tombstone + atom removal** (kb.js `removeNodeFromParent`): the
  register records the detachment, the raw atom is removed as hygiene so
  ghosts don't accumulate.
- **The model row seeds asynchronously.** The QML side sees the block
  model through a QtRO model replica, which fetches row data AFTER
  rowsInserted/reset — a delegate created by a structural change (every
  split/join resets the model) reads an EMPTY `blockText` at creation.
  Delegates must follow the `blockText` property (it fires when the fetch
  lands), never read it once — seeding once made all text vanish on Enter.
- **Never roll back the focused editor's diff shadow.** A model row (or
  echo) can be older than the shadow (a keystroke in flight the other
  way); applying it re-sends in-flight chars as duplicates. The delegate
  applies rows to a focused editor only while untouched (`localEdits ==
  0`, the fresh-delegate late seed); otherwise it reconciles after blur,
  once echoes settle (`droppedEcho` + blur timer).

`tests/e2e/test_block_model.py` drives the same call sequence headlessly;
`test_split_after_ghost_keeps_order` is the raw-vs-live regression.

Build: `cd basecamp/ui && nix build "path:$PWD"` (plugin) / `#lgx`
(installable). `nix run "path:$PWD"` launches the standalone runner window.
The `hashweb_module` flake input is a TEMPORARY absolute-path pin
(relative `path:..` doesn't resolve under the `path:` access scheme);
switch to a github pin once published.

## Storage & blockchain phasing

- **Phase 1 — delivery only** (the milestone that proves everything): two
  hub instances on `logos.test` converge a space. Driveable headless via
  `logos-logoscore-cli` + the module's methods; chat_module's
  `tests/e2e/` (pytest) shows the harness pattern to copy.
- **Phase 2 — UI**: try bundling a WebEngine view module hosting `web/kb.html`
  with its transport swapped from WebSocket to the module's
  `apply_frame`/`frame` (the seam is already `sendDeltas`/`handleSyncMessage`
  in `web/kb.js`). De-risk QtWebEngine-under-.lgx first; fall back to a
  native QML viewer if it won't bundle.
- **Phase 3 — storage module**: artifacts above a size threshold and periodic
  ops-snapshot checkpoints go to storage (`uploadUrl`/`downloadToUrl`,
  CID-addressed). Storage assigns its own CIDs, so keep an
  `artifact_id -> CID` map — itself naturally a HashKv in the space, since
  the mapping is immutable per id; BLAKE3 verification on fetch keeps
  storage untrusted. Checkpoints solve bootstrap-without-a-live-peer, the
  one job the old sync-server did that pure pubsub doesn't.
- **Phase 4 — blockchain**: anchoring space head/checkpoint pointers. Orphaned
  until the blockchain module exposes an app-data API (today: node control,
  accounts, transfers only). Interim: latest-checkpoint pointer as a signed
  frame on the space topic.

## Known constraints & open questions

- **Delivery node ownership.** `createNode` rejects duplicates and `start`
  is not idempotent; chat_module's own TODO notes a module that bootstraps
  the node can't coexist with another consumer doing the same. Until the
  host owns the delivery lifecycle, hashweb_module colliding with chat in
  the same Basecamp is a real risk — consider making `init` tolerate
  "already exists" errors as success.
- **Message size.** Waku payloads are capped (~150 KB class). `0xDE` typing
  deltas are tiny; large `0xAF` artifacts must go via storage (phase 3) or
  stay local until then. Cap artifact frames on the topic from day one.
- **Privacy.** Space topics on logos.test/dev are public pubsub — frames are
  plaintext to anyone who knows (or enumerates) `space_id`. Fine for the
  prototype; a real space needs a shared symmetric key (invite out-of-band,
  chat-style) encrypting frame payloads. Design later, but don't promise
  privacy before it exists.
- **Event-channel backpressure.** `emit_frame` per delta is chatty during
  fast typing; the outbox pump should coalesce (drain `take_deltas` on a
  short tick, like kb.js already batches) rather than emit per keystroke.
- **Contract drift.** delivery_module is pinned (v0.1.2 lidl subset,
  v0.1.3 flake); the platform is explicitly experimental. Vendor the dep
  contracts and expect churn.
- **Rust toolchain.** chat_module pins 1.95.0 via `nix.rust.toolchain`;
  hashseq must build on whatever we pin there.
- **Pubsub is fire-and-forget; the hub anti-entropies.** A frame published
  before the relay mesh forms (or dropped anywhere) is gone, and deltas are
  sent exactly once — the first post-startup edits were lost this way in
  e2e. The bridge worker re-broadcasts every joined space's snapshot hello
  every 20s; the quiesce rule (silence on byte-equality) keeps a converged
  mesh quiet, and any lost delta heals at the next tick. Refine later
  (tips-changed gating, Waku store queries) if hello traffic ever matters.
- **The logoscore CLI coerces all-digit string args to numbers.** A 64-digit
  hex id parses as a double and reaches the dispatch as an empty string.
  Typed module-to-module calls are unaffected. Until the CLI coerces by
  declared param type, CLI/test callers must use ids containing a letter
  (blake3-derived object ids are all-digit with probability ~1e-13 — the
  practical exposure is hand-chosen seeds).
- **bstr params don't survive the logoscore CLI.** CLI args coerce to
  bool/int/double/string only, so a `bstr` method param arrives at the rust
  dispatch as a JSON string and decodes to empty. Module-to-module calls are
  fine (typed clients produce the tagged `{"_bytes": base64url}` form).
  Hence `apply_frame_b64`, the text-transport twin the e2e tests use.
- **`.rep` files use `//` comments, not `;`.** QtRO's repc parser rejects
  `;` ("Unknown token"). `.lidl` uses `;`; don't cross the wires. Also: the
  block-list model is exposed to QML as a `Q_PROPERTY` on the concrete
  backend (not in the `.rep`) and read via `logos.model("hashweb_ui",
  "blockModel")` — chat-ui's pattern; the `.rep` only carries slots/signals.
- **Drop EventSubscriptions on the dispatch thread.** Their drop runs
  `lp_unsubscribe`, whose Qt-side socket teardown is thread-affine; dropping
  them from a worker thread segfaults the module process (found via
  shutdown → SIGSEGV in e2e). The bridge worker hands its subscriptions
  back through its JoinHandle so `shutdown` drops them where `init` created
  them.
