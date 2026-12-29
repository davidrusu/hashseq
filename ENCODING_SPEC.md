# Canonical encoding spec

Framework: FRAMEWORK.md (op shape `{refs, op}`; one flat reference set,
roles as body indices). This spec fixes the canonical encoding at both
granularities — the per-op id preimage and the whole-document snapshot:

> **Equal op sets encode to identical bytes.** `encode(·)` is a pure
> function of the op set, with no encoder choices at any level.

There is one encoding for ops at rest and in motion, the **bundle**. A
snapshot is the bundle of every op an object holds; a delta is the bundle
of those a peer lacks.

## Per-op canonical form: the id preimage

```
id(u) = BLAKE3::derive_key(NODE_CONTEXT, encode_node(u))
```

- `encode_node(u)` is GRAMMAR_SPEC.md (`envelope ‖ body`): the ids
  of `refs(u)` sorted ascending, once each, and the body with reference
  fields as table indices. An id is hashed once however many roles name it.
- **Value fields are not references** (HASHSEQ_SPEC.md "Payload"): a
  payload, key or value appears in the body as its short form
  (GRAMMAR_SPEC.md "Value fields"), never a dictionary index. Whether the
  wire inlines the artifact never changes the preimage; the id is derived
  at decode.
- **Injective because decodable**: tags and lengths reconstruct the node
  from its bytes, so distinct ops have distinct preimages. Versioning and
  domain separation live in the context string; bump it iff the preimage
  grammar changes.
- `encoding::encode_node_preimage` is the reference encoder. `HashNode::id`
  streams the same bytes (with stack-assembled fast paths for the typing
  and backspace shapes) and is locked to it by
  `id_preimage_is_the_canonical_encoding`.

## Bundles

> A bundle is a set of ops of one object. A reference to an op in the
> bundle is a position. A reference to any other op is its id, listed once.

So a snapshot lists no ids at all, unless an op in it waits for one that has
not arrived; a delta lists what it builds on, which the receiver has. No
op's own id is ever written: the reader derives it from the op's content.

A bundle is a function of the set of its ops, and of nothing else: not of
arrival order, nor of how a replica stores them. (One exception, below: a
delta that removes text it does not carry.)

```
bundle := n_outside:varint ‖ id*          -- ascending
          n_blocks:varint ‖ block*
```

### Blocks

| tag | block                    | body                                                                              |
|-----|--------------------------|-----------------------------------------------------------------------------------|
| 0   | run, `After` its anchor  | `ref anchor ‖ ref_set first_pins ‖ text ‖ n:varint ‖ n × (offset:varint ‖ ref_set pins)` |
| 2   | run, `Before` its anchor | same                                                                              |
| 1   | Insert of a value        | `ref_set pins ‖ anchor ‖ value:id`                                                |
| 3   | Move                     | `ref_set pins ‖ ref target ‖ anchor ‖ ref_set overwrites`                         |
| 4   | Put                      | `ref_set pins ‖ key:id ‖ value:id ‖ ref_set overwrites`                           |
| 5   | Mark                     | `ref_set pins ‖ anchor start ‖ anchor end ‖ kind_v:id ‖ value:id ‖ ref_set overwrites` |
| 6   | Place                    | `ref_set pins ‖ placed_at:id ‖ ref_set overwrites`                                |
| 7   | removes                  | `ref_set first_pins ‖ ref end ‖ varint(count << 1 \| forward)`                    |

```
text    := len:varint ‖ utf8
anchor  := side:u8 (0 = Before, 1 = After) ‖ ref
ref_set := count:varint ‖ ref*            -- by ascending id
```

- **A run** is letters typed one after another: letter `x` continues `p`
  iff `x` is `Insert{After(p)}` of a char. Each letter's anchor is the one
  before it. Pins of its own do not break a run; they are listed by the
  letter's offset (ascending, from 1).
- **Removes** are ops one after another: `r₂` continues `r₁` iff
  `pins(r₂) = {id(r₁)}`. They take `count` elements that were typed after
  one another, named by the last-typed, `end`: the others are found by
  walking back through each insert's own `After` anchor, on which every
  replica holding `end` agrees. They go from `end` back (deleting a
  selection, or backspacing) or, if `forward`, in the order of typing. The
  size does not grow with the text removed. A chain is cut where its next
  element was not typed next to the last, or the direction turns; the next
  block's `first_pins` is then the last remove.
- **Fork rule.** Where several ops continue one, the causally shallowest
  does, ties by smallest id; each other begins a chain of its own. `depth`
  is counted within the bundle: `1 + max depth` of the refs it holds, those
  outside it counting 0. Depth stands in for time: what was typed right
  after a letter is shallower than what somebody came back to insert there.
- Every other op is a block of its own.
- `key`, `value`, `kind_v` and `placed_at` are values, not references, and
  always whole ids.

### Order and references

Blocks are written by `(depth, id)` of their first op.

| ref          | varint                     | then            |
|--------------|----------------------------|-----------------|
| run letter   | `(run << 1) \| 1`          | `offset:varint` |
| remove       | `(removes_block << 2) \| 2`| `offset:varint` |
| outside      | `i << 2`                   |                 |
| other op     | `(n_outside + 1 + node) << 2` |              |

Blocks are counted within their kind. Outside 0 is the object's origin,
which every reader knows; 1 and up are the listed ids.

**References may point ahead.** Two chains can refer to each other (two
people's runs, each with a letter that has seen the other's; a run typed on
past a delete of its own letter) though no two ops can, so no order of whole
blocks has every reference point back. The reader takes all blocks in first, then
derives ids as far as each block's references are known, and goes on with a
block when what it waits for is. An op refers only to ops made before it, so
this ends with all ids known; if it does not, or a position names nothing,
the bundle is refused.

### Removes of text the bundle does not hold

In a delta, `end` is usually outside. Cutting a chain into stretches, and
walking back from `end`, then use the text the writer and the reader hold.
A reader that does not hold `end` yet keeps the whole bundle until it
arrives; every other element of the stretch is in `end`'s causal past, so
nothing else can be missing. A held bundle is in neither the clock nor the
snapshot, so a peer sends it again. A stretch that breaks off before `count`
is refused.

## Objects and stores

```
seq   := origin:id ‖ bundle
kv    := origin:id ‖ artifacts ‖ bundle
store := 0xDB ‖ artifacts ‖ (kind:u8 ‖ origin:id ‖ len:varint ‖ bundle)*
artifacts := n:varint ‖ n × (len:varint ‖ bytes)
```

- A store saved whole (`encode_hashweb`) and a delta (`encode_delta`) have
  this one layout, and a delta against nothing is the saved store, but for
  objects with no ops in them, which only the saved one has.
- Objects are addressed by **(kind, origin)**, never by object id: the
  derivation is one-way, and a receiver opens an object from its origin.
  They are sorted by object id.
- `kind` 0 is a kv, 1 a sequence. `0xFF` is an object nobody here has
  opened: ops that wait for it, under its object id in the place of the
  origin.
- Runs and removes in a kv group are refused.
- Artifacts are the bytes behind value ids, sorted by id in a saved store;
  the reader derives each id. There is one section for the store: which map
  holds which value is a replica's own affair. A delta carries the values
  its ops name. Identity-form values are never listed.
- `encode_hashweb_ops` leaves out artifacts above `WIRE_ARTIFACT_MAX`
  (1024 B); those verify by id and arrive separately.

**Scope of the claim with artifacts.** Bundles are functions of the op set;
artifact sections are functions of the replica's content-addressed store.
Equal op sets and equal artifact stores encode identically.

Frames beside it:

| tag    | frame    | layout                                                                  |
|--------|----------|-------------------------------------------------------------------------|
| `0xAF` | artifact | `0xAF ‖ bytes`: one blob too large to share a delta                      |
| `0xC1` | frontier | `0xC1 ‖ [kind:u8 ‖ origin:id ‖ tips:(count:varint ‖ ids)]*`: the sender's clock; an absent object is one it does not hold |

A delta that does not decode changes nothing; applying one twice is a
no-op; ops that arrive out of order wait for their refs.

## Decode and verification

Decoding reconstructs preimages and recomputes ids from the received
bytes — there are no claimed ids to trust. Each op is hashed once, in an
order in which its refs are known, and applied in that order.

Acceptance modes:

- **strict** (canonical artifacts): after decode, verify the bytes are the
  canonical encoding of the decoded set (re-encode and compare, or replay
  derivation and order). Only strict-verified bytes may be cached, deduped,
  or fingerprinted as canonical.
- **transport**: any well-formed stream decodes to its op set — ops are
  self-certifying — but the bytes carry no canonical status.

**Amplification.** Reading is linear in the bytes and the ops they make: a
block that waits is taken up again only for what it waits for. But a removes
block of a few bytes makes `count` ops, so a reader of untrusted bytes bounds
`Bundle::removes` before it reads the ops.

## What canonicality buys

- **State fingerprint**: `H(snapshot)` is a document checksum. (For set
  equality alone, `H(sorted tips)` already commits the op set in
  O(|tips|); the snapshot hash adds byte identity: equal tips ⟺ equal op
  set ⟺ identical bytes.)
- **Reproducible artifacts**: exports, backups, and signatures over
  snapshots are stable across replicas and re-encodes.
- **Content-addressed storage**: identical documents and chunk-aligned
  subhistories dedupe at the byte level.
- **No transport malleability** for anything labeled a canonical snapshot.

## Conformance obligations

- **Determinism**: same op set → identical bytes across replicas, delivery
  orders and storage histories — not merely repeat encodes of one replica
  (the merge properties; `canonical_snapshot_vector` locks one concurrent
  document's bytes).
- **Roundtrip byte identity**: `encode(decode(encode(x))) = encode(x)`.
- **Preimage lock**: the streamed hash input is byte-equal to
  `encode_node`.
- **One theory**: a store with no empty objects encodes to the bytes of its
  delta against nothing (`a_snapshot_is_the_delta_against_nothing`).
- **Identity preservation**: chains must rebuild exact ref sets; op ids are
  the regression test. A change to the bytes bumps
  `canonical_snapshot_vector`, never the identity context.

## Open problems

1. **Unknown kinds.** A block has no length of its own, so a reader cannot
   skip an op of a kind it does not know: adding a kind is a hard fork.
2. **Chunk alignment.** Byte-level dedupe across versions wants chunk
   boundaries that survive appends; blocks are natural boundaries.
3. **A bundle across objects.** Objects refer to each other by origin only,
   once each; sharing positions between them would save little.
