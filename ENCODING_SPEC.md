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

> A bundle is a set of ops of one object, written in an order they can have
> been made in. A reference is how many ops back it leads. The ops it leads to
> outside the bundle are ids, listed once.

So a snapshot lists no ids at all, unless an op in it waits for one that has
not arrived; a delta lists what it builds on, which the receiver has. No
op's own id is ever written: the reader derives it from the op's content.

A bundle is a function of the set of its ops, and of nothing else: not of
arrival order, nor of how a replica stores them. (One exception, below: a
delta that removes text it does not carry.)

```
bundle := n_outside:varint ‖ id*
          len:varint ‖ utf8               -- all its text, in the order of the steps
          step*                           -- to the end
```

### Order

An op is **ready** when every op of the bundle that it refers to is written.
After each op come those that this one made ready, by ascending id, each with
all that follows from it before the next. (Depth first: a stack, which starts
with the ops that are ready at once, the smallest id on top.)

The order depends on the set of ops alone. What one person did comes out as
they did it, since each op has seen the one before; so "it has seen the op
before it" is the rule, and only exceptions are written. Two people's
concurrent work comes out as one's after the other's, not letter by letter.

### Steps

Ops one after another that share a step:

- **Text**: letters, each `Insert{After(p)}` of a char, with `p` the letter
  before it and no pins. The first can be anchored anywhere.
- **Removes**: each pins just the remove before it, and they take elements
  that stand next to one another in the text, passing over what is deleted
  already. They are named by the last in the text, `end`: the others are
  found by walking back (`before`, below). They go from `end` back
  (deleting a selection, or backspacing) or, *forward*, towards it. The size
  does not grow with the text removed. The writer takes the longest stretch
  back, and only if that is a single remove the longest forward; a single one
  is kind 2.

Every other op is a step of its own. Steps are as long as they can be.

```
step := head:varint ‖ [ref_set pins] ‖ [ref target] ‖ [op]
head := kind + 4·(pins are written) + 8·(goes on there) + 16·count
```

| kind | step                       | `count`          | `target`        |
|------|----------------------------|------------------|-----------------|
| 0    | text `After` its anchor    | bytes of text    | the anchor      |
| 1    | text `Before` its anchor   | bytes of text    | the anchor      |
| 2    | removes, from `end` back   | removes          | `end`           |
| 3    | removes, forward (≥ 2)     | removes          | `end`           |
| 3    | another op, if `count` = 0 |                  | none            |

- A `count` of one is written 0.
- **Pins** are the first op's. They are left out if it has seen just the op
  before it: if that is its one pin, or it has none and names that op.
- **Target** is left out if it is where the last step left off: after text,
  its last letter; after removes, for text `Before` its anchor the removed
  element furthest from `end`, and for all else the element `before` that one;
  after another op, nothing. It is left out whenever it is that.

| op | tag | fields                                                              |
|----|-----|---------------------------------------------------------------------|
| Insert of a value | 1 | `anchor ‖ value:id`                                    |
| Move  | 3 | `ref target ‖ anchor ‖ ref_set overwrites`                         |
| Put   | 4 | `key:id ‖ value:id ‖ ref_set overwrites`                           |
| Mark  | 5 | `anchor start ‖ anchor end ‖ kind_v:id ‖ value:id ‖ ref_set overwrites` |
| Place | 6 | `placed_at:id ‖ ref_set overwrites`                                |

`key`, `value`, `kind_v` and `placed_at` are values, not references, and
always whole ids.

### The text a bundle tells

Which element stands before which is said by the bundle alone, as far as its
steps have come. Its inserts, letters and values alike, are put in a list in
bundle order: `After(t)` directly after `t`, `Before(t)` directly before it. A
`t` that is not in the list yet (the origin, a listed id, an op that inserts
nothing) first enters as the start of a separate piece, with nothing before it.
For one author that is the document's order; for concurrent ones it is only a
prediction, which writer and reader share. The document's own order would not
do: it depends on ops the other side may not have.

An element is **deleted** once an earlier step of the bundle has removed it. A
removal the bundle does not hold does not count, even if it is known.

`before(x)` is the nearest element before `x` that is not deleted. At the start
of a piece it goes on from the element `s` the piece began with: from an outside
`s` to what `s` was typed after (its own `After` anchor, on which every replica
that holds `s` agrees; nothing, if that is an op of this bundle), from anything
else to nothing. After passing 256 deleted elements it gives up, and is nothing;
that number is part of the format. It can be the origin, where text can go on,
but which no remove can take: a stretch that comes to it, or to nothing, before
`count` is refused.

### References

```
ref     := varint                         -- how far back, from 1
ref_set := count:varint ‖ ref*            -- ascending
anchor  := side:u8 (0 = Before, 1 = After) ‖ ref
```

Everything has a number: 0 is the object's origin, which every reader knows;
then come the listed ids; then the ops, in order. A reference is the number of
the op that makes it (for a step, its first) less the number of what it leads
to. It leads back by its form, so a reader needs one pass, and nothing in a
bundle can wait for anything else in it.

Ids are listed in the reverse of the order in which the steps come to need
them (per step: pins by ascending id, then the target or what the op names in
the order of `iter_refs`). To the first step, the last of them counts as the op
before it and as where the last step left off; or the origin, if none is
listed. (So the first pins and target are always listed, if outside.)

### Removes of text the bundle does not hold

In a delta, `end` is usually outside, and `before` then asks what outside
elements were typed after. A reader that does not hold one of those it asks
about keeps the whole bundle until that one arrives, and tries again. It can be
`end`, or another outside element that text of the bundle was typed before.
(The same goes for a step that goes on from where such removes left off; one
that names its target asks nothing.) A held bundle is in neither the clock nor
the snapshot, so a peer sends it again.

## Objects and stores

```
seq   := origin:id ‖ bundle
kv    := origin:id ‖ artifacts ‖ bundle
store := 0xDC ‖ artifacts ‖ (kind:u8 ‖ origin:id ‖ len:varint ‖ bundle)*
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
- Text and removes in a kv group are refused.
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

**Amplification.** Reading is linear in the bytes and the ops they make. But
a removes step of a few bytes makes `count` ops, so a reader of untrusted bytes bounds
`Bundle::removes` before it reads the ops. Each takes at most 257 looks at the
element before.

**Earlier formats.** The same bytes meant other ops when removes followed only
the order of typing, so the frame's tag moved from `0xDB` to `0xDC`. A snapshot
of one object (`origin ‖ bundle`) has no tag: who stores one writes down which
format it is, as `nool` does at the head of its files. Old ones are converted
by reading them with the code that wrote them.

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
- **Identity preservation**: steps must rebuild exact ref sets; op ids are
  the regression test. A change to the bytes bumps
  `canonical_snapshot_vector`, never the identity context.

## Open problems

1. **Unknown kinds.** An op has no length of its own, so a reader cannot
   skip an op of a kind it does not know: adding a kind is a hard fork.
2. **Chunk alignment.** Byte-level dedupe across versions wants chunk
   boundaries that survive appends. One person's appends leave the steps before
   them as they were, but all the text is in front of the steps.
3. **Anchors.** They are most of what is not text. Written as a distance in the
   text instead of in time they are some 15–20 % smaller for long documents,
   and the reader would have to keep the text's order as it reads.
4. **A bundle across objects.** Objects refer to each other by origin only,
   once each; sharing positions between them would save little.
