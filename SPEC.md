# HashSeq

Draft, 2026-09-02. This document is the specification. It defines the
data structure, states exactly what it guarantees, and nothing more.
Byte-level grammar lives in GRAMMAR_SPEC.md; design rationale lives in
`design/`. Neither is needed to read this.

HashSeq is a sequence CRDT for open networks. It is Fugue's tree with
content-hash ids in place of replica-chosen ids:

- **the tree** (Fugue, Weidner & Kleppmann 2023) decides where concurrent
  edits land, and is maximally non-interleaving;
- **hash ids** (Kleppmann 2022) make ids unforgeable and unreusable, so
  convergence needs no clocks, no actor ids, and no trust in any writer.

Sections 1 to 3 are the whole CRDT. Section 4 is what it promises. Sections
5 and 6 are encoding and extensions, and can be read independently.

## 1. Nodes and ids

**Ids.** `Id` is 32 bytes, totally ordered bytewise. Every id is the
output of BLAKE3 under a fixed context string (Appendix A). Ids are
assumed collision-free and one-way.

**Nodes.** A node is a pair

    u = (refs(u), op(u))

where `refs(u)` is a non-empty finite set of ids and `op(u)` is one of the
operations below. Every node has one canonical byte encoding `enc(u)`
(Appendix A), and

    id(u) = H(enc(u)).

Because `refs(u)` is inside the preimage, a node cannot name an id whose
preimage depends on the node itself. Hence the reference relation is
acyclic, and

    u ≺ v   ("u is before v")    iff  id(u) is reachable from v by following refs
    u ∥ v   ("u and v are concurrent")   iff  neither u ≺ v nor v ≺ u.

**Named refs and pins.** Each operation's fields address some of its refs;
those are the *named* refs, and they carry the operation's meaning. The
rest of `refs(u)` are *pins*. A pin has no meaning beyond `≺`: it records
that the author had seen that node.

**Origins.** An id that is the id of no node is a *ground* id. An object
is identified by one ground id `g`, its origin, which the object's creator
chooses freely. Every node of the object references, directly or
transitively, only nodes of the object and `g`.

**Delivery.** A replica holds a set of nodes. It *applies* a node once
every id in `refs(u)` is `g` or the id of an applied node, and buffers it
until then. Nothing else holds delivery back. Applying is idempotent: a node
already present is a no-op.

Nothing in Sections 2 and 3 consults `≺`. It exists so that Section 4 can
state what a reference proves, and so that delivery preserves causality:
a replica that holds `u` holds everything `u`'s author admitted seeing.

## 2. The sequence

Fix an origin `g`. A node set `N` is *admissible* over `g` when every ref
of every node in `N` is `g` or the id of a node in `N`. Delivery
guarantees that a replica's applied set is admissible.

### 2.1 Operations

    Anchor = Before(Id) | After(Id)
    anchor(Before(i)) = anchor(After(i)) = i

    Insert { at: Anchor, payload: Id }      named = { anchor(at) }
    Remove { targets: Set<Id> }             named = targets

The payload is the id of a value (Appendix A), never a ref: delivery must
not wait on content. What a payload renders as is not the sequence's
concern; a char renders as itself, an id the renderer cannot resolve
renders as a placeholder.

**Well-formedness.** An `Insert` whose anchor is neither `g` nor an
`Insert` node of `N` is dropped, permanently: the check depends only on
the anchored node's own bytes, so every replica reaches the same verdict.
A `Remove` is never dropped; a target that is not an `Insert` node is
ignored.

Write `E(N)` for the `Insert` nodes of `N`, the *elements*, and `R(N)`
for the `Remove` nodes.

### 2.2 The tree

The nodes `{g} ∪ E(N)` form a tree: the parent of an element `x` is
`anchor(at(x))`, and `x` is a *before-child* or an *after-child* of its
parent according to the side of its anchor. It is a tree because anchors
are refs and the reference relation is acyclic.

The **base order** is the in-order traversal with siblings on each side
sorted ascending by id:

    seq(n) = seq(b₁) ++ … ++ seq(bₖ) ++ [n] ++ seq(a₁) ++ … ++ seq(aₘ)

where `b₁ < … < bₖ` are `n`'s before-children and `a₁ < … < aₘ` its
after-children, both ascending by id.

    base(N) = seq(g)

`base(N)` lists `g` and every element of `N`, including removed ones.

### 2.3 Liveness and the rendered sequence

    Dead(N) = { x ∈ E(N) : id(x) ∈ targets(r) for some r ∈ R(N) }
    Live(N) = E(N) \ Dead(N)

    Seq(N)  = [ payload(x) : x in base(N), x ∈ Live(N) ]

That is the whole definition. Removed elements keep their place in the
tree so that anchors on them keep resolving; they are only skipped when
rendering.

### 2.4 Properties

**P1, convergence.** `Seq(N)` is a function of the set `N`. Two replicas
holding the same nodes render the same sequence, whatever order the
nodes arrived in.

**P2, stability.** For admissible `N ⊆ N'`, `base(N')` restricted to the
nodes of `N` equals `base(N)`. Adding nodes never reorders existing ones.

*Proof.* Assign each tree node the word of `(side, id)` letters on its
path from `g`. Order letters by `Before(i) < Before(j) iff i < j`,
`After(i) < After(j) iff i < j`, and every `Before` letter below a padding
symbol `⊥` below every `After` letter. The base order is the
lexicographic order of words padded with `⊥`, and a node's word depends
only on its own ancestors. ∎

**P3, locality.** The id order is consulted only between siblings of the
same parent on the same side. So the id of a new node decides only its
place among those siblings. By P2 it changes nothing about the relative
order of nodes already present. An author who searches for a favourable
id can move their own node among its siblings and nothing else.

**P4, removes commute.** `Dead(N)` is monotone in `N` and a union; two
removes of the same element are the same fact. A remove of `x` concurrent
with an insert anchored on `x` leaves the insert live: removal skips `x`
only.

**P5, identical edits coincide.** Two nodes with the same bytes are one
node. Two writers who independently type the same text at the same
anchor with the same refs produce the same elements, and the merge holds
one copy.

## 3. The client rule

The format accepts any well-formed anchor. Where a client anchors decides
how its edits interleave with concurrent edits, so all honest clients
follow one rule, Fugue's. It is a convention, not a validity condition.

Let the cursor be between visible positions `i−1` and `i` of `Seq(N)`.
Let `L` be the element at position `i−1`, or `g` if `i = 0`.

    if L has no after-children:   at = After(L)
    otherwise:                    at = Before(first(a₁))

where `a₁` is `L`'s smallest after-child and `first(n)` descends into the
smallest before-child of `n` repeatedly until reaching a node with no
before-children. `first(a₁)` is `L`'s successor in `base(N)`, removed
elements included; it may differ from the visible right neighbour.

The new node's refs are its anchor plus the replica's current tips of the
object, that is, the applied nodes no applied node references. When
typing, the previous character is the only tip, so `refs = {anchor}`.

**P6, non-interleaving.** Under this rule the tree is Fugue's tree with
the id order as sibling order, and Fugue's theorem applies: concurrent
insertions into one position render as contiguous blocks, and the
structure is maximally non-interleaving in the sense of Weidner &
Kleppmann 2023. A client that deviates from the rule can, by P3,
interleave only its own content.

A typing burst is a chain of after-children, each the only child of the
previous. Section 5 stores such a chain as one run.

## 4. What is promised

Everything above is a function of a set of nodes. The guarantees follow.

- **Convergence** (P1). Replicas that hold the same nodes show the same
  document, regardless of how many participants are faulty or malicious
  and regardless of delivery order. No participant can prevent two honest
  replicas that have exchanged their nodes from agreeing.
- **Unforgeable references.** A node's refs are an unforgeable lower
  bound on what its author had seen: every referenced node genuinely
  existed first. The bound is not an upper bound; an author may omit
  nodes they saw. `≺` is therefore sound, not complete.
- **No identity.** Nothing in a node says who wrote it. No per-writer
  state exists; anyone may write; the same edit by two writers is one
  edit (P5).
- **Bounded influence of id choice** (P3).

The following are explicitly not promised.

- **Content.** Anyone can remove anything and anchor anything anywhere.
  A remove is a visible node that any later insert can answer, but the
  structure does not judge intent.
- **Liveness.** A writer who withholds their nodes withholds them.
- **Invariants beyond convergence.** Consensus is needed for that, and
  this is not consensus.
- **Non-interleaving against a dishonest client** beyond P3.

The registers of Section 6 add one more guarantee: where a decision would
be about someone else's content, no id order and no fabricated
concurrency can make it. Such decisions freeze until a later node
resolves them explicitly.

## 5. Encoding

Two things are encoded: the preimage of each node, which fixes identity,
and bundles of nodes, which are for storage and transport. Both are
canonical: one node set, one byte string. Appendix A gives the preimage;
ENCODING_SPEC.md gives the bundle, in which a reference to a node of the
same bundle is a position and any other is an id.

**Runs.** A chain `x₁, …, xₖ` where each `xⱼ₊₁` has `at = After(xⱼ)` and
`refs = {id(xⱼ)}` is stored as its head's anchor plus the payloads. Each
id is recomputed from the chain when needed, so identity stays per
element while storage stays near the text size. An insert between two
elements of a stored run splits the stored run; it changes no identity.

**Values.** In a preimage a payload is always its 32-byte value id. In a
bundle a letter is written as itself, in its run, and its id derived on
decode, so the two forms are the same node.

## 6. Extensions

Each extension adds one operation kind to the same DAG, under the same
id rule, delivery rule, and well-formedness discipline. Each is a
*register* with explicit supersession. The register pattern is defined
once here.

### 6.1 Registers

A register op carries `overwrites: Set<Id>`, which is part of its named
refs. For a register `r` with op set `ops(r)`:

    heads(r) = { u ∈ ops(r) : id(u) ∈ overwrites(v) for no v ∈ ops(r) }

The register's *history* is the DAG whose edges are `overwrites`, with a
root that every op implicitly overwrites (each register names its root).

- `|heads(r)| = 1`: the register's value is that head's.
- `|heads(r)| > 1`: the register is *in conflict*. All heads are reported.
  Where a single value is required, the value is the **last agreed** one:

      la({h}) = h
      la(H)   = la( maximal elements of ⋂ { ancestors of h : h ∈ H } )

  which terminates at the root. An op that names every current head in
  `overwrites` ends the conflict.

The id order is never consulted. A register's value is other people's
content, so a searched-for id must not decide it, and a conflict
fabricated by omitting a seen head must gain nothing. Under `la` it gains
nothing: the value freezes where it already was.

Honest writers name every head they see in `overwrites`. For honest
writers a conflict is exactly a pair of concurrent ops. For any writer a
conflict is non-supersession, which is what the definition says.

`TOMBSTONE` is the id of the empty value (Appendix A). A register whose
value is `TOMBSTONE` is cleared.

### 6.2 Move

    Move { target: Id, to: Anchor, overwrites: Set<Id> }
    named = { target, anchor(to) } ∪ overwrites

One register per element `x`: its placement. `ops(x)` is the moves whose
target is `x`; the root is `x`'s own insert. Well-formed iff `target` is
an element and `anchor(to)` is `g`, an element, or a move op of the same
object, and is not `target`. With this extension an `Insert` or `Mark`
may also anchor on a move op; Section 2.1's check admits move ops too.

Let `dec(x)` be the register's value. Rendering changes in one place:

    Seq(N) = [ payload(x) : x ∈ Live(N), ordered by the base position of dec(x) ]

where a move op `m` takes a position in the tree exactly as an insert
child of `anchor(to(m))` would, keyed by `id(m)`. Elements anchored on
`x` keep their positions; elements anchored on a move op `m` render next
to `m` whether or not `m` currently decides. A removed element is removed
wherever its register says it is.

Moves are same-object only. Relocation between objects is Section 6.5.

### 6.3 Mark

    Mark { start: Anchor, end: Anchor, kind: Id, value: Id, overwrites: Set<Id> }
    named = { anchor(start), anchor(end) } ∪ overwrites

A mark names two *points*. `Before(c)` is the point crossed immediately
before `c` in the base order, after all of `c`'s before-descendants;
`After(c)` is crossed immediately after `c`, before its after-descendants.
An element is *covered* by a mark iff its rendered position lies between
the mark's points. Points are base positions and never move (P2); whether
a span grows when typing at its edge is entirely the choice between
`Before(s)` and `After(p)` for its start, and dually for its end.

One register per `(element, kind)`. `ops(x, k)` is the marks of kind `k`
that cover `x`; an entry of `overwrites` counts only if it names a mark
of the same kind that also covers `x`. The root is "unmarked". A value of
`TOMBSTONE` is an unmark. All heads are reported; a mark whose value has
consequences outside the text, such as a link target, is shown as in
conflict rather than resolved.

Well-formed iff both anchors resolve in one object and `end` is not
before `start` in the base order; this is a permanent verdict by P2.

### 6.4 Put

    Put { key: Id, value: Id, overwrites: Set<Id> }
    named = overwrites

A key-value object under the same DAG. One register per key; `ops(k)` is
the puts whose key is `k`, and an entry of `overwrites` counts only if it
names a put on the same key. The root is "absent". Key and value are
value ids, not refs. A read returns `heads(k)`; the application decides
what to do with more than one. There is no last-writer-wins.

### 6.5 Place

Draft. `Place` records, in an object's own DAG, which element of which
container holds it:

    Place { placed_at: Id, overwrites: Set<Id> }
    named = overwrites

`placed_at` is the id of an `Insert` in some container whose payload is
this object's origin, or `TOMBSTONE` for detached. It is a value, not a
ref. One register per object; the root is the insert whose id equals the
origin, if the origin was chosen that way, else "unplaced". A container
element whose payload is an origin is shown iff the register's value
names it and the element is live. Objects whose containment forms a cycle
are shown detached, as a flagged group, until a later `Place` breaks the
cycle.

## Appendix A. Identity

    NODE_CONTEXT  = "hashweb v1 node id"
    VALUE_CONTEXT = "hashweb v1 value id"

    id(u)       = BLAKE3::derive_key(NODE_CONTEXT,  enc(u))
    value_id(a) = BLAKE3::derive_key(VALUE_CONTEXT, artifact(a))
    TOMBSTONE   = value_id(Tombstone)

    enc(u) = kind : varint                 -- 0 Insert, 1 Remove, 2 Move, 3 Put, 4 Mark, 5 Place
             |refs| : varint               -- ≥ 1
             refs : |refs| × 32 bytes      -- ascending, unique
             body_len : varint
             body                          -- per kind; refs addressed by index

    anchor = varint((ref_index << 1) | side)   -- side 0 Before, 1 After
    value  = 32 bytes                          -- a value_id or a node id

    artifact = kind : varint ‖ bytes
               0 Tombstone (empty)  1 Bool  2 Int (zigzag varint)
               3 Char (UTF-8)  4 String  5 Bytes  6 F64 (LE)

Varints are minimal LEB128. Sets are sorted and duplicate-free. Any
violation is malformed and the bytes are rejected. Unknown kind tags are
not malformed: the envelope still parses, so the node can be stored,
forwarded, and referenced before the software that interprets it exists.
Test vectors in `tests/grammar_vectors.rs` fix every constant above.

## Appendix B. References

- M. Weidner, M. Kleppmann. *The Art of the Fugue: Minimizing
  Interleaving in Collaborative Text Editing.* 2023.
- M. Kleppmann. *Making CRDTs Byzantine Fault Tolerant.* PaPoC 2022.
- M. Kleppmann, V. Gomes, D. Mulligan, A. Beresford. *Interleaving
  anomalies in collaborative text editors.* PaPoC 2019.
- H. Attiya et al. *Specification and Complexity of Collaborative Text
  Editing.* PODC 2016.
