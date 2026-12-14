# HashSeq

## Operations

```
Anchor = Before(Id)
       | After(Id)

Op = Insert(at: Anchor, value: Id, overwrites: Set[Id])
   | Remove(Set[Id])
   | Move(target: Id, to: Anchor, overwrites: Set[Id])
```

I wonder if it makes sense to make inserts have an overwrites field, effectively reducing inserts and removes into one operation.

The main issue with removes it that because its specified in terms of Id's, these can be non-contiguous and so we get no compression from batching multiple together.


if instead we reduce insert / remove to a single Patch(..) operation, we can constrain removes to be contiguous somehow making removes compressible.




A sketch:


```
type Anchor = Before(Id) | After(Id)
type Op = Patch(from: Anchor, to: Anchor, values: List[Id])
        | move(target: Id, to: Anchor)
```

Baseline performance numbers:
```
Performance
Trace                        Avg(ms)    StdDev%    Min(ms)    Max(ms)  Iter(ms)  Correct       Runs      Ops/sec  Patches/sec
-------------------------------------------------------------------------------------------------------------------------------
MEM trace: total=24198027 runs=2375163 (elements=898868 text=351923) intern_vecs=10423640 befores=149592 afters=81444 remove_nodes=0 remove_runs=1291728 id_map+index+rest=9876460 [elems=182315 removes=0]
automerge-paper               177.05       0.5%     174.96     179.60      0.87        T       7067      1467230      1467230
MEM trace: total=48376619 runs=5336831 (elements=2271036 text=703463) intern_vecs=21253416 befores=153000 afters=79920 remove_nodes=2230684 remove_runs=192824 id_map+index+rest=19129944 [elems=522531 removes=4196]
rustcode                      473.68       1.9%     462.77     504.99      0.85        T       7538      2068584        84811
MEM trace: total=9268480 runs=1804896 (elements=463992 text=182040) intern_vecs=3900632 befores=76236 afters=39832 remove_nodes=502536 remove_runs=96072 id_map+index+rest=2848276 [elems=93984 removes=1834]
sveltecomponent                71.41       0.9%      70.61      74.29      0.18        T       3669      2373909       276564
MEM trace: total=21173297 runs=3934221 (elements=1132652 text=495193) intern_vecs=9008504 befores=291592 afters=161044 remove_nodes=1011912 remove_runs=723768 id_map+index+rest=6042256 [elems=212489 removes=5257]
seph-blog1                    186.69       2.8%     182.40     203.39      0.87        T      11779      1972267       739143
MEM trace: total=2482085 runs=723865 (elements=116556 text=48345) intern_vecs=946672 befores=18256 afters=19820 remove_nodes=9788 remove_runs=48736 id_map+index+rest=714948 [elems=22737 removes=80]
clownschool_flat               13.49       0.6%      13.41      13.91      0.11        T       1067      1802842      1718058
MEM trace: total=2628552 runs=662476 (elements=130328 text=59168) intern_vecs=1046424 befores=36484 afters=20128 remove_nodes=0 remove_runs=103036 id_map+index+rest=760004 [elems=23720 removes=0]
friendsforever_flat            15.51       4.1%      15.29      19.90      0.14        T       1477      1681444      1681444
MEM trace: total=3887656 runs=574316 (elements=208384 text=84016) intern_vecs=1726944 befores=35888 afters=38796 remove_nodes=86668 remove_runs=92708 id_map+index+rest=1332336 [elems=41470 removes=483]
json-crdt-blog-post            22.40       0.5%      22.30      22.80      0.18        T       1771      2295980       957455

Storage (bytes; ratios are over final UTF-8 text size)
Trace                           Text     Memory    Mem/x    Encoded    Enc/x    Text+gz     Enc+gz Enc/Enc+gz
--------------------------------------------------------------------------------------------------------------
automerge-paper               104852   24198027  230.78x     436200    4.16x      27528     301874     1.44x
rustcode                       65218   48376619  741.77x     807002   12.37x      17207     382503     2.11x
sveltecomponent                18451    9268480  502.33x     230554   12.50x       5953     143105     1.61x
seph-blog1                     56769   21173297  372.97x     634922   11.18x      21123     476534     1.33x
clownschool_flat               21148    2482085  117.37x     127164    6.01x       8805     111628     1.14x
friendsforever_flat            21362    2628552  123.05x     112731    5.28x       9214      96513     1.17x
json-crdt-blog-post            31548    3887656  123.23x      87493    2.77x      10369      58394     1.50x

Encoded byte breakdown by section
Trace                         Total      Dict      Runs   RunText   Befores    RmRunF    RmRunB    RmSing   RmOther
------------------------------------------------------------------------------------------------------------------------
automerge-paper              436200    139842    140662    182315     98049     11192     28181     18271         0
rustcode                     807002    142818    436610    522551    153997       255      3126     11479     58714
sveltecomponent              230554     69058     43226     93984     82315       126      1462      5799     28565
seph-blog1                   634922    229922    168754    212497    139825       322      8890     20676     66529
clownschool_flat             127164     78082     36236     22737      8729         0      1215      2036       863
friendsforever_flat          112731     64258     27820     23720     15221       940      2039      2450         0
json-crdt-blog-post           87493     24738     33591     41512     19907         0      1252      3304      4698
  RunText is the actual character bytes (UTF-8) inside the Runs section — everything else is structural overhead.

Byte breakdown as % of encoding
Trace                       Dict%   Runs%   Text%    Bef% RmRunF% RmRunB% RmSing% RmOther%
----------------------------------------------------------------------------------------------------
automerge-paper             32.1%   32.2%   41.8%   22.5%    2.6%    6.5%    4.2%    0.0%
rustcode                    17.7%   54.1%   64.8%   19.1%    0.0%    0.4%    1.4%    7.3%
sveltecomponent             30.0%   18.7%   40.8%   35.7%    0.1%    0.6%    2.5%   12.4%
seph-blog1                  36.2%   26.6%   33.5%   22.0%    0.1%    1.4%    3.3%   10.5%
clownschool_flat            61.4%   28.5%   17.9%    6.9%    0.0%    1.0%    1.6%    0.7%
friendsforever_flat         57.0%   24.7%   21.0%   13.5%    0.8%    1.8%    2.2%    0.0%
json-crdt-blog-post         28.3%   38.4%   47.4%   22.8%    0.0%    1.4%    3.8%    5.4%

Run size distribution (chars per run)
Trace                         Runs  TotalChrs   Min  Median     p99   p99.5   p99.9     Max     Avg
------------------------------------------------------------------------------------------------
automerge-paper               7067     182315     1       5     266     334     647    1396   25.80
rustcode                      7538     522531     1       5     229     424    5885   69106   69.32
sveltecomponent               3669      93984     1       4     141     298    5995   14888   25.62
seph-blog1                   11779     212489     1       6     117     205     654   13966   18.04
clownschool_flat              1067      22737     1       4     184     206     280     573   21.31
friendsforever_flat           1477      23720     1       4     153     187     262     314   16.06
json-crdt-blog-post           1771      41470     1       5     194     299    1725    2013   23.42
```


It would be really cool if we simply define the hashdag and each op type becomes a semantic plugin layering meaning onto the DAG

This means that really, we need to define the node interface rather than relying on a concrete type

To define the hash DAG, it is sufficient to require a node to list itsdependencies, i.e. the happens after relation:

  Given some node u \in U
  
  dep(u) -> {Id}



Then to define objects being acted on by these nodes, we can layer secondary dags on top of the this causal dag. These object dags can be rooted to some object ids seen outside of the dag


i.e. denote o \in O an object


o \nin U

but \exists u \in U s.t. o \in objs(u) 

thus nodes can act atomically across multiple objects.


Not every u \in U must explicitly name the object o \in O it is acting on, it can reference other nodes u' which had acted on o and this transitively makes u act on o.

This is done in order to avoid repeating the object reference in each node u when it could be derived from the semantic dag.

in practice this tends to mean that only the first node acting on a brand new object ever mentions the object by name, all subsequent nodes chain from previous nodes.

The semantic dag of the hashseq forms an insertion tree where an in-order traversal reveals the encoded sequence.

The semantic dag of the hashkv forms an MVR where concurrent writes are realized as non-overlapping overwrite sets.

These semantic dag layers can overlap across each other where you can have nodes acting on multiple objects concurrently leading to semantic layers between different object types overlapping.

This is a natural artifact of hashes supporting a safe form of hetergenous interaction between objects. Node payloads are not constrained to the current set of semantic layers, Hashes are naturally future proof in that if you define objects over hashes, you do not need to know the pre-image of those hashes in order to order them (in the case of hashseq). And once your software is upgraded to understand the pre-images of the hashes, you will then see the document correctly, but, prior to upgrading, you could still use the document in a degraded state since hashseq can still order payloads that are uninterpretable.

This hetergenaity extends to the semantic layer as well, again, given that hashes share a namespace, you can introduce new node kinds that can reference other node kinds and in this way, you can layer on more semantic information in a future proof way. If you don't yet understand the new node types, you can simply buffer them until your software upgrades to support them.

an example of this layering is an atomic movement of payloads between two objects, this node would encode a new semantic layer of moving a value from one source object to a target object. 

another example would be layering of comment / markup system on top of a hashseq. 

Now to define the system.

A semantic layer must have the following properties:

1. there exists a canonical encoding for nodes
2. a node u satisfies:

id(u) \in u256
deps(u) \sub P(u256)


That suffices for being a wellformed node in the hashweb substrate. Now to be a wellformed semantic layer, it must define the table of interactions:

Given u, enumerate the types of nodes it can interact with and define the types of conflicts that may arise and how they are resolved.


e.g. HashSeq:

The HashSeq semantic layer introduces two node kinds:

    Patch(start: Anchor, end: Anchor, values: Vec<Id>, extra_tips: Vec<Id>)
    Move(target: Id, to: Anchor)

Now we must define the DAG substrate properties:

    id(Patch(start, end, values)) = blake3("HASHSEQv1-PATCH", start, end, **values)
    deps(Patch(start, end, values, extra_tips)) = {start, end, extra_tips}

And finally, defining the semantics of the node:

Patch(start: Anchor, end: Anchor, values: Vec<Id>, extra_tips: Vec<Id>)

1. all positionally between start and end are tombstoned (if start == end, no nodes are tombstoned)
2. values are inserted at start.

Interaction constraints:
- start must be a positioned node in this object
- end must be a positioned node in this object
-

## The substrate envelope

Status: 2026-07-24, first stab. The layer-independent node contract — the
thing that makes "semantic layers over one causal DAG" operational rather
than aspirational. GRAMMAR_SPEC.md Part A already implements this shape for
the current six kinds; this section restates it as the substrate's contract
so that a new layer (e.g. Patch above) is a kind-tag addition, never a
grammar change and never an identity fork.

### Grammar

```
node     := envelope ‖ body
envelope := kind      : varint            -- kind tag; ONE shared tag space across all layers
            ref_count : varint            -- |refs(u)|, ≥ 1
            refs      : ref_count × id    -- sorted ascending, unique
            body_len  : varint            -- exact byte length of body

body     := kind-specific (the layer's grammar). Id-valued ROLE fields
            address the refs table by index (varint); value commitments
            are 32-byte ids inline, never refs.

id(u)    = BLAKE3::derive_key(NODE_CONTEXT, envelope ‖ body)
deps(u)  = refs
```

There is no version field and no layer field: a layer is a set of kind
tags, versioning a kind is minting a new tag, and the only identity-level
version is the context string (bump ⟺ hard fork).

### The four substrate laws

Everything a replica may do with a node it cannot interpret follows from
these; nothing else about a node is layer-independent.

**Law 1 — parse.** The envelope parses without knowing `kind`: any replica
reads `refs(u)` and skips `body_len` bytes. This is what makes buffering,
sync, and commitment work for unknown kinds — deps are extractable from
the envelope alone.

**Law 2 — commitment.** The preimage is the bytes verbatim: the id commits
to the envelope and body exactly as transmitted. Naming is committing —
every id a node references (roles and pins alike) is in `refs`, hence in
the preimage. Acyclicity of the causal DAG is a corollary: you cannot name
an id you cannot yet compute.

**Law 3 — delivery.** A node is applicable when every id in `refs(u)` is
present in the store. Delivery buffers on exactly this set, store-globally;
nothing else holds delivery back. (This is what lets one node's refs span objects —
see multi-object nodes below.)

**Law 4 — extension.** An unknown kind tag is not malformed: the node is
carried opaquely under envelope semantics (Laws 1–3) and interpreted when
the software catches up. A node referencing an unknown-kind node *in a
role* orphans until that kind is known (its meaning depends on the referent's
meaning); a *pin* on an unknown-kind node is satisfied by mere presence.

### Roles vs pins: the semantic/causal split

`refs` is one flat sorted set. Its partition into **roles** (refs some body
field addresses by index) and **pins** (the remainder) is positional, never
flagged — the artifact does not record it, because for any known kind it is
derivable from the body, and for an unknown kind nothing may act on the
distinction anyway (the node is opaque until upgrade).

The split is exactly the semantic/causal split of the layering idea, and
three substrate behaviors hang off it:

|                          | role ref (semantic)              | pin (causal-only)      |
|--------------------------|----------------------------------|------------------------|
| happens-after            | yes                              | yes                    |
| extends `objs(u)`        | yes                              | **never**              |
| unknown-kind referent    | orphans until kind known           | presence suffices      |

A consequence for the sketch above: `Patch.extra_tips` is not a field.
Pins *are* the extra tips — the honest author's frontier remainder — and
because pins live in `refs`, they are committed by the id automatically.
The earlier `id(Patch)` sketch that omitted them was wrong for exactly the
reason this envelope makes unrepresentable.

### Objects are derived, not declared

No object id ever appears in a preimage. `objs(u)` is computed: follow
role refs transitively; each chain bottoms out at an **origin** (an
arbitrary 32-byte value the object's creator chose — the recursion's base,
which is why `ref_count ≥ 1`: no node floats outside a commitment chain).
Each origin reached, paired with a kind, is an object acted on.

This is the "only the first node names the object" property: the first
node's refs = {origin}; every later node chains through prior nodes and
inherits the object through the closure. Pins do not extend the closure —
a causal tip from a foreign object never drags that object into `objs(u)`.

A **multi-object node** is simply a node whose role refs bottom out at
more than one origin (the atomic cross-object move). Law 3 already covers
it correctly: delivery is store-global, so refs spanning objects wait on
the union. Routing (which projections to hand the node to) is transport
metadata — an unhashed routing envelope naming the object id(s) — and
needs no trust: a node routed to the wrong object never applies there,
because its role closure never bottoms at that object's origin.

### The layer interface

To be a wellformed semantic layer, define:

1. **Kind tags + body grammars** — one row per kind in the shared table,
   body canonical per the meta-rules (sorted sets, minimal varints, exact
   lengths).
2. **The role map** — which body fields address `refs`. This *is* the
   layer's semantic-edge declaration; everything in the table above
   follows from it mechanically.
3. **Projection semantics** — how the kind's nodes fold into object state
   (hashseq: the insertion tree; hashkv: per-key MVR).
4. **The interaction table** — for every kind (own or foreign) this
   layer's nodes can reference in a role: the conflicts that can arise and
   their resolution. A new layer must define its interactions with the
   kinds it references; existing layers are never edited — interaction
   authority always lies with the newer layer.

### Worked example: Patch as a layer addition

```
| tag | kind    | body                                                        |
|-----|---------|-------------------------------------------------------------|
| 6   | `Patch` | start: anchor, end: anchor, count:varint, count × value     |
```

- Roles: `start.id`, `end.id`. Pins: whatever frontier the author held.
- `deps` = {start.id, end.id} ∪ pins — all in `refs`, all committed.
- `values` are value commitments (32-byte ids in the body), not refs: they
  never block delivery, and uninterpretable values still order (degraded
  rendering shows placeholders).
- Interaction table: Patch × Insert (concurrent insert inside a patched
  range survives — tombstoning is positional at apply time, not a claim
  over future nodes), Patch × Patch (overlapping ranges: tombstone union;
  both value runs insert at their own starts), Patch × Move (a target
  moved out of the range before … — TBD, this is the hard row).

### Open items

1. **Value commitments are invisible to uncomprehending peers.** Values
   live in the body, so a replica that doesn't know a kind cannot extract
   them for blob prefetch. Acceptable for now (it can't render them
   either); revisit if sync wants want-lists ahead of upgrade.
2. **Pin discipline for multi-object nodes.** Which frontier does an
   honest author pin — one per object acted on? LAYERING.md's granularity
   question resurfaces per-node here; the envelope is agnostic (pins are
   just refs) but the honest-frontier rule needs a multi-object clause.
3. **Patch × Move interaction row** — unresolved above.





