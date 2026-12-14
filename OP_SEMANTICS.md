op: E -> Op
vis \subseteq E x E

Conditions:
1. E is finite
2. transitivity of vis: a vis b ^ b vis c ==> a vis c
3. irreflexivity: \not{\exist} e \in E. e vis e (by transitivity this excludes multi-step cycles)

2 + 3 make vis a strict-partial-order

**Tier 0 — the op is the state**

1. **G-Set** (grow-only set). Merge = union. No conflict is possible, so there's nothing to specify. The degenerate case.

ops:
```
add(x: X)
```

queries:
```
contains(x: X): Bool
[contains(x)](E, vis) = x \in [read](E, vis)

read: Fin(X)
[read](E, vis) = {x | ∃e \in E. op(e) = add(x) }
```

2. **Max/Min-Register**. Merge = join/meet over semilatice domain X. Same triviality. Assume X has bottom/top defined
ops:
```
offer(x: X)
```

queries:
```
read: X
[read](E, vis) = join {x | ∃e \in E . op(e) = offer(x) } -- replace join with meet for a min-reg
```

**Tier 1 - the 

3. **G-Counter**. Vector of per-replica counts; merge = pointwise max, value = sum. First appearance of per-replica decomposition, which is the standard trick for making a non-monotone thing monotone.

ops:
```
inc()
```

queries:
```
read: Nat
[read](E, vis) = |{e \in E | op(e) = inc()}|
```

**Tier 1 — removes exist, and you must pick a winner**

4. **PN-Counter**. Two G-Counters. Illustrates the trick above: decrement isn't monotone, so you split into increments and decrements and subtract at read time.

ops:
```
inc(a.c)
dec(a.c)
```
queries:
```
read: Int
[read](E, vis) = |{x \in E | x = inc(_)}| - |{x \in E | x = dec(_)}|
```

5. **2P-Set**. Adds ⊔ removes, tombstones forever. Remove wins permanently — an element can never be re-added. The first design with an honest semantic wart, and useful to study for exactly that reason.

ops:
```
add(x)
rm(x)
```

queries:
```

```


6. **LWW-Register**. First structure needing arbitration rather than just visibility: concurrent writes are resolved by an external total order on timestamps. Semantically simple, but it silently discards data and inherits every problem your clock has.
7. **MV-Register**. Value = the values of the `vis`-maximal writes. Pure visibility, no arbitration, no data loss — at the cost of returning a set and making the application decide.
8. **LWW-Element-Set**. Per-element timestamps for add and remove. Cheap, and adequate more often than purists admit.

**Tier 2 — operations need unique identity**

9. **OR-Set** (observed-remove). Each add generates a unique tag; a remove deletes only the tags it has observed. Add-wins, and re-adding works. This is the first real conceptual jump — the spec now quantifies over *operation instances*, not values.
10. **Remove-wins set**. Mirror image; less common, occasionally what you want.
11. **Optimized OR-Set / causal-context OR-Set**. Replaces the tombstone set with a version vector. Same semantics, dramatically better space, considerably fussier proof.
12. **δ-CRDTs** (Almeida, Baquero, Shoker). Not a data type but a discipline: ship join-irreducible deltas instead of whole states. Worth knowing before you commit to a state-based design.

**Tier 3 — composition and nesting**

13. **OR-Map / Riak DT Map**. Keys map to nested CRDTs. The new question is the update/remove conflict: one replica removes a key while another updates the value inside it. Resolving this well is what motivated the causal-context machinery in Riak and Automerge.
14. **CRDTs with reset**. Reset is the operation that breaks naive designs, because it must dominate everything causally prior and nothing concurrent.

**Tier 4 — total order over elements (the cliff)**

15. **WOOT**. The original; correct, and complicated enough that almost nobody implements it now.
16. **RGA / causal trees**. Insert-after a unique ID, tombstoned deletes, concurrent inserts at the same position broken by timestamp. The usual starting point for a real implementation.
17. **Logoot / Treedoc / LSEQ**. Dense position identifiers between neighbours. The trade is different: no tombstones, but identifiers grow, and allocation strategy becomes a performance question.
18. **YATA** (Yjs). Origin-based conflict rule for concurrent inserts; fast in practice.
19. **Fugue / interleaving-free sequences**. Recent work (Weidner & Kleppmann) on the fact that most of the above interleave characters from concurrent insertions in ways users find grotesque — a correctness property invisible to convergence.

**Tier 5 — the frontier**

20. **JSON CRDT** (Kleppmann & Beresford). Nested maps and lists together.
21. **Replicated tree with move**. Genuinely hard: concurrent moves can create cycles, and no purely local rule avoids them. Kleppmann et al.'s solution needs an undo-redo log against a total order — the one place where the usual "just make it commute" advice fails outright.
22. **Peritext / rich text**. Sequence plus formatting marks with their own expand/contract behaviour at boundaries.
