---
layout: top
title: The ops
---
# Two ops
```rust
enum Anchor { Before(Id), After(Id) }

enum Op {
  Insert { at: Anchor, payload: Id },
  Remove(BTreeSet<Id>),
}
struct HashNode { pins: BTreeSet<Id>, op: Op }
```
The anchor, the payload, and the deleted set are explicit references. The hash names the op and breaks sibling ties; it carries no other meaning. {.mt}
