---
layout: left
title: Lamport timestamps
---
# First, Lamport timestamps
Every replica keeps a counter. {.md}
- tick it on every local op {.tight}
- on receiving an op, jump to `max(local, received)`
An op is stamped `(counter, actor id)`. {.md .mt}
+ If a happened before b, a has the smaller counter. Ties are concurrent; the actor id breaks them. One total order, no coordination. {.md .mt}
