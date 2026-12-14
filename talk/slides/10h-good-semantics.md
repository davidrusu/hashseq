---
layout: left
title: Good text semantics
---
# Good text semantics, simplified
Attiya et al.'s strong list specification (a–c), plus the paper's clause (d) {.sm}
There is one total order *lo* over all inserted elements such that every read w = a<sub>0</sub> … a<sub>n−1</sub> satisfies: {.md}
**(a)** a ∈ w  ⇔  an insert of a is visible to the read, and no delete of a is. {.md}
**(b)** i &lt; j  ⇒  (a<sub>i</sub>, a<sub>j</sub>) ∈ *lo*: every read agrees with *lo*. {.md}
**(c)** insert(a, k) puts a at position k of that read. {.md}
**(d)** For X, Y mutually concurrent insertions into the same gap: all of X before all of Y, or all of Y before all of X. {.md}
(d) is what the RGA example violates: Y = ` Alice` lands inside X = ` dear`, ` reader`. {.sm}
