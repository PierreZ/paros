---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: linearizable-history
scenes: "linearizable-history linearizable-history-extend"
description: A history is linearizable if one sequential history has the same events for each client and keeps the real-time order.
---

How do you test that an execution is linearizable? A choice of [points in time](../linearizable/) is an
idea. With [histories](../histories/), it becomes a test.

A history `H` is the list of the requests and responses of all clients. `w(1)` writes 1 to a register,
and `r()` reads it.

<div data-scene="linearizable-history"><p class="aside">The animation needs JavaScript.</p></div>

**Add zero or more responses at the end of `H`. This gives `H'`. `H` is linearizable if some `H'`
passes two tests:**

- **(a)** `complete(H')` is equivalent to a sequential history `S`.
- **(b)** `S` keeps the order `<_H`.

The words of the tests:

- `complete(H')` is `H'` without the requests that have no response.
- **Equivalent**: each client has the same events in the same order.
- `<_H` is **happens before**: one operation ends before the other one begins. If two operations have
  this order in `H`, they must have it in `S`.
- **Sequential history**: the paper does not define it. Our reading: one operation at a time.
- **Legal**: the [proof](../proof-order/) also says this word, with no definition. Our reading: each
  response is correct. We need both here.

`S` is then a **linearization** of `H`. The one of the paper for `H_wwr` is:

| Name | Events |
|---|---|
| `S_wwr` | `c2.w(1); c2.OK; c1.w(0); c1.OK; c1.r(); c1.0` |

The paper draws it in Figure 13. The caption there says `S_wrw`, but the text and the drawing are
`S_wwr`.

## Why can we add responses?

A write can have an effect before its client gets the response (our reading of Figure 14). Then a read
sees a write that `complete(H)` does not have.

<div data-scene="linearizable-history-extend"><p class="aside">The animation needs JavaScript.</p></div>

## In paros

- This page defines a word and has no rule to copy.
