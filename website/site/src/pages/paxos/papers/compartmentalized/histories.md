---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: histories
scenes: "histories histories-order"
description: A history is the list of the requests and responses of all clients, in the order in which they happened.
---

How do you write an execution, to make the idea of [linearizable](../linearizable/) exact? The paper
writes it as a list of events.

Here `w(0)` and `w(1)` write to one register, `r()` reads it, and `c1.w(0)` is an event of
client `c1`. `c1.OK` ends a write of `c1`, and `c1.0` ends a read that gives 0.

<div data-scene="histories"><p class="aside">The animation needs JavaScript.</p></div>

**A history `H` is a finite list of events: the requests and the responses, in the order in which they
happened.**

| Word | Meaning |
|---|---|
| Invocation, response | The event that starts a request, and the event that ends it |
| Operation | An invocation and its response |
| Pending | An invocation that has no response |
| `complete(H)` | `H` without its pending invocations |
| `H \| c` | The **client subhistory**: only the events of client `c` |
| Equivalent | `H \| c = H' \| c` for every client `c` |
| `o1 <_H o2` | Operation `o1` **happens before** `o2`: the response of `o1` comes before the invocation of `o2` in `H` |

The three histories of the paper:

| Name | Figure | Events |
|---|---|---|
| `H_wwr` | 8a | `c1.w(0); c2.w(1); c1.OK; c2.OK; c1.r(); c1.0` |
| `H_pending` | 10 | `c1.w(0); c2.w(1); c1.OK; c1.r(); c1.0` |
| `H_wrw` | 12 | `c1.w(0); c1.OK; c1.r(); c2.w(1); c1.0; c2.OK` |

## The same to each client, but not the same in time

<div data-scene="histories-order"><p class="aside">The animation needs JavaScript.</p></div>

`<_H` is a **partial** order: two operations that overlap have no order. It is also irreflexive: no
operation happens before itself.

So two histories can be equivalent and still have a different happens-before order. An equivalent
history alone is then not enough for [linearizability](../linearizable-history/), which also needs
the real-time order.

## In paros

- This page defines words. The code of `paros-consensus` has no such history of client events.
