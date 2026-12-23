---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: proof-order
scenes: "proof-order"
description: The proof puts the writes in log order, and each read after the write that it reads from.
---

We prove that the reads without a leader are linearizable. In which order do we put the operations?

`H` is a [history](../histories/): the requests and responses of all clients. The proof added
[some responses](../proof-pending-writes/), which gives `H'`, and `complete(H')` has only the
operations with a response. Now it must build one order `S` of these operations.

<div data-scene="proof-order"><p class="aside">The animation needs JavaScript.</p></div>

**`S` has all writes in log order, and each read from index `i` after the write at index `i`.**

More than one read can read from index `i`. They can have any order that keeps `<_H`, where
`x <_H y` means that `x` ends before `y` begins.

The proof must show two things:

1. `complete(H')` is equivalent to `S` (each client has the same events in the same order), and `S` is
   legal. The paper does not define "legal"; our reading is that each response is correct.
2. `S` keeps `<_H`.

The two orders follow from one claim. The operation `x` writes to or reads from log index `i`, and `y` does this
at index `j`:

<aside class="callout" data-tag="The claim">

If `x` ends before `y` begins, then `i ≤ j`.

</aside>

| To show | Why |
|---|---|
| Equivalent | Each client has its operations in the same order in `H'` and in `S`. A client has one open operation at a time, so the claim applies to any two of them (our reading). |
| Legal | The paper gives no argument. Our reading: `S` executes the writes in log order, as the replicas do, and a read from index `i` sees the state after entry `i`. So each response is the one that a replica gave, or that the proof added. |
| `S` keeps `<_H` | `S` has the order of the log index, and equal indices keep `<_H`. So if `x <_H y`, then `i ≤ j`, and `x` comes before `y` in `S`. |
| The case `i = j` | Our reading: `y` is a read, because a later write has `i < j`. A read comes after the write of its index, and two reads keep `<_H`. |

The claim has four cases:

| `x`, then `y` | To show | Page |
|---|---|---|
| write, write | `i < j` | [the later write](../proof-later-write/) |
| read, write | `i < j` | [the later write](../proof-later-write/) |
| read, read | `i ≤ j` | [the later read](../proof-later-read/) |
| write, read | `i ≤ j` | [the later read](../proof-later-read/) |

## In paros

- The proof has one fixed configuration. paros adds rules for a read across a change of configuration
  ([D5](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos)).
