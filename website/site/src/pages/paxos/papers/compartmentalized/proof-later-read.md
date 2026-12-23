---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: proof-later-read
scenes: "proof-later-read proof-later-read-write"
description: The row that a read asks shares an acceptor with the column that chose the earlier command, so the read cannot miss it.
---

We prove that the reads without a leader are linearizable. Can a later read miss an earlier operation?

The [proof](../proof-order/) needs one claim. The operation `x` writes to or reads from log index `i`,
and `y` does this at index `j`. If `x` ends before `y` begins, then `i ≤ j`.

In the last two cases, `y` is a read, and the [grid](../acceptor-grid/) helps.

**The read `y` asks every acceptor of one row, and every acceptor of one column voted for entry `i`: they
share an acceptor, so `y` reads from index `i` or later.**

## x is a read, y is a read

<div data-scene="proof-later-read"><p class="aside">The animation needs JavaScript.</p></div>

- When `x` completes, command `i` is chosen: every acceptor of some write quorum (a column) voted for it.
- When `y` begins, it sends `PreRead⟨⟩` to every acceptor of some read quorum (a row).
- The two quorums intersect. So one `PreReadAck` has a vote watermark of at least `i`, and the client
  takes the maximum.
- The replica answers only after it executed that entry, so `y` reads from `j ≥ i`.

## x is a write, y is a read

<div data-scene="proof-later-read-write"><p class="aside">The animation needs JavaScript.</p></div>

When `x` completes, command `i` is chosen. The rest is the same.

Here `j = i` is possible: `S` puts a read after the write of its index (our reading).

## The end of the proof

All four cases hold. So `S` is equivalent to the extended history and keeps the real-time order. The reads are [linearizable](../linearizable-history/).

## In paros

- The same argument, inside one configuration
  ([`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs), "Safety, written down").
- Across a change of configuration, a read needs a fence and a seal
  ([D5](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos)).
