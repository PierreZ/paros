---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: proof-pending-writes
scenes: "proof-pending-writes proof-pending-writes-log"
description: The proof adds a response to each pending write up to the largest log index that a complete operation used.
---

Which pending writes does the proof complete? It starts with any [history](../histories/) `H` that the
protocol permits: the list of the requests and responses of all clients. It must add responses at the end, which gives `H'`, and then find
[a linearization](../linearizable-history/).

A request with no response is **pending**. The **log index** is the number of a log entry.

<div data-scene="proof-pending-writes"><p class="aside">The animation needs JavaScript.</p></div>

**Let `k` be the largest log index that a complete operation of `H` wrote or read: add a response to
every pending write with an index from 0 to `k`.**

An operation is complete when it has its response, and `complete(H)` is `H` with only these.

## Why is there a write at each index up to k?

<div data-scene="proof-pending-writes-log"><p class="aside">The animation needs JavaScript.</p></div>

For every index from 0 to `k`, `H` has a write, possibly pending, that is chosen in that log entry.

- **A complete write has index `k`.** The protocol executes commands in log order. So the write can
  complete only after all writes with a smaller index are chosen, and executed by some replica.
- **A complete read reads from index `k`.** The write at index `k` was executed. So again, all writes
  with a smaller index are chosen.

To get the new responses, execute the `k + 1` commands in log order. Only the pending writes get a new
response.

The proof does not name the case of a noop, a command that does nothing.

## In paros

- A new leader fills an empty entry with a `Noop`
  ([`recover.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs)).
- The proof has one configuration, no disk fault and no compaction. paros has
  [rules for these](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos).
