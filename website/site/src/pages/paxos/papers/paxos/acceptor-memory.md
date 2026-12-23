---
layout: ../../../../layouts/Paper.astro
paper: paxos
topic: acceptor-memory
scenes: "acceptor-memory-before acceptor-memory-after"
description: An acceptor keeps its promise and its accepted proposal after a restart. If it forgets them, two values can be chosen.
---

An acceptor can always answer a prepare request, but some answers are useless. Suppose that
prepare request `n` arrives after the acceptor answered a higher number. It will never accept
proposal `n`, so an answer does not help the proposer.

This is a small optimization: the acceptor ignores such a prepare request. It also ignores a
prepare request for a proposal that it already accepted.

With this optimization, an acceptor remembers only two things:

- the highest-numbered proposal that it ever accepted: its number and its value
- the number of the highest prepare request that it answered

The [invariant P2c](../the-invariant/) must stay true for all failures. If an acceptor forgets a
promise, it can accept a proposal that it must refuse. If it forgets a proposal, it can report
"none" when a value is already chosen.

<div data-scene="acceptor-memory-before"><p class="aside">The animation needs JavaScript.</p></div>

**An acceptor must still remember its promise and its accepted proposal after it stops and
restarts.**

This is the same run with an acceptor that remembers:

<div data-scene="acceptor-memory-after"><p class="aside">The animation needs JavaScript.</p></div>

The proposer does not have this duty for a proposal that it started. It can stop the work on a
proposal and forget it, if it never uses the same number again.

<aside class="callout" data-tag="In paros">

The two facts are two writes, [`SetPromise` and `AppendAccepted`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/write.rs). The core cannot see that a disk was lost, so the [driver in `paros-journal`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal/src/task/node.rs) refuses to start a node on an empty disk.

</aside>
