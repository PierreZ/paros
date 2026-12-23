---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: batchers
scenes: "batchers"
description: Batchers group the commands into batches, so the leader receives one message for each batch.
---

With batching, the leader still receives one message for each command. Who else can make the batches?

The leader has two jobs: it **forms** batches, and it **sequences** them (it gives each batch a log
entry). Only the second job needs one leader.

<div data-scene="batchers"><p class="aside">The animation needs JavaScript.</p></div>

**Batchers form the batches, and the leader only gives each batch a log entry.**

The paper adds a set of at least `f + 1` **batchers** between the clients and the leader:

1. A client sends its command to a batcher that it selects at random.
2. The batcher collects commands. When it has sufficiently many, or when a timeout expires, it
   puts them into one batch and sends the batch to the leader.
3. The leader gives the batch a log entry and sends one `Phase2a` to a proxy leader.

The rest of the protocol does not change.

For a batch of `n` commands, the leader received `n` messages. Now it receives one. So the leader
has less work, and maybe it is no longer the bottleneck.

Batchers work independently, so you can add more of them until they are not a bottleneck.

This is compartmentalization 5:

| Bottleneck | Decouple | Scale |
|---|---|---|
| the leader | batch formation and batch sequencing | the number of batchers |

Reads use batchers too: [a later page](../read-batches/) shows it.

## In paros

- The same role: [`Batcher`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs), with one queue for each journal.
- The paper does not say what a batcher does when the leader changes. In paros it follows a hint
  to the new leader: [D9 of the departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos).
