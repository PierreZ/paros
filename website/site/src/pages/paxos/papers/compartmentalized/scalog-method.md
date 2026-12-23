---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: scalog-method
scenes: "scalog-method"
description: Scalog is a protocol that removes one bottleneck. Compartmentalization is a method for each bottleneck of many protocols.
---

Scalog collects commands in batches on many servers before it orders them. This looks like
[batchers](../batchers/). What is the difference?

In Scalog, a client sends its values to one of many servers, not to a leader. From time to time,
the batches of the servers are sealed and get an id. Only the id goes to a protocol such as
MultiPaxos, which orders it.

The servers are in groups, the *shards*. They tell an *aggregator* what they have (their local
cuts), and the *root* aggregator is above the others (our reading).

<div data-scene="scalog-method"><p class="aside">The animation needs JavaScript.</p></div>

**Scalog is a protocol that removes one bottleneck; compartmentalization is a method that you apply
to each bottleneck of many protocols.**

The authors apply it to MultiPaxos, Mencius and S-Paxos here, to EPaxos in another paper, and even
to [a part of Scalog](../scalog-comparison/).

Scalog also differs from Compartmentalized MultiPaxos:

- **Scalog is a log, not a state machine.** It has no replicas. You must add them, and they become
  the bottleneck if you do not split them.
- **It has no fast linearizable reads.**
- **It does one thing:** it replicates commands in batches before it orders them. Batchers solve the
  same problem. Proxy leaders, flexible quorums, unbatchers and separate paths for reads and writes
  remove the other bottlenecks.

Scalog is also more complex to operate: you must manage its aggregators. And the two fail in
different ways:

| What fails | What the paper says |
|---|---|
| an aggregator of Scalog | You must find it and replace it. If the root aggregator fails, the useful throughput falls to zero for a short time. |
| a server of Scalog | The commands that are not yet replicated are lost, on all the servers of its shard. |
| a batcher | Only its own commands that it has not sent are lost. |

## In paros

- paros has batchers ([`Batcher`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs)). It does not build Scalog.
