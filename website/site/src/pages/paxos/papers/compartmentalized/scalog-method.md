---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: scalog-method
scenes: "scalog-method"
description: Scalog replicates commands in batches on many servers, and then orders only the ids of the batches.
---

How does Scalog work? It is a replicated shared log that collects commands in batches on many servers
before it orders them, much as [batchers](../batchers/) do.

1. A client sends its values to one of many servers, not to a leader. The servers are in groups, the
   *shards*.
2. The servers of a shard replicate the values. They tell an *aggregator* what they have: their
   *local cuts* (our reading). A *root* aggregator is above the others (our reading).
3. From time to time, the batches of the servers are sealed and get an id.
4. Only the id goes to a protocol such as MultiPaxos, which orders it.

<div data-scene="scalog-method"><p class="aside">The animation needs JavaScript.</p></div>

**Scalog replicates the commands in batches first, and then orders only the ids of the batches.**

This removes one bottleneck, as batchers do. Scalog is a protocol, and compartmentalization is a
method for each bottleneck of many protocols. The authors use it here on MultiPaxos, Mencius,
S-Paxos and [a part of Scalog](../scalog-comparison/).

They also use it on EPaxos: section 9 points to another paper that shows how, and section 5 says that
they work on Raft and EPaxos.

Scalog also differs from Compartmentalized MultiPaxos:

- **It is a log, not a state machine.** It has no replicas. You must add them, and they become the
  bottleneck if you do not split them.
- **It has no fast linearizable reads.**

Scalog is also more complex to operate: you must manage its aggregators. And the two fail in
different ways:

| What fails | What the paper says |
|---|---|
| an aggregator of Scalog | You must find it and replace it. If the root aggregator fails, the useful throughput falls to zero for a short time. |
| a server of Scalog | The commands that are not yet replicated are lost, on all the servers of its shard. |
| a batcher | Only its own commands that it has not sent are lost. |

## In paros

- paros has batchers ([`Batcher`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs)). It does not build Scalog.
