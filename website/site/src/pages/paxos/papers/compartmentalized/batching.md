---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: batching
scenes: "batching"
description: With larger batches, the proxy leaders and the acceptors do less work for each command, but the leader and the replicas do not.
---

Which machines have less work when the commands go in batches, and which do not?

Every state machine replication protocol can use **batching** to increase throughput, and
MultiPaxos too. The usual way: clients send their commands to the leader, and the leader groups many commands into
one batch.

A batch takes the place of a command: one log entry, one `Phase2a`, one vote. Only the replicas
change: a replica executes one full batch at a time, and then it sends one result to each client
that has a command in the batch.

<div data-scene="batching"><p class="aside">The animation needs JavaScript.</p></div>

**Proxy leaders and acceptors work once for each batch. The leader and the replicas still work once
for each command.**

The commands of a batch share the communication cost and the computation cost of the protocol:

- **An acceptor** handles two messages for each command without batching, and two for each
  batch with batching. With batches of 10, that is 10 times fewer per command.
- **A proxy leader** also has less work per command as the batch gets larger.
- **The leader** receives `n` messages and sends one message for a batch of `n` commands. Its
  cost follows the number of commands.
- **A replica** has the same problem at the other end: it sends `n` results for a batch of `n`
  commands.

So the leader is probably the bottleneck. [Batchers](../batchers/) correct this first, and
then [unbatchers](../unbatchers/) correct the replicas.

## In paros

- As in the paper, one log entry holds a batch of requests
  ([`Command::Batch`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/journal/command.rs)). The replica judges each request alone, in batch order.
