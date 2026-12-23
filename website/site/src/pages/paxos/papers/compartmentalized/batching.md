---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: batching
scenes: "batching"
description: A batch divides the cost of a message between many commands, but not on the leader and not on the replicas.
---

Every protocol of this type can use **batching** to increase throughput, and MultiPaxos too. The
usual way: clients send their commands to the leader, and the leader groups many commands into
one batch.

The rest of the protocol does not change. A batch takes the place of a command: one log entry,
one `Phase2a`, one vote. The one difference is at the replicas: a replica executes one full batch
at a time, and then it sends one result to each client that has a command in the batch.

<div data-scene="batching"><p class="aside">The animation needs JavaScript.</p></div>

**Batching reduces the messages per command for the proxy leaders and the acceptors, but not for
the leader and the replicas.**

A batch divides the cost of one message between many commands:

- **An acceptor** handles two messages for each command without batching, and two messages for
  each batch with batching. With batches of 10 commands, that is 10 times fewer messages per
  command.
- **A proxy leader** also has less work per command as the batch gets larger.
- **The leader** receives `n` messages and sends one message for a batch of `n` commands. Its
  communication cost follows the number of commands, not the number of batches.
- **A replica** has the same problem at the other end: it sends `n` results for a batch of `n`
  commands.

So the leader is now a very probable bottleneck. [Batchers](../batchers/) correct this first, and
then [unbatchers](../unbatchers/) correct the replicas.

## In paros

- As in the paper, one log entry holds a batch of requests
  ([`Command::Batch`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs)). The replica judges each request alone, in batch order.
