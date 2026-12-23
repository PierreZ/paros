---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: unbatchers
scenes: "unbatchers"
description: A replica sends one message with all the results of a batch, and an unbatcher sends each result to its client.
---

After a replica executes a batch of `n` commands, it sends `n` results to `n` clients. So its
communication cost follows the number of commands, not the number of batches. The leader had the
same problem before the batchers.

<div data-scene="unbatchers"><p class="aside">The animation needs JavaScript.</p></div>

**A replica executes the batch and sends one message with all results; an unbatcher sends each
result to its client.**

A replica has two jobs: it executes batches, and it sends the results. The paper gives the second
job to a set of at least `f + 1` **unbatchers**:

1. The replica executes the batch of commands and puts the results into one result batch.
2. It sends the result batch to an unbatcher that it selects at random.
3. The unbatcher sends each result to its client.

This decreases the load on the replica: it sends one message for a batch, not `n`.

Like batchers, unbatchers work independently. So you can add more of them until they are not a
bottleneck.

This is compartmentalization 6, the last one of the paper:

| Bottleneck | Decouple | Scale |
|---|---|---|
| the replicas | batch processing and batch replying | the number of unbatchers |

Now only the batchers and the unbatchers handle one message for each command, and you can add
more of both (our reading).

## In paros

- The same role: [`Unbatcher`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs).
- A [replica](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica.rs) of paros takes the unbatchers in turn, not at random:
  [D11 of the departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos).
