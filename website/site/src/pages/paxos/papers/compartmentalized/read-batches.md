---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: read-batches
scenes: "read-batches"
description: A batch of reads asks one row of acceptors once, and goes to one replica as one message.
---

A read alone needs one message to each acceptor of a row, their answers, and one message to a
replica. Many reads repeat the same work. A batch can share it.

<div data-scene="read-batches"><p class="aside">The animation needs JavaScript.</p></div>

**A batch of reads asks one row of acceptors only once, and it goes to one replica as one
message.**

Read batching is almost the same as write batching, but the leader has no part in it:

1. A client sends its read to a random batcher.
2. The batcher puts many reads into one read batch `X`.
3. When the batch is complete, the batcher sends `PreRead⟨⟩` to a read quorum: one row.
4. The batcher computes the watermark `i`, the maximum of the answers. It then sends `Read⟨X, i⟩`
   to any one replica.

Read unbatching is the same as write unbatching:

5. The replica executes the batch of reads and puts the results into one result batch.
6. It sends the result batch to a random unbatcher, which sends each result to its client.

So the batcher does the work that [the client did before](../leaderless-read/): it asks the row
and computes the maximum.

The order of steps 2 and 3 is important (our reading). Each read of `X` started before the batcher asked the
row, so the watermark covers all operations that ended before any of these reads began.

## In paros

- A role of its own, the [`Reader`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs), batches the reads. The reads for one replica
  and one row share one round of `PreRead`.
- The results of reads do not go through the `Unbatcher`: the driver of the replica answers the
  client.
