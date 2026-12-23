---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: scale-reads
scenes: "scale-reads"
description: On the acceptors, more rows take more reads and more columns take more writes. One does not cost throughput to the other.
---

Reads and writes use the same acceptors and the same replicas. How do you add machines for one of
them, and does the other one then lose throughput?

<div data-scene="scale-reads"><p class="aside">The animation needs JavaScript.</p></div>

**Add a row to scale the reads, and add a column to scale the writes: one does not cost throughput
to the other.**

- **Rows.** A read goes to every acceptor of one row. With more rows, each acceptor gets fewer reads.
- **Columns.** A write goes to every acceptor of one column. With more columns, each acceptor gets fewer writes.
- **Replicas.** A read goes to one replica. With more replicas, each replica gets fewer reads.

So neither the acceptors nor the replicas stay a bottleneck for reads. For writes, the replicas are
different: each one executes every write.

The cost is latency:

- **A new row makes each column longer.** Each write then needs more acceptors, and this can increase
  the tail latency of writes (the time of the slowest writes).
- **A new column makes each row longer.** Each read, and Phase 1 of a new leader, then needs more
  acceptors. This can increase the tail latency of reads.

A workload with many reads is not a special case. The paper cites two systems: Chubby saw fewer than
1% writes, and Spanner saw fewer than 0.3% writes.

## In paros

- As the paper on a grid: a read names one row (`AcceptorConfig::read_row` in
  [`acceptor_config.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs)).
- paros also permits a majority, and then a read asks all the members
  ([`quorum_read.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/quorum_read.rs)).
