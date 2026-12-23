---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: six-steps
scenes: "six-steps"
description: The paper uses its technique six times on MultiPaxos, because the bottleneck moves each time.
---

One use of the technique removes one bottleneck, and then the bottleneck moves. So the paper uses
the technique six times on MultiPaxos.

<div data-scene="six-steps"><p class="aside">The animation needs JavaScript.</p></div>

**Each time, ask three questions: what is the bottleneck, what do we decouple, and what do we
scale?**

| # | Bottleneck | Decouple | Scale: the number of |
|---|---|---|---|
| [1](../leader-bottleneck/) | leader | command sequencing and command broadcasting | proxy leaders |
| [2](../acceptor-bottleneck/) | acceptors | read quorums and write quorums | write quorums |
| [3](../more-replicas/) | replicas | command sequencing and command broadcasting | replicas |
| [4](../read-skips-leader/) | leader and replicas | read path and write path | read quorums |
| [5](../batching/) | leader | batch formation and batch sequencing | batchers |
| [6](../unbatchers/) | replicas | batch processing and batch replying | unbatchers |

Three things to see in this table:

- The leader and the replicas come back. A part can be the bottleneck again after the others are
  fixed.
- Rows 1 and 3 decouple the same two jobs. Row 1 does the change, and row 3 uses it.
- Rows 5 and 6 are for a system that puts commands in batches.

## In paros

- Rows 1 to 5 are in `paros-consensus`: [`proxy_leader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proxy_leader.rs),
  [`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs), [`replica_node.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/replica_node.rs),
  [`reader.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/reader.rs) and [`batcher.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/batcher.rs).
- The unbatcher of row 6 runs in the journal
  ([`unbatcher.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal/src/task/unbatcher.rs)).
- The rules that the paper does not give are in the
  [departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos).
