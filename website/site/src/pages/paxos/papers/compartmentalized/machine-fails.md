---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: machine-fails
scenes: "machine-fails"
description: How many machines of each role survive f failures, and what the paper does not say about a machine that fails.
---

What happens when a machine fails? In the paper, at most `f` machines crash, and none acts
maliciously. The network can lose, delay and reorder messages.

<div data-scene="machine-fails"><p class="aside">The animation needs JavaScript.</p></div>

**The paper says how many machines each role needs, but it gives no rule for a machine that does
not answer.**

Who answers:

- **A majority**: MultiPaxos with `2f + 1` acceptors and no grid.
- **A full row** of the grid: Phase 1 of a new leader, and a [linearizable read](../linearizable/).
- **A full column** of the grid: Phase 2 of each write.

The grid has `r` rows and `w` columns, with `r, w ≥ f + 1`. Our reading: one acceptor that is down
stops its row and its column, and `f` failures always leave one full row and one full column.

A lost command leaves a hole in the log, and the [replicas stop there](../replicated-log/).

| Role | The paper says | It is silent on |
|---|---|---|
| Proposer, `≥ f + 1` | After a leader failure, Phase 1 runs on one row (3.2). | Who sees the failure; how the next leader is elected. |
| Proxy leader, `≥ f + 1` | The leader selects one at random for each command (3.1). | How the leader stops selecting a dead one; a command that a dead one holds. |
| Acceptor, `r × w` | Each row meets each column (3.2). In the evaluation nothing is written to disk, because all data is replicated (8.1). | A column or a row with a dead member; an acceptor that restarts. |
| Replica, `≥ f + 1` | Each one executes all writes, and any one can serve a read (3.4). | A result that a dead one had to send; how a late one gets missing entries. |
| Batcher, `≥ f + 1` | If it fails, all its unsent commands are lost (9). | If the client sends them again. |
| Unbatcher, `≥ f + 1` | Only the number (4.2). | The results that it held. |

The system survives `f` failures. If you add machines, `f` stays the same, but `f` failures come
sooner (3.1). New machines replace the failed ones, with a [reconfiguration protocol](../../matchmaker/why-reconfigure/).

The change of machines is short: the time between two failures is many orders of magnitude
longer. Two roles can share one machine (8.1).

## In paros

paros adds rules ([the departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos)):

- D14: the leader skips a [proxy leader](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/proxies.rs) that is behind.
- D19: it skips a [column](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/columns.rs) with a dead acceptor.
- D9: a batcher follows a hint to the new leader, and sends a repeated request to every node.
- D2: a late replica learns from a peer.
- A stalled log entry gets [a new round](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs).
- [The failure contract](https://github.com/PierreZ/paros/blob/main/docs/design/failure-contract.md) has gaps: nothing replaces a
  replica whose machine is gone for good ([L36](https://github.com/PierreZ/paros/blob/main/docs/design/known-limits.md#the-consensus-core)).
