---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: machine-fails
scenes: "machine-fails"
description: How many machines of each role survive f failures, and what the paper does not say about a machine that fails.
---

The paper assumes that machines can crash but do not act maliciously. At most `f` machines fail.
The network can lose, delay and reorder messages.

<div data-scene="machine-fails"><p class="aside">The animation needs JavaScript.</p></div>

**The paper says how many machines each role needs to survive `f` failures, but it gives no rule
for a machine that does not answer.**

Who must answer:

- **A majority**: MultiPaxos with `2f + 1` acceptors and no grid.
- **A full row** of the grid: Phase 1 of a new leader, and a linearizable read.
- **A full column** of the grid: Phase 2 of each write.

So one acceptor that is down stops its row and its column.

The grid has `r` rows and `w` columns, and the paper asks for `r, w ≥ f + 1`. So `f` failures or
fewer always leave one full row and one full column (our reading: the paper does not say it).

| Role | Number | The paper says | The paper is silent on |
|---|---|---|---|
| Proposer | `≥ f + 1` | After a leader failure, Phase 1 runs on one row (3.2). | Who sees the failure; how the next leader is elected. |
| Proxy leader | `≥ f + 1` | The leader selects one at random for each command (3.1). | A command that a dead proxy leader holds. |
| Acceptor | `r × w`, `r, w ≥ f + 1` | Each row meets each column (3.2). | A column or a row with a dead member; an acceptor that restarts. |
| Replica | `≥ f + 1` | Each one executes all writes, and any one can serve a read (3.4). | A result that a dead replica had to send; how a late replica gets missing entries. |
| Batcher | `≥ f + 1` | If it fails, all its unsent commands are lost (9). | If the client sends them again. |
| Unbatcher | `≥ f + 1` | Only the number (4.2). | The results that it held. |

The general answer is in section 3.1. The system survives `f` failures with any number of
machines, but more machines reach `f` failures sooner.

So the operator replaces a failed machine with a reconfiguration protocol. The paper says that this
takes much less time than the mean time between failures. It cites two such protocols and
describes none.

Two different roles can share one machine (8.1).

## In paros

- paros adds rules that the paper does not give: [the departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos) D14 (a
  [proxy leader](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/proxies.rs) that is behind), D9 (a batcher) and D2 (a late replica).
- A stalled log entry gets [a new round](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/recover.rs).
- Still open: a dead column, L32 of [the known limits](https://github.com/PierreZ/paros/blob/main/docs/design/known-limits.md#the-consensus-core).
