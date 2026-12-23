---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: grid-trade-off
scenes: "grid-trade-off"
description: More columns give each acceptor less work for the commands, but a new leader must ask a longer row.
---

What does a wider grid cost? A grid with w columns has w write quorums, and each command uses only
one. So each acceptor processes **1/w** of the commands.

<div data-scene="grid-trade-off"><p class="aside">The animation needs JavaScript.</p></div>

**Add a column to scale the writes. The cost is a longer row, for Phase 1 and for the reads.**

What changes when you go from 3 to 6 columns, with 2 rows (our count from the paper's rule):

| | 2 × 3 | 2 × 6 |
|---|---|---|
| Acceptors | 6 | 12 |
| Acceptors for one command (a column) | 2 | 2 |
| Share of the commands for each acceptor | 1/3 | 1/6 |
| Acceptors for Phase 1 (a row) | 3 | 6 |

The write quorum stays at 2. With majorities it does not: the two types of quorum are the same
thing, so more acceptors make **all** the quorums larger.

With a grid, you can add acceptors, and the write quorum keeps its size. As with the proxy leaders,
decoupling is what permits scaling.

**The cost.** Each new column adds one acceptor to every row. So a new leader must contact more
acceptors in Phase 1.

The authors think that this is a good exchange: Phase 2 runs for every command,
and Phase 1 runs once for each new leader.

A [read of a client](../leaderless-read/) uses one row, so **add a row to
[scale the reads](../scale-reads/)**. The cost is a longer column for each write.

## In paros

- As the paper: `phase1_quorum_size` is the number of columns, and `phase2_quorum_size` is the
  number of rows ([`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).
- paros refuses a grid with one row or one column (`admits`, in the same file).
