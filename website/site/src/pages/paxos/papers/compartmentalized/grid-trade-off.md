---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: grid-trade-off
scenes: "grid-trade-off"
description: More columns give each acceptor less work for the commands, but a new leader must ask a longer row.
---

A grid with w columns has w write quorums, and each command uses only one. So each acceptor
processes **1/w** of the commands. To give each acceptor less work, add columns.

<div data-scene="grid-trade-off"><p class="aside">The animation needs JavaScript.</p></div>

**A new column gives each acceptor fewer commands, and makes Phase 1 larger.**

What changes when you go from 3 to 6 columns, with 2 rows (our count from the paper's rule):

| | 2 × 3 | 2 × 6 |
|---|---|---|
| Acceptors | 6 | 12 |
| Acceptors for one command (a column) | 2 | 2 |
| Share of the commands for each acceptor | 1/3 | 1/6 |
| Acceptors for Phase 1 (a row) | 3 | 6 |

The write quorum stays at 2. With majorities it does not: the two types of quorum are the same
thing, so more acceptors make **all** the quorums larger.

The grid cuts the link between the number of acceptors and the size of a write quorum. As with the
proxy leaders, decoupling is what permits scaling.

**The cost.** Each new column adds one acceptor to every row. So a new leader must contact more
acceptors in Phase 1.

The authors think that this is a good exchange. Phase 2 runs for every command. Phase 1 runs only
when a leader fails.

## In paros

- As the paper: `phase1_quorum_size` is the number of columns, and `phase2_quorum_size` is the
  number of rows ([`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).
- paros refuses a grid with one row or one column (`admits`, in the same file).
