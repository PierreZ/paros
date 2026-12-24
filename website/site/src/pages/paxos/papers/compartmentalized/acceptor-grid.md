---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: acceptor-grid
scenes: "acceptor-grid acceptor-grid-leader"
description: A command needs every acceptor of one column. A new leader needs every acceptor of one row.
---

In which sets do we put the acceptors, so that each command uses only a few of them and a new leader
still finds every command? In a grid: **r** rows and **w** columns.

<div data-scene="acceptor-grid"><p class="aside">The animation needs JavaScript.</p></div>

**A command needs every acceptor of one column (Phase 2), and a new leader needs every acceptor of
one row (Phase 1).**

| | Majority, 3 acceptors | Grid, 2 × 3 |
|---|---|---|
| Each command (Phase 2) | any 2 of 3 | both acceptors of one column |
| New leader (Phase 1) | any 2 of 3 | all three acceptors of one row |

A command needs one full column, and any column is good. Three votes in one row choose nothing.

A row is for two things: a new leader, and a [read of a client](../leaderless-read/). Every row crosses
every column, so one full row holds a vote for each chosen command.

<div data-scene="acceptor-grid-leader"><p class="aside">The animation needs JavaScript.</p></div>

The paper calls a row a "read quorum". The letter r is for row and for read.

The 2 × 3 grid has two read quorums and three write quorums. Each acceptor is in one column of
three, so it processes one third of the commands. With majorities, it is more than half.

Both r and w must be at least `f+1`. Our reading (the paper does not say it): after `f` failures, at
least one row and one column are then still full.

A majority is still a good choice for a small deployment. The paper itself uses 3 acceptors with a
majority in its test with batches (section 8.1).

## In paros

- The same full rows and columns: `QuorumSystem::Grid` ([`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).
- [Departure D1](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): the log entry and the round give the column.
- [Departure D19](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): the leader skips a column with a dead acceptor. A log entry that
  waits there gets a new round.
