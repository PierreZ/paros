---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: acceptor-grid
scenes: "acceptor-grid"
description: A command needs every acceptor of one column. A new leader needs every acceptor of one row.
---

We need write quorums that share no acceptor, and each of them must meet every read quorum. A
rectangle gives this for free: put the acceptors in **r** rows and **w** columns.

<div data-scene="acceptor-grid"><p class="aside">The animation needs JavaScript.</p></div>

**A command needs every acceptor of one column (Phase 2), and a new leader needs every acceptor of
one row (Phase 1).**

| | Majority, 3 acceptors | Grid, 2 × 3 |
|---|---|---|
| Each command (Phase 2) | any 2 of 3 | both acceptors of one column |
| New leader (Phase 1) | any 2 of 3 | all three acceptors of one row |

With a grid, no command needs a majority: it needs one full column, and any column is good. Two
votes in one column choose a command, but three votes in one row choose nothing.

A row does nothing for a new command. It is there for when the leader fails. Every row
crosses every column, so one full row holds a vote for each chosen command.

The paper calls a row a "read quorum", because the new leader *reads* old votes there. A
[read of a client](../leaderless-read/) is a different thing, but it uses a row too.

The 2 × 3 grid has two read quorums and three write quorums. Each acceptor is in one column of
three, so it processes one third of the commands. With majorities, it is half or more.

Both r and w must be at least `f+1`. After `f` failures, at least one row and one column are then
still full.

## In paros

- The same full rows and columns: `QuorumSystem::Grid` ([`quorum_system.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs)).
- [Departure D1](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): the log entry and the round give the column.
- [Limit L32](https://github.com/PierreZ/paros/blob/main/docs/design/known-limits.md#the-consensus-core): the leader does not avoid a column with a dead acceptor. The log entry waits
  for a new round, which can give it another column.
