---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: leader-bottleneck
scenes: "leader-bottleneck"
description: For one command the leader handles at least 3f + 4 messages, and each acceptor handles 2.
---

How many messages does the leader handle for one command? We count them.

A message that a machine sends counts as one, and a
message that it receives counts as one.

<div data-scene="leader-bottleneck"><p class="aside">The animation needs JavaScript.</p></div>

**For one command, the leader handles at least 3f + 4 messages, and each acceptor handles only
2.**

| Messages of the leader | Count | f = 1 |
|---|---|---|
| from the client | 1 | 1 |
| `Phase2a` to the acceptors | f + 1 | 2 |
| `Phase2b` from the acceptors | f + 1 | 2 |
| to the replicas | f + 1 | 2 |
| **total** | **3f + 4** | **7** |

The others have much less work:

- An acceptor handles 2 messages: one `Phase2a` in, one `Phase2b` out.
- A replica handles 1 or 2: the chosen command in and, if it is the turn of this replica, the
  result out.

We say "at least" because this is the smallest case. The leader contacts only `f + 1` of the
`2f + 1` acceptors, and there are only `f + 1` replicas.

Two facts together make the leader the bottleneck. Every command goes through it, and it has much
more work for each command than any other machine.

The count also grows with `f`. With `f = 2`, the leader handles 10 messages, and an acceptor still
handles 2.

## In paros

- With no proxy leader, the leader of paros does the same work: it sends, counts the votes and
  tells the replicas ([`phase2.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/phase2.rs)).
- With majority quorums, it asks every acceptor to vote, not only a majority, so `3f + 4` is
  not its exact count (D16 of [the departures](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos)).
