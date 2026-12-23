---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proposers-and-replicas
scenes: "proposers-and-replicas"
description: A proposer can join or leave at any time, but a replica can leave only after its commands have enough copies.
---

The matchmakers make a change of acceptors safe. But a deployment also has proposers and
replicas. How do these roles change?

<div data-scene="proposers-and-replicas"><p class="aside">The animation needs JavaScript.</p></div>

**A proposer can join or leave at any time; a replica can join or leave only if each command on
`f+1` replicas stays on `f+1` replicas.** This is the same as in Multi-Paxos.

In Matchmaker MultiPaxos, the replicas store the chosen commands, so a **proposer** stores nothing
that the others need (our reading). Each round contains the identity of its proposer, so a new
proposer can never use a round of another one.

For a proposer, "at any time" is about safety. The deployment still needs `f+1` of them to survive
`f` failures.

A new proposer should ask a proposer or a replica for the chosen commands. This is for speed only.

A **replica** stores the chosen commands. [Scenario 3](../gc-value-stored/) of the garbage collection depends on this:
the old acceptors can go *because* `f+1` replicas have the commands. If these replicas then
leave without a copy, a chosen command can be lost.

So a new replica copies the log from an existing one. An old replica can leave when `f+1` others
have each command.

The paper calls this problem difficult but separate, and existing methods can solve it.

So a new acceptor votes immediately, but a new replica counts as a copy only after it copied the
log.

<aside class="callout" data-tag="In paros">

A replica tier keeps its size after its deployment
([known limit L35](https://github.com/PierreZ/paros/blob/main/docs/design/known-limits.md)). A node that lags copies the chosen slots
from another node ([`node/catch_up.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/catch_up.rs)).

</aside>
