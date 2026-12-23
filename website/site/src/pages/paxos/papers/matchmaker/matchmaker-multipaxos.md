---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: matchmaker-multipaxos
scenes: "matchmaker-multipaxos"
description: A round uses one configuration for every slot, so one matchmaking is sufficient for the whole log.
---

Matchmaker MultiPaxos runs one instance of Matchmaker Paxos for each slot. Must the leader ask the
matchmakers for each slot?

<div data-scene="matchmaker-multipaxos"><p class="aside">The animation needs JavaScript.</p></div>

**One matchmaking and one Phase 1 cover the whole log, because the leader uses one configuration `Ci`
for every slot of round `i`.**

The log of a matchmaker has one entry for each **round**, not for each slot. A new leader does this:

1. It selects `Ci` and does the matchmaking. The answers name the prior configurations.
2. It runs one Phase 1 with these configurations, for all slots after `kc`.
3. It runs Phase 2 with `Ci` for [Region 2](../log-regions/). At the same time it takes new
   commands for Region 3.

After that, a write is the same as in Multi-Paxos.

## Who does what

The paper uses `f+1` or more proposers, `2f+1` matchmakers, and `f+1` or more replicas. Each round
has a configuration of acceptors that tolerates `f` failures. The paper assumes a standard algorithm
for the election of the leader.

The new acceptors do not have the old chosen slots, and this is correct. An acceptor stores votes,
and the replicas store the chosen commands.

<aside class="callout" data-tag="In paros">
<p><a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs"><code>ColocatedNode</code></a> has the same flow. But when a journal has no replica
tier, its members are also the learners, so a new member does copy the log, after it starts to vote
(<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M9</a>).</p>
</aside>
