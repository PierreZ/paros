---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: overview
scenes: "overview"
description: Each round can use its own acceptors. The matchmakers tell a proposer which acceptors the lower rounds used.
---

Paxos uses one fixed set of acceptors for every round. Matchmaker Paxos lets each round `i` use
its own **configuration** `Ci`: a set of acceptors with its Phase 1 quorums and its Phase 2
quorums.

But Phase 1 must reach the acceptors of all lower rounds. It must learn of a value that they
possibly chose, and it must stop new votes there. So how does the proposer know who they are?

## Ask the matchmakers first

The paper adds `2f+1` **matchmakers**. A matchmaker keeps a log of configurations, with at
most one entry for each round.

<div data-scene="overview"><p class="aside">The animation needs JavaScript.</p></div>

1. **Matchmaking.** The proposer sends `MatchA(i, Ci)` to the matchmakers. Each one stores `Ci`
   and answers `MatchB(i, Hi)`: the configurations of the lower rounds in its log.
2. **Phase 1.** The proposer takes the union of `f+1` answers. It needs a Phase 1 quorum of
   **every** configuration in that union.
3. **Phase 2.** The proposer uses only `Ci`.

A matchmaker ignores `MatchA(i, Ci)` when its log already has a configuration for round `i` or
for a higher round.

The added round trip and the many configurations of Phase 1 look slow. Later sections of the
paper remove these costs.

<aside class="callout" data-tag="In paros">

A [`Matchmaker`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs) answers each `MatchA`. One that it does not store gets a refusal
(for example `MatchRefusal::Stale`), or its answer again when it repeats a stored one. A long `Hi` comes in pages ([departure M10](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>
