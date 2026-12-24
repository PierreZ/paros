---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: vertical-paxos
scenes: "vertical-paxos"
description: Matchmakers replace the external master and the oracle of Vertical Paxos with a small registry.
---

One configuration for each round is not a new idea. Vertical Paxos had it before. So what does
Matchmaker Paxos add?

<div data-scene="vertical-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**Matchmakers replace the external master and the oracle of Vertical Paxos with a small registry
that needs no replicated log.** The paper lists four improvements:

1. **The old machines can stop.** Vertical Paxos decides one value, not a log. It can collect a
   configuration in cases like Scenarios 1 and 2, but it has no
   [Scenario 3](../gc-value-stored/), so in a log the old machines could never stop.
2. **No heavy master.** Vertical Paxos does not say how to build its master efficiently. A
   master on Multi-Paxos would be slow and complex, and it would need its own reconfiguration.
3. **No pause.** Vertical Paxos must run Phase 1 for each reconfiguration, so writes in a log
   would slow down. Matchmaker MultiPaxos uses [Phase 1 bypassing](../no-stall/).
4. **No oracle.** Vertical Paxos assumes that an oracle fixed the configurations in advance. Here
   the matchmakers store them, and a proposer asks.

Why do matchmakers need no consensus among themselves? One proposer owns each round and selects
one configuration for it. So two matchmakers can never store different configurations for one
round, and there is nothing to decide.

They need consensus in only one case: when the set of matchmakers itself changes.

<aside class="callout" data-tag="In paros">

The registry is
[`Matchmaker`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs): one configuration for each
ballot, a watermark, and no log of commands. A
[digest of Vertical Paxos](https://github.com/PierreZ/paros/blob/main/docs/references/papers/vertical-paxos/transcript.md) is in the
repository.

</aside>
