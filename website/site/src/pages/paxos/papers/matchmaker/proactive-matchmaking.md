---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proactive-matchmaking
scenes: "proactive-matchmaking"
description: Matchmaking and Phase 1 need no value of a client, so a leader can finish them before the first request.
---

A round of Matchmaker Paxos has three phases. Does a client wait for all of them?

<div data-scene="proactive-matchmaking"><p class="aside">The animation needs JavaScript.</p></div>

**A leader can finish the matchmaking and Phase 1 of its round before the first request arrives, so a
client waits only for Phase 2.**

This is possible because the first two phases do not contain the value. `MatchA(i, Ci)` contains a
configuration, and `Phase1A(i)` only asks for old votes.

Multi-Paxos already runs Phase 1 in advance. The paper does the same with the matchmaking and calls
it **proactive matchmaking**. The matchmakers then add nothing to the time of a normal write.

## What it does not solve

The method needs time before the request, and there are two cases:

- **A new leader.** The old leader failed, so the clients wait for a leader in any case.
- **A live leader that changes its acceptors.** The clients write all the time, so there is no
  quiet moment. If the leader stops to run Phase 1 again, they see a pause.

For the second case the paper has a second optimization: skip Phase 1 where the
leader already knows its answer. The [next page](../phase-1-bypass/) shows when that is safe.

<aside class="callout" data-tag="In paros">
<p>The same: when its election clock fires, a node opens the matchmaking and then Phase 1, with no
proposal of a client (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/matchmaking.rs"><code>node/matchmaking.rs</code></a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../experiment-leader/">Does matchmaking make a leader change slower?</a></nav>
