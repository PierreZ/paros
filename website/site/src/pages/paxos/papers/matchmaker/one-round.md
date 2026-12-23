---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: one-round
scenes: "one-round"
description: "One round has three phases: matchmaking, Phase 1 with the old configurations, Phase 2 with the new one."
---

What are the messages of a full round, in order?

<div data-scene="one-round"><p class="aside">The animation needs JavaScript.</p></div>

**A round has three phases: matchmaking with the matchmakers, Phase 1 with the old configurations,
and Phase 2 with the new one.**

| Part | What changes from Paxos |
|---|---|
| acceptor | nothing |
| proposer | the matchmaking phase, and other acceptors in Phase 1 than in Phase 2 |
| matchmaker | new |

The proposer selects `C1` before it asks the matchmakers. They do not select a configuration, and
they do not judge the one that they receive. They store it, and they say what came before.

In the paper the choice of the proposer is arbitrary: the protocol is safe with any
configuration.

## Is this slow?

This version looks slow for two reasons:

- Each round has one more round trip.
- Phase 1 possibly asks many old configurations.

The paper starts with a simple version on purpose, and removes these costs later. [Garbage
collection](../gc-how/) makes the list of old configurations short. A leader of a log runs the matchmaking and
Phase 1 only when its round changes, so a normal write needs only Phase 2.

<aside class="callout" data-tag="In paros">

paros runs the same three phases, and `MatchA` is a `MatchRequest`
([rules](https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md#matchmaking-reconfiguration-gc-generations)). One difference: a paros `Prepare` also carries the new configuration, so an
acceptor learns it.

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../proactive-matchmaking/">Must a client wait for the matchmaking?</a>, <a href="../phase-1-bypass/">When can a leader skip Phase 1?</a></nav>
