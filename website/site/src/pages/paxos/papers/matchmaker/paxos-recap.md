---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: paxos-recap
scenes: "paxos-recap"
description: "The names and the failure model that the paper takes from Paxos."
---

Which names and which model does the paper use? Other texts say "ballot" or "term" where this
paper says **round**. Each round has one predetermined proposer.

<div data-scene="paxos-recap"><p class="aside">The animation needs JavaScript.</p></div>

**Phase 1 of round `i` learns every value that was possibly chosen below `i` and closes those
rounds; Phase 2 then proposes the value of the largest vote round that Phase 1 found, or any value
if it found no vote.**

An acceptor keeps three variables:

| Variable | Meaning | At the start |
|---|---|---|
| `r` | the largest round that it has seen | -1 |
| `vr` | the largest round in which it voted | -1 |
| `vv` | the value of that vote | `null` |

An acceptor ignores a `Phase1A(i)` when `i` is not above `r`, and a `Phase2A(i, x)` when `i` is
below `r`.

The drawing is safe because the acceptors are fixed: a majority of round 0 and a majority of
round 1 share an acceptor, and it reports the vote. A reconfiguration removes this guarantee.

## The model

- To tolerate `f` failures, there are at least `f+1` proposers and `2f+1` acceptors.
- The network can lose, delay and reorder messages.
- A machine can crash, but it is not malicious.
- Machines have no common speed and no synchronized clocks.
- Nodes find each other with a discovery service, which can be out of date.

These faults cannot make the protocol choose two values. Progress needs more: at most `f` machines
fail. Even then, no protocol of the paper guarantees progress, unless the network is synchronous.

The paper does not say what a machine keeps on its disk when it starts again.

<aside class="callout" data-tag="In paros">

The messages are `Prepare`, `Promise`, `Accept` and `Accepted`, and a round is a `Ballot`. paros
also handles a disk record that it cannot read ([departure D13](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md)).

</aside>
