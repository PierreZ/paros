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
rounds; Phase 2 then proposes a value that agrees with them.**

An acceptor keeps three variables:

| Variable | Meaning | At the start |
|---|---|---|
| `r` | the largest round that it has seen | -1 |
| `vr` | the largest round in which it voted | -1 |
| `vv` | the value of that vote | `null` |

The second round of the drawing is safe because the acceptors are fixed. A majority of round 1
and a majority of round 0 share an acceptor, and that acceptor reports the vote. A
reconfiguration removes this guarantee.

## The model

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
