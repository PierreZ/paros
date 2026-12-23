---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: smart
scenes: "smart"
description: SMART keeps the acceptor and the replica on one machine. Matchmaker Paxos keeps the two roles apart.
---

SMART is an earlier reconfiguration protocol. It repairs many unclear points of the horizontal
method: for example, it says when an old configuration can retire. It also changes the machines
with only a small effect on performance.

So what separates it from Matchmaker Paxos?

<div data-scene="smart"><p class="aside">The animation needs JavaScript.</p></div>

The paper names three differences.

1. **The log.** SMART is based on a log, as horizontal reconfiguration is. Many replication
   protocols have no such log and cannot use it.
2. **The roles.** SMART assumes that acceptors and replicas are always on the same machines.
3. **The wait.** Garbage collection has a higher latency in SMART.

**SMART ties each acceptor to a replica, so a change of the acceptors must also move the log.**

A new acceptor needs no old data: it can vote immediately. A new replica needs the log of an old
one. When one machine has the two roles, the cheap change has the cost of the expensive one.

## The two waits

In both protocols, a prefix of the log must be safe on `f+1` replicas before [the old machines
stop](../when-to-shut-down/). The difference is the meaning of "safe":

| Protocol | The `f+1` replicas must |
|---|---|
| Matchmaker MultiPaxos, [Scenario 3](../gc-value-stored/) | store the prefix |
| SMART | execute the prefix and take a snapshot of it |

The paper gives no measurement of SMART. The comparison is by design only.

The paper permits an acceptor and a replica on one machine too. But the protocol does not
require it, and that is the difference.

<aside class="callout" data-tag="In paros">

When a paros cell has no replica tier, its acceptors are also its learners. So garbage
collection also asks that `f+1` learners of the *new* configuration hold the prefix
([departure M9](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>
