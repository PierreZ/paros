---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: more-replicas
scenes: "more-replicas"
description: Every replica executes every command, but only one replica sends each result. So more replicas send fewer messages each.
---

The leader and the acceptors are light now, so the replicas can be the bottleneck. Can more replicas
help? There were two reasons not to add them:

- **Each replica must get and execute every command.** For now, we accept this. Later, we see that
  only writes need every replica ([the page about reads](../read-skips-leader/)).
- **More replicas give the leader more messages.** This is no longer true. The proxy leaders talk
  to the replicas, not the leader.

So we are free to add replicas. But what do we gain?

<div data-scene="more-replicas"><p class="aside">The animation needs JavaScript.</p></div>

**Every replica executes every command, but only one sends each result, so with n replicas each one
sends 1/n of the results.**

With two replicas, each one answers half of the commands. With three, each one answers one third.
So each replica has fewer messages to send, and it is less of a bottleneck.

The work to *execute* the commands does not get smaller here. Only the answers are shared.

Again, decoupling permits scaling. Without the proxy leaders, more replicas make the system slower,
because the leader must tell each one. The [reads](../scale-reads/) give a second
important reason to add replicas.

This is compartmentalization 3:

| Bottleneck | Decouple | Scale |
|---|---|---|
| the replicas | command sequencing and broadcasting | the number of replicas |

## In paros

- As the paper: the replica `slot % replica_count` answers the first run of a request (`ReplicaId::replier_of` in
  [`ids.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/ids.rs)).
- [Limit L35](https://github.com/PierreZ/paros/blob/main/docs/design/known-limits.md#the-consensus-core): a replica tier keeps its size. No journal has a replica tier yet.
