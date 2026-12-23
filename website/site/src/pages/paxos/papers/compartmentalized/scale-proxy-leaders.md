---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: scale-proxy-leaders
scenes: "scale-proxy-leaders"
description: Yes, the bottleneck moved, but proxy leaders can be added and leaders cannot.
---

The leader now handles 2 messages for each command. But a proxy leader handles `3f + 4` for each
command that it gets: the same work as the old leader. Is this progress?

<div data-scene="scale-proxy-leaders"><p class="aside">The animation needs JavaScript.</p></div>

**Yes: you can add proxy leaders, and you cannot add leaders.**

Proxy leaders are independent, so they never wait for each other. The leader gives each of them
the same share of the commands. With more proxy leaders, each one has less work, and you add them
until they are no bottleneck.

Decoupling makes this possible. In plain MultiPaxos, more broadcasters means more leaders, so more
sequencers, and the protocol does not permit two sequencers. After the split, you scale one job
and not the other.

**The cost is more failures.** The protocol still survives `f` failures, whatever the number of
machines. But with more machines, the time until `f` of them fail is shorter.

This is true for every protocol that adds machines. The authors accept this cost: a reconfiguration
protocol replaces a failed machine with a new one. Its time is many orders of magnitude smaller
than the mean time between failures.

## In paros

- Departure [D14](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): in half of the rounds, the leader skips a proxy leader that is behind
  ([`proxies.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/proxies.rs)).
- Departure [D8](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#compartmentalized-paxos): a configuration names its `f`, and paros refuses 1 to `f` proxy leaders
  ([`acceptor_config.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs)).
- paros changes its acceptors with the protocol of [Matchmaker Paxos](../../matchmaker/why-reconfigure/)
  ([`matchmaker.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs)).
