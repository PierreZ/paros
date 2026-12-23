---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: two-ideas
scenes: "two-ideas"
description: "Separate machines keep the configurations, and each round can have its own configuration."
---

What is the design of the paper, and what does it promise?

<div data-scene="two-ideas"><p class="aside">The animation needs JavaScript.</p></div>

**Each round can have its own configuration, and separate machines, the matchmakers, remember
which round used which one.** This sentence holds the two ideas of the paper.

1. **Decouple.** The matchmakers only manage reconfigurations. They are not on the path of a
   write, so a write does not wait for them.
2. **Reconfigure across rounds.** The paper calls this **vertical** reconfiguration, a name from
   [Vertical Paxos](../vertical-paxos/). The usual way for Multi-Paxos is [**horizontal**](../horizontal/): the configuration changes from
   one log entry to a later one.

A horizontal change needs a log. Many replication protocols have no log, but all of them have
rounds, so the vertical way can be a base for them too.

## The promises

| Promise | In the paper |
|---|---|
| Less than 4 % effect on the median latency and throughput | section 1, measured in section 7 |
| A new configuration after one round trip, in the normal case | section 4 |
| Old machines can stop after about five milliseconds, in one data center | sections 1 and 7 |
| A base for protocols with no log | section 1 |
| New results on Vertical Paxos, Fast Paxos and DPaxos | section 6 |
| Proofs of safety | sections 3, 4, 5, A and B |

The paper does not claim the first reconfiguration with no loss of performance: it names an
earlier protocol, [SMART](../smart/).

In the drawing, the matchmakers [forget `C0`](../gc-how/) "when it is safe". That condition is not simple, and
the paper gives it a full section.

<aside class="callout" data-tag="In paros">

The [`Matchmaker`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/matchmaker.rs) role is also off the command path, and a round is a `Ballot`.
A paros matchmaker also keeps the retired nodes ([departure M1](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md)).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../no-stall/">How do writes continue during the change?</a></nav>
