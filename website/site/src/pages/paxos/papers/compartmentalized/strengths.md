---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: strengths
scenes: "strengths"
description: The technique applies in small steps to the protocol that you have, and it needs no strong assumption.
---

More machines cost money. So what do you get for them, and what must you change in a protocol that
you already run?

<div data-scene="strengths"><p class="aside">The animation needs JavaScript.</p></div>

**Compartmentalization is a technique, not a protocol: you apply it to the protocol that you
have.**

The paper names three strengths.

1. **Performance without strong assumptions.** Compartmentalized MultiPaxos has much more
   throughput than MultiPaxos.
2. **General, in small steps.** You can add one part at a time and keep the code that you trust.
   The authors also apply the technique to S-Paxos, Scalog and Mencius.
3. **Easy to understand.** Many fast protocols are subtle and complicated, and industry largely
   ignores them for this reason. Here there are only two simple ideas: decouple and scale.

| Protocol and workload | Machines | Throughput |
|---|---|---|
| MultiPaxos | 1× | 1× |
| Compartmentalized MultiPaxos, writes only | 6.66× | 6× |
| Compartmentalized MultiPaxos, reads and writes | 4.33× | 16× |

Other protocols with similar speed need strong assumptions. This work does not assume any of
these:

- a perfect failure detector
- special hardware
- uniform access to the data
- synchronized clocks
- a state machine that is partitioned by key

The paper makes three contributions:

- It describes all the bottlenecks of MultiPaxos, and says why people thought that they could not
  scale.
- It gives the technique.
- It uses the technique to remove the bottlenecks one after the other. So it shows that a common
  belief is wrong: MultiPaxos and similar protocols can scale.

## In paros

- The numbers on this page are those of the paper, not of paros.
- paros also adds the roles by count. With zero proxy leaders or replicas, the node keeps the job
  ([`AcceptorConfig::try_with_counts`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs)).
