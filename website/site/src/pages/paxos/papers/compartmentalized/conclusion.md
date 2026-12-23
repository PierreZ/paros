---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: conclusion
scenes: "conclusion conclusion-results"
description: Find the bottleneck, decouple it, scale it, and look for the next one.
---

State machine replication has throughput bottlenecks. Can we remove them in a systematic way, with no
exotic protocol?

<div data-scene="conclusion"><p class="aside">The animation needs JavaScript.</p></div>

**Yes: find the bottleneck, decouple it, scale it, and look for the next one.** The authors call this
compartmentalization.

The paper gives a new reference point for the performance of MultiPaxos. It measures
these values, compared with MultiPaxos (sections 1 and 10):

| Load | Throughput | Machines |
|---|---|---|
| writes only | 6 times | 6.66 times |
| 90% reads | 16 times | 4.33 times |

<div data-scene="conclusion-results"><p class="aside">The animation needs JavaScript.</p></div>

It needs no complex or special protocol for this.

What the pages of this paper show:

- **One removed bottleneck is not enough.** Another component
  [becomes the bottleneck](../ablation-without-batches/).
- **It is a method.** It works on MultiPaxos, [Mencius](../compartmentalized-mencius/) and
  [S-Paxos](../compartmentalized-s-paxos/), and it helps [Scalog](../scalog-comparison/).
- **It has two limits.** One leader orders all the writes, and each replica executes each write.
- **It has a price.** It uses more machines, and each command
  [takes more network delays](../limits-and-costs/).

## In paros

- paros builds the method for MultiPaxos: [Compartmentalized Paxos](../../../compartmentalized/) shows
  a real run. The figures on this page are the paper's, not a measurement of paros.
