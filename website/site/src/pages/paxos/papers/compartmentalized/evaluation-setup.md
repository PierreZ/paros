---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: evaluation-setup
scenes: "evaluation-setup evaluation-setup-curve"
description: The paper gives one load to three systems, and adds clients until the throughput stops growing.
---

Does the method give more throughput on real machines? To answer, the paper compares three systems
on the same load (section 8.1).

<div data-scene="evaluation-setup"><p class="aside">The animation needs JavaScript.</p></div>

**Each client waits for its result before it sends again, so the paper adds clients to find the
highest throughput of a system: its peak.**

<div data-scene="evaluation-setup-curve"><p class="aside">The animation needs JavaScript.</p></div>

The unreplicated system tolerates no fault, so it is an upper limit, not a fair rival. With
batches, it also gets batchers and unbatchers, for a fair comparison.

The authors wrote the three systems in Scala with the Netty library
([frankenpaxos](https://github.com/mwhittaker/frankenpaxos)). Each node has its own machine, but
only for simplicity: two roles can share a machine if they are not the same role.

The deployment of Compartmentalized MultiPaxos in section 8.1:

| Role | No batches | Batches |
|---|---|---|
| batchers | – | 2 |
| proposers | 2 | 2 |
| proxy leaders | 10 | 3 |
| acceptors | 2 × 2 grid | 3 (majority) |
| replicas | 4 | 2 |
| unbatchers | – | 3 |
| **total** (our sum) | 20 | 15 |

With batches, the text says "three proxy replicas". We read it as three proxy leaders.
The total is then 15, the number of machines that section 8.7 gives.

The rest of the test:

| Item | In section 8.1 |
|---|---|
| Faults | f = 1 |
| Load | writes only |
| State machine | key-value store, integer keys, 16-byte values |
| Machines | AWS m5.xlarge: 4 vCPUs, 16 GiB, one availability zone |
| Disk | not used: the copies keep the data |
| Network | never the bottleneck |
| Each number | average of 3 runs |
| Spread | the plots show the standard deviation: a shaded region (Figure 28), error bars (Figure 31) |
| Thriftiness | on, for both Paxos systems: a sender asks only a quorum of acceptors, not all (our gloss) |
| Batch size | the best one for each number of clients |
| Results | throughput and median latency |

## In paros

- paros publishes no measurement of its own.
- The paper writes nothing to disk. paros [persists before it sends](../../../../consensus/deployments/), so
  these results do not tell its speed.
