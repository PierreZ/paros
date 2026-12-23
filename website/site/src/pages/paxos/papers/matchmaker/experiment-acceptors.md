---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: experiment-acceptors
scenes: "experiment-acceptors experiment-acceptors-2"
description: The paper changes the acceptors ten times in ten seconds, then lets one fail, and measures latency and throughput.
---

The first experiment is a stress test. How do latency and throughput react when the acceptors
change much more often than in a real system?

| Setup | Value |
|---|---|
| Program | Scala with the Netty library |
| Machines | m5.xlarge on AWS EC2, one availability zone, one node on each |
| Nodes, with `f = 1` | 2 proposers, 3 acceptors, 3 matchmakers, 3 replicas |
| Clients | 1, 4 or 8; each one waits for its answer, then writes again |
| Commands | a no-op of one byte |

<div data-scene="experiment-acceptors"><p class="aside">The animation needs JavaScript.</p></div>

**Ten reconfigurations in ten seconds have little effect on the writes; a failed acceptor that
stays in use has a large one.** Table 1 compares seconds 0-10 with seconds 10-20:

| Table 1 | 1 client | 4 clients | 8 clients |
|---|---|---|---|
| Latency, median (ms) | 0.292 → 0.287 | 0.317 → 0.321 | 0.398 → 0.410 |
| Latency, IQR | 0.040 → 0.026 | 0.029 → 0.036 | 0.036 → 0.039 |
| Latency, stdev | 0.114 → 0.085 | 0.076 → 0.081 | 0.089 → 0.305 |
| Commands/s, median | 2,995 → 3,177 | 11,874 → 11,478 | 19,146 → 18,446 |
| Commands/s, IQR | 152 → 53 | 175 → 145 | 140 → 373 |
| Commands/s, stdev | 157 → 111 | 298 → 307 | 358 → 520 |

The paper calls the throughput differences statistically insignificant. A few outliers cause the
large deviation with 8 clients.

<div data-scene="experiment-acceptors-2"><p class="aside">The animation needs JavaScript.</p></div>

The text of the paper does not always agree with its table. The percentages of the table are our
calculation:

| The text says | Table 1 gives |
|---|---|
| Throughput IQR: always below 1% of the median | 0.7% to 5.1%; below 1% only with 8 clients, seconds 0-10 |
| Throughput stdev: always below 4% of the median | 5.2% with 1 client, seconds 0-10; below 4% in the others |
| Latency median, IQR, stdev: changes of roughly 2%, but for the stdev with 8 clients | medians: 1% to 3%; IQR: -35%, +24%, +8%; stdev with 1 and 4 clients: -25%, +7% |
| Introduction: an effect below 4% on the medians | throughput with 1 client: +6.1% |
| Figure 12 has the distributions of this run | they are in Figure 11 |

## Why the changes are cheap

New acceptors are active within one millisecond. The old ones are garbage collected within five,
so the matchmakers only ever return one configuration.

## Why the failure hurts

The program is *thrifty*: it sends `Phase2A` to one random Phase 2 quorum, not to every
acceptor. Our reading of Figure 9: the median latency goes from less than 0.5 ms to between 1.5
and 2 ms. The throughput with 8 clients goes from about 18,000 to about 5,000 commands/s.

The delay of 5 seconds is arbitrary; the leader can reconfigure sooner.

<aside class="callout" data-tag="In paros">

This repository has no such measurement. paros is not thrifty with a majority: it sends `Accept`
to every acceptor, and on a grid to one column ([`phase2.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/phase2.rs)).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../no-stall/">How do writes continue during the change?</a>, <a href="../phase-1-bypass/">When can a leader skip Phase 1?</a></nav>
