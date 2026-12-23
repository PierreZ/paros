---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: multipaxos-throughput
scenes: "multipaxos-throughput multipaxos-latency"
description: The paper measures 6 times the throughput of MultiPaxos without batches, and the leader is still the limit.
---

The paper applies all the steps to MultiPaxos. With `f = 1` and writes only, how many commands per
second does each of [the three systems](../evaluation-setup/) reach?

<div data-scene="multipaxos-throughput"><p class="aside">The animation needs JavaScript.</p></div>

**Without batches, the paper measures a peak of about 150,000 commands per second in place of
25,000: 6 times as much (section 8.1).**

The peaks of section 8.1, all approximate, in commands per second:

| System | No batches | Batches |
|---|---|---|
| MultiPaxos | 25,000 | 200,000 |
| Compartmentalized | 150,000 | 800,000 |
| Unreplicated | 250,000 | 1,000,000 |

The paper also measures the median latency. At their peaks, all three systems have latencies of
milliseconds (section 8.1).

<div data-scene="multipaxos-latency"><p class="aside">The animation needs JavaScript.</p></div>

The median latency with batches, at each throughput in commands per second (read from
Figure 28b):

| System | Before the peak | At the peak |
|---|---|---|
| MultiPaxos | up to 76,000: 1 ms or less | about 215,000: 17 ms |
| Compartmentalized | up to 690,000: less than 2 ms | 750,000 to 790,000: 2 to 5 ms |
| Unreplicated | up to 960,000: less than 2 ms | about 1,040,000: 4 ms |

**Why is the unreplicated system still faster?** The paper removes as much work from the leader as
possible. But there is still one leader, and it is still the bottleneck.

**The last bottleneck** can only be the leader or the replicas. You can
add as many proxy leaders, acceptors, batchers and unbatchers as you want. The implementation and
the deployment decide which of the two it is: for example, which state machine the replicas run.

## In paros

- paros publishes no measurement of its own. All the results on this page are from the paper.
