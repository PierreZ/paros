---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: machines-for-throughput
scenes: "machines-for-throughput machines-for-throughput-values"
description: MultiPaxos cannot use more machines. Compartmentalized MultiPaxos can, and the paper gets 90% of a perfect linear scale.
---

In the test without batches, Compartmentalized MultiPaxos uses 6.66 times the machines of MultiPaxos
(section 8.1): 20 in place of 3, by our count. Is it faster only because it has more machines?

<div data-scene="machines-for-throughput"><p class="aside">The animation needs JavaScript.</p></div>

**MultiPaxos cannot use more machines. Compartmentalized MultiPaxos can, so more machines give more
throughput.**

In this write-only test, the paper measures 6 times the throughput with 6.66 times the machines.
This is 90% of a perfect linear scale (section 8.1).

<div data-scene="machines-for-throughput-values"><p class="aside">The animation needs JavaScript.</p></div>

[With reads in the load](../read-scalability/), the paper even says that the throughput grows more
than the machines. Its reason: next to a bottleneck, the other components are not fully used. When
the bottleneck goes, they work, and the throughput can grow with no new machine.

**You do not have to take all the steps.** You can split only some of the bottlenecks, and use fewer
machines. So the two protocols are not two alternatives: they are the two ends of a trade-off
between throughput and machines.

The paper also repeats the test without batches with larger values. As expected, **a larger value
lowers the peak**. The text gives no numbers, so we read these from Figure 29, in commands per
second:

| Value | Compartmentalized | Unreplicated |
|---|---|---|
| 100 bytes | about 135,000 | about 210,000 |
| 1,000 bytes | about 60,000 | about 80,000 |

## In paros

- paros publishes no measurement of its own.
- A small system can keep the roles together: a
  [`ColocatedNode`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs) is
  proposer, acceptor and replica in one process.
