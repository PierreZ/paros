---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: read-cost-and-recovery-time
scenes: "read-cost-and-recovery-time read-cost-and-recovery-time-2"
description: Reads come from memory and are not slower with CTRL, and the repair of one entry of 30,000 takes 1.2 ms in place of 1.24 seconds.
---

CTRL [costs some write throughput](../write-cost/). Does it also make reads slower, and what does it
give back when a fault occurs?

<div data-scene="read-cost-and-recovery-time"><p class="aside">The animation needs JavaScript.</p></div>

**Reads are as fast as before, and a repair is about 1,000 times faster** (section 5.2; the ratio is
our calculation).

LogCabin and ZooKeeper serve reads from memory, so CTRL is not in the path of a read. A workload of
only reads confirms it. The paper says that the results on an HDD are similar, but does not show them.

| Figure 8, normalized throughput of CTRL | 2 clients | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|
| (a) LogCabin, SSD | 1.07 | 1.02 | 1.0 | 0.99 | 0.99 |
| (b) ZooKeeper, SSD | 0.98 | 0.98 | 1.01 | 1.0 | 1.0 |

The original system is 1.0 in each column.

## Fast log recovery

Section 2.3 says that [truncation](../truncate/) makes a repair slow. This experiment measures it: the
first of 30K entries is corrupted on one node.

<div data-scene="read-cost-and-recovery-time-2"><p class="aside">The animation needs JavaScript.</p></div>

| Repair of the faulty node | Time | Data transferred |
|---|---|---|
| Original LogCabin: all entries again | 1.24 seconds | 32 MB |
| CTRL: only the faulty entry | 1.2 ms | 7 KB |

The corruption of the first entry is the example that shows the possible gain, because a truncation
there loses the whole log. The paper reports a similar reduction in ZooKeeper, with no number.

<aside class="callout" data-tag="In paros">
<p>paros also repairs one record and keeps the others, with the usual messages. For example, a new leader
repairs a faulty vote: the slot is in the <code>Promise</code>, and an <code>Accept</code> writes the value again.
A node pulls a faulty learned record from its peers (<a href="https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/corrupted-storage-recovery.md">the
card of this idea</a>).</p>
</aside>
