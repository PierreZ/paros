---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: write-cost
scenes: "write-cost write-cost-2"
description: With 32 clients CTRL costs 8% to 10% of the write throughput on an HDD, and at most 4% on an SSD.
---

CTRL writes one more thing for each log entry: its [identifier](../identify/), at the head of the log.
How much throughput does this cost?

<div data-scene="write-cost"><p class="aside">The animation needs JavaScript.</p></div>

**The identifiers are in a physically separate place, so a write on an HDD needs a seek. More
requests in a batch share this cost: with 32 clients, the overhead is 8% to 10%** (section 5.2).

With fewer clients the overhead on an HDD is higher. Figure 7 shows up to 18% (LogCabin, 2 clients).

<div data-scene="write-cost-2"><p class="aside">The animation needs JavaScript.</p></div>

On an SSD, the overhead is 4% in the worst case.

## The test

A write first goes to the log on disk. Snapshots are taken from time to time in the background. Both
systems batch several entries.

| Setup | Value |
|---|---|
| Workload | only writes: this shows the worst case for CTRL |
| Duration | 300 seconds |
| Entry size | 1K |
| Result | the average of five runs |

The number on top of each bar of Figure 7 is the throughput of CTRL, normalized to the original:

| Figure 7 | 2 clients | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|
| (a) LogCabin, HDD | 0.82 | 0.83 | 0.85 | 0.9 | 0.9 |
| (b) LogCabin, SSD | 0.98 | 0.99 | 0.99 | 0.97 | 0.96 |
| (c) ZooKeeper, HDD | 0.84 | 0.88 | 0.89 | 0.89 | 0.92 |
| (d) ZooKeeper, SSD | 1.04 | 0.98 | 0.97 | 0.97 | 0.96 |

The paper prints no exact throughput. We read these values for the original systems from the figure:

| Original, writes/s | 2 clients | 32 clients |
|---|---|---|
| LogCabin, HDD | about 115 | about 440 |
| LogCabin, SSD | about 1,450 | about 3,250 |
| ZooKeeper, HDD | about 120 | about 1,000 |
| ZooKeeper, SSD | about 1,900 | about 16,000 |

<aside class="callout" data-tag="In paros">
<p>The store of paros also writes the identity of each entry in a separate place: a record in another
file, not at the head of the log. This store is the journal of moonpool
(<a href="https://github.com/PierreZ/moonpool/blob/e815b2dcad69c00d0b94a5c634e4f3644c83e94a/crates/moonpool-journal/src/lib.rs">its hint record</a>),
which <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>
uses. This site gives no performance figure for it.</p>
</aside>
