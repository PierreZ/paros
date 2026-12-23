---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: targeted-corruptions
scenes: "targeted-corruptions targeted-corruptions-2"
description: In all 2,401 cases with an intact copy of each entry CTRL recovers, and in the other 1,695 cases it correctly stays unavailable.
---

Section 5 evaluates the CTRL versions of LogCabin and ZooKeeper. Its first test tries every
combination of corrupted entries in a small log.

<div data-scene="targeted-corruptions"><p class="aside">The animation needs JavaScript.</p></div>

**CTRL recovers from every combination that keeps one intact copy of each entry, and stays
unavailable in all others.** The original systems recover in 46 of 2,401 cases. In these 46 cases,
no node or only one node is corrupted.

## The test

A fault-injection framework (section 5.1) injects targeted corruptions, random block corruptions
and block errors. It also injects crashes at different times, which gives lagging nodes. Then
clients read, and the test shows if the system is available and safe.

Here, each node has 2⁴ states, so three nodes have (2⁴)³ = 4,096 combinations. The authors corrupt
two sets of on-disk structures, because the original systems have two reactions:

| Set | Original systems | Example in ZooKeeper |
|---|---|---|
| 1 | [truncate](../truncate/) the faulty data and continue | the tail of a transaction is corrupted |
| 2 | [crash](../crash/) the node on detection | the header of a transaction is corrupted |

<div data-scene="targeted-corruptions-2"><p class="aside">The animation needs JavaScript.</p></div>

Table 4 has the same numbers for LogCabin and for ZooKeeper:

| Recovery | Cases | Original approach | Original: unavailable / unsafe / correct | CTRL: unavailable / unsafe / correct |
|---|---|---|---|---|
| Possible | 2,401 | truncate | 0 / 2,355 / 46 | 0 / 0 / 2,401 |
| Possible | 2,401 | crash | 2,355 / 0 / 46 | 0 / 0 / 2,401 |
| Not possible | 1,695 | truncate | 0 / 1,695 / 0 | 1,695 / 0 / 0 |
| Not possible | 1,695 | crash | 1,695 / 0 / 0 | 1,695 / 0 / 0 |

The machines are for the performance tests of section 5.2:

| Part | Value |
|---|---|
| Nodes | 3, on a 1 Gb network |
| Each node | 40-core Intel Xeon E5-2660, 128 GB of memory, Linux 3.13 |
| Disks | 500 GB SSD and 1 TB HDD, with ext4 |

<aside class="callout" data-tag="In paros">
<p>The simulation of paros does not try every combination: it draws its faults from a seed. It places
damage only where a majority of clean copies of each entry stays, and one of its aimed strikes gives
each member a faulty slot at the same time
(<a href="https://github.com/PierreZ/paros/blob/main/crates/sim/journal-sim/src/under_test/aimed_rot.rs"><code>aimed_rot.rs</code></a>).</p>
</aside>
