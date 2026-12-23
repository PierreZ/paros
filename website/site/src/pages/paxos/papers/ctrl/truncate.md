---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: truncate
scenes: "truncate"
description: A node that drops its faulty entries can then form a majority with lagging nodes, and committed data is silently lost.
---

A node finds a faulty entry in its log. It drops the entry and all entries after it, and continues.

The paper names this reaction *Truncate*. The node stays up, which looks better than [a crash](../crash/).

<div data-scene="truncate"><p class="aside">The animation needs JavaScript.</p></div>

**A node that truncates its log forgets entries that it acknowledged. With lagging nodes it can
then form a majority that knows nothing of them.**

The faulty node did detect the corruption. The error is the local reaction: the node treated its
copy as if only the node had an interest in it. But the leader counted that copy when it committed
the entries.

The authors found this safety violation in ZooKeeper and in LogCabin (section 2.3, Figure 2).

## A second cost

Truncate also makes the repair slow. In scenario (i) of [the six scenarios](../taxonomy/), `S1`
truncates and loses entries 1, 2 and 3, and the leader must send all of them again. This wastes time and
network bandwidth, and ZooKeeper and LogCabin both have this problem.

The paper [measures this cost](../read-cost-and-recovery-time/).

*DeleteRebuild* is the same reaction done by hand: an administrator deletes all data of the faulty
node and starts it again. The paper says that administrators often do this, and hope that the other nodes then
fix the node. DeleteRebuild has the same two problems.

<aside class="callout" data-tag="In paros">
<p>A node of paros does not drop a damaged record. Its store keeps the ballot of the record as a faulty entry
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs"><code>storage.rs</code></a>, "Damage"),
and its <code>Promise</code> reports the slot as <code>faulty</code>, which a new leader must not read as "nothing accepted here"
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs"><code>contract/message.rs</code></a>).</p>
</aside>
