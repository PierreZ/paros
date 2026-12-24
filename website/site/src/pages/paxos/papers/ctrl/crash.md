---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: crash
scenes: "crash crash-2"
description: The data stays safe, but one fault on a disk can stop the whole system, and a restart does not help.
---

A node uses checksums and handles I/O errors. When it finds a fault, it crashes, so it cannot do damage
to the system.

This is better than [no detection](../taxonomy/). Is it sufficient?

<div data-scene="crash"><p class="aside">The animation needs JavaScript.</p></div>

**A crash is safe, but other nodes can be down for other reasons. Then one storage fault makes the system
unavailable.**

## The fault stays

A restart does not help here. A storage fault can be *persistent*: the node finds the same fault and
crashes again.

This continues until a manual intervention, which is error-prone and can cause a data loss. So a system
should recover automatically.

## Faults in different places

<div data-scene="crash-2"><p class="aside">The animation needs JavaScript.</p></div>

One fault on each node of a majority is sufficient, also when the faults are in different parts of the data. No entry is lost, but the
system stops.

## Who does it?

The approach is common (section 2.3, "Crash"):

| System | Crashes when |
|---|---|
| LogCabin, ZooKeeper, etcd | sometimes, when the log is faulty |
| ZooKeeper | the snapshots are corrupted |

The next idea is to keep the node up and to [drop the faulty part](../truncate/).

<aside class="callout" data-tag="In paros">
<p>A node also stops when its scrub finds a damaged entry. But the restart helps: the node
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs">loads the entry as faulty</a> and repairs it from its peers. A store that lost its state
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal/src/task/node.rs">does not run again</a> under its id.</p>
</aside>
