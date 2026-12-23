---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: two-parts
scenes: "two-parts"
description: A recovery that uses the rules of the replication protocol. CTRL has a storage layer that detects faults and a protocol that repairs them.
---

*Protocol-aware recovery* (PAR) is a recovery that uses knowledge of the protocol: how the system updates
the replicated data, and how it elects the leader. [A repair from any copy](../stale-repair/) does not
use it.

CTRL (corruption-tolerant replication) is the PAR of the paper for replicated state machines (RSM).

<div data-scene="two-parts"><p class="aside">The animation needs JavaScript.</p></div>

**The local storage layer detects a fault reliably. The distributed recovery protocol repairs the faulty
data from the redundant copies.**

Both parts use knowledge of RSM systems, for safety (no data loss) and high availability. Section 1 names three techniques:

| Technique | Part | Why |
|---|---|---|
| [Crash-corruption disentanglement](../crash-or-corruption/) | storage layer | Without it, the system can be unsafe or unavailable. |
| [Global-commitment determination](../determine-commitment/) | recovery protocol | A committed item must be recovered, for safety. An uncommitted one must go quickly, for availability. |
| [Leader-initiated snapshots](../identical-snapshots/) | recovery protocol | Identical snapshots on all nodes make the recovery much simpler. |

## Why RSM systems?

- They give strong guarantees of consistency and durability. A small error in the recovery can break them.
- Many systems trust them with critical data. Bigtable and GFS, for example, store metadata on systems such as Chubby
  or ZooKeeper.

## What the paper does

1. It sorts the approaches of today in [a taxonomy](../taxonomy/). Most use no knowledge of the protocol,
   and lose data or become unavailable.
2. It builds CTRL in LogCabin (on Raft) and ZooKeeper (on ZAB).
3. It measures both. The CTRL versions are safe and highly available, with little overhead; the originals are
   unsafe or unavailable in many cases.

<aside class="callout" data-tag="In paros">
<p>paros has the two parts: <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal-moonpool/src/storage.rs">a store</a> that detects damage, and a
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs"><code>Promise</code></a> that reports the faulty slots to the new leader. It
has <a href="https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/corrupted-storage-recovery.md">no snapshot</a>, so the third technique does not apply.</p>
</aside>
