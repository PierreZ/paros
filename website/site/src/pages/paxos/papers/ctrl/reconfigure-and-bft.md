---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: reconfigure-and-bft
scenes: "reconfigure-and-bft reconfigure-and-bft-2"
description: A reconfiguration needs the majority that is missing, and a Byzantine protocol needs more nodes and is slower.
---

Two more approaches keep the data safe. The first one replaces the faulty node, and the second one uses a
stronger protocol. Why does the paper not use them?

## Reconfigure

The system removes the faulty node and adds a new one.

<div data-scene="reconfigure-and-bft"><p class="aside">The animation needs JavaScript.</p></div>

**A majority must commit the new configuration. When only a majority is up and one of its nodes is corrupted, there
is no majority for the change.**

So the system stays unavailable in many cases. No practical system uses this approach against storage
faults, but earlier research suggested it (section 2.3, "Reconfigure").

## Byzantine fault tolerance

A Byzantine-fault-tolerant (BFT) protocol tolerates nodes that behave in any way. In theory, this
includes storage faults.

<div data-scene="reconfigure-and-bft-2"><p class="aside">The animation needs JavaScript.</p></div>

The paper gives two reasons against it (section 2.3, "BFT"):

- **Cost.** BFT achieves only half of the throughput of a crash-tolerant protocol. This is too
  expensive for practical storage systems.
- **Nodes.** BFT needs `3f+1` nodes to tolerate `f` faults. So it is unavailable in most scenarios of
  [Figure 1](../taxonomy/).

The nodes `S2` and `S6` of the first drawing and the counts of the second one are our example.

<aside class="callout" data-tag="In paros">
<p>The journal controller replaces a member that is silent or that lost its store, and it also <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-controller/src/rules.rs">waits</a> when
no Phase 1 quorum answers. paros has no Byzantine protocol: its <a href="https://github.com/PierreZ/paros/blob/main/docs/knowledge/concepts/single-decree-paxos.md">model</a> is non-Byzantine.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../related-work/">How is CTRL different from the generic approaches?</a>, <a href="../../matchmaker/reconfigure-a-leader/">What does a live leader do to change its acceptors?</a></nav>
