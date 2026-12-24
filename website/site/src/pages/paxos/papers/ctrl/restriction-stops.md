---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: restriction-stops
scenes: "restriction-stops"
description: When each node that is up has a faulty or a lagging log, no leader can be elected, although the correct entries exist.
---

The rule "[no leader with a faulty log](../leader-restriction/)" is safe. What does it cost?

<div data-scene="restriction-stops"><p class="aside">The animation needs JavaScript.</p></div>

**The restriction stops the system when each node that is up has a faulty or a lagging log. One
storage fault is sufficient, as in Figure 4 (b)(i).**

The data is not lost. The nodes that can answer have these correct copies:

| Entry | (b)(i): correct on | (b)(ii): correct on |
|---|---|---|
| 1, `a` | `S2`, `S3` | `S2`, `S3`, `S5` |
| 2, `b` | `S1`, `S2`, `S3` | `S1`, `S2`, `S3`, `S4` |
| 3, `c` | `S1` | `S1`, `S4`, `S5` |

At least one intact copy of each committed entry exists. So the nodes can reconstruct the log
together, although no node can do it alone.

This is why the paper removes the restriction. A carefully designed recovery protocol can give
better availability in these cases. The price is a harder problem:
[the leader itself can have a faulty log](../faulty-leader/).

Figure 4 marks `S1` as the leader in both cases. This is the state after the paper removes the
restriction.

<aside class="callout" data-tag="In paros">
<p>A fault belongs to one slot, not to its node. An acceptor with a faulty record still answers
Phase 1: <code>promise_page</code> reports that slot as <code>faulty</code> and each readable slot with its
vote (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs"><code>acceptor.rs</code></a>).</p>
</aside>
