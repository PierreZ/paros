---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: stale-repair
scenes: "stale-repair stale-repair-2"
description: The other copies change, fail and lag, so a copy of any one node can be old and can replace new data.
---

A distributed system already keeps copies on several nodes. So a node with bad data can take a good copy
from another node. Is it that simple?

It is simple in a *static* setting: all nodes are always reachable, and no client updates the data. Then a
node can fetch the data from any other node.

A real system is *dynamic*. During the repair, some nodes can be down. Others recovered a moment ago, so
they have no copy or an old one.

<div data-scene="stale-repair"><p class="aside">The animation needs JavaScript.</p></div>

**A node that repairs itself from one other node can take a stale copy, overwrite the new data with it,
and lose data.**

## Use the rules of the protocol

The node must know how the system writes its data. In this quorum system, a read is correct when it
asks a read quorum of `R` nodes. So a faulty node must query at least `R` other nodes.

<div data-scene="stale-repair-2"><p class="aside">The animation needs JavaScript.</p></div>

The paper names this approach [*protocol-aware recovery*](../two-parts/): the design of the recovery
follows how the system updates its data, how it elects its leader, and so on (section 1).

The paper tells the example in words. The five nodes and the two versions are ours.

<aside class="callout" data-tag="In paros">
<p>A node repairs a lost <em>chosen</em> entry from one peer, not from a quorum: a <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs"><code>CatchUpResponse</code></a>
has only chosen entries, and a chosen entry never changes. For a faulty vote, a new leader waits
for the answers of a <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs">full Phase 1 quorum</a>, and a faulty copy above the best readable one does not count.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../dynamo-quorums/">Does it apply where there is no leader?</a></nav>
