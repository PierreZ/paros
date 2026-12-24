---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: leader-restriction
scenes: "leader-restriction"
description: With an intact leader each other log can be repaired, and the rule is safe, but some faults leave no node that can lead.
---

The local storage layer [identifies each faulty entry](../identify/) and passes the identifiers to
the distributed layer. How does that layer repair the entries from the copies on other nodes?

The first idea of the paper is a new constraint on the election: *a node cannot be elected the leader
if its log contains a faulty entry*.

<div data-scene="leader-restriction"><p class="aside">The animation needs JavaScript.</p></div>

**The rule is safe, but it is too strict: some faults leave no node that can lead.**

The idea looks sufficient, and the paper gives the intuition:

1. The leader is guaranteed to have all committed data.
2. The new rule makes sure that the log of the leader has no faulty entry.
3. So the leader has a correct copy for each faulty committed entry on another node.

In both cases of Figure 4 (a) this works, and the next page shows
[how the leader repairs a follower](../fix-followers/). In the cases of Figure 4 (b)
[no node can be elected](../restriction-stops/).

This part of the paper is only about log entries. [Snapshots](../snapshots-differ/) have their own
recovery, and a node repairs its [metainfo](../metainfo/) locally.

<aside class="callout" data-tag="In paros">
<p>paros does not have this restriction. A node with faulty records can be a candidate, and
<code>open_phase1</code> puts them in its tally as its own answer
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer/election.rs"><code>proposer/election.rs</code></a>).</p>
</aside>
