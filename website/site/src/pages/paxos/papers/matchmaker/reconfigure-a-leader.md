---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: reconfigure-a-leader
scenes: "reconfigure-a-leader"
description: A leader changes its acceptors by a change of its own round. The new acceptors need no data.
---

A stable leader must move from the acceptors `Cold` to the acceptors `Cnew`. Which steps does it
need?

<div data-scene="reconfigure-a-leader"><p class="aside">The animation needs JavaScript.</p></div>

**A reconfiguration is a change of round by the same leader: it goes from round `i` to round `i+1` and
selects `Cnew` for it.**

Nobody edits `Cold`. It stays the configuration of round `i`, and `Cnew` is active after one
matchmaking, which is one round trip.

The new acceptors copy no log, and they do not contact the old acceptors. They must only vote in
round `i+1`, and for that they need no old slot.

## What it costs

- **With no change**: nothing. The leader runs only Phase 2, as in Multi-Paxos.
- **During a change**: a matchmaking and a Phase 1. The [stall page](../the-stall/) shows which
  writes wait for them.
- **After a change**: the old acceptors [must stay](../when-to-shut-down/) until the
  [garbage collection](../gc-how/) is complete.

## Two more remarks of the paper

A configuration can come back: a later round may use the acceptors of an earlier one.

More machines also fail more often. But a reconfiguration is much shorter than the usual time
between failures. So `f` failures at one time are unlikely, **if** failed machines are replaced in a
reasonable time.

<aside class="callout" data-tag="In paros">
<p>The same move is <code>ColocatedNode::reconfigure</code> in
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs"><code>node/reconfigure.rs</code></a>. When the leader may not skip Phase 1, it
campaigns again with the new configuration.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../no-stall/">How do writes continue during the change?</a></nav>
