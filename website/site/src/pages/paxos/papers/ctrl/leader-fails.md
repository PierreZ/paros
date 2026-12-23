---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: leader-fails
scenes: "leader-fails"
description: A partial repair is harmless, because each step of it repaired a committed entry or discarded an uncommitted one.
---

A leader [repairs its log entry by entry](../three-answers/). It can crash, or be partitioned from the
others, before the last repair. Does the half-repaired log do damage?

<div data-scene="leader-fails"><p class="aside">The animation needs JavaScript.</p></div>

**No. Each step of the recovery is safe alone, so the followers elect a new leader and make
progress.**

A failed leader could have done only two things to its log:

| The partial repair | Why it is safe |
|---|---|
| It repaired a faulty committed entry. | The log has the correct data again. |
| It discarded an uncommitted entry. | An entry that is not committed can be discarded. |

Case 1 can also repair an entry that is not committed. [This does no harm](../three-answers/).

The new leader can have faulty entries too. Then it runs [the same recovery](../faulty-leader/) for
its own log.

The paper gives this argument in one paragraph at the end of section 3.4.3, with no example. The two
runs of the drawing are ours.

<aside class="callout" data-tag="In paros">
<p>The state of a recovery dies with its leadership: the tallies of the
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs"><code>Proposer</code></a> are volatile, and a new leader runs its own Phase 1. A
decision that already went out is an ordinary Phase 2 round, so its votes are normal votes for the
next Phase 1.</p>
</aside>
