---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: horizontal
scenes: "horizontal"
description: Horizontal reconfiguration writes the new acceptors into the log, so it needs a log and a leader that knows it.
---

Classic Multi-Paxos can change its acceptors without matchmakers. How does it do this, and what
are the problems?

<div data-scene="horizontal"><p class="aside">The animation needs JavaScript.</p></div>

**The leader writes the new set of acceptors `N'` into the log at slot `i`, and `N'` chooses the
slots from `i+α`.** The paper calls this Horizontal MultiPaxos, because the change goes along the
log.

The distance `α` is necessary because a leader works on many slots at the same time. Before it
starts a slot, it must know which acceptors choose that slot.

The paper gives four advantages of matchmakers over this method. The first two are:

1. **A leader can always find the configuration.** In the horizontal method, a new leader with an
   old log possibly does not know the last set, or even whom to ask. So it is not clear when the
   old machines can stop.
2. **No log is necessary.** EPaxos orders its commands in a graph, and CASPaxos keeps one value.
   Even Raft, which has a log, cannot use this method safely.

These protocols all have rounds, so they can use matchmakers or borrow the idea. The paper names
BPaxos and CASPaxos as simple cases. It does not say that this is easy for every protocol.

The authors think that these protocols are rare in industry *because* they have no
reconfiguration.

The [next page](../alpha/) has the other two advantages.

<aside class="callout" data-tag="In paros">

A configuration is never a value in the log. It belongs to a ballot, and a reconfiguration is a
[new ballot](https://github.com/PierreZ/paros/blob/main/docs/design/consensus-rules.md).

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../experiment-baseline/">How does Horizontal MultiPaxos do in the same test?</a>, <a href="../smart/">How is SMART different?</a></nav>
