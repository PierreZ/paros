---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: why-reconfigure
scenes: "why-reconfigure"
description: "A replicated log must replace its failed machines while it runs."
---

With `2f+1` acceptors, a replicated log survives `f` failures. What happens at the next one?

<div data-scene="why-reconfigure"><p class="aside">The animation needs JavaScript.</p></div>

**A replicated log that cannot replace its machines stops when too many of them have failed.**
The paper calls this replacement **reconfiguration**. For the authors it is an essential part of
the protocol, and not an optimization.

## Why the change is frequent now

In the past, the set of machines was almost fixed, and a replacement was rare. Today a system
changes its machines for two reasons:

- **Reactive**: a machine failed, and a new one takes its place.
- **Proactive**: no machine failed, but the system wants other machines. For example, the load
  grows, or a cloud instance has a short life.

## Why it is not easy

A value that the old acceptors chose must stay chosen, although the new acceptors know nothing
about it. A simple solution stops the writes during the change: it is safe but slow. The paper
says that many protocols have no evaluated solution, a slow one, or none.

The paper gives two protocols. **Matchmaker Paxos** decides one value, and **Matchmaker
MultiPaxos** decides a log. Its [measurements](../experiment-acceptors/) show little or no effect of a reconfiguration on the
writes, and the change takes a few milliseconds in one data center.

<aside class="callout" data-tag="In paros">

paros builds Matchmaker MultiPaxos in `paros-consensus`. The [journal
controller](https://github.com/PierreZ/paros/blob/main/docs/design/journal-controller.md), a separate part, orders the replacement of a
silent acceptor.

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../who-decides/">Is a lost acceptor always replaced?</a></nav>
