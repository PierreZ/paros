---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: gc-nothing-chosen
scenes: "gc-nothing-chosen"
description: When Phase 1 finds no vote, the lower rounds hold nothing that a later proposer can need.
---

The proposer of round `i` finished Phase 1, and no acceptor reported a vote. Must it get a value
chosen before it collects the older configurations?

<div data-scene="gc-nothing-chosen"><p class="aside">The animation needs JavaScript.</p></div>

**Scenario 2: when Phase 1 of round `i` ends with `k = -1`, the proposer may collect all rounds below
`i` immediately.**

The result `k = -1` says two things about each lower round:

- Nothing **is** chosen there. A Phase 2 quorum of votes would share an acceptor with the Phase 1
  quorum of its configuration, and that acceptor would report its vote.
- Nothing **will be** chosen there. The acceptors that answered now refuse the lower rounds.

A lower round that no matchmaker reported [is closed too](../proof-unknown-configuration/).

So a later proposer that does not ask the old configurations loses nothing.

## The difference from the failure

In [the early collection](../gc-too-early/), the proposer also crashes with no value chosen. But
there it did not ask `C0`, so it did not know that `x` was there. Here it **asked** first.

In a log, this scenario covers the most slots: a log has no end, and almost all its slots are
empty. The leader gets Scenario 2 for all empty slots at the end of the
log, from one Phase 1.

<aside class="callout" data-tag="In paros">
<p>The same rule covers every slot above the highest slot that Phase 1 reported
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/gc.rs"><code>node/gc.rs</code></a>, "Above the fence").</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../when-to-shut-down/">When may the old machines stop?</a></nav>
