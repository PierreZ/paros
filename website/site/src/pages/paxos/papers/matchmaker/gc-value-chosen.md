---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: gc-value-chosen
scenes: "gc-value-chosen"
description: A value chosen in round i carries all that a later proposer needs to know about the lower rounds.
---

The proposer of round `i` got a value chosen. Does a later proposer still need the
configurations below `i`?

<div data-scene="gc-value-chosen"><p class="aside">The animation needs JavaScript.</p></div>

**Scenario 1: when a proposer gets a value `x` chosen in round `i`, it may collect all rounds below
`i`.**

A later proposer needs two facts, and round `i` gives it both:

- **The value.** A Phase 2 quorum of `Ci` voted for `x`. Each Phase 1 quorum of `Ci` shares an
  acceptor with it, so a later Phase 1 always finds `x`.
- **No other value below.** The proposer of round `i` made sure of this before it proposed `x`.
  To ask the older configurations again only repeats its work.

## The condition is a quorum, not a vote

One vote is not sufficient. With one vote in `C1`, a later Phase 1 could
ask the two other acceptors and miss it. If `C0` is then gone, nobody finds `x`.

In a log, this scenario is for the slots in progress when the round changed. The leader of the new
round, which can be the same leader, gets a value chosen in each of them. After that, these slots do
not need the old configurations.

<aside class="callout" data-tag="In paros">
<p>paros does not use Scenario 1. For the slots in progress it waits for the condition of
Scenario 3 too, so one rule covers both groups of slots (<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M9</a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../when-to-shut-down/">When may the old machines stop?</a></nav>
