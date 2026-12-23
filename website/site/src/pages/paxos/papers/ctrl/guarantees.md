---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: guarantees
scenes: "guarantees"
description: CTRL recovers a committed item from one correct copy or waits for it, never loses it, and decides about an uncommitted item as early as possible.
---

Some copies of an entry are faulty. What can a client of the system rely on?

<div data-scene="guarantees"><p class="aside">The animation needs JavaScript.</p></div>

**If one correct copy of a committed item exists, CTRL recovers the item, or the system waits until it
is fixed. Committed data is never lost.**

Section 3.2 gives three guarantees:

| The faulty item | What CTRL guarantees |
|---|---|
| committed, with at least one correct copy | The item is recovered, or the system waits for it. It is never lost. |
| committed, and all copies are faulty (unlikely) | The system correctly remains unavailable. |
| uncommitted | The system decides about the item as early as possible, for high availability. |

In the second case no correct copy is left, so to stop is the correct result: an answer without the
item would be wrong (our reading).

In the third case an early decision keeps the system available. If it waited for each such item, one
faulty entry that nobody needs could stop it (our reading).

The problem is that a node cannot see on its own disk which row applies. The other nodes must
[tell the leader](../determine-commitment/), and sometimes the leader
[must wait](../wait/) for their answers.

<aside class="callout" data-tag="In paros">
<p>paros has the same three outcomes, for each slot
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs"><code>slot_decidable</code></a>). It departs from
CTRL in the third: it discards nothing, and fills a <code>Noop</code> at this one slot
(<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md">the restatement of CTRL</a>, R3).</p>
</aside>
