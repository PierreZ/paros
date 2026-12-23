---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: three-answers
scenes: "three-answers three-answers-2"
description: The leader queries the followers for its faulty entry, and three kinds of answers lead to three cases.
---

Section 3.4.3 puts the pieces together. For a faulty *follower*, the leader
[sends the entry or has it discarded](../fix-followers/). The main challenge is the log of the
leader.

<div data-scene="three-answers"><p class="aside">The animation needs JavaScript.</p></div>

**The leader repairs the entry with the first correct copy, or discards it when a majority does not have
it. Until one of the two happens, it waits.**

| Case | The leader gets | It does |
|---|---|---|
| 1 | `have` from at least one follower | repairs the entry in its log |
| 2 | `dontHave` from a majority of the followers | [discards the entry](../determine-commitment/) and all subsequent entries |
| 3 | `haveFaulty` from a follower | [waits](../wait/) for Case 1 or Case 2 |

## What if Case 1 and Case 2 are both possible?

They can happen in any order, and both orders are safe. The first one takes precedence.

<div data-scene="three-answers-2"><p class="aside">The animation needs JavaScript.</p></div>

The leader proceeds to normal operation only after its faulty data is discarded or recovered. Two
things make this quick: CTRL discards uncommitted data as early as possible, and it repairs at
[a fine granularity](../read-cost-and-recovery-time/).

<aside class="callout" data-tag="In paros">
<p>There is no separate query: the answer of Phase 1, <code>Promise</code>, has a field
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs"><code>faulty</code></a>, which never counts as "no vote".
Case 1 is stricter: one readable vote is not sufficient, because a faulty vote can have a higher ballot
(<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer.rs"><code>slot_decidable</code></a>).</p>
</aside>
