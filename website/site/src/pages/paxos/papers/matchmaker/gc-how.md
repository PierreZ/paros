---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: gc-how
scenes: "gc-how"
description: A proposer tells the matchmakers to forget the rounds below its own. After f+1 answers, the old acceptors can stop.
---

If an old configuration stops while the matchmakers can still return it, a later proposer waits in Phase 1 for a quorum that never answers. So how do the matchmakers forget it?

<div data-scene="gc-how"><p class="aside">The animation needs JavaScript.</p></div>

**When `f+1` matchmakers have confirmed `GarbageA(i)`, the final `Hi` of a later matchmaking has no
configuration of a round below `i`. Then those acceptors can stop.**

An acceptor that is also in a configuration of round `i` or later must stay (our reading).

On `GarbageA(i)`, a matchmaker deletes each entry below `i` and raises its **watermark** `w` to
`i`. It never lowers `w`. The matchmaking changes in three places:

1. A matchmaker also ignores `MatchA(i, Ci)` when `i` is below `w`.
2. Each answer contains the watermark: `MatchB(i, w, Hi)`.
3. The proposer takes the largest `w` of `f+1` answers, and it removes all rounds below it from `Hi`.

## Why f+1 answers are sufficient

Any later proposer also needs `f+1` answers. Two sets of `f+1` from `2f+1` matchmakers always
[share one matchmaker](../matchmaker-quorum/), so the proposer receives a watermark of `i` or more. With fewer
confirmations, it could hear only matchmakers that missed the message.

This is only **how** to forget. The [next page](../gc-too-early/) shows **when** a proposer may send
`GarbageA(i)`.

<aside class="callout" data-tag="In paros">
<p>paros also waits for <code>f+1</code> answers (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/collector.rs"><code>GcStep::Effective</code></a>). Then it
is stricter: a removed acceptor stops only after <strong>every</strong> matchmaker agrees
(<a href="https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos">departure M1</a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../when-to-shut-down/">When may the old machines stop?</a>, <a href="../proof-gc/">Why is garbage collection safe?</a></nav>
