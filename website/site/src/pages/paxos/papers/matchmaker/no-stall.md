---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: no-stall
scenes: "no-stall"
description: The leader skips Phase 1 for the slots that it never used, so no write waits.
---

A live leader moves from the old acceptors `Cold` in round `i` to the new acceptors `Cnew` in
round `i+1`. During Phase 1, `Cold` refuses round `i`. [Must a write wait](../the-stall/) for the end of Phase 1?

<div data-scene="no-stall"><p class="aside">The animation needs JavaScript.</p></div>

Let `k` be the last slot that the leader gave to a command when the matchmaking ends.
**The leader skips Phase 1 for every slot after `k`, so each new write goes to `Cnew` immediately.**

This is [Phase 1 bypassing](../phase-1-bypass/). The leader already knows the answer for these slots:

- It already established that no round below `i` chose a value there: by Phase 1, or by an
  earlier bypass.
- Only this leader can propose in round `i`, and it proposed nothing there.

So the log has a clean cut: `Cold` normally chooses the slots up to `k`, and `Cnew` chooses the
slots after it. Phase 1 still runs for the slots up to `k`, beside the new writes.

Section 4.4 does not discuss a command up to `k` that has too few votes when `Cold` starts to refuse
round `i`. By the rule of Section 4.2, the leader proposes it again on `Cnew`, after Phase 1.

One leader must own both rounds. A new leader does not know which slots the old one used, so it
must run Phase 1 first.

<aside class="callout" data-tag="In paros">

`reconfigure` in [`node/reconfigure.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs)
makes this move to a new ballot (the round of the paper). It sends new writes at once, but it
holds their decisions until a Phase 1 quorum of each old configuration has promised, because a
leaderless read can still ask the old acceptors ([departure M6](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>
