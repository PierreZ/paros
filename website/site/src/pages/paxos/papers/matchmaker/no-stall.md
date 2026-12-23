---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: no-stall
scenes: "no-stall"
description: The leader skips Phase 1 for the slots that it never used, so no write waits for a reconfiguration.
---

A live leader moves from the old acceptors `Cold` in round `i` to the new acceptors `Cnew` in
round `i+1`. During Phase 1, `Cold` refuses round `i`. [Must a write wait](../the-stall/) for the end of Phase 1?

<div data-scene="no-stall"><p class="aside">The animation needs JavaScript.</p></div>

Let `k` be the last slot that the leader gave to a command when the matchmaking ends.
**The leader skips Phase 1 for every slot after `k`, so each new write goes to the new acceptors immediately.**

This is [Phase 1 bypassing](../phase-1-bypass/). The leader already knows the answer for these slots:

- Its Phase 1 of round `i` showed that no lower round chose a value there.
- Only this leader can propose in round `i`, and it proposed nothing there.

So the log has a clean cut: `Cold` chooses the slots up to `k`, and `Cnew` chooses the slots
after it. Phase 1 still runs for the slots up to `k`, but no new write depends on it.

If a command up to `k` has too few votes when `Cold` starts to refuse round `i`, the paper does
not say what happens. Our reading: the leader proposes it again in round `i+1`.

One leader must own both rounds. A new leader does not know which slots the old one used, so it
must run Phase 1 first.

<aside class="callout" data-tag="In paros">

`reconfigure` in [`node/reconfigure.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs)
makes this move to a new ballot (the round of the paper). It holds the decisions
of that ballot until a Phase 1 quorum of each old configuration has promised
([departure M6](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>
