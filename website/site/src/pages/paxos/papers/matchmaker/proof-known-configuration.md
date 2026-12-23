---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: proof-known-configuration
scenes: "proof-known-configuration"
description: "A Phase 1 quorum of the old configuration blocks every Phase 2 quorum of it."
---

Round 3 is above `k` and below the new round 5, and the list `H5` contains `C3`. Why can round 3
choose nothing, now or later?

<div data-scene="proof-known-configuration"><p class="aside">The animation needs JavaScript.</p></div>

**If the proposer knows the old configuration, a Phase 1 quorum of it blocks every Phase 2 quorum
of it.** The argument is the one of Paxos, inside `C3`:

1. A Phase 1 quorum `Q` of `C3` answered round 5. So no acceptor of `Q` votes in round 3 **after**
   its answer.
2. No acceptor of `Q` voted in round 3 **before** its answer. Such a vote would make `k` equal to
   3 or more.
3. A value of round 3 needs the votes of a Phase 2 quorum of `C3`. That quorum shares an acceptor
   with `Q`, and this acceptor never votes in round 3.

## A slow proposer is not a danger

The proposer of round 3 did not fail. It gets one vote, and that vote does no harm: it can never
become a quorum.

## What this half does not need

It does not use the configuration of round 5. So `C5` can have any size and any quorums, and it
can share no acceptor with `C3`. It also does not use the matchmakers, except to learn `C3`.

<aside class="callout" data-tag="In paros">

`AcceptorConfig::has_phase1_quorum` in
[`acceptor_config.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/acceptor_config.rs) judges each configuration on its own. On a
grid, paros also asks one promise in each row, for its leaderless reads ([departure D5](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md)).

</aside>
