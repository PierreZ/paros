---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: phase-1-every-configuration
scenes: "phase-1-every-configuration"
description: "Phase 1 needs a Phase 1 quorum of each old configuration, not a majority of all old machines."
---

The matchmakers can return more than one old configuration. How many acceptors must answer then?

<div data-scene="phase-1-every-configuration"><p class="aside">The animation needs JavaScript.</p></div>

**Phase 1 ends when a Phase 1 quorum of each old configuration has answered, and not when a
majority of all the old machines has.**

In the drawing, four of six acceptors answered, and none of them knew `x`. The two acceptors that
voted for `x` were both missing. Only a quorum **of `C1`** must meet the quorum that voted in `C1`.

Then the rule of Paxos applies to all the answers together. The proposer takes the value of the
largest vote round, `k`. If no answer has a vote, `k` is -1, and it can propose the value of its
client.

## The special cases

The paper does not discuss them. In our reading, the general rule covers each one:

- An acceptor is in `C0` and in `C1`: its one answer counts for both.
- The new configuration is not asked, unless it is also an old one.
- The list is empty: there is nobody to ask, so Phase 1 is complete at once.

## The weak point

If an old configuration lost too many machines, it has no Phase 1 quorum, and the proposer waits
for ever. So [the old machines must stay](../when-to-shut-down/) until the matchmakers [forget their configuration](../gc-how/).

<aside class="callout" data-tag="In paros">

The rule is the same (`Election::covered` in [`election.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/proposer/election.rs)), with one
exception. A candidate drops a configuration when only abandoned ballots registered it ([departure
M5](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md)).

</aside>
