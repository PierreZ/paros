---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: dpaxos-bug
scenes: "dpaxos-bug"
description: DPaxos discards an old intent after one vote, and then it can choose a second value.
---

DPaxos also lets each round use different acceptors, from one fixed set. The authors found that
its garbage collection is not safe. Why?

A proposer in DPaxos leaves an **intent** at the nodes that it asks: the nodes that will vote in
its ballot (the word of DPaxos for a round). A later proposer that finds an intent must ask one of those nodes too.

The example of the paper has three zones of three nodes. Two nodes of one zone choose a value, but
a proposer asks two nodes in each of only two zones. So it can miss the zone that chose, and only
an intent leads it there.

<div data-scene="dpaxos-bug"><p class="aside">The animation needs JavaScript.</p></div>

**One vote in a new ballot does not make a value chosen in that ballot, so it does not permit
anybody to [forget the old quorum](../gc-too-early/).** [Scenario 1](../gc-value-chosen/) asks for more: a full Phase 2 quorum in round `i`.

In the drawing, only `G` voted in ballot 1, and proposer 3 asks `H`, which never saw `x`.

Without the garbage collection, `D` and `E` would still report the intent `{B,C}`. Then proposer 3
would ask `B` or `C` and find `x`.

In the last step, the text of the paper names `E` and `G`. Its figure and the intent of proposer 3
say `E` and `F`, as the drawing does.

DPaxos also covers only one decision, not a log.

<aside class="callout" data-tag="In paros">

There is no DPaxos in paros. The comment of
[`node/gc.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/gc.rs) names this error. The leader
counts a Phase 2 quorum of its own configuration before it collects, never one vote
([departure M9](https://github.com/PierreZ/paros/blob/main/docs/design/paper-departures.md#matchmaker-paxos)).

</aside>
