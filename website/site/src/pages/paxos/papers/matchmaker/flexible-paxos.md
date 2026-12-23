---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: flexible-paxos
scenes: "flexible-paxos"
description: "A configuration is a set of acceptors with its Phase 1 quorums and its Phase 2 quorums."
---

Must a quorum be a majority? No: Paxos is safe because a later Phase 1 meets each earlier Phase 2,
and Flexible Paxos asks only for that.

<div data-scene="flexible-paxos"><p class="aside">The animation needs JavaScript.</p></div>

**A configuration is a set of acceptors with its Phase 1 quorums and its Phase 2 quorums, and each
Phase 1 quorum shares an acceptor with each Phase 2 quorum.** The paper writes it
`C = (A; P1; P2)`.

The definition does not ask that two Phase 2 quorums meet, or that two Phase 1 quorums meet. The
two columns of the drawing share no acceptor, and the two rows share none.

Here are three configurations, with the failures that each one always survives. The first one is
the one of Paxos, and the other two are our examples:

| Set | Phase 1 | Phase 2 | Failures |
|---|---|---|---|
| `2f+1` acceptors | a majority | a majority | `f` |
| a grid of 2 x 2 | a row | a column | 1 |
| `f+1` acceptors | any one | all | 0 |

To tolerate `f` failures, a configuration must keep one Phase 1 quorum and one Phase 2 quorum with
no failed machine, whatever `f` machines fail. The last row does not obey this: one failure stops
its Phase 2.

From here on, the paper uses the quorums of an arbitrary configuration, and not majorities of a
fixed set. So a "configuration" is never only a list of machines.

<aside class="callout" data-tag="In paros">

[`QuorumSystem`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/membership/quorum_system.rs) has two forms: `Majority`, and a `Grid` with at
least two rows and two columns. It has no form for the last row of the table.

</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../fast-paxos/">How do matchmakers make Fast Paxos quorums smaller?</a>, <a href="../cheap-paxos/">Are f+1 acceptors sufficient?</a></nav>
