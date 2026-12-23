---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: experiment-baseline
scenes: "experiment-baseline"
description: Multi-Paxos with horizontal reconfiguration also passes the test. The paper uses it as a baseline only.
---

Is the steady result special to matchmakers? The paper runs the same test on Multi-Paxos with
[**horizontal**](../horizontal/) reconfiguration: the new set goes into the log at slot `i`, and it is in use from
slot `i + α`.

<div data-scene="experiment-baseline"><p class="aside">The animation needs JavaScript.</p></div>

**Horizontal MultiPaxos also reconfigures with no loss of performance in this test; the case for
matchmakers is generality, not speed.** Figure 12 has the distributions, but no table. These
medians are approximate, our reading of its plots, seconds 0-10 against 10-20:

| Figure 12 | 1 client | 4 clients | 8 clients |
|---|---|---|---|
| Latency (ms) | 0.22 → 0.21 | 0.27 → 0.27 | 0.49 → 0.48 |
| Commands/s | 4,360 → 4,430 | 14,080 → 13,990 | 15,730 → 15,750 |

The baseline is faster with 1 and 4 clients, and slower with 8. The paper gives the cause as
minor differences between the two programs. Only the variance is important to it, and it calls
the comparison shallow.

## The condition

The test has [`α = 8`](../alpha/), and there are at most 8 clients with one open write each. So the leader
never stalls on `α`. The paper did not build the optimization that fills the distance with
no-ops.

Figure 10 also has the failure at second 25. The same drop appears there, and the text does not
discuss it.

## Then why matchmakers?

The paper does not want to replace the methods of Multi-Paxos and Raft. It names systems that
cannot use them and have no reconfiguration protocol:

- replication protocols: EPaxos, CASPaxos, Caesar, Atlas;
- databases: TAPIR, Janus, Ocean Vista.

For these there is no baseline to compare with. The authors hope that such protocols can use
the ideas of Matchmaker MultiPaxos.

<aside class="callout" data-tag="In paros">

paros has no horizontal reconfiguration, so it has no such comparison. Its acceptors change with
a new ballot, the paper's round ([`reconfigure.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs)).

</aside>
