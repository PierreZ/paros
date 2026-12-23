---
layout: ../../../../layouts/Paper.astro
paper: matchmaker
topic: experiment-baseline
scenes: "experiment-baseline"
description: Multi-Paxos with horizontal reconfiguration also passes the test. The paper uses it as a baseline only.
---

Is the steady result special to matchmakers? The paper runs the same test on Multi-Paxos with
[**horizontal**](../horizontal/) reconfiguration: the new set goes into the log at slot `i`, and it is in use from
slot `i + α`. The test has 2 proposers, 3 acceptors and 3 replicas.

<div data-scene="experiment-baseline"><p class="aside">The animation needs JavaScript.</p></div>

**Horizontal MultiPaxos also reconfigures with no loss of performance in this test, so the test
shows no advantage of matchmakers.** Figure 12 has the distributions, but no table. These
medians are approximate, our reading of its plots, seconds 0-10 against 10-20:

| Figure 12 | 1 client | 4 clients | 8 clients |
|---|---|---|---|
| Latency (ms) | 0.22 → 0.21 | 0.27 → 0.27 | 0.49 → 0.48 |
| Commands/s | 4,360 → 4,430 | 14,080 → 13,990 | 15,730 → 15,750 |

The baseline is faster with 1 and 4 clients, and slower with 8. The paper gives as cause minor
differences of the programs. Only the variance is important to it, and it calls
the comparison shallow.

## The condition

The test has [`α = 8`](../alpha/), and there are at most 8 clients with one open write each. So the leader
never stalls on `α`. The paper did not build the no-op optimization.

Figure 10 also shows the drop after a failure at second 25. The text does not discuss it.

## Then why matchmakers?

The paper says that Matchmaker MultiPaxos does give performance benefits over the reconfiguration of
Multi-Paxos and Raft. But its goal is not to replace these protocols. It names systems that cannot
use them and have no reconfiguration protocol:

- replication protocols: EPaxos, CASPaxos, Caesar, Atlas;
- databases: TAPIR, Janus, Ocean Vista.

For these there is no baseline. The authors hope that they can use the ideas of Matchmaker
MultiPaxos.

<aside class="callout" data-tag="In paros">

paros has no horizontal reconfiguration, so it has no such comparison. Its acceptors change with
a new ballot, the paper's round ([`reconfigure.rs`](https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/reconfigure.rs)).

</aside>
