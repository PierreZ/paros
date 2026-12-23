---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: skew-results
scenes: "skew-results skew-message-count"
description: When all clients use one key, the paper measures no change for Compartmentalized MultiPaxos. CRAQ falls to one third.
---

The paper puts more and more of [the load](../craq/) on one key, with 95% reads. What happens to each
protocol?

<div data-scene="skew-results"><p class="aside">The animation needs JavaScript.</p></div>

**The paper measures no change for Compartmentalized MultiPaxos. CRAQ falls from about 300,000 to
about 100,000 commands per second (section 8.6).**

Compartmentalized MultiPaxos does not know what a key is. Only the ratio of reads to writes changes
its speed. In CRAQ, at full skew, all the reads go to the tail, so one node is the limit.

The deployments of section 8.6:

| Protocol | Machines |
|---|---|
| Compartmentalized MultiPaxos | 2 proposers, 3 proxy leaders, 12 acceptors, 6 replicas |
| CRAQ | 6 chain nodes |

The authors say that other sizes give the same result if there are as many replicas as chain nodes.

CRAQ is slower here even with no skew. The paper gives the reason: the work of a write.

<div data-scene="skew-message-count"><p class="aside">The animation needs JavaScript.</p></div>

**But neither protocol is always better:**

- With low skew, a CRAQ read is one round trip to one node. So it has a lower latency, with fewer
  machines.
- More chain nodes give CRAQ more read throughput, but a higher write latency.
- CRAQ is probably faster for a load with very many reads and low skew, and with fewer machines.
- Compartmentalized MultiPaxos is probably faster with more writes or more skew. With 95% reads, it
  is faster at every skew. The paper says that this is not true with a higher part of reads.

## In paros

- paros publishes no measurement of its own, and it does not build CRAQ.
