---
layout: ../../../../layouts/Paper.astro
paper: compartmentalized
topic: craq
scenes: "craq"
description: In CRAQ, any node answers a read, unless its key has a write in progress. Then the tail must answer.
---

How does CRAQ make reads fast? It is another protocol whose reads scale, but its speed depends on **which** keys the clients use.
The authors compare their own implementation of CRAQ with Compartmentalized MultiPaxos to show this
(section 8.6).

<div data-scene="craq"><p class="aside">The animation needs JavaScript.</p></div>

**In CRAQ, a node answers a read alone, unless it has a write of that key with no acknowledgement.
Then the tail must answer.**

CRAQ is a variant of [chain replication](../chains-and-switches/). At least f + 1 nodes stand in a
chain, from the head to the tail.

- **A write** goes to the head, then down the chain to the tail. The tail sends an acknowledgement,
  which goes back up to the head.
- **A read** goes to any node. The node answers it, or sends it to the tail.

So a key that many clients read and write sends many reads to one node. This is **data skew**. The
paper says that similar protocols, such as Harmonia, are sensitive to it too.

The load of the test (section 8.6):

| Item | Value |
|---|---|
| State machine | key-value store, 10,000 keys: 1 … 10,000 |
| With probability p | key 0 |
| With probability 1 − p | a key of 2 … 10,000, at random |
| Then | 95% a read, 5% a write |

The paper does not agree with itself on the keys: its hot key, key 0, is not in 1 … 10,000.

With p = 0, the load is uniform. With p = 1, it is all on one key. The authors say that this load is
artificial, but it shows the effect of skew in a simple way.

[The next page](../skew-results/) has the results.

## In paros

- paros does not build CRAQ or chain replication.
