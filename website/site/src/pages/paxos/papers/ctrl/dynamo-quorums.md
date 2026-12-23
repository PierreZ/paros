---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: dynamo-quorums
scenes: "dynamo-quorums dynamo-quorums-2"
description: Yes. Each faulty node asks the other nodes of the key itself, and counts the answers.
---

In Cassandra and other Dynamo-style systems there is no dedicated leader and no set of followers. Who repairs a
faulty node?

<div data-scene="dynamo-quorums"><p class="aside">The animation needs JavaScript.</p></div>

**Each faulty node repairs itself. It queries the other nodes that are responsible for the key, and one
correct answer is sufficient.**

## How Cassandra works (section 6)

- The nodes are a ring in a circular keyspace. The data is in column families, and a primary key K
  identifies each row.
- A write names W: the update must be on W nodes before the client gets an answer. A read names R: it
  contacts R nodes. Each request can have other values.
- The key gives the coordinator of the request. The coordinator assigns a timestamp and replicates the
  update. If it failed, the next node in the ring acts as the coordinator.

The key K and the timestamp of the write are the identifier. The storage layer can store it
redundantly.

## When the update is not committed

<div data-scene="dynamo-quorums-2"><p class="aside">The animation needs JavaScript.</p></div>

To determine commitment, the faulty node waits for at least N − W + 1 other nodes. N is the replication
factor, and W is the write quorum of the write that changed K.

If so many nodes do not have the update, fewer than W nodes had it (our reading).

<aside class="callout" data-tag="In paros">
<p>paros has a leader, but one repair is similar: a node with a faulty learned record asks its peers itself. It
counts no answers, because a peer sends only chosen slots
(<code>tick_repair</code> in <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node.rs"><code>node.rs</code></a>,
<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/catch_up.rs"><code>catch_up.rs</code></a>).</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../primary-backup/">Does the idea apply to a primary-backup system?</a></nav>
