---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: mark-non-voting
scenes: "mark-non-voting mark-non-voting-2"
description: No. The node also forgets its promises, so committed data can be lost, and the vote can be missing.
---

[*DeleteRebuild*](../truncate/) deletes all data of the faulty node, and lagging nodes can then lose committed
entries with it. *MarkNonVoting* adds a rule for this.

The faulty node deletes its data and marks itself as non-voting. It takes no part in elections until it observes one round
of consensus and rebuilds its data from other nodes. A Paxos-based system at Google uses this, and it prevents
[the data loss of Figure 2](../truncate/).

<div data-scene="mark-non-voting"><p class="aside">The animation needs JavaScript.</p></div>

**The node deleted its promise too. After the rebuild, it can accept an entry of an old leader, and the new leader
overwrites that committed entry.**

A promise for proposal `p` is a guarantee of an acceptor to a proposer: it will accept no proposal below `p` (footnote 2 of the paper).
With its promise, `S3` would refuse `b`.

The new leader makes no error. It counts a promise that the node does not know any more.

The paper takes this safety problem from earlier work and tells it in three sentences (section 2.3). The steps are our
example of the paper's text.

## It also stops the system

<div data-scene="mark-non-voting-2"><p class="aside">The animation needs JavaScript.</p></div>

When only a majority is up, each vote is necessary. One fault removes a vote, and the other nodes cannot
elect a leader.

<aside class="callout" data-tag="In paros">
<p>A node that lost its store <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-journal/src/task/node.rs">never runs again under its id</a>, because it forgot its promises and
its votes. The machine can come back only with a new id, as a spare.</p>
</aside>

<nav class="see-also aside" aria-label="Related pages">See also: <a href="../metainfo/">Why can no other node repair the metainfo?</a></nav>
