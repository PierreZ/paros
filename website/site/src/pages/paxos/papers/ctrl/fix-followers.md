---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: fix-followers
scenes: "fix-followers fix-followers-2"
description: The leader sends the correct entry, or it tells the follower to truncate an entry that the leader does not have.
---

The leader has no faulty entry, but some followers do. The first case is simple.

<div data-scene="fix-followers"><p class="aside">The animation needs JavaScript.</p></div>

In the second case the leader does not know the faulty entry.

<div data-scene="fix-followers-2"><p class="aside">The animation needs JavaScript.</p></div>

**An entry that the leader does not have is not committed, because the leader is guaranteed to have
all committed data.**

So the leader always has an action:

| The leader | It means | The leader |
|---|---|---|
| has the entry ⟨epoch, index⟩ | it has a correct copy | sends the entry |
| does not have it | the entry is not committed | instructs the follower to truncate it, and replicates the correct entry |

## Why does the query name the epoch?

A pair ⟨epoch, index⟩ identifies one entry. Two leaders can put different entries at the same index.
With the index alone, `S1` would find its own entry `c³` and would not see that the faulty entry of `S5`
is another one.

Section 3.4 gives the history of the second drawing as a possible one: `S5` could have been the
leader of epoch 2 and crashed immediately after it appended an entry.

Both cases need a leader whose [log has no faulty entry](../leader-restriction/).

<aside class="callout" data-tag="In paros">
<p>paros repairs a faulty vote in place: the next <code>Accept</code> that the acceptor takes at the slot
writes over it (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/acceptor.rs"><code>record_accepted</code></a>).
To repair a chosen slot, a node sends a <a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/contract/message.rs"><code>CatchUpRequest</code></a>. It names a slot and no ballot, because a peer
answers only with chosen entries.</p>
</aside>
