---
layout: ../../../../layouts/Paper.astro
paper: ctrl
topic: determine-commitment
scenes: "determine-commitment determine-commitment-2"
description: A majority answers that it does not have the entry, so the entry was never committed and the leader discards it.
---

The leader has a faulty entry. It must recover the entry if it is committed, and it can discard the
entry if it is not. How does it know?

<div data-scene="determine-commitment"><p class="aside">The animation needs JavaScript.</p></div>

**If a majority of the followers answer that they do not have the entry, the entry is not
committed. The leader discards it and all entries after it.**

This decision must be fast. To recover a committed entry is necessary for safety, but to
discard a faulty uncommitted entry immediately is crucial for availability.

## Why is the answer of a majority sufficient?

<div data-scene="determine-commitment-2"><p class="aside">The animation needs JavaScript.</p></div>

If the entry were committed, at least one node of the majority would have it and inform the leader.
Then the leader repairs its entry with that answer.

The subsequent entries go too, because entries are committed only in order. If the entry at index
`i` is not committed, no entry after `i` is committed.

Sometimes there are too few answers, and the leader [must wait](../wait/).

<aside class="callout" data-tag="In paros">
<p>paros departs here: it discards nothing after the entry, because Multi-Paxos can choose slots out of
order (<a href="https://github.com/PierreZ/paros/blob/main/docs/analysis/storage/ctrl-multipaxos-restatement.md">rule R3</a>). When a full Phase 1 quorum has no vote at the slot, the leader proposes a
<code>Noop</code> at that one slot (<a href="https://github.com/PierreZ/paros/blob/main/crates/lib/paros-consensus/src/node/election.rs"><code>resolve_blocked_repairs</code></a>).</p>
</aside>
